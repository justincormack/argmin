// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::http::router::BufferedObject;
use crate::http::*;

use crate::coordinator::{
    GetBucketRejection, GetConditionHeaders, GetDisclosureFailure, GetListingDenial,
    GetReadFailure, UnsatisfiedPart, UnsatisfiedRange,
};
use server_core::conditional::ReadCondition;

mod selection;
pub(in crate::http::contracts) use selection::Overrides;
pub(in crate::http) use selection::{
    ChecksumModeError, GetChecksumMode, Rejection as GetSelectionRejection,
};
use selection::{RequestedOverrides, Selection};

/// Parse the selection once. Only a syntactically valid read can supply
/// a conditional subject. Report errors in S3 order after authentication.
struct ParsedRead {
    version: Result<Option<VersionId>, request::InvalidVersionId>,
    condition: ReadCondition,
    headers: GetConditionHeaders,
    selection: Result<Selection, GetSelectionRejection>,
    overrides: Result<RequestedOverrides, GetSelectionRejection>,
    checksum_mode: Result<GetChecksumMode, ChecksumModeError>,
}

impl ParsedRead {
    fn parse(req: &S3Request) -> Self {
        let condition = read_condition_from_headers(req);
        // Ignored date values still change validation and discovery order.
        let headers = if !condition.is_empty()
            || req.header("if-modified-since").is_some()
            || req.header("if-unmodified-since").is_some()
        {
            GetConditionHeaders::Present
        } else {
            GetConditionHeaders::Absent
        };
        Self {
            condition,
            headers,
            version: parse_version_id(req),
            selection: Selection::parse(req),
            overrides: RequestedOverrides::parse(req),
            checksum_mode: GetChecksumMode::parse(req),
        }
    }

    fn predicate(&self, bucket: &BucketName, key: &str) -> Option<ConditionalRequest> {
        if self.condition.is_empty()
            || self.selection.is_err()
            || self.overrides.is_err()
            || self.checksum_mode.is_err()
        {
            return None;
        }
        let version = *self.version.as_ref().ok()?;
        Some(ConditionalRequest::Read {
            execution: ConditionalExecution::new(),
            bucket: bucket.to_string(),
            key: key.to_owned(),
            version,
            condition: self.condition.clone(),
        })
    }
}

enum Selected<'a> {
    Put(BufferedPutRequest<'a>),
    Get(SelectedGet<'a>),
}

struct SelectedGet<'a> {
    routed: &'a BufferedObject<'a>,
    contract: Arc<Contract>,
    read: ParsedRead,
    cors_capture: Option<crate::coordinator::BucketCorsCapture>,
}

impl<'a> Selected<'a> {
    fn new(method: &'a ObjectMethod<'a>) -> Self {
        match method {
            ObjectMethod::Put(put) => Self::Put(BufferedPutRequest::new(put)),
            ObjectMethod::Get(routed) => {
                let (request, bucket, key) = routed.parts();
                let req = request.request();
                let read = ParsedRead::parse(req);
                let conditional = !read.condition.is_empty();
                let predicate = read.predicate(bucket, key);
                Self::Get(SelectedGet {
                    routed,
                    contract: Contract::object(request, Profile::Get { conditional }, predicate),
                    read,
                    cors_capture: req
                        .header("origin")
                        .map(|_| crate::coordinator::BucketCorsCapture::new()),
                })
            }
        }
    }

    fn contract(&self) -> &Arc<Contract> {
        match self {
            Self::Put(selected) => selected.contract(),
            Self::Get(get) => &get.contract,
        }
    }

    fn cors_capture(&self) -> Option<&crate::coordinator::BucketCorsCapture> {
        match self {
            Self::Put(put) => put.cors_capture.as_ref(),
            Self::Get(get) => get.cors_capture.as_ref(),
        }
    }

    fn dispatch(
        self,
        frontend: &HttpFrontend,
        auth: &AuthContext,
        admission: &storage::StorageClusterRouteAdmission,
    ) -> DispatchedResponse {
        match self {
            Self::Put(selected) => match selected.execute(frontend, auth, admission) {
                Ok(response) => {
                    DispatchedResponse::success(response, Arc::clone(selected.contract()))
                }
                Err(failure) => failure.render(),
            },
            Self::Get(selected) => selected.dispatch(frontend, auth, admission),
        }
    }
}

impl SelectedGet<'_> {
    fn dispatch(
        self,
        frontend: &HttpFrontend,
        auth: &AuthContext,
        admission: &storage::StorageClusterRouteAdmission,
    ) -> DispatchedResponse {
        let Self {
            routed,
            contract,
            read,
            cors_capture,
        } = self;
        let req = routed.parts().0.request();
        let requester = match frontend.admit_requester(auth, req) {
            Ok(requester) => requester,
            Err(rejection) => {
                return mapped::get_admission_failed(GetAdmissionFailure {
                    contract,
                    error: GetAdmissionError::Requester(rejection),
                })
            }
        };
        let headers = read.headers;
        let input = match read.validate(req, auth.mode) {
            Ok(input) => input,
            Err(error) => {
                return match error.check_disclosure(
                    frontend,
                    requester,
                    admission,
                    routed,
                    headers,
                    cors_capture.as_ref(),
                ) {
                    Ok(()) => {
                        mapped::get_validation_failed(GetValidationFailure { contract, error })
                    }
                    Err(GetDisclosureFailure::Denied(denial)) => {
                        mapped::get_admission_failed(GetAdmissionFailure {
                            contract,
                            error: GetAdmissionError::Listing(denial),
                        })
                    }
                    Err(GetDisclosureFailure::Bucket(rejection)) => {
                        mapped::get_admission_failed(GetAdmissionFailure {
                            contract,
                            error: GetAdmissionError::Bucket(rejection),
                        })
                    }
                    Err(GetDisclosureFailure::Shared(source)) => contract
                        .authority(Stage::Admission)
                        .failure(source)
                        .render(),
                };
            }
        };
        ValidatedGet {
            routed,
            contract,
            requester,
            input,
            cors_capture,
        }
        .execute(frontend, admission)
    }
}

pub(super) enum GetValidationError {
    Encryption(ManagedEncryptionReadHeader),
    Customer(encryption::CustomerError),
    VersionId(request::InvalidVersionId),
    Selection(GetSelectionRejection),
}

impl GetValidationError {
    // Successful reads check the expected owner on their authorized snapshot.
    // Rejected requests never open one. Invalid versions also require listing
    // permission before their rejection may be disclosed.
    fn check_disclosure(
        &self,
        frontend: &HttpFrontend,
        requester: crate::coordinator::Requester,
        admission: &storage::StorageClusterRouteAdmission,
        routed: &BufferedObject<'_>,
        headers: GetConditionHeaders,
        cors_capture: Option<&crate::coordinator::BucketCorsCapture>,
    ) -> Result<(), GetDisclosureFailure> {
        let (request, bucket, key) = routed.parts();
        let req = request.request();
        let expected = expected_bucket_owner(req);
        let expected = match self {
            Self::Selection(GetSelectionRejection::ExpectedOwner(_)) => None,
            Self::VersionId(_) => {
                return frontend
                    .coordinator
                    .authorize_invalid_get_version_on_admitted_route(
                        admission,
                        &object_request(bucket, key, requester, expected)?
                            .with_cors_capture(cors_capture.cloned()),
                        headers,
                    );
            }
            Self::Selection(_) | Self::Customer(_) | Self::Encryption(_) => expected,
        };
        frontend
            .coordinator
            .check_get_rejection_bucket_on_admitted_route(admission, bucket, expected, cors_capture)
    }
}

pub(super) enum GetAdmissionError {
    Requester(auth::UnsupportedAuthorizationIdentity),
    Bucket(GetBucketRejection),
    Listing(GetListingDenial),
}

pub(super) struct GetAdmissionFailure {
    contract: Arc<Contract>,
    error: GetAdmissionError,
}

impl GetAdmissionFailure {
    pub(super) fn into_parts(self) -> (Arc<Contract>, GetAdmissionError) {
        (self.contract, self.error)
    }
}

/// Only the selected GET branch can bind a validation result to its request.
pub(super) struct GetValidationFailure {
    contract: Arc<Contract>,
    error: GetValidationError,
}

impl GetValidationFailure {
    pub(super) fn into_parts(self) -> (Arc<Contract>, GetValidationError) {
        (self.contract, self.error)
    }
}

#[cfg(test)]
pub(super) fn get_contract_for_test(query: &str, headers: http::HeaderMap) -> Arc<Contract> {
    let req = S3Request::new_for_test(
        http::Method::GET,
        "/bucket/key",
        query,
        headers,
        Vec::new(),
        0,
    );
    let request = ServiceRequest::direct(req, Arc::from("host"));
    let router::BufferedRoute::Object(routed) = router::route_buffered(&request).unwrap() else {
        panic!("expected a buffered GET");
    };
    Arc::clone(Selected::new(&routed).contract())
}

pub(in crate::http) fn handle(
    frontend: &HttpFrontend,
    routed: ObjectMethod<'_>,
) -> DispatchedResponse {
    let (request, bucket, _) = routed.parts();
    let req = request.request();
    let selected = Selected::new(&routed);
    let cors_capture = selected.cors_capture().cloned();
    let contract = selected.contract();
    if let Some(receipt) = request.receipt() {
        receipt.selected(contract);
    }
    #[cfg(test)]
    testing::before_request_worker(
        &frontend.host_id,
        testing::RequestWorkerPoint::BufferedDispatch,
    );
    let auth = match frontend.authenticate_for_service(req, Some(bucket.as_str()), ServiceKind::S3)
    {
        Ok(auth) => auth,
        Err(error) => {
            let failure = match &selected {
                Selected::Put(put) => put.authentication_failure(error),
                Selected::Get(_) => contract.authority(Stage::Authentication).failure(error),
            };
            let mut response = failure.render();
            if let Some(origin) = req.header("origin") {
                if let Ok(admission) = frontend.coordinator.admit_storage_route_for_request() {
                    response.add_cors(frontend.actual_cors_headers(
                        &admission,
                        bucket,
                        origin,
                        req.method.as_str(),
                    ));
                }
            }
            return response;
        }
    };
    let admission = match frontend.coordinator.admit_storage_route_for_request() {
        Ok(admission) => admission,
        Err(error) => return contract.authority(Stage::Admission).failure(error).render(),
    };
    let result = frontend
        .enforce_bucket_region(&admission, bucket, &auth)
        .map_err(|error| contract.authority(Stage::Admission).failure(error))
        .and_then(|()| {
            frontend
                .reject_streaming_fallthrough(req)
                .map_err(|error| contract.authority(Stage::Validation).failure(error))
        });
    let mut response = match result {
        Err(error) => error.render(),
        Ok(()) => selected.dispatch(frontend, &auth, &admission),
    };
    if let Some(origin) = req.header("origin") {
        #[cfg(test)]
        testing::before_cors_lookup(&frontend.host_id);
        let outcome = cors_capture.as_ref().map(|capture| capture.outcome());
        let cors = match outcome {
            Some(crate::coordinator::BucketCorsOutcome::FromHandle(view)) => frontend
                .actual_cors_headers_from_config(view.config_xml(), origin, req.method.as_str()),
            Some(crate::coordinator::BucketCorsOutcome::MissingBucket) => Default::default(),
            Some(crate::coordinator::BucketCorsOutcome::BeforeAcquisition) | None => {
                frontend.actual_cors_headers(&admission, bucket, origin, req.method.as_str())
            }
        };
        response.add_cors(cors);
    }
    response
}

pub(super) enum GetExecutionError {
    Lookup(crate::coordinator::GetLookupFailure),
    Encryption(server_core::error::GetEncryptionError),
    Part(UnsatisfiedPart),
    Range(UnsatisfiedRange),
}

pub(super) struct GetExecutionFailure {
    contract: Arc<Contract>,
    error: GetExecutionError,
}

impl GetExecutionFailure {
    pub(super) fn into_parts(self) -> (Arc<Contract>, GetExecutionError) {
        (self.contract, self.error)
    }
}

struct GetInput {
    version: Option<VersionId>,
    condition: ReadCondition,
    selection: Selection,
    overrides: Overrides,
    checksum_mode: GetChecksumMode,
    sse_customer: Option<SseCustomerRequest>,
}

impl ParsedRead {
    fn validate(self, req: &S3Request, mode: AuthMode) -> Result<GetInput, GetValidationError> {
        if let Some(owner) = expected_bucket_owner(req).filter(|value| {
            value.len() != s3_types::AWS_ACCOUNT_ID_LEN
                || !value.bytes().all(|byte| byte.is_ascii_alphanumeric())
        }) {
            return Err(GetSelectionRejection::ExpectedOwner(
                request::latin1_header_text(owner).into_owned(),
            )
            .into());
        }
        reject_managed_read_headers(req).map_err(GetValidationError::Encryption)?;
        let sse_customer = encryption::customer(req).map_err(GetValidationError::Customer)?;
        let version = self.version.map_err(GetValidationError::VersionId);
        let overrides = || self.overrides?.authorize(mode);
        // A conditional header moves version validation ahead of both part
        // selection and checksum mode, even for an ignored date.
        let (selection, overrides, checksum_mode, version) = match self.headers {
            GetConditionHeaders::Present => {
                let overrides = overrides()?;
                let version = version?;
                (self.selection?, overrides, self.checksum_mode?, version)
            }
            GetConditionHeaders::Absent => {
                (self.selection?, overrides()?, self.checksum_mode?, version?)
            }
        };
        Ok(GetInput {
            version,
            condition: self.condition,
            selection,
            overrides,
            checksum_mode,
            sse_customer,
        })
    }
}

struct ValidatedGet<'a> {
    routed: &'a BufferedObject<'a>,
    contract: Arc<Contract>,
    requester: crate::coordinator::Requester,
    input: GetInput,
    cors_capture: Option<crate::coordinator::BucketCorsCapture>,
}

impl ValidatedGet<'_> {
    fn execute(
        self,
        frontend: &HttpFrontend,
        admission: &storage::StorageClusterRouteAdmission,
    ) -> DispatchedResponse {
        let Self {
            routed,
            contract,
            requester,
            input,
            cors_capture,
        } = self;
        let (request, bucket, key) = routed.parts();
        let req = request.request();
        let GetInput {
            version,
            condition,
            selection,
            overrides,
            checksum_mode,
            sse_customer,
        } = input;
        let object =
            object_version_request(bucket, key, version, requester, expected_bucket_owner(req));
        let mut object = match object {
            Ok(object) => object,
            Err(error) => {
                return contract
                    .authority(Stage::Validation)
                    .failure(error)
                    .render()
            }
        };
        object.object = object
            .object
            .with_cors_capture(cors_capture)
            .with_conditional_execution(contract.conditional_execution());
        let cond = &condition;
        let sse_customer = sse_customer.as_ref();
        let result = match selection {
            Selection::Full => {
                #[cfg(feature = "deep-tracing")]
                if req.header("range").is_some() {
                    let _ = observability::event_in_context(
                        contract.trace(), TRACE_TARGET, "get_object_range_ignored",
                        Some(format_args!("bucket={bucket:?} key={key:?} version_id={version:?} reason=invalid_header")),
                    );
                }
                frontend
                    .coordinator
                    .get_object_on_admitted_route(
                        admission,
                        &crate::coordinator::GetObjectRequest {
                            object,
                            cond,
                            sse_customer,
                        },
                    )
                    .map(|result| S3Response::get_object(result, checksum_mode))
                    .map_err(|error| error.map_selection(|never| match never {}))
            }
            Selection::Part(part) => {
                let part_number = part.get();
                #[cfg(feature = "deep-tracing")]
                let _ = observability::event_in_context(
                    contract.trace(), TRACE_TARGET, "get_object_part_request",
                    Some(format_args!("bucket={bucket:?} key={key:?} version_id={version:?} part_number={part_number}")),
                );
                frontend
                    .coordinator
                    .get_object_part_on_admitted_route(
                        admission,
                        &crate::coordinator::GetObjectPartRequest {
                            object,
                            part_number,
                            cond,
                            sse_customer,
                        },
                    )
                    .map(|result| S3Response::get_object_part(result, checksum_mode))
                    .map_err(|error| error.map_selection(GetExecutionError::Part))
            }
            Selection::Range(range) => {
                #[cfg(feature = "deep-tracing")]
                let _ = observability::event_in_context(
                    contract.trace(),
                    TRACE_TARGET,
                    "get_object_range_request",
                    Some(format_args!(
                        "bucket={bucket:?} key={key:?} version_id={version:?} parsed_range={range}"
                    )),
                );
                frontend
                    .coordinator
                    .get_object_range_on_admitted_route(
                        admission,
                        &crate::coordinator::GetObjectRangeRequest {
                            object,
                            range,
                            cond,
                            sse_customer,
                        },
                    )
                    .map(|result| S3Response::get_object_range(result, checksum_mode))
                    .map_err(|error| error.map_selection(GetExecutionError::Range))
            }
        };
        let error = match result {
            Ok(response) => return DispatchedResponse::get_success(response, contract, overrides),
            Err(GetReadFailure::Bucket(rejection)) => {
                return mapped::get_admission_failed(GetAdmissionFailure {
                    contract,
                    error: GetAdmissionError::Bucket(rejection),
                });
            }
            Err(GetReadFailure::Lookup(failure)) => GetExecutionError::Lookup(failure),
            Err(GetReadFailure::Unsatisfied(error)) => error,
            Err(GetReadFailure::Shared(ServerError::GetEncryption(error))) => {
                GetExecutionError::Encryption(error)
            }
            Err(GetReadFailure::Shared(error)) => {
                return contract.authority(Stage::Execution).failure(error).render()
            }
        };
        mapped::get_execution_failed(GetExecutionFailure { contract, error })
    }
}
