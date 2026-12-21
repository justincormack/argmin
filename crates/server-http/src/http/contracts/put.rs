// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PUT selection and validation for both body modes. Only router-bound
//! requests enter validation, and a rejection retains that selection.

use super::*;
pub(in crate::http) mod acl;
pub(in crate::http) mod checksums;
pub(in crate::http) mod metadata;
use crate::http::conditional::{parse_put_condition, WriteConditionError};
use crate::http::router::BufferedPut;
use crate::http::serve::put_body::Ready;
use crate::http::*;
use checksums::Checksums;
use server_core::error::WriteObjectLockError;

/// Keep the selected PUT contract with the request across worker handoff.
///
/// An independent request and target cannot enter streaming preparation.
///
/// ```compile_fail,E0061
/// use server_http::http::{request::ServiceRequest, StreamingPutRequest};
/// fn substitute(request: ServiceRequest, bucket: storage::BucketName, key: String) {
///     let _ = StreamingPutRequest::new(request, bucket, key);
/// }
/// ```
pub struct StreamingPutRequest {
    selected: StreamingPut,
    put: SelectedPut,
}

/// A mode rejection retains the streaming PUT selected from the same request.
/// Serve cannot pair the rejection with another operation's contract.
pub(in crate::http) struct StreamingModeFailure {
    put: Box<StreamingPutRequest>,
    rejection: crate::http::serve::ChunkedModeRejection,
}

impl StreamingModeFailure {
    pub(in crate::http) fn render(self) -> DispatchedResponse {
        mapped::streaming_mode_rejected(self)
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        Box<StreamingPutRequest>,
        crate::http::serve::ChunkedModeRejection,
    ) {
        (self.put, self.rejection)
    }
}

impl StreamingPutRequest {
    #[must_use]
    pub fn new(selected: StreamingPut) -> Self {
        let put = SelectedPut::new(
            selected.request(),
            selected.bucket(),
            selected.key(),
            BodyMode::Streaming,
        );
        Self { selected, put }
    }

    pub(in crate::http) fn request(&self) -> &S3Request {
        self.selected.request().request()
    }

    pub(in crate::http) fn contract(&self) -> &Arc<Contract> {
        &self.put.contract
    }

    pub(in crate::http) fn select_chunked_mode(
        self,
    ) -> Result<(Self, crate::http::serve::ChunkedMode), StreamingModeFailure> {
        match crate::http::serve::parse_chunked_mode(self.request()) {
            Ok(mode) => Ok((self, mode)),
            Err(rejection) => Err(StreamingModeFailure {
                put: Box::new(self),
                rejection,
            }),
        }
    }

    pub(in crate::http) fn prepare(
        self,
        frontend: &HttpFrontend,
        chunked: bool,
    ) -> crate::coordinator::BucketCorsResult<PreparedStream, Failure> {
        let selected = &self.selected;
        let contract = Arc::clone(self.contract());
        let req = selected.request().request();
        let bucket = selected.bucket();
        let auth = match HttpFrontend::require_content_sha256_for_sigv4_header_auth(req) {
            Ok(()) => super::buffered::CorsMode::for_request(req).run_scoped(
                || frontend.authenticate_object_with_cors(req, bucket, false),
                || frontend.authenticate_object_with_payload_check(req, false, bucket),
            ),
            Err(error) => crate::coordinator::BucketCorsResult::before_acquisition(Err(error)),
        }
        .map_err(|error| contract.authority(Stage::Authentication).failure(error));
        auth.and_then(|auth| {
            frontend
                .coordinator
                .admit_storage_route_for_request()
                .map(|admission| (auth, admission))
                .map_err(|error| contract.authority(Stage::Admission).failure(error))
        })
        .and_then_scoped(|(auth, storage_route_admission)| {
            super::buffered::CorsMode::for_request(req)
                .run_scoped(
                    || {
                        frontend.enforce_bucket_region_with_cors(
                            &storage_route_admission,
                            bucket,
                            &auth,
                        )
                    },
                    || frontend.enforce_bucket_region(&storage_route_admission, bucket, &auth),
                )
                .map_err(|error| contract.authority(Stage::Admission).failure(error))
                .and_then_scoped(|()| {
                    PutRoute::Streaming {
                        request: &self,
                        chunked,
                    }
                    .authorize_scoped(frontend, &auth, &storage_route_admission, |key| {
                        frontend.coordinator.retained_stream_upload_cleanup(
                            &storage_route_admission,
                            bucket,
                            key,
                        )
                    })
                    .and_then(|(write, stream_cleanup)| {
                        let ctx = StreamingPutContext {
                            trace: contract.trace().clone(),
                            contract,
                            storage_route_admission,
                            stream_cleanup,
                            bucket: bucket.clone(),
                            key: write.key,
                            metadata_blob: write.metadata,
                            system_metadata: write.system_metadata,
                            cond: write.condition,
                            sse_customer: write.sse_customer,
                            retain_until_header: req.header(object_lock::DATE).map(Into::into),
                            authorized_write: RwLock::new(write.authorized),
                            auth_mode: auth.mode,
                            streaming_signing: auth.streaming,
                        };
                        Ok(PreparedStream::new(ctx, write.checksums, req))
                    })
                })
        })
    }
}

/// The GET handler's route cannot select PUT validation, even for a
/// request that carries write headers.
///
/// ```compile_fail,E0308
/// use server_http::http::{BufferedPutRequest, router::BufferedObject};
/// fn substitute(get: &BufferedObject<'_>) {
///     let _ = BufferedPutRequest::new(get);
/// }
/// ```
pub struct BufferedPutRequest<'a> {
    selected: &'a BufferedPut<'a>,
    put: SelectedPut,
    pub(super) cors_mode: super::buffered::CorsMode,
}

impl<'a> BufferedPutRequest<'a> {
    #[must_use]
    pub fn new(selected: &'a BufferedPut<'a>) -> Self {
        let (request, bucket, key) = selected.parts();
        Self {
            selected,
            put: SelectedPut::new(request, bucket, key, BodyMode::Buffered),
            cors_mode: super::buffered::CorsMode::for_request(request.request()),
        }
    }

    pub(super) fn contract(&self) -> &Arc<Contract> {
        &self.put.contract
    }

    fn route(&self) -> &BufferedPut<'a> {
        self.selected
    }

    pub(super) fn execute(
        &self,
        frontend: &HttpFrontend,
        auth: &AuthContext,
        admission: &storage::StorageClusterRouteAdmission,
    ) -> (
        Result<S3Response, Failure>,
        crate::coordinator::BucketCorsSource,
    ) {
        let (verified, source) = checksums::verify_buffered(self, frontend, auth, admission);
        (
            verified.and_then(|verified| verified.commit(frontend)),
            source,
        )
    }
}

struct BufferedWrite<'a> {
    contract: &'a Arc<Contract>,
    admission: &'a storage::StorageClusterRouteAdmission,
    bytes: &'a [u8],
    retain_until_header: Option<&'a str>,
    metadata: MetadataBlob,
    condition: WriteCondition,
    authorized: AuthorizedPutObjectWrite,
    sse_customer: Option<SseCustomerRequest>,
}

impl VerifiedBody<BufferedWrite<'_>> {
    fn commit(self, frontend: &HttpFrontend) -> Result<S3Response, Failure> {
        #[cfg(test)]
        super::testing::before_put_commit(frontend);
        let write = self.body();
        let result = frontend
            .coordinator
            .commit_put_object_write_with_storage_admission(
                write.admission,
                &crate::coordinator::AuthorizedPutObjectCommitRequest {
                    data: write.bytes,
                    metadata: &write.metadata,
                    system_metadata: self.metadata(),
                    cond: &write.condition,
                },
                &write.authorized,
            )
            .map_err(|error| commit_failure(write.contract, write.retain_until_header, error))?;
        let mut response = S3Response::put_object(&result);
        apply_sse_customer_write_response_headers(&mut response, write.sse_customer.as_ref());
        Ok(response)
    }
}

// Derive the response identity and original retention header from the
// verified body. A non-capturing commit function consumes that same body.
pub(in crate::http) fn execute_put<T>(
    frontend: &HttpFrontend,
    ready: Ready<T>,
    commit: fn(&HttpFrontend, Ready<T>) -> Result<S3Response, ServerError>,
) -> Result<DispatchedResponse, Failure> {
    #[cfg(test)]
    super::testing::before_put_commit(frontend);
    let ctx = Arc::clone(&ready.stream().ctx);
    commit(frontend, ready)
        .map_err(|error| commit_failure(&ctx.contract, ctx.retain_until_header.as_deref(), error))
        .map(|response| DispatchedResponse::success(response, Arc::clone(&ctx.contract)))
}

// The coordinator rechecks retention during commit. A deadline may have
// passed while receiving the body. Preserve the original spelling in XML.
fn commit_failure(
    contract: &Arc<Contract>,
    retain_until: Option<&str>,
    error: ServerError,
) -> Failure {
    let authority = contract.authority(Stage::Execution);
    match error {
        ServerError::WriteObjectLockRequiresChecksum => ChecksumRejection::object_lock(authority),
        ServerError::WriteObjectLockHeader(WriteObjectLockError::PastDate) => PutRejection::reject(
            authority,
            PutValidationError::ObjectLock(WriteObjectLockError::PastDate),
            retain_until,
        ),
        ServerError::WriteObjectLockNotConfigured => {
            PutRejection::reject(authority, PutValidationError::LockNotConfigured, None)
        }
        ServerError::AccessControlListNotSupported => {
            PutRejection::reject(authority, PutValidationError::AclNotSupported, None)
        }
        other => authority.failure(other),
    }
}

struct SelectedPut {
    contract: Arc<Contract>,
    condition: Result<WriteCondition, PutValidationError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum PutValidationError {
    DuplicateIfMatch,
    DuplicateIfNoneMatch,
    RenameSource,
    WriteOffset,
    RenameObject,
    Condition(WriteConditionError),
    Kms,
    LockNotConfigured,
    ObjectLock(WriteObjectLockError),
    AclNotSupported,
}

/// No caller can attach an error, header name or diagnostic from a
/// different request. The renderer only borrows the complete rejection.
pub(in crate::http) struct PutRejection {
    authority: Authority,
    kind: PutValidationError,
    argument_value: Option<String>,
    source: Arc<ServerError>,
}

impl PutRejection {
    pub(in crate::http) fn argument_value(&self) -> Option<&str> {
        self.argument_value.as_deref()
    }

    fn reject(authority: Authority, kind: PutValidationError, value: Option<&str>) -> Failure {
        use PutValidationError as E;
        let source = match kind {
            E::DuplicateIfMatch => ServerError::InvalidRequest {
                reason: "Duplicate header name found: If-Match".into(),
            },
            E::DuplicateIfNoneMatch => ServerError::InvalidRequest {
                reason: "Duplicate header name found: If-None-Match".into(),
            },
            E::RenameSource => ServerError::HeaderNotImplemented {
                header: "x-amz-rename-source".into(),
            },
            E::WriteOffset => ServerError::HeaderNotImplemented {
                header: "x-amz-write-offset-bytes".into(),
            },
            E::RenameObject => ServerError::QueryParameterNotImplemented {
                query_parameter: "renameObject".into(),
            },
            E::Condition(WriteConditionError::EmptyIfMatch) => ServerError::InvalidArgument {
                reason: "The value provided for the If-Match query parameter cannot be empty for this API.".into(),
            },
            E::Condition(error) => ServerError::HeaderNotImplemented {
                header: error.header().into(),
            },
            E::Kms => ManagedEncryptionError::Kms.into(),
            E::ObjectLock(error) => ServerError::WriteObjectLockHeader(error),
            E::AclNotSupported => ServerError::AccessControlListNotSupported,
            E::LockNotConfigured => ServerError::WriteObjectLockNotConfigured,
        };
        Failure(FailureKind::Put(PutRejection {
            authority,
            argument_value: value.map(str::to_owned),
            kind,
            source: Arc::new(source),
        }))
    }

    pub(super) fn authority(&self) -> &Authority {
        &self.authority
    }

    pub(in crate::http) fn kind(&self) -> PutValidationError {
        self.kind
    }

    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }

    #[cfg(test)]
    pub(super) fn into_source(self) -> Arc<ServerError> {
        self.source
    }

    pub(in crate::http) fn resource(&self) -> &str {
        &self.authority.contract.resource
    }

    pub(in crate::http) fn wire_ids(&self) -> &WireResponseIds {
        &self.authority.contract.context.wire_ids
    }
}

/// Only PUT preparation may bind an inline tagging error to a request.
/// The renderer receives the complete rejection, including its own wire IDs.
pub(in crate::http) struct TagRejection {
    authority: Authority,
    error: xml::InlineTagError,
    source: Arc<ServerError>,
}

impl TagRejection {
    pub(super) fn authority(&self) -> &Authority {
        &self.authority
    }

    pub(in crate::http) fn error(&self) -> &xml::InlineTagError {
        &self.error
    }

    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }

    pub(in crate::http) fn ids(&self) -> &WireResponseIds {
        &self.authority.contract.context.wire_ids
    }
}

pub(super) struct PutEncryptionFailure {
    contract: Arc<Contract>,
    outcome: EncryptionOutcome,
}

enum EncryptionOutcome {
    Header(encryption::HeaderRejection),
    Provider(
        server_core::error::WriteEncryptionProvider,
        Arc<ServerError>,
    ),
    Blocked(Arc<ServerError>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EncryptionIdentity {
    Header(encryption::HeaderIdentity),
    Provider(server_core::error::WriteEncryptionProvider),
    Blocked,
}

impl PutEncryptionFailure {
    pub(super) fn source(&self) -> &Arc<ServerError> {
        match &self.outcome {
            EncryptionOutcome::Header(error) => error.source(),
            EncryptionOutcome::Provider(_, source) | EncryptionOutcome::Blocked(source) => source,
        }
    }

    pub(super) fn response(&self) -> (Authority, EncryptionIdentity, S3Response) {
        let ids = &self.contract.context.wire_ids;
        let execution = |identity| {
            (
                self.contract.authority(Stage::Execution),
                identity,
                S3Response::error_with_ids(self.source(), &self.contract.resource, ids),
            )
        };
        match &self.outcome {
            EncryptionOutcome::Header(error) => (
                self.contract.authority(Stage::Validation),
                EncryptionIdentity::Header(error.identity()),
                S3Response::encryption_header_error(error, ids),
            ),
            EncryptionOutcome::Provider(provider, _) => {
                execution(EncryptionIdentity::Provider(*provider))
            }
            EncryptionOutcome::Blocked(_) => execution(EncryptionIdentity::Blocked),
        }
    }
}

enum PutRoute<'a> {
    Buffered(&'a BufferedPutRequest<'a>),
    Streaming {
        request: &'a StreamingPutRequest,
        chunked: bool,
    },
}

struct PreparedWrite {
    key: ObjectKey,
    condition: WriteCondition,
    checksums: Checksums,
    sse_customer: Option<SseCustomerRequest>,
    metadata: MetadataBlob,
    system_metadata: SystemMetadata,
    authorized: AuthorizedPutObjectWrite,
}

// Resolve competing early failures once. Authentication and admission still
// precede reporting a rejection. No rejected input can bind a write predicate.
fn select_condition(req: &S3Request) -> Result<WriteCondition, PutValidationError> {
    use PutValidationError as E;
    if req.header_count("if-match") > 1 {
        return Err(E::DuplicateIfMatch);
    }
    if req.header_count("if-none-match") > 1 {
        return Err(E::DuplicateIfNoneMatch);
    }
    // AWS ignores standalone rename-source conditions on ordinary PUT.
    if req.header("x-amz-rename-source").is_some() {
        return Err(E::RenameSource);
    }
    if req.header("x-amz-write-offset-bytes").is_some() {
        return Err(E::WriteOffset);
    }
    if req.query_param_lossy("renameObject").is_some() {
        return Err(E::RenameObject);
    }
    parse_put_condition(req).map_err(E::Condition)
}

impl SelectedPut {
    fn new(request: &ServiceRequest, bucket: &BucketName, key: &str, body: BodyMode) -> Self {
        let req = request.request();
        let condition = select_condition(req);
        let predicate = match &condition {
            Ok(condition) if !condition.is_empty() => Some(ConditionalRequest::Write {
                execution: ConditionalExecution::new(),
                bucket: bucket.to_string(),
                key: key.to_owned(),
                condition: condition.clone(),
            }),
            _ => None,
        };
        let conditional = req.header("if-match").is_some() || req.header("if-none-match").is_some();
        let contract = Contract::object(request, Profile::Put { conditional, body }, predicate);
        Self {
            contract,
            condition,
        }
    }

    fn encryption_failure(&self, outcome: EncryptionOutcome) -> Failure {
        Failure(FailureKind::PutEncryption(PutEncryptionFailure {
            contract: Arc::clone(&self.contract),
            outcome,
        }))
    }

    fn reject(&self, kind: PutValidationError) -> Failure {
        PutRejection::reject(self.contract.authority(Stage::Validation), kind, None)
    }
}

impl PutRoute<'_> {
    fn parts(&self) -> (&SelectedPut, &S3Request, &BucketName, &str) {
        let (put, (request, bucket, key)) = match self {
            Self::Buffered(buffered) => (&buffered.put, buffered.selected.parts()),
            Self::Streaming {
                request: streaming, ..
            } => {
                let route = &streaming.selected;
                (
                    &streaming.put,
                    (route.request(), route.bucket(), route.key()),
                )
            }
        };
        (put, request.request(), bucket, key)
    }

    fn authorize_scoped<C>(
        self,
        frontend: &HttpFrontend,
        auth: &AuthContext,
        admission: &storage::StorageClusterRouteAdmission,
        retain_cleanup: impl FnOnce(&ObjectKey) -> Result<C, ServerError>,
    ) -> crate::coordinator::BucketCorsResult<(PreparedWrite, C), Failure> {
        use PutValidationError as E;
        let cors_mode = match &self {
            Self::Buffered(put) => put.cors_mode,
            Self::Streaming { request, .. } => {
                super::buffered::CorsMode::for_request(request.request())
            }
        };
        let (put, req, bucket, key) = self.parts();
        let headers = match metadata::Headers::measure(&self) {
            Ok(headers) => headers,
            Err(error) => {
                return crate::coordinator::BucketCorsResult::before_acquisition(Err(error));
            }
        };
        let precheck = if let Some(owner) = expected_bucket_owner(req) {
            cors_mode
                .run_scoped(
                    || {
                        frontend
                            .coordinator
                            .check_put_bucket_owner_with_cors_result(admission, bucket, owner)
                    },
                    || {
                        frontend
                            .coordinator
                            .check_put_bucket_owner(admission, bucket, owner)
                    },
                )
                .map_err(|error| put.contract.authority(Stage::Execution).failure(error))
        } else {
            crate::coordinator::BucketCorsResult::before_acquisition(Ok(()))
        };
        let validated = precheck.and_then(|()| {
            #[cfg(test)]
            if expected_bucket_owner(req).is_some() {
                super::testing::after_put_owner_precheck(frontend);
            }
            (|| {
                let encryption_headers =
                    encryption::PutHeaders::select(req).map_err(|rejection| {
                        put.encryption_failure(EncryptionOutcome::Header(rejection))
                    })?;
                let metadata::Validated {
                    condition,
                    metadata,
                    system_metadata,
                    checksums,
                } = headers.validate()?;
                let shared = |error| put.contract.authority(Stage::Validation).failure(error);
                if matches!(self, Self::Streaming { chunked: false, .. })
                    && req.header("content-length").is_none()
                {
                    return Err(shared(ServerError::MissingContentLength));
                }
                // S3 checks the metadata limits and redirect before the first
                // tagging field. Later x-amz-tagging fields are ignored.
                let inline_tags = req
                    .header("x-amz-tagging")
                    .map(xml::parse_url_encoded_tags)
                    .transpose()
                    .map_err(|error| {
                        Failure(FailureKind::PutTags(TagRejection {
                            authority: put.contract.authority(Stage::Validation),
                            source: Arc::new(ServerError::PutTags(error.cause())),
                            error,
                        }))
                    })?
                    .filter(|tags| !tags.is_empty());
                let (acl, grants) = acl::select(&self, frontend)?;
                let selected_encryption =
                    encryption_headers.validate().map_err(|error| match error {
                        encryption::PutError::Invalid(rejection) => {
                            put.encryption_failure(EncryptionOutcome::Header(rejection))
                        }
                        encryption::PutError::Kms => put.reject(E::Kms),
                    })?;
                let key = parse_object_key(key).map_err(shared)?;
                let requester = frontend.requester_from_auth(auth, req).map_err(shared)?;
                // Streaming retains cleanup first. Coordinator preparation then checks
                // that the same route admission is still live before accepting the body.
                let cleanup = retain_cleanup(&key)
                    .map_err(|error| put.contract.authority(Stage::Execution).failure(error))?;
                Ok((
                    condition,
                    metadata,
                    system_metadata,
                    checksums,
                    inline_tags,
                    acl,
                    grants,
                    selected_encryption,
                    key,
                    requester,
                    cleanup,
                ))
            })()
        });
        validated.and_then_scoped(|validated| {
            let (
                condition,
                metadata,
                system_metadata,
                checksums,
                inline_tags,
                acl,
                grants,
                selected_encryption,
                key,
                requester,
                cleanup,
            ) = validated;
            let encryption = selected_encryption.request();
            let policy_context = put_object_policy_context_from_request(
                grants,
                inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                None,
                system_metadata
                    .website_redirect_location()
                    .map(WebsiteRedirectLocation::as_str),
                acl.policy_condition_value(),
                encryption,
                PutObjectConditionalHeaders::for_put(condition),
            );
            #[cfg(test)]
            if matches!(self, Self::Streaming { .. }) {
                super::testing::before_preparation(&frontend.host_id);
                super::testing::before_request_worker(
                    &frontend.host_id,
                    super::testing::RequestWorkerPoint::Preparation,
                );
            }
            let request = AuthorizePutObjectRequest {
                object: ObjectRequest::new(
                    bucket.clone(),
                    key.clone(),
                    requester,
                    expected_bucket_owner(req),
                )
                .with_conditional_execution(put.contract.conditional_execution()),
                acl,
                policy_context,
                object_lock: object_lock::put_headers(req)
                    .map(|state| checksums.lock_declaration(state)),
                tags: inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                encryption,
            };
            cors_mode
                .run_scoped(
                    || {
                        frontend
                            .coordinator
                            .prepare_put_object_write_with_cors_on_admitted_route(
                                admission, &request,
                            )
                    },
                    || {
                        frontend
                            .coordinator
                            .prepare_put_object_write_with_storage_admission(admission, &request)
                    },
                )
                .map_err(|error| match error {
                    ServerError::WriteObjectLockRequiresChecksum => {
                        ChecksumRejection::object_lock(put.contract.authority(Stage::Validation))
                    }
                    ServerError::WriteObjectLockHeader(error) => PutRejection::reject(
                        put.contract.authority(Stage::Validation),
                        E::ObjectLock(error),
                        object_lock::argument_value(req, error),
                    ),
                    ServerError::AccessControlListNotSupported => PutRejection::reject(
                        put.contract.authority(Stage::Execution),
                        E::AclNotSupported,
                        None,
                    ),
                    ServerError::WriteObjectLockNotConfigured => put.reject(E::LockNotConfigured),
                    ServerError::WriteEncryptionUnavailable(provider) => put
                        .encryption_failure(EncryptionOutcome::Provider(provider, Arc::new(error))),
                    ServerError::SseCBlockedAccessDenied { .. } => {
                        put.encryption_failure(EncryptionOutcome::Blocked(Arc::new(error)))
                    }
                    error => put.contract.authority(Stage::Execution).failure(error),
                })
                .and_then(|authorized| {
                    Ok((
                        PreparedWrite {
                            key,
                            condition: condition.clone(),
                            checksums,
                            sse_customer: selected_encryption.into_customer(),
                            metadata,
                            system_metadata,
                            authorized,
                        },
                        cleanup,
                    ))
                })
        })
    }
}

#[cfg(test)]
#[test]
fn put_execution_requires_a_supported_nonempty_condition() {
    let bucket = storage::BucketName::try_from("bucket".to_owned()).unwrap();
    for mode in [BodyMode::Buffered, BodyMode::Streaming] {
        for (name, values, supported, bound) in [
            ("if-match", &[] as &[&str], true, false),
            ("if-match", &["*"], false, false),
            ("if-match", &["\"*\""], false, false),
            ("if-match", &[""], false, false),
            ("if-match", &["\"\""], false, false),
            ("if-match", &["\"etag\""], true, true),
            ("if-match", &["\"etag\"", "\"wrong\""], false, false),
            ("if-none-match", &["*", "*"], false, false),
            ("if-none-match", &["*"], true, true),
        ] {
            let mut headers = http::HeaderMap::new();
            for value in values {
                headers.append(name, value.parse().unwrap());
            }
            let req = S3Request::new_for_test(
                http::Method::PUT,
                "/bucket/key",
                "",
                headers,
                Vec::new(),
                0,
            );
            let request = ServiceRequest::direct(req, Arc::from("host"));
            let put = SelectedPut::new(&request, &bucket, "key", mode);
            assert_eq!(put.condition.is_ok(), supported);
            assert_eq!(put.contract.conditional_execution().is_some(), bound);
        }
    }
}
