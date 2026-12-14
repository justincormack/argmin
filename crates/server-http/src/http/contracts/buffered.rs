// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::http::router::BufferedObject;
use crate::http::*;

use server_core::conditional::ReadCondition;

/// Parse GET inputs once. Delay any version rejection until the preceding
/// authentication, admission and encryption checks have succeeded.
struct ReadParameters {
    version: Option<VersionId>,
    condition: ReadCondition,
}

enum Selected<'a> {
    Put {
        routed: &'a BufferedObject<'a>,
        selected: SelectedPut,
    },
    Get {
        routed: &'a BufferedObject<'a>,
        contract: Arc<Contract>,
        read: Result<ReadParameters, request::InvalidVersionId>,
    },
}

impl<'a> Selected<'a> {
    fn new(routed: &'a BufferedObject<'a>) -> Self {
        let (request, method, bucket, key) = routed.parts();
        match method {
            ObjectMethod::Put => Self::Put {
                routed,
                selected: SelectedPut::new(request, bucket, key, BodyMode::Buffered),
            },
            ObjectMethod::Get => {
                let req = request.request();
                let condition = read_condition_from_headers(req);
                let conditional = !condition.is_empty();
                let read =
                    parse_version_id(req).map(|version| ReadParameters { version, condition });
                let predicate = match &read {
                    Ok(read) if conditional => Some(ConditionalRequest::Read {
                        execution: ConditionalExecution::new(),
                        bucket: bucket.to_string(),
                        key: key.to_owned(),
                        version: read.version,
                        condition: read.condition.clone(),
                    }),
                    Ok(_) | Err(_) => None,
                };
                Self::Get {
                    routed,
                    contract: Contract::object(request, Profile::Get { conditional }, predicate),
                    read,
                }
            }
        }
    }

    fn contract(&self) -> &Arc<Contract> {
        match self {
            Self::Put { selected, .. } => &selected.contract,
            Self::Get { contract, .. } => contract,
        }
    }

    fn dispatch(
        self,
        frontend: &HttpFrontend,
        auth: &AuthContext,
        admission: &storage::StorageClusterRouteAdmission,
    ) -> DispatchedResponse {
        match self {
            Self::Put { routed, selected } => finish(
                put(frontend, routed, auth, admission, &selected),
                selected.contract,
            ),
            Self::Get {
                routed,
                contract,
                read,
            } => match validate_get(routed, auth, read) {
                Ok(input) => finish(
                    get(frontend, routed, auth, admission, &contract, input),
                    contract,
                ),
                Err(GetRejection::Typed(error)) => {
                    mapped::get_validation_failed(GetValidationFailure { contract, error })
                }
                Err(GetRejection::Shared(error)) => contract
                    .authority(Stage::Validation)
                    .failure(error)
                    .render(),
            },
        }
    }
}

pub(super) enum GetValidationError {
    Encryption(ReadEncryptionError),
    VersionId(request::InvalidVersionId),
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
    routed: BufferedObject<'_>,
) -> DispatchedResponse {
    let (request, _, bucket, _) = routed.parts();
    let req = request.request();
    let selected = Selected::new(&routed);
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
            let mut response = contract
                .authority(Stage::Authentication)
                .failure(error)
                .render();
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
        response.add_cors(frontend.actual_cors_headers(
            &admission,
            bucket,
            origin,
            req.method.as_str(),
        ));
    }
    response
}

fn finish(
    result: Result<S3Response, DispatchFailure>,
    contract: Arc<Contract>,
) -> DispatchedResponse {
    match result {
        Ok(response) => DispatchedResponse::success(response, contract),
        Err(DispatchFailure::Validation(error)) => contract
            .authority(Stage::Validation)
            .failure(error)
            .render(),
        Err(DispatchFailure::Execution(error)) => {
            contract.authority(Stage::Execution).failure(error).render()
        }
    }
}

fn put(
    frontend: &HttpFrontend,
    routed: &BufferedObject<'_>,
    auth: &AuthContext,
    admission: &storage::StorageClusterRouteAdmission,
    selected: &SelectedPut,
) -> Result<S3Response, DispatchFailure> {
    let (request, _, bucket, key) = routed.parts();
    let req = request.request();
    reject_directory_bucket_only_object_features(req)?;
    let object_lock = parse_object_lock_headers(req)?;
    require_request_checksum(
        req,
        if object_lock.retention.is_some() {
            RequestChecksumRequirement::PutObjectWithObjectLock
        } else {
            RequestChecksumRequirement::Optional
        },
    )?;
    let sse_customer = parse_sse_customer_request(req)?;
    let managed = parse_managed_encryption_request(req, sse_customer.is_some())?;
    let inline_tags = req
        .header("x-amz-tagging")
        .map(|value| {
            xml::TagSet::new(
                xml::parse_url_encoded_tags(value)?,
                s3_types::MAX_OBJECT_TAGS,
            )
        })
        .transpose()?
        .filter(|tags| !tags.is_empty());
    let headers: Vec<_> = req.header_iter().collect();
    validate_write_request_header_section_size(&headers)?;
    let (metadata, system_metadata) = parse_put_object_request_metadata(headers.iter().copied())?;
    let condition = selected
        .condition
        .as_ref()
        .map_err(|error| ServerError::from(*error))?;
    let requester = frontend.requester_from_auth(auth, req)?;
    let acl = parse_put_object_write_acl(req)?;
    let policy_context = put_object_policy_context_from_request(
        req,
        inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
        None,
        None,
        acl.policy_condition_value(),
        managed,
        PutObjectConditionalHeaders::for_put(condition),
    );
    let object = object_request(bucket, key, requester, expected_bucket_owner(req))?
        .with_conditional_execution(selected.contract.conditional_execution());
    let encryption = crate::coordinator::WriteEncryptionRequest::from_request_parts(
        sse_customer.as_ref(),
        managed,
    )?;
    let result = frontend
        .coordinator
        .put_object_on_admitted_route(
            admission,
            &crate::coordinator::PutObjectRequest {
                object,
                data: &req.body,
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                cond: condition,
                acl,
                policy_context,
                object_lock,
                encryption,
            },
        )
        .map_err(DispatchFailure::Execution)?;
    let mut response = S3Response::put_object(&result);
    apply_sse_customer_write_response_headers(&mut response, sse_customer.as_ref());
    for (_, header) in checksum_headers() {
        if let Some(value) = req.header(header) {
            response
                .headers
                .push((header.to_string(), value.to_string()));
        }
    }
    Ok(response)
}

struct ValidatedGet {
    read: ReadParameters,
    sse_customer: Option<SseCustomerRequest>,
}

enum GetRejection {
    Typed(GetValidationError),
    Shared(ServerError),
}

fn validate_get(
    routed: &BufferedObject<'_>,
    auth: &AuthContext,
    read: Result<ReadParameters, request::InvalidVersionId>,
) -> Result<ValidatedGet, GetRejection> {
    let (request, ..) = routed.parts();
    let req = request.request();
    validate_read_encryption_headers(req)
        .map_err(|error| GetRejection::Typed(GetValidationError::Encryption(error)))?;
    reject_anonymous_response_overrides(req, auth).map_err(GetRejection::Shared)?;
    let sse_customer = parse_sse_customer_request(req).map_err(GetRejection::Shared)?;
    let read = read.map_err(|error| GetRejection::Typed(GetValidationError::VersionId(error)))?;
    Ok(ValidatedGet { read, sse_customer })
}

fn get(
    frontend: &HttpFrontend,
    routed: &BufferedObject<'_>,
    auth: &AuthContext,
    admission: &storage::StorageClusterRouteAdmission,
    contract: &Contract,
    input: ValidatedGet,
) -> Result<S3Response, DispatchFailure> {
    let (request, _, bucket, key) = routed.parts();
    let req = request.request();
    let ValidatedGet {
        read: ReadParameters {
            version: version_id,
            condition,
        },
        sse_customer,
    } = input;
    let requester = frontend.requester_from_auth(auth, req)?;
    let mut object = object_version_request(
        bucket,
        key,
        version_id,
        requester,
        expected_bucket_owner(req),
    )?;
    object.object = object
        .object
        .with_conditional_execution(contract.conditional_execution());
    let mut response = if let Some(part) = req.query_param_lossy("partNumber") {
        if req.header("range").is_some() {
            return Err(ServerError::InvalidRequest {
                reason: "Cannot specify both Range header and partNumber query parameter"
                    .to_string(),
            }
            .into());
        }
        let part_number = request::parse_part_number(part.as_ref())?;
        #[cfg(feature = "deep-tracing")]
        let _ = observability::event_in_context(
            contract.trace(),
            TRACE_TARGET,
            "get_object_part_request",
            Some(format_args!(
                "bucket={bucket:?} key={key:?} version_id={version_id:?} part_number={part_number}"
            )),
        );
        let result = frontend
            .coordinator
            .get_object_part_on_admitted_route(
                admission,
                &crate::coordinator::GetObjectPartRequest {
                    object,
                    part_number,
                    cond: &condition,
                    sse_customer: sse_customer.as_ref(),
                },
            )
            .map_err(DispatchFailure::Execution)?;
        S3Response::get_object_part(result)
    } else if let Some(range) = req.header("range").and_then(|raw| {
        let parsed = crate::range::ByteRange::parse(raw).ok();
        #[cfg(feature = "deep-tracing")]
        let _ = match &parsed {
            Some(range) => observability::event_in_context(
                contract.trace(), TRACE_TARGET, "get_object_range_request",
                Some(format_args!(
                    "bucket={bucket:?} key={key:?} version_id={version_id:?} raw_range={raw:?} parsed_range={range}"
                )),
            ),
            None => observability::event_in_context(
                contract.trace(), TRACE_TARGET, "get_object_range_ignored",
                Some(format_args!(
                    "bucket={bucket:?} key={key:?} version_id={version_id:?} raw_range={raw:?} reason=invalid_header"
                )),
            ),
        };
        parsed
    }) {
        let result = frontend
            .coordinator
            .get_object_range_on_admitted_route(
                admission,
                &crate::coordinator::GetObjectRangeRequest {
                    object,
                    range,
                    cond: &condition,
                    sse_customer: sse_customer.as_ref(),
                },
            )
            .map_err(DispatchFailure::Execution)?;
        // Preserve the existing range path's override behavior.
        return Ok(S3Response::get_object_range(result));
    } else {
        let result = frontend
            .coordinator
            .get_object_on_admitted_route(
                admission,
                &crate::coordinator::GetObjectRequest {
                    object,
                    cond: &condition,
                    sse_customer: sse_customer.as_ref(),
                },
            )
            .map_err(DispatchFailure::Execution)?;
        S3Response::get_object(result, req.header("x-amz-checksum-mode"))
    };
    apply_response_overrides(&mut response, req);
    Ok(response)
}
