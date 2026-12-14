// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::http::router::BufferedObject;
use crate::http::*;

/// Only the selected GET branch can bind this validator's result to its
/// request. The mapper receives both together and owns the validation stage.
pub(super) struct GetEncryptionFailure {
    contract: Arc<Contract>,
    error: ReadEncryptionError,
}

impl GetEncryptionFailure {
    pub(super) fn into_parts(self) -> (Arc<Contract>, ReadEncryptionError) {
        (self.contract, self.error)
    }
}

pub(in crate::http) fn handle(
    frontend: &HttpFrontend,
    routed: BufferedObject<'_>,
) -> DispatchedResponse {
    let (request, method, bucket, key) = routed.parts();
    let req = request.request();
    let contract = match method {
        ObjectMethod::Put => Contract::put(request, bucket, key, BodyMode::Buffered),
        ObjectMethod::Get => Contract::get(request, bucket, key),
    };
    if let Some(receipt) = request.receipt() {
        receipt.selected(&contract);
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
        Ok(()) => match method {
            ObjectMethod::Put => finish(
                put(frontend, req, &auth, &admission, bucket, key, &contract),
                contract,
            ),
            ObjectMethod::Get => match validate_read_encryption_headers(req) {
                Ok(()) => finish(
                    get(frontend, req, &auth, &admission, bucket, key, &contract),
                    contract,
                ),
                Err(error) => {
                    mapped::get_encryption_failed(GetEncryptionFailure { contract, error })
                }
            },
        },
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
    req: &S3Request,
    auth: &AuthContext,
    admission: &storage::StorageClusterRouteAdmission,
    bucket: &BucketName,
    key: &str,
    contract: &Contract,
) -> Result<S3Response, DispatchFailure> {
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
    let condition = write_condition_from_headers(req)?;
    let requester = frontend.requester_from_auth(auth, req)?;
    let acl = parse_put_object_write_acl(req)?;
    let policy_context = put_object_policy_context_from_request(
        req,
        inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
        None,
        None,
        acl.policy_condition_value(),
        managed,
    );
    let object = object_request(bucket, key, requester, expected_bucket_owner(req))?
        .with_conditional_execution(Some(contract.conditional_execution.clone()));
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
                cond: &condition,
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

fn get(
    frontend: &HttpFrontend,
    req: &S3Request,
    auth: &AuthContext,
    admission: &storage::StorageClusterRouteAdmission,
    bucket: &BucketName,
    key: &str,
    contract: &Contract,
) -> Result<S3Response, DispatchFailure> {
    reject_anonymous_response_overrides(req, auth)?;
    let sse_customer = parse_sse_customer_request(req)?;
    let condition = read_condition_from_headers(req);
    let version_id = parse_version_id(req)?;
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
        .with_conditional_execution(Some(contract.conditional_execution.clone()));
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
