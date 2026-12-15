// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::http::*;

pub(super) fn prepare(
    frontend: &HttpFrontend,
    put: StreamingPutRequest,
    uses_aws_chunked_transport: bool,
) -> Result<StreamingPutContext, Failure> {
    let selected = put.route();
    let contract = Arc::clone(put.contract());
    let req = selected.request().request();
    let bucket = selected.bucket();
    let auth = (|| {
        HttpFrontend::require_content_sha256_for_sigv4_header_auth(req)?;
        frontend.authenticate_with_payload_check(req, false, Some(bucket.as_str()))
    })()
    .map_err(|error| contract.authority(Stage::Authentication).failure(error))?;
    let storage_route_admission = frontend
        .coordinator
        .admit_storage_route_for_request()
        .map_err(|error| contract.authority(Stage::Admission).failure(error))?;
    frontend
        .enforce_bucket_region(&storage_route_admission, bucket, &auth)
        .map_err(|error| contract.authority(Stage::Admission).failure(error))?;

    let put::PutHeaders {
        condition: cond,
        object_lock,
        content_md5,
        sse_customer,
        managed: managed_encryption,
        inline_tags,
        metadata: metadata_blob,
        system_metadata,
    } = put.validate(uses_aws_chunked_transport)?;
    let validation = |error| contract.authority(Stage::Validation).failure(error);
    let acl_grants = parse_acl_grants_headers(req).map_err(validation)?;
    if req.header("x-amz-acl").is_some() && acl_grants.is_some() {
        return Err(validation(ServerError::InvalidArgument {
            reason: "x-amz-acl cannot be combined with x-amz-grant-* headers".to_string(),
        }));
    }
    let key = parse_object_key(selected.key()).map_err(validation)?;
    let requester = frontend
        .requester_from_auth(&auth, req)
        .map_err(validation)?;
    let acl = put_object_write_acl_from_components(req.header("x-amz-acl"), acl_grants.as_ref());
    let response_headers = checksum_headers()
        .filter_map(|(_, header)| {
            req.header(header)
                .map(|value| (header.to_string(), value.to_string()))
        })
        .collect();
    let policy_context = put_object_policy_context_from_request(
        req,
        inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
        None,
        None,
        acl.policy_condition_value(),
        managed_encryption,
        PutObjectConditionalHeaders::for_put(&cond),
    );
    let encryption = crate::coordinator::WriteEncryptionRequest::from_request_parts(
        sse_customer.as_ref(),
        managed_encryption,
    )
    .map_err(validation)?;
    let stream_cleanup = frontend
        .coordinator
        .retained_stream_upload_cleanup(&storage_route_admission, bucket, &key)
        .map_err(|error| contract.authority(Stage::Execution).failure(error))?;
    #[cfg(test)]
    super::testing::before_preparation(&frontend.host_id);
    #[cfg(test)]
    super::testing::before_request_worker(
        &frontend.host_id,
        super::testing::RequestWorkerPoint::Preparation,
    );
    let authorized_write = frontend
        .coordinator
        .prepare_put_object_write_with_storage_admission(
            &storage_route_admission,
            &AuthorizePutObjectRequest {
                object: ObjectRequest::new(
                    bucket.clone(),
                    key.clone(),
                    requester,
                    expected_bucket_owner(req),
                )
                .with_conditional_execution(contract.conditional_execution()),
                acl,
                policy_context,
                object_lock,
                tags: inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
                encryption,
            },
        )
        .map_err(|error| contract.authority(Stage::Execution).failure(error))?;
    Ok(StreamingPutContext {
        trace: contract.trace().clone(),
        contract,
        storage_route_admission,
        stream_cleanup,
        bucket: bucket.clone(),
        key,
        metadata_blob,
        system_metadata,
        cond,
        checksum: StreamingPutChecksumContract {
            content_md5,
            response_headers: ChecksumResponseHeaders(response_headers),
        },
        sse_customer,
        authorized_write: RwLock::new(authorized_write),
        auth_mode: auth.mode,
        streaming_signing: auth.streaming,
    })
}
