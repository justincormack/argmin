// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::http::*;

pub(super) fn prepare(
    frontend: &HttpFrontend,
    put: StreamingPutRequest,
    uses_aws_chunked_transport: bool,
) -> Result<StreamingPutContext, Failure> {
    let StreamingPutRequest { selected, contract } = put;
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

    let validated = (|| {
        reject_directory_bucket_only_object_features(req)?;
        let object_lock = parse_object_lock_headers(req)?;
        let checksum_state = validate_request_checksum_headers(req, false, true, true)?;
        if object_lock.retention.is_some() && !checksum_state.has_content_md5
            && !checksum_state.has_checksum_header && !checksum_state.has_trailing_checksum {
            return Err(ServerError::InvalidRequest {
                reason: "Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters".to_string(),
            });
        }
        if !uses_aws_chunked_transport && req.header("content-length").is_none() {
            return Err(ServerError::MissingContentLength);
        }
        let content_md5 = ContentMd5Claim::from_request(req)?;
        let sse_customer = parse_sse_customer_request(req)?;
        let managed_encryption = parse_managed_encryption_request(req, sse_customer.is_some())?;
        let inline_tags = req.header("x-amz-tagging").map(|value| {
            xml::TagSet::new(xml::parse_url_encoded_tags(value)?, s3_types::MAX_OBJECT_TAGS)
        }).transpose()?.filter(|tags| !tags.is_empty());
        if checksum_state.has_trailing_checksum && ChecksumAlgorithm::ALL.into_iter()
            .any(|algorithm| req.header(algorithm.header_name()).is_some()) {
            return Err(ServerError::InvalidRequestHostId { reason: "Expecting a single x-amz-checksum- header".to_string() });
        }
        let headers: Vec<_> = req.header_iter().collect();
        validate_write_request_header_section_size(&headers)?;
        let (metadata_blob, mut system_metadata) = parse_put_object_request_metadata(headers.iter().copied())?;
        if uses_aws_chunked_transport { system_metadata.strip_aws_chunked_content_encoding()?; }
        let cond = write_condition_from_headers(req)?;
        let acl_grants = parse_acl_grants_headers(req)?;
        if req.header("x-amz-acl").is_some() && acl_grants.is_some() {
            return Err(ServerError::InvalidArgument { reason: "x-amz-acl cannot be combined with x-amz-grant-* headers".to_string() });
        }
        let key = parse_object_key(selected.key())?;
        let requester = frontend.requester_from_auth(&auth, req)?;
        let acl = put_object_write_acl_from_components(req.header("x-amz-acl"), acl_grants.as_ref());
        let response_headers = checksum_headers().filter_map(|(_, header)| req.header(header)
            .map(|value| (header.to_string(), value.to_string()))).collect();
        Ok((key, requester, acl, object_lock, inline_tags,
            managed_encryption, metadata_blob, system_metadata, cond, content_md5, response_headers, sse_customer))
    })().map_err(|error| contract.authority(Stage::Validation).failure(error))?;
    let (
        key,
        requester,
        acl,
        object_lock,
        inline_tags,
        managed_encryption,
        metadata_blob,
        system_metadata,
        cond,
        content_md5,
        response_headers,
        sse_customer,
    ) = validated;
    let policy_context =
        put_object_policy_context_from_request_fields(PutObjectPolicyContextFields {
            tags: inline_tags.as_ref().map(xml::TagSet::as_aws_tag_set),
            copy_source: None,
            metadata_directive: None,
            canned_acl: parse_put_object_acl(req.header("x-amz-acl")).policy_condition_value(),
            website_redirect_location: req.header(WEBSITE_REDIRECT_LOCATION_HEADER_NAME),
            managed_encryption,
            sse_customer_algorithm: sse_customer.as_ref().map(SseCustomerRequest::algorithm),
            grants: PutObjectGrantHeaders {
                grant_read: req.header("x-amz-grant-read"),
                grant_write: req.header("x-amz-grant-write"),
                grant_read_acp: req.header("x-amz-grant-read-acp"),
                grant_write_acp: req.header("x-amz-grant-write-acp"),
                grant_full_control: req.header("x-amz-grant-full-control"),
            },
            conditions: PutObjectConditionalHeaders {
                if_match: req.header("if-match").map(if_match_header_entity_tag_value),
                if_none_match: req.header("if-none-match"),
            },
        });
    let encryption = crate::coordinator::WriteEncryptionRequest::from_request_parts(
        sse_customer.as_ref(),
        managed_encryption,
    )
    .map_err(|error| contract.authority(Stage::Validation).failure(error))?;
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
                .with_conditional_execution(Some(contract.conditional_execution.clone())),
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
