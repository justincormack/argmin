// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use checksum::{ChecksumAlgorithm, ChecksumBytes, ChecksumType, MultipartChecksumConfig};
use std::time::Duration;
#[cfg(not(test))]
use std::time::Instant;
#[cfg(test)]
use storage::{BucketName, ObjectKey, SessionId};
use storage::{
    CreateMultipartUploadInput, CreateMultipartUploadOutcome, FinalizeStreamPartOutcome,
    MultipartCompletionPart, PreparedStreamPartCommit, SerializedMetadataBlob,
    SerializedSystemMetadataBlob, StreamPartFinalizeInput, StreamPartFinalizeSnapshot, UploadId,
};

fn multipart_completion_fingerprint(
    parts: &[CompletePart],
) -> storage::MultipartCompletionFingerprint {
    fn update_bytes(context: &mut checksum::sha256::Sha256, bytes: &[u8]) {
        context.update(&(bytes.len() as u64).to_be_bytes());
        context.update(bytes);
    }

    let mut context = checksum::sha256::Sha256::new();
    context.update(b"argmin complete multipart manifest v2\0");
    context.update(&(parts.len() as u64).to_be_bytes());
    for part in parts {
        context.update(&part.part_number.to_be_bytes());
        update_bytes(&mut context, part.etag.as_bytes());
        match &part.checksum {
            None => context.update(&[0]),
            Some(checksum) => {
                context.update(&[1]);
                update_bytes(&mut context, checksum.algorithm().as_str().as_bytes());
                update_bytes(&mut context, checksum.expected_bytes());
            }
        }
    }
    storage::MultipartCompletionFingerprint::from_bytes(context.finalize())
}

use super::authz_results::{
    AuthorizedAbortMultipartUpload, AuthorizedCompleteMultipartUpload,
    AuthorizedCreateMultipartUpload, AuthorizedListMultipartUploads, AuthorizedListParts,
};
use super::bucket_handles::{BucketHandleLoader, BucketHandleRequest};
use super::request_types::{
    AppendStreamPartRequest, BeginStreamPartRequest, CompleteMultipartUploadRequest, CompletePart,
    CreateMultipartUploadRequest, FinalizeStreamPartRequest, ListMultipartUploadsRequest,
    ListPartsRequest, MultipartObjectRequest, UploadPartTargetInput,
};
use super::response_types::{
    BeginStreamPartResult, CompleteMultipartUploadResult, CreateMultipartUploadResult,
    ListMultipartUploadsNextMarker, ListMultipartUploadsResult, ListPartsResult,
    MultipartUploadEntry, PartEntry, UploadPartResult,
};
use super::{
    compute_checksum, optional_list_object_key, BucketCorsResult, BucketCorsSource, Coordinator,
    MAX_MULTIPART_PARTS, MIN_PART_SIZE, TRACE_TARGET,
};
#[cfg(test)]
use super::{
    maybe_run_multipart_complete_commit_hook, maybe_run_multipart_complete_pre_commit_hook,
    maybe_run_multipart_complete_snapshot_hook,
    maybe_run_multipart_complete_terminal_reauthorization_hook, multipart_complete_commit_failure,
    multipart_complete_stale_snapshot_retry_now,
};
use crate::checksum_claim::ChecksumClaim;
use crate::conditional::{check_write_conditions, WriteCondition};
use crate::error::ServerError;
use crate::etag::{compute_multipart_etag, etag_bytes_to_crc64, format_etag};
use crate::system_metadata::SystemMetadata;

const COMPLETE_MULTIPART_TERMINAL_RACE_RETRIES: usize = 1;
pub(super) const COMPLETE_MULTIPART_STALE_SNAPSHOT_RETRY_BUDGET: Duration = Duration::from_secs(2);

#[cfg(not(test))]
fn multipart_complete_stale_snapshot_retry_now(_bucket: &str, _key: &str) -> Instant {
    Instant::now()
}

fn complete_multipart_part_checksum(
    part: &MultipartCompletionPart,
    checksum_type: ChecksumType,
) -> Result<&ChecksumBytes, ServerError> {
    part.checksum
        .as_ref()
        .ok_or_else(|| ServerError::InvalidRequest {
            reason: format!(
                "{} checksum requires all parts to have checksums",
                checksum_type.as_str()
            ),
        })
}

fn complete_multipart_checksum_value(
    config: MultipartChecksumConfig,
    parts: &[MultipartCompletionPart],
) -> Result<String, ServerError> {
    use base64::Engine;

    let b64 = base64::engine::general_purpose::STANDARD;
    let algorithm = config.algorithm();
    match config.checksum_type() {
        ChecksumType::Composite => {
            let mut concat = Vec::new();
            for part in parts {
                concat.extend_from_slice(
                    complete_multipart_part_checksum(part, ChecksumType::Composite)?.as_slice(),
                );
            }
            let hash = compute_checksum(algorithm, &concat);
            Ok(format!("{}-{}", b64.encode(hash.bytes()), parts.len()))
        }
        ChecksumType::FullObject => match algorithm {
            ChecksumAlgorithm::Crc32 => {
                let mut combined: u32 = 0;
                for part in parts {
                    let bytes = complete_multipart_part_checksum(part, ChecksumType::FullObject)?;
                    let part_crc =
                        u32::from_be_bytes(bytes.as_slice().try_into().map_err(|_| {
                            ServerError::InvalidRequest {
                                reason: "invalid CRC32 checksum length".to_string(),
                            }
                        })?);
                    combined = checksum::crc32::combine(combined, part_crc, part.size);
                }
                Ok(b64.encode(combined.to_be_bytes()))
            }
            ChecksumAlgorithm::Crc32c => {
                let mut combined: u32 = 0;
                for part in parts {
                    let bytes = complete_multipart_part_checksum(part, ChecksumType::FullObject)?;
                    let part_crc =
                        u32::from_be_bytes(bytes.as_slice().try_into().map_err(|_| {
                            ServerError::InvalidRequest {
                                reason: "invalid CRC32C checksum length".to_string(),
                            }
                        })?);
                    combined = checksum::crc32c::combine(combined, part_crc, part.size);
                }
                Ok(b64.encode(combined.to_be_bytes()))
            }
            ChecksumAlgorithm::Crc64nvme => {
                let mut combined: u64 = 0;
                for part in parts {
                    let part_crc = if let Some(bytes) = part.checksum.as_ref() {
                        u64::from_be_bytes(bytes.as_slice().try_into().map_err(|_| {
                            ServerError::InvalidRequest {
                                reason: "invalid CRC64NVME checksum length".to_string(),
                            }
                        })?)
                    } else {
                        part.payload_crc64
                    };
                    combined = checksum::crc64::combine(combined, part_crc, part.size);
                }
                Ok(b64.encode(combined.to_be_bytes()))
            }
            ChecksumAlgorithm::Sha1
            | ChecksumAlgorithm::Sha256
            | ChecksumAlgorithm::Md5
            | ChecksumAlgorithm::XxHash64
            | ChecksumAlgorithm::XxHash3
            | ChecksumAlgorithm::XxHash128
            | ChecksumAlgorithm::Sha512 => {
                unreachable!("MultipartChecksumConfig rejects non-CRC FULL_OBJECT checksums")
            }
        },
    }
}

fn composite_checksum_value_from_complete_parts(
    algorithm: ChecksumAlgorithm,
    parts: &[CompletePart],
) -> Option<String> {
    use base64::Engine;

    let mut concatenated = Vec::new();
    for part in parts {
        let claim = part.checksum.as_ref()?;
        if claim.algorithm() != algorithm {
            return None;
        }
        concatenated.extend_from_slice(claim.expected_bytes());
    }
    let checksum = compute_checksum(algorithm, &concatenated);
    Some(format!(
        "{}-{}",
        base64::engine::general_purpose::STANDARD.encode(checksum.bytes()),
        parts.len()
    ))
}

impl Coordinator {
    pub(crate) fn map_stream_upload_failure(error: storage::StreamUploadFailure) -> ServerError {
        let diagnostic_label = error.diagnostic_cause_label();
        let _ = observability::event(
            TRACE_TARGET,
            "stream_upload_error",
            Some(format_args!("cause_label={diagnostic_label}")),
        );
        match error.kind() {
            storage::StreamUploadFailureKind::SnapshotReinspectionConflict
            | storage::StreamUploadFailureKind::ResourceExhausted
            | storage::StreamUploadFailureKind::MetadataCommandContention
            | storage::StreamUploadFailureKind::RetryableConvergence => {
                ServerError::unconditional_stream_failure(error)
            }
            storage::StreamUploadFailureKind::NoSuchUpload => {
                let Some(upload_id) = error.no_such_upload_id() else {
                    return ServerError::StreamUpload(error);
                };
                ServerError::NoSuchUpload {
                    upload_id: upload_id.to_string(),
                }
            }
            storage::StreamUploadFailureKind::SegmentConflict => ServerError::InvalidRequest {
                reason: "stream segment index already exists".to_string(),
            },
            storage::StreamUploadFailureKind::InvalidRequest => {
                let Some(reason) = error.invalid_request_reason() else {
                    return ServerError::StreamUpload(error);
                };
                ServerError::InvalidRequest {
                    reason: reason.to_string(),
                }
            }
            storage::StreamUploadFailureKind::SessionNotFound
            | storage::StreamUploadFailureKind::SessionNotInProgress
            | storage::StreamUploadFailureKind::InternalError => ServerError::StreamUpload(error),
        }
    }

    pub(super) fn map_multipart_management_failure(
        upload_id: &UploadId,
        error: storage::MultipartManagementFailure,
    ) -> ServerError {
        match error.kind() {
            storage::MultipartManagementFailureKind::NoSuchUpload => ServerError::NoSuchUpload {
                upload_id: upload_id.to_string(),
            },
            storage::MultipartManagementFailureKind::ResourceExhausted
            | storage::MultipartManagementFailureKind::MetadataCommandContention
            | storage::MultipartManagementFailureKind::RetryableConvergence => {
                ServerError::SlowDown
            }
            storage::MultipartManagementFailureKind::InternalError => {
                ServerError::MultipartManagement(error)
            }
        }
    }

    pub(super) fn map_multipart_completion_failure(
        upload_id: &UploadId,
        error: storage::MultipartCompletionFailure,
    ) -> ServerError {
        match error.kind() {
            storage::MultipartCompletionFailureKind::NoSuchUpload => ServerError::NoSuchUpload {
                upload_id: upload_id.to_string(),
            },
            storage::MultipartCompletionFailureKind::PartNotFound => {
                let Some(part_number) = error.part_number() else {
                    return ServerError::MultipartCompletion(error);
                };
                ServerError::InvalidPart { part_number }
            }
            storage::MultipartCompletionFailureKind::StaleSnapshot => ServerError::OperationAborted,
            storage::MultipartCompletionFailureKind::ResourceExhausted
            | storage::MultipartCompletionFailureKind::MetadataCommandContention
            | storage::MultipartCompletionFailureKind::PrepublicationBarrierExhausted
            | storage::MultipartCompletionFailureKind::RetryableConvergence => {
                // Snapshot/preflight contention is retryable as SlowDown. The
                // commit path overrides metadata-command contention to
                // OperationAborted after publication has been attempted.
                ServerError::SlowDown
            }
            storage::MultipartCompletionFailureKind::ConditionalRequestConflict
            | storage::MultipartCompletionFailureKind::InternalError => {
                ServerError::MultipartCompletion(error)
            }
        }
    }

    pub(super) fn map_upload_part_stream_error(
        upload_id: &UploadId,
        error: storage::StreamUploadFailure,
    ) -> ServerError {
        match error.kind() {
            storage::StreamUploadFailureKind::SessionNotFound
            | storage::StreamUploadFailureKind::SessionNotInProgress => ServerError::NoSuchUpload {
                upload_id: upload_id.to_string(),
            },
            _ => Self::map_stream_upload_failure(error),
        }
    }

    #[cfg(test)]
    pub fn append_stream_part_data(
        &self,
        req: &AppendStreamPartRequest<'_>,
    ) -> Result<(), ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.append_stream_part_data_on_admitted_route(&admission, req)
    }

    pub fn append_stream_part_data_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &AppendStreamPartRequest<'_>,
    ) -> Result<(), ServerError> {
        self.require_storage_route_admission(admission)?;
        let route = admission
            .active_multipart_object_route(&req.bucket, &req.key)
            .map_err(super::map_store_failure)?;
        let authorization = route
            .authorize_stream_part_segment(
                req.upload_id,
                req.session_id,
                req.part_number,
                req.segment_index,
                req.data.len() as u64,
            )
            .map_err(|error| Self::map_upload_part_stream_error(req.upload_id, error))?;
        let write_encryption = self.load_stream_part_write_encryption_on_admitted_multipart_route(
            &authorization,
            req.sse_customer,
        )?;
        let payload_crc64 = checksum::crc64::checksum(req.data);
        let storage_data = write_encryption.encrypt_multipart_part_segment(
            &authorization,
            req.segment_index,
            req.data,
        )?;
        self.append_stream_segment_on_admitted_multipart_route(
            &route,
            req.upload_id,
            &req.bucket,
            &req.key,
            authorization,
            super::StreamSegmentAppendPayload::new(&storage_data, payload_crc64),
        )
    }

    /// Begin a streaming UploadPart session.
    ///
    /// Creates a `StreamUploadKind::UploadPart` session tied to the given
    /// multipart upload. Validates that the upload exists and is InProgress.
    #[cfg(test)]
    pub fn begin_stream_part(
        &self,
        req: &BeginStreamPartRequest<'_>,
    ) -> Result<BeginStreamPartResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.begin_stream_part_on_admitted_route(&admission, req)
    }

    pub fn begin_stream_part_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &BeginStreamPartRequest<'_>,
    ) -> Result<BeginStreamPartResult, ServerError> {
        self.begin_stream_part_with_optional_cors_on_admitted_route(admission, req, false)
            .into_result()
    }

    pub fn begin_stream_part_with_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &BeginStreamPartRequest<'_>,
    ) -> BucketCorsResult<BeginStreamPartResult, ServerError> {
        self.begin_stream_part_with_optional_cors_on_admitted_route(admission, req, true)
    }

    fn begin_stream_part_with_optional_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &BeginStreamPartRequest<'_>,
        capture_cors: bool,
    ) -> BucketCorsResult<BeginStreamPartResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::begin_stream_part",
            "bucket={:?} key={:?} upload_id={:?} part_number={}",
            req.upload.bucket_name(),
            req.upload.key(),
            req.upload.upload_id(),
            req.part_number
        );
        let route = (|| {
            Self::validate_upload_part_number(req.part_number)?;
            self.require_storage_route_admission(admission)?;
            admission
                .active_multipart_object_route(
                    req.upload.bucket_name_typed(),
                    req.upload.key_typed(),
                )
                .map_err(super::map_store_failure)
        })();
        let route = match route {
            Ok(route) => route,
            Err(error) => return BucketCorsResult::before_acquisition(Err(error)),
        };
        let request = BucketHandleRequest::new()
            .requiring_policy_view()
            .requiring_bucket_tags_if_abac_enabled();
        let authorize = |bucket_handle| {
            let upload = route
                .load_multipart_upload_for_part(req.upload.upload_id())
                .map_err(|error| {
                    Self::map_multipart_management_failure(req.upload.upload_id(), error)
                })?;
            self.authorize_begin_stream_part_with_upload(req, &bucket_handle, upload)
        };
        let authorized = if capture_cors {
            self.with_bucket_write_handle_with_cors_on_admitted_route(
                admission,
                &req.upload,
                request,
                authorize,
            )
        } else {
            BucketCorsResult::before_acquisition(self.with_bucket_write_handle_on_admitted_route(
                admission,
                &req.upload,
                request,
                authorize,
            ))
        };
        authorized.and_then(|authorized| {
            #[cfg(test)]
            if self.should_probe_begin_stream_part_session(req.upload.bucket_name()) {
                let object_pg_ready = route.try_probe_object_pg_available().map_err(|error| {
                    Self::map_multipart_management_failure(req.upload.upload_id(), error)
                })?;
                if !object_pg_ready {
                    return Err(ServerError::InternalError {
                        reason:
                            "test probe: object pg still locked before begin_stream_part session"
                                .to_string(),
                    });
                }
            }
            let checksum_algorithm = authorized.checksum_algorithm;
            let session_id = Self::random_session_id("failed to generate session ID")?;
            let session_id = route
                .create_upload_part_stream_session(authorized.upload, &session_id)
                .map_err(|error| {
                    Self::map_upload_part_stream_error(req.upload.upload_id(), error)
                })?;
            Ok(BeginStreamPartResult {
                session_id,
                checksum_algorithm,
                sse_customer: authorized.sse_customer,
            })
        })
    }

    pub(super) fn validate_upload_part_number(part_number: u32) -> Result<(), ServerError> {
        if !(1..=MAX_MULTIPART_PARTS as u32).contains(&part_number) {
            return Err(ServerError::InvalidArgument {
                reason: format!(
                    "part number must be between 1 and {MAX_MULTIPART_PARTS}, got {part_number}"
                ),
            });
        }
        Ok(())
    }

    /// Initiate a multipart upload.
    ///
    /// Generates a random upload ID, serializes the metadata blob, and
    /// inserts a new multipart upload record in the metadata PG for (bucket, key).
    pub fn create_multipart_upload_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &CreateMultipartUploadRequest,
    ) -> Result<CreateMultipartUploadResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::create_multipart_upload",
            "bucket={:?} key={:?}",
            req.object.bucket_name(),
            req.object.key
        );
        self.require_storage_route_admission(admission)?;
        let multipart_route = admission
            .active_multipart_object_route(req.object.bucket.name_typed(), req.object.key_typed())
            .map_err(super::map_store_failure)?;
        let metadata_blob = req.metadata.serialize()?;
        let system_metadata_blob = req.system_metadata.serialize()?;
        let request = BucketHandleRequest::new()
            .requiring_policy_view()
            .requiring_lifecycle_view()
            .requiring_bucket_tags_if_abac_enabled();
        let expected_bucket_owner = req.object.expected_bucket_owner();
        let CreateMultipartUploadOutcome {
            value: authorized,
            upload_id: typed_upload_id,
            initiated_at,
        } = multipart_route
            .create_multipart_upload_with_ordered_id(
                request.resolve_to_storage_request(),
                |snapshot, existing_object| {
                    let bucket_handle = self
                        .bucket_handle_loader()
                        .load_bucket_handle_from_snapshot(
                            snapshot,
                            expected_bucket_owner,
                            request,
                        )?;
                    #[cfg(test)]
                    self.maybe_run_bucket_write_handle_loaded_hook(
                        req.object.bucket.name_typed().as_str(),
                    );
                    let authorized = self.authorize_create_multipart_upload_with_existing_object(
                        req,
                        &bucket_handle,
                        existing_object.as_ref(),
                    )?;
                    let create = CreateMultipartUploadInput {
                        tags: Self::stored_object_tags(authorized.tags.as_ref())?,
                        metadata_blob: SerializedMetadataBlob::from(metadata_blob.clone()),
                        system_metadata_blob: SerializedSystemMetadataBlob::from(
                            system_metadata_blob.clone(),
                        ),
                        initiator: authorized.initiator.clone(),
                        owner: authorized.owner.clone(),
                        acl_grants: authorized.acl_grants.clone(),
                        public_read: authorized.public_read,
                        object_lock: authorized.object_lock,
                        checksum: authorized.checksum,
                        encryption: authorized.write_encryption.object_encryption(),
                    };
                    Ok::<_, ServerError>((authorized, create))
                },
            )
            .map_err(BucketHandleLoader::map_bucket_snapshot_error)??;
        #[cfg(test)]
        self.maybe_run_multipart_create_committed_hook(req.object.bucket_name());
        let AuthorizedCreateMultipartUpload {
            lifecycle,
            write_encryption,
            ..
        } = authorized;
        let lifecycle_abort = lifecycle.as_ref().and_then(|config| {
            Self::evaluate_multipart_lifecycle_abort_headers(
                config,
                req.object.key_typed().as_str(),
                initiated_at,
            )
        });

        Ok(CreateMultipartUploadResult {
            upload_id: typed_upload_id,
            managed_encryption: write_encryption
                .object_encryption()
                .managed_encryption_algorithm(),
            lifecycle_abort,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn create_multipart_upload(
        &self,
        req: &CreateMultipartUploadRequest,
    ) -> Result<CreateMultipartUploadResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.create_multipart_upload_on_admitted_route(&admission, req)
    }

    /// Complete a multipart upload, committing a manifest object.
    ///
    /// Validates the part list, checks ETags and sizes, writes the final
    /// object metadata row with `MultipartManifest` layout, commits
    /// manifest rows into `object_parts`, and deletes in-progress state.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn complete_multipart_upload(
        &self,
        req: &CompleteMultipartUploadRequest,
    ) -> Result<CompleteMultipartUploadResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.complete_multipart_upload_on_admitted_route(&admission, req)
    }

    pub fn complete_multipart_upload_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &CompleteMultipartUploadRequest,
    ) -> Result<CompleteMultipartUploadResult, ServerError> {
        self.require_storage_route_admission(admission)?;
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::complete_multipart_upload",
            "bucket={:?} key={:?} upload_id={:?} parts={}",
            req.upload.bucket_name(),
            req.upload.key(),
            req.upload.upload_id(),
            req.parts.len()
        );
        let mut terminal_race_retries = 0usize;
        let mut stale_snapshot_retry_deadline = None;
        let mut terminal_reauthorization_only = false;
        'retry_stale_commit_snapshot: loop {
            let authorized = match self
                .authorize_complete_multipart_upload_on_admitted_route(admission, req)
            {
                Ok(authorized) => authorized,
                Err(error) if error.is_slow_down() && terminal_reauthorization_only => {
                    // If the terminal probe itself cannot inspect an upload that remains under
                    // metadata-command contention, preserve CompleteMultipartUpload's specific
                    // concurrent-operation outcome instead of exposing generic throttling.
                    return Err(ServerError::OperationAborted);
                }
                Err(error)
                    if error.is_slow_down()
                        && stale_snapshot_retry_deadline.is_some_and(|deadline| {
                            multipart_complete_stale_snapshot_retry_now(
                                req.upload.bucket_name(),
                                req.upload.key(),
                            ) < deadline
                        }) =>
                {
                    // The operation which invalidated the commit snapshot can still own the
                    // metadata route while this request begins its fresh pass. Keep the whole
                    // retry bounded by the original absolute deadline.
                    continue 'retry_stale_commit_snapshot;
                }
                Err(error) if error.is_slow_down() && stale_snapshot_retry_deadline.is_some() => {
                    return Err(ServerError::OperationAborted);
                }
                Err(error) => return Err(error),
            };
            if terminal_reauthorization_only
                && matches!(
                    &authorized,
                    AuthorizedCompleteMultipartUpload::InProgress { .. }
                )
            {
                return Err(ServerError::OperationAborted);
            }
            let bucket = req.upload.bucket_name_typed().clone();
            let key = req.upload.key_typed().clone();
            let (bucket_info, lifecycle, upload, completion_context, multipart_write_encryption) =
                match authorized {
                    AuthorizedCompleteMultipartUpload::InProgress {
                        bucket_info,
                        lifecycle,
                        upload,
                        completion_context,
                        multipart_write_encryption,
                        ..
                    } => (
                        bucket_info,
                        lifecycle,
                        upload,
                        completion_context,
                        multipart_write_encryption,
                    ),
                    AuthorizedCompleteMultipartUpload::Replay { lifecycle, replay } => {
                        if replay.fingerprint() != multipart_completion_fingerprint(req.parts) {
                            return Err(ServerError::NoSuchUpload {
                                upload_id: replay.upload_id().to_string(),
                            });
                        }
                        let lifecycle_expiration =
                            Self::current_object_write_lifecycle_expiration_for_config(
                                lifecycle.as_deref(),
                                key.as_str(),
                                replay.tags(),
                                replay.size(),
                                replay.last_modified(),
                            );
                        return Ok(CompleteMultipartUploadResult {
                            etag: replay.etag().format(),
                            version_id: replay.version_id(),
                            managed_encryption: replay.encryption().managed_encryption_algorithm(),
                            checksum_algorithm: None,
                            checksum_type: None,
                            checksum_value: None,
                            lifecycle_expiration,
                        });
                    }
                };
            let parts = req.parts;
            let claimed_checksum = req.claimed_checksum;
            let expected_object_size = req.expected_object_size;
            if parts.is_empty() {
                return Err(ServerError::InvalidRequest {
                    reason: "part list must not be empty".to_string(),
                });
            }
            if parts.len() > MAX_MULTIPART_PARTS {
                return Err(ServerError::CompleteMultipartTooManyParts);
            }
            for window in parts.windows(2) {
                if window[0].part_number >= window[1].part_number {
                    return Err(ServerError::InvalidPartOrder);
                }
            }

            let requested_part_numbers: Vec<u32> =
                parts.iter().map(|part| part.part_number).collect();
            // Completion retains the original upload's opaque metadata. Do
            // not publish an object whose metadata this server cannot read.
            Self::deserialize_user_metadata(Some(upload.user_metadata()))?;
            let checksum_config = completion_context.checksum_config();
            #[cfg(test)]
            maybe_run_multipart_complete_snapshot_hook(bucket.as_str(), key.as_str());
            let multipart_route = admission
                .active_multipart_object_route(&bucket, &key)
                .map_err(super::map_store_failure)?;
            let completion_snapshot = match multipart_route
                .load_multipart_completion_snapshot(*upload, &requested_part_numbers)
            {
                Ok(snapshot) => snapshot,
                Err(error)
                    if error.kind() == storage::MultipartCompletionFailureKind::NoSuchUpload
                        && terminal_race_retries < COMPLETE_MULTIPART_TERMINAL_RACE_RETRIES =>
                {
                    // Another completion can publish after authorization but
                    // before this snapshot lookup. Restart authorization so an
                    // identical completion resolves through terminal replay,
                    // while abort or a different manifest still resolves to
                    // NoSuchUpload.
                    terminal_race_retries += 1;
                    continue 'retry_stale_commit_snapshot;
                }
                Err(error)
                    if error.kind() == storage::MultipartCompletionFailureKind::PartNotFound =>
                {
                    let Some(part_number) = error.part_number() else {
                        return Err(ServerError::MultipartCompletion(error));
                    };
                    // For composite-checksum uploads AWS can reject an object-level
                    // checksum using only the completion XML, before reporting that
                    // a requested part does not exist.
                    if let (Some(config), Some(claimed)) = (checksum_config, claimed_checksum) {
                        if config.checksum_type() == ChecksumType::Composite
                            && claimed.algorithm() == config.algorithm()
                        {
                            claimed.validate_complete_multipart_header_value()?;
                            if composite_checksum_value_from_complete_parts(
                                config.algorithm(),
                                parts,
                            )
                            .is_some_and(|computed| computed != claimed.encoded_value())
                            {
                                return Err(ServerError::ChecksumDigestMismatch {
                                    algorithm: claimed.algorithm().as_str().to_ascii_lowercase(),
                                });
                            }
                        }
                    }
                    return Err(ServerError::InvalidPart { part_number });
                }
                Err(other) => {
                    return Err(Coordinator::map_multipart_completion_failure(
                        req.upload.upload_id(),
                        other,
                    ));
                }
            };

            let stores_unconfigured_crc64nvme_checksum_claim = checksum_config.is_none()
                && claimed_checksum.is_some_and(|claimed| {
                    claimed
                        .algorithm()
                        .stores_unconfigured_complete_multipart_header()
                });
            let stores_default_crc64nvme_checksum = checksum_config.is_none()
                && multipart_write_encryption.can_store_checksum_metadata();
            let effective_checksum_config = if stores_unconfigured_crc64nvme_checksum_claim
                || stores_default_crc64nvme_checksum
            {
                Some(MultipartChecksumConfig::new(
                    ChecksumAlgorithm::Crc64nvme,
                    Some(ChecksumType::FullObject),
                )?)
            } else {
                checksum_config
            };

            let completion_parts = completion_snapshot.parts();
            for (cp, part) in parts.iter().zip(completion_parts) {
                let stored_etag = etag_bytes_to_crc64(&part.etag)
                    .map(format_etag)
                    .unwrap_or_default();
                if stored_etag != cp.etag {
                    return Err(ServerError::InvalidPart {
                        part_number: cp.part_number,
                    });
                }
            }

            let checksum_value = effective_checksum_config
                .map(|config| complete_multipart_checksum_value(config, completion_parts))
                .transpose()?;

            if let Some(claimed) = claimed_checksum {
                claimed.validate_complete_multipart_header_value()?;
                if checksum_config.is_some_and(|config| config.algorithm() == claimed.algorithm())
                    && checksum_value
                        .as_ref()
                        .is_some_and(|computed| computed != claimed.encoded_value())
                {
                    return Err(ServerError::ChecksumDigestMismatch {
                        algorithm: claimed.algorithm().as_str().to_ascii_lowercase(),
                    });
                }
            }

            for (cp, part) in parts.iter().zip(completion_parts) {
                if let Some(config) = checksum_config {
                    if config.checksum_type() == ChecksumType::Composite && cp.checksum.is_none() {
                        return Err(ServerError::CompleteMultipartMissingPartChecksum {
                            algorithm: config.algorithm().as_str().to_ascii_lowercase(),
                            part_number: cp.part_number,
                        });
                    }
                }

                if let Some(ref claim) = cp.checksum {
                    if let Some(config) = checksum_config {
                        let upload_algo = config.algorithm();
                        if claim.algorithm() != upload_algo {
                            return Err(ServerError::InvalidRequest {
                                reason: format!(
                                    "checksum element type {} does not match upload algorithm {}",
                                    claim.algorithm().as_str(),
                                    upload_algo.as_str()
                                ),
                            });
                        }
                    }
                    match &part.checksum {
                        Some(stored_bytes) => {
                            if claim.expected_bytes() != stored_bytes.as_slice() {
                                return Err(ServerError::InvalidPart {
                                    part_number: cp.part_number,
                                });
                            }
                        }
                        None => {
                            return Err(ServerError::InvalidPart {
                                part_number: cp.part_number,
                            });
                        }
                    }
                }
            }

            if let Some(claimed) = claimed_checksum {
                match checksum_config.map(MultipartChecksumConfig::algorithm) {
                    Some(upload_algo) if claimed.algorithm() != upload_algo => {
                        return Err(ServerError::InvalidRequest {
                            reason: format!(
                                "checksum header algorithm {} does not match upload algorithm {}",
                                claimed.algorithm().as_str(),
                                upload_algo.as_str()
                            ),
                        });
                    }
                    None if claimed
                        .algorithm()
                        .accepts_unconfigured_complete_multipart_header() => {}
                    None if claimed
                        .algorithm()
                        .stores_unconfigured_complete_multipart_header() => {}
                    None => {
                        return Err(ServerError::InvalidRequestHostId {
                            reason: format!(
                                "Checksum Type mismatch occurred, expected checksum Type: null, actual checksum Type: {}",
                                claimed.algorithm().as_str().to_ascii_lowercase(),
                            ),
                        });
                    }
                    _ => {}
                }
            }

            if completion_parts.len() > 1 {
                for part in &completion_parts[..completion_parts.len() - 1] {
                    if part.size < MIN_PART_SIZE {
                        return Err(ServerError::EntityTooSmall {
                            part_number: part.part_number,
                            size: part.size,
                            min: MIN_PART_SIZE,
                        });
                    }
                }
            }

            let part_etags: Vec<&[u8]> = completion_parts
                .iter()
                .map(|part| part.etag.as_slice())
                .collect();
            let (etag_bytes_vec, etag_str) = compute_multipart_etag(&part_etags);
            let mut etag_crc64 = [0u8; 8];
            etag_crc64.copy_from_slice(&etag_bytes_vec);

            let total_size: u64 = completion_parts.iter().map(|part| part.size).sum();
            if checksum_config.is_some()
                && parts
                    .iter()
                    .enumerate()
                    .any(|(index, part)| part.part_number != (index + 1) as u32)
            {
                return Err(ServerError::InvalidRequest {
                    reason:
                        "Part numbers must be consecutive and begin with 1 when a checksum is used."
                            .to_string(),
                });
            }
            if let Some(expected) = expected_object_size {
                if expected != total_size {
                    return Err(ServerError::InvalidRequest {
                        reason: format!(
                            "The provided 'x-amz-mp-object-size' header value {expected} does not match what was computed: {total_size}"
                        ),
                    });
                }
            }
            if !req.cond.is_empty() {
                let existing_etag = completion_snapshot.existing_etag();
                if matches!(req.cond, WriteCondition::IfMatch(_)) && existing_etag.is_none() {
                    return Err(ServerError::ObjectNotFound {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                    });
                }
                check_write_conditions(req.cond, existing_etag)?;
            }
            #[cfg(feature = "deep-tracing")]
            if let Some(trace) = observability::current_context() {
                let _ = observability::event_in_context(
                    &trace,
                    TRACE_TARGET,
                    "complete_multipart_layout",
                    Some(format_args!(
                        "bucket={:?} key={:?} upload_id={:?} parts={} total_size={}",
                        bucket,
                        key,
                        req.upload.upload_id(),
                        completion_parts.len(),
                        total_size
                    )),
                );
                let mut object_offset_start = 0u64;
                for (part_order, (requested_part, stored_part)) in
                    parts.iter().zip(completion_parts.iter()).enumerate()
                {
                    let object_offset_len = stored_part.size;
                    let object_offset_end_exclusive = object_offset_start + object_offset_len;
                    let _ = observability::event_in_context(
                    &trace,
                    TRACE_TARGET,
                    "complete_multipart_part_layout",
                    Some(format_args!(
                        "bucket={:?} key={:?} upload_id={:?} part_order={} part_number={} part_size={} object_offset_start={} object_offset_len={} object_offset_end_exclusive={} etag={}",
                        bucket,
                        key,
                        req.upload.upload_id(),
                        part_order,
                        requested_part.part_number,
                        stored_part.size,
                        object_offset_start,
                        object_offset_len,
                        object_offset_end_exclusive,
                        requested_part.etag
                    )),
                );
                    object_offset_start = object_offset_end_exclusive;
                }
            }

            let mut system_metadata =
                SystemMetadata::deserialize(completion_context.system_metadata_blob().as_slice())?;
            if let (Some(config), Some(ref val)) = (effective_checksum_config, &checksum_value) {
                system_metadata.set_checksum(
                    config.algorithm(),
                    Some(config.checksum_type()),
                    val.clone(),
                );
            }
            let (system_metadata_bytes, checksum) =
                Self::prepare_unsealed_stored_system_metadata(&system_metadata)?;
            let final_encryption = multipart_write_encryption.seal_multipart_terminal_encryption(
                completion_snapshot.object_encryption_subject(),
                checksum.as_ref(),
            )?;
            let managed_encryption = final_encryption.managed_encryption_algorithm();

            #[cfg(test)]
            maybe_run_multipart_complete_pre_commit_hook(bucket.as_str(), key.as_str());

            #[cfg(test)]
            let forced_commit_failure =
                multipart_complete_commit_failure(bucket.as_str(), key.as_str())
                    .map(storage::test_support::multipart_completion_failure_for_kind);
            #[cfg(not(test))]
            let forced_commit_failure: Option<storage::MultipartCompletionFailure> = None;
            let completion_result = match forced_commit_failure {
                Some(error) => Err(error),
                None => multipart_route.complete_multipart_upload_commit_serialized(
                    completion_snapshot
                        .into_commit_request(storage::CompleteMultipartCommitInput {
                            completion_fingerprint: multipart_completion_fingerprint(req.parts),
                            versioning: bucket_info.versioning,
                            size: total_size,
                            etag_crc64,
                            system_metadata_blob: Some(system_metadata_bytes),
                            object_lock: Self::resolve_new_object_lock_state(
                                &bucket_info,
                                completion_context.object_lock(),
                            )?,
                            encryption: final_encryption,
                            conditional_completion: !req.cond.is_empty(),
                        })
                        .map_err(crate::sse::object_encryption_state_error)?,
                ),
            };
            let completion_outcome = match completion_result {
                Ok(outcome) => outcome,
                Err(error)
                    if matches!(
                        error.kind(),
                        storage::MultipartCompletionFailureKind::StaleSnapshot
                            | storage::MultipartCompletionFailureKind::MetadataCommandContention
                    ) =>
                {
                    // Both a changed multipart snapshot and commit-time command contention require
                    // a fresh authorization/snapshot pass. Contention can come from UploadPart,
                    // not only from another completion. Retry while bounded; once the budget is
                    // exhausted, terminal authorization distinguishes a completion winner from an
                    // upload which is still in progress.
                    let deadline = stale_snapshot_retry_deadline.get_or_insert_with(|| {
                        multipart_complete_stale_snapshot_retry_now(bucket.as_str(), key.as_str())
                            + COMPLETE_MULTIPART_STALE_SNAPSHOT_RETRY_BUDGET
                    });
                    if multipart_complete_stale_snapshot_retry_now(bucket.as_str(), key.as_str())
                        < *deadline
                    {
                        continue 'retry_stale_commit_snapshot;
                    }
                    #[cfg(test)]
                    maybe_run_multipart_complete_terminal_reauthorization_hook(
                        bucket.as_str(),
                        key.as_str(),
                    );
                    terminal_reauthorization_only = true;
                    continue 'retry_stale_commit_snapshot;
                }
                Err(error)
                    if error.kind() == storage::MultipartCompletionFailureKind::NoSuchUpload
                        && terminal_race_retries < COMPLETE_MULTIPART_TERMINAL_RACE_RETRIES =>
                {
                    // The upload can disappear after the validated snapshot if
                    // another completion or abort publishes first. Reauthorize
                    // to distinguish an identical terminal replay from a
                    // genuinely unavailable upload.
                    terminal_race_retries += 1;
                    continue 'retry_stale_commit_snapshot;
                }
                Err(error)
                    if error.kind()
                        == storage::MultipartCompletionFailureKind::ConditionalRequestConflict =>
                {
                    let condition = match req.cond {
                        WriteCondition::IfMatch(_) => "If-Match",
                        WriteCondition::IfNoneMatchStar => "If-None-Match",
                        WriteCondition::None => {
                            return Err(ServerError::InternalError {
                                reason: "unconditional multipart completion reported a conditional conflict"
                                    .to_string(),
                            });
                        }
                    };
                    return Err(ServerError::ConditionalRequestConflict {
                        key: key.as_str().to_string(),
                        condition,
                    });
                }
                Err(error) => {
                    return Err(Coordinator::map_multipart_completion_failure(
                        req.upload.upload_id(),
                        error,
                    ));
                }
            };
            let version_id = completion_outcome.version_id();
            let stale_payload_generation_id = completion_outcome.stale_payload_generation_id();
            let lifecycle_size = completion_outcome.live_size();
            let lifecycle_last_modified = completion_outcome.live_last_modified();

            #[cfg(test)]
            maybe_run_multipart_complete_commit_hook(bucket.as_str(), key.as_str());

            let lifecycle_expiration = Self::current_object_write_lifecycle_expiration_for_config(
                lifecycle.as_deref(),
                key.as_str(),
                completion_outcome.live_tags(),
                lifecycle_size,
                lifecycle_last_modified,
            );
            if let Some(generation_id) = stale_payload_generation_id {
                multipart_route.enqueue_object_payload_reclaim(generation_id);
            }

            return Ok(CompleteMultipartUploadResult {
                etag: etag_str,
                version_id,
                managed_encryption,
                checksum_algorithm: effective_checksum_config
                    .map(MultipartChecksumConfig::algorithm),
                checksum_type: effective_checksum_config
                    .map(MultipartChecksumConfig::checksum_type),
                checksum_value,
                lifecycle_expiration,
            });
        }
    }

    /// Validate the upload target before parsing a completion body.
    ///
    /// AWS resolves a missing or wrong-key upload ID before reporting malformed
    /// completion XML, while authorization still follows XML validation. The
    /// full completion path repeats this lookup so a concurrent terminal state
    /// transition cannot use a stale existence check.
    pub fn validate_complete_multipart_upload_target_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        upload: &MultipartObjectRequest<'_>,
    ) -> Result<(), ServerError> {
        self.require_storage_route_admission(admission)?;
        let multipart_route = admission
            .active_multipart_object_route(upload.bucket_name_typed(), upload.key_typed())
            .map_err(super::map_store_failure)?;
        match multipart_route.require_in_progress_multipart_upload(upload.upload_id()) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == storage::MultipartManagementFailureKind::NoSuchUpload => {
                let bucket_info = self.checked_active_bucket_summary_for_admitted_route(
                    admission,
                    upload.bucket_name_typed(),
                    upload.expected_bucket_owner(),
                )?;
                if bucket_info.multipart_upload_id_authority.authenticates(
                    upload.bucket_name_typed(),
                    upload.key_typed(),
                    upload.upload_id(),
                ) {
                    Ok(())
                } else {
                    Err(ServerError::NoSuchUpload {
                        upload_id: upload.upload_id().to_string(),
                    })
                }
            }
            Err(error) => Err(Self::map_multipart_management_failure(
                upload.upload_id(),
                error,
            )),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn validate_complete_multipart_upload_target(
        &self,
        upload: &MultipartObjectRequest<'_>,
    ) -> Result<(), ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.validate_complete_multipart_upload_target_on_admitted_route(&admission, upload)
    }

    /// Resolve an operation that is valid only for an active multipart upload.
    ///
    /// AWS performs this lookup before operation-specific part-number, checksum,
    /// and copy-range validation, but before current-policy authorization.
    pub fn validate_in_progress_multipart_upload_target_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        upload: &MultipartObjectRequest<'_>,
    ) -> Result<(), ServerError> {
        self.validate_in_progress_multipart_upload_target_with_optional_cors_on_admitted_route(
            admission, upload, false,
        )
        .into_result()
    }

    fn validate_in_progress_multipart_upload_target_on_admitted_route_raw(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        upload: &MultipartObjectRequest<'_>,
    ) -> Result<(), ServerError> {
        self.require_storage_route_admission(admission)?;
        admission
            .active_multipart_object_route(upload.bucket_name_typed(), upload.key_typed())
            .map_err(super::map_store_failure)?
            .require_in_progress_multipart_upload(upload.upload_id())
            .map_err(|error| Self::map_multipart_management_failure(upload.upload_id(), error))
    }

    fn validate_in_progress_multipart_upload_target_with_optional_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        upload: &MultipartObjectRequest<'_>,
        capture_cors: bool,
    ) -> BucketCorsResult<(), ServerError> {
        self.with_multipart_target_bucket_snapshot(
            admission,
            upload.bucket_name_typed(),
            capture_cors,
            || {
                self.validate_in_progress_multipart_upload_target_on_admitted_route_raw(
                    admission, upload,
                )
            },
        )
    }

    /// Select the UploadPart target only after establishing which bucket
    /// snapshot exists. Invalid IDs must not hide NoSuchBucket, and the same
    /// snapshot supplies CORS for an invalid or absent upload.
    pub fn select_upload_part_target_on_admitted_route<'a>(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        target: UploadPartTargetInput<'a>,
        capture_cors: bool,
    ) -> BucketCorsResult<MultipartObjectRequest<'a>, ServerError> {
        self.with_multipart_target_bucket_snapshot(admission, target.bucket, capture_cors, || {
            let upload_id = UploadId::try_from(target.upload_id.to_owned()).map_err(|_| {
                ServerError::NoSuchUpload {
                    upload_id: target.upload_id.to_owned(),
                }
            })?;
            let key = storage::ObjectKey::try_from(target.key.to_owned()).map_err(|error| {
                ServerError::InvalidRequest {
                    reason: error.to_string(),
                }
            })?;
            let upload = MultipartObjectRequest::new(
                target.bucket.clone(),
                key,
                upload_id,
                target.requester,
                target.expected_bucket_owner,
            );
            self.validate_in_progress_multipart_upload_target_on_admitted_route_raw(
                admission, &upload,
            )?;
            Ok(upload)
        })
    }

    fn with_multipart_target_bucket_snapshot<T>(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        bucket: &storage::BucketName,
        capture_cors: bool,
        action: impl FnOnce() -> Result<T, ServerError>,
    ) -> BucketCorsResult<T, ServerError> {
        if let Err(error) = self.require_storage_route_admission(admission) {
            return BucketCorsResult::before_acquisition(Err(error));
        }
        let route = match admission.active_bucket_route(bucket) {
            Ok(route) => route,
            Err(error) => {
                return BucketCorsResult::before_acquisition(Err(super::map_store_failure(error)));
            }
        };
        let request = BucketHandleRequest::new();
        let request = if capture_cors {
            request.requiring_cors_view()
        } else {
            request
        };
        match route.with_bucket_write_snapshot_and_release(
            request.resolve_to_storage_request(),
            |snapshot| {
                let source = if capture_cors {
                    BucketCorsSource::from_snapshot(&snapshot)
                        .map_err(|error| (error, BucketCorsSource::evidence_unavailable()))?
                } else {
                    BucketCorsSource::before_acquisition()
                };
                match action() {
                    Ok(value) => Ok((value, source)),
                    Err(error) => Err((error, source)),
                }
            },
        ) {
            Ok(completion) => BucketCorsResult::after_reservation_release(
                completion.action,
                completion.release,
                BucketHandleLoader::map_bucket_snapshot_error,
            ),
            Err(error) => {
                let error = BucketHandleLoader::map_bucket_snapshot_error(error);
                let source = if matches!(error, ServerError::BucketNotFound { .. }) {
                    BucketCorsSource::missing_bucket()
                } else {
                    BucketCorsSource::acquisition_unknown()
                };
                BucketCorsResult::new(Err(error), source)
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn validate_in_progress_multipart_upload_target(
        &self,
        upload: &MultipartObjectRequest<'_>,
    ) -> Result<(), ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.validate_in_progress_multipart_upload_target_on_admitted_route(&admission, upload)
    }

    /// Abort an in-progress multipart upload.
    ///
    /// Publishes an abort metadata command, best-effort deletes all part shard
    /// sets, then deletes the upload and part metadata rows.
    pub fn abort_multipart_upload_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &MultipartObjectRequest,
    ) -> Result<(), ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::abort_multipart_upload",
            "bucket={:?} key={:?} upload_id={:?}",
            req.object.bucket_name(),
            req.object.key,
            req.upload_id()
        );
        self.require_storage_route_admission(admission)?;
        let multipart_route = admission
            .active_multipart_object_route(req.bucket_name_typed(), req.key_typed())
            .map_err(super::map_store_failure)?;
        match self.authorize_abort_multipart_upload_on_admitted_route(admission, req)? {
            AuthorizedAbortMultipartUpload::Terminal => Ok(()),
            AuthorizedAbortMultipartUpload::InProgress { upload } => {
                if multipart_route
                    .abort_authorized_multipart_upload(&upload)
                    .map_err(|error| {
                        Self::map_multipart_management_failure(upload.upload_id(), error)
                    })?
                {
                    Ok(())
                } else {
                    Err(ServerError::NoSuchUpload {
                        upload_id: upload.upload_id().to_string(),
                    })
                }
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn abort_multipart_upload(&self, req: &MultipartObjectRequest) -> Result<(), ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.abort_multipart_upload_on_admitted_route(&admission, req)
    }

    /// List parts of an in-progress multipart upload.
    pub fn list_parts_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &ListPartsRequest,
    ) -> Result<ListPartsResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::list_parts",
            "bucket={:?} key={:?} upload_id={:?} max_parts={}",
            req.upload.bucket_name(),
            req.upload.key(),
            req.upload.upload_id(),
            req.max_parts
        );
        self.require_storage_route_admission(admission)?;
        let multipart_route = admission
            .active_multipart_object_route(req.upload.bucket_name_typed(), req.upload.key_typed())
            .map_err(super::map_store_failure)?;
        let AuthorizedListParts {
            bucket_info,
            upload: authorized_upload,
        } = self.authorize_list_parts_on_admitted_route(admission, req)?;
        #[cfg(test)]
        super::maybe_run_list_parts_authorized_hook(req.upload.bucket_name(), req.upload.key());
        let listed = multipart_route
            .list_parts_for_authorized_upload(
                &authorized_upload,
                req.part_number_marker,
                req.max_parts,
            )
            .map_err(|error| {
                Self::map_multipart_management_failure(req.upload.upload_id(), error)
            })?;
        #[cfg(test)]
        super::maybe_run_list_parts_storage_list_hook(req.upload.bucket_name(), req.upload.key());
        let upload_initiated_at = listed.initiated_at();
        let checksum_algorithm = listed
            .checksum_config()
            .map(MultipartChecksumConfig::algorithm);
        let checksum_type = listed
            .checksum_config()
            .map(MultipartChecksumConfig::checksum_type);

        let parts = listed
            .parts()
            .iter()
            .map(|p| {
                use base64::Engine;
                let checksum = p
                    .checksum
                    .as_ref()
                    .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes.as_ref()));
                PartEntry {
                    part_number: p.part_number,
                    size: p.size,
                    etag: p.etag.clone(),
                    last_modified: p.last_modified,
                    checksum,
                }
            })
            .collect();

        Ok(ListPartsResult {
            parts,
            is_truncated: listed.is_truncated(),
            next_part_number_marker: listed.next_part_number_marker(),
            owner: listed.owner().clone(),
            initiator: listed.initiator().clone(),
            checksum_algorithm,
            checksum_type,
            lifecycle_abort: self.multipart_lifecycle_abort_headers_on_admitted_route(
                admission,
                &bucket_info,
                listed.key().as_str(),
                upload_initiated_at,
            )?,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn list_parts(&self, req: &ListPartsRequest) -> Result<ListPartsResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.list_parts_on_admitted_route(&admission, req)
    }

    /// List in-progress multipart uploads for a bucket.
    ///
    /// Fans out across all PGs, merges results sorted by
    /// (key, initiated_at, upload_id), and applies pagination.
    pub fn list_multipart_uploads_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &ListMultipartUploadsRequest,
    ) -> Result<ListMultipartUploadsResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::list_multipart_uploads",
            "bucket={:?} max_uploads={}",
            req.bucket.name,
            req.max_uploads
        );
        let prefix = req.prefix;
        let delimiter = req.delimiter;
        let key_marker = req.key_marker;
        let upload_id_marker = req.upload_id_marker.as_ref();
        let max_uploads = req.max_uploads;
        let AuthorizedListMultipartUploads { bucket } =
            self.authorize_list_multipart_uploads_on_admitted_route(admission, req)?;

        if max_uploads == 0 {
            return Ok(ListMultipartUploadsResult {
                uploads: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_marker: None,
            });
        }

        let listed = admission
            .active_object_metadata_scan(&bucket)
            .map_err(super::map_store_failure)?
            .list_multipart_uploads(
                optional_list_object_key(prefix)?.as_ref(),
                delimiter,
                optional_list_object_key(key_marker)?.as_ref(),
                upload_id_marker,
                max_uploads,
            )
            .map_err(Self::map_object_metadata_listing_failure)?;

        let next_marker = match listed.next_marker() {
            Some(storage::MultipartUploadListMarker::Upload { key, upload_id }) => {
                Some(ListMultipartUploadsNextMarker::Upload {
                    key: key.to_string(),
                    upload_id: upload_id.clone(),
                })
            }
            Some(storage::MultipartUploadListMarker::CommonPrefix(_)) => {
                Some(ListMultipartUploadsNextMarker::CommonPrefix)
            }
            None => None,
        };

        let uploads = listed
            .uploads()
            .iter()
            .map(|u| MultipartUploadEntry {
                key: u.key.to_string(),
                upload_id: u.upload_id.clone(),
                initiated: u.initiated_at,
                owner: u.owner.clone(),
                initiator: u.initiator.clone(),
                checksum_algorithm: u.checksum.map(MultipartChecksumConfig::algorithm),
                checksum_type: u.checksum.map(MultipartChecksumConfig::checksum_type),
            })
            .collect();
        let common_prefixes = listed
            .common_prefixes()
            .iter()
            .map(|prefix| prefix.to_string())
            .collect();

        Ok(ListMultipartUploadsResult {
            uploads,
            common_prefixes,
            is_truncated: listed.is_truncated(),
            next_marker,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn list_multipart_uploads(
        &self,
        req: &ListMultipartUploadsRequest,
    ) -> Result<ListMultipartUploadsResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.list_multipart_uploads_on_admitted_route(&admission, req)
    }

    /// Finalize a streaming UploadPart session.
    ///
    /// Locks the metadata PG, builds committed object segments from staging
    /// rows, and atomically commits the part via `commit_stream_part`.
    /// `computed_checksum` is the actual checksum bytes computed incrementally
    /// during streaming. If `None`, the checksum is derived from `claimed_checksum`.
    #[cfg(test)]
    pub fn finalize_stream_part(
        &self,
        req: FinalizeStreamPartRequest,
    ) -> Result<UploadPartResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.finalize_stream_part_with_storage_admission(&admission, req)
    }

    fn finalize_stream_part_on_route(
        &self,
        route: &storage::ActiveMultipartObjectRoute<'_>,
        req: FinalizeStreamPartRequest,
    ) -> Result<UploadPartResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::finalize_stream_part",
            "bucket={:?} key={:?} upload_id={:?} part_number={} session_id={:?} bytes={}",
            req.upload.bucket_name(),
            req.upload.key(),
            req.upload.upload_id(),
            req.part_number,
            req.session_id,
            req.total_size
        );
        let session_id = req.session_id;
        let upload_id = req.upload.upload_id();
        let part_number = req.part_number;
        let crc64 = req.crc64;
        let total_size = req.total_size;
        let claimed_checksum = req.claimed_checksum;
        let computed_checksum = req.computed_checksum;
        #[cfg(test)]
        if self.should_probe_finalize_stream_part_commit(req.upload.bucket_name()) {
            let object_pg_ready = route.try_probe_object_pg_available().map_err(|error| {
                Self::map_multipart_management_failure(req.upload.upload_id(), error)
            })?;
            if !object_pg_ready {
                return Err(ServerError::InternalError {
                    reason: "test probe: object pg still locked before finalize_stream_part commit"
                        .to_string(),
                });
            }
        }
        let FinalizeStreamPartOutcome {
            value: mut result,
            last_modified,
        } = route
            .finalize_stream_part(
                StreamPartFinalizeInput {
                    upload_id,
                    session_id,
                    part_number,
                    total_size,
                    payload_crc64: crc64,
                },
                |snapshot: StreamPartFinalizeSnapshot| {
                    let StreamPartFinalizeSnapshot {
                        upload_checksum,
                        managed_encryption,
                        staged_size,
                        staged_payload_crc64,
                    } = snapshot;

                    let claimed_algo = claimed_checksum.map(ChecksumClaim::algorithm);
                    let upload_checksum_algo =
                        upload_checksum.map(MultipartChecksumConfig::algorithm);
                    let effective_algo = match (upload_checksum_algo, claimed_algo) {
                        (Some(upload_algo), Some(part_algo)) if upload_algo != part_algo => {
                            return Err(ServerError::InvalidRequest {
                                reason: format!(
                                    "checksum algorithm mismatch: upload configured with {} but part sent {}",
                                    upload_algo.as_str(),
                                    part_algo.as_str()
                                ),
                            });
                        }
                        (Some(algo), Some(_)) => Some(algo),
                        (Some(upload_algo), None) => Some(upload_algo),
                        (None, Some(part_algo)) => Some(part_algo),
                        (None, None) => None,
                    };

                    let checksum = if let Some(cksum) = computed_checksum.clone() {
                        let algo = cksum.algorithm();
                        let bytes = cksum.bytes();
                        if let Some(ea) = effective_algo {
                            if ea != algo {
                                return Err(ServerError::InvalidRequest {
                                    reason: format!(
                                        "computed checksum algorithm {} doesn't match effective {}",
                                        algo.as_str(),
                                        ea.as_str()
                                    ),
                                });
                            }
                        }
                        if let Some(claim) = &claimed_checksum {
                            if claim.algorithm() != algo {
                                return Err(ServerError::InvalidRequest {
                                    reason: format!(
                                        "claimed checksum algorithm {} doesn't match computed {}",
                                        claim.algorithm().as_str(),
                                        algo.as_str()
                                    ),
                                });
                            }
                            if claim.expected_bytes() != bytes {
                                return Err(ServerError::BadDigest);
                            }
                        }
                        Some(cksum)
                    } else if effective_algo.is_some() || claimed_checksum.is_some() {
                        return Err(ServerError::InvalidRequest {
                            reason: "missing computed checksum for streaming upload part".to_string(),
                        });
                    } else {
                        None
                    };

                    if staged_size != total_size {
                        return Err(ServerError::InvalidRequest {
                            reason: format!(
                                "total_size mismatch: caller passed {total_size} but staged segments sum to {staged_size}"
                            ),
                        });
                    }
                    if staged_payload_crc64 != crc64 {
                        return Err(ServerError::InvalidRequest {
                            reason: format!(
                                "stream UploadPart etag CRC64 mismatch: caller passed {crc64} but staged payload segments combine to {staged_payload_crc64}"
                            ),
                        });
                    }

                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    let stored_checksum = if upload_checksum_algo.is_some() {
                        checksum.as_ref().map(ChecksumBytes::from)
                    } else {
                        None
                    };

                    Ok::<_, ServerError>(PreparedStreamPartCommit {
                        value: UploadPartResult {
                            etag: format_etag(crc64),
                            last_modified: now,
                            checksum,
                            managed_encryption,
                        },
                        last_modified: now,
                        checksum: stored_checksum,
                    })
                },
            )
            .map_err(|error| Self::map_upload_part_stream_error(upload_id, error))??;

        result.last_modified = last_modified;
        Ok(result)
    }

    pub(super) fn finalize_stream_part_on_admitted_multipart_route(
        &self,
        route: &storage::ActiveMultipartObjectRoute<'_>,
        req: FinalizeStreamPartRequest,
    ) -> Result<UploadPartResult, ServerError> {
        self.finalize_stream_part_on_route(route, req)
    }

    pub fn finalize_stream_part_with_storage_admission(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: FinalizeStreamPartRequest,
    ) -> Result<UploadPartResult, ServerError> {
        self.require_storage_route_admission(admission)?;
        let route = admission
            .active_multipart_object_route(req.upload.bucket_name_typed(), req.upload.key_typed())
            .map_err(super::map_store_failure)?;
        self.finalize_stream_part_on_route(&route, req)
    }

    #[cfg(test)]
    pub fn abort_stream_part_session(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
    ) -> Result<(), ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.require_storage_route_admission(&admission)?;
        admission
            .active_multipart_object_route(bucket, key)
            .map_err(super::map_store_failure)?
            .abort_stream_session(session_id)
            .map_err(Self::map_stream_upload_failure)
    }
}

#[cfg(test)]
mod completion_fingerprint_tests {
    use checksum::ChecksumAlgorithm;

    use super::{multipart_completion_fingerprint, ChecksumClaim, CompletePart};

    #[test]
    fn fingerprint_identifies_only_the_completion_manifest() {
        let part = CompletePart {
            part_number: 1,
            etag: "\"etag-one\"".to_string(),
            checksum: None,
        };
        let original = multipart_completion_fingerprint(std::slice::from_ref(&part));

        assert_eq!(
            original,
            multipart_completion_fingerprint(std::slice::from_ref(&part))
        );
        assert_ne!(
            original,
            multipart_completion_fingerprint(&[CompletePart {
                part_number: 2,
                ..part.clone()
            }])
        );
        assert_ne!(
            original,
            multipart_completion_fingerprint(&[CompletePart {
                etag: "\"etag-two\"".to_string(),
                ..part.clone()
            }])
        );
        assert_ne!(
            original,
            multipart_completion_fingerprint(&[CompletePart {
                checksum: Some(
                    ChecksumClaim::from_base64(
                        ChecksumAlgorithm::Sha256,
                        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    )
                    .unwrap(),
                ),
                ..part
            }])
        );
    }
}
