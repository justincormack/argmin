// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use checksum::RawChecksum;
use storage::{ObjectLayout, StoredObject};

use super::authz::{GetBucketRejection, GetLookupFailure, SnapshotFailure};
use super::object_state::SnapshottedMultipartPart;
use super::read_core::{snapshotted_multipart_parts_from_storage, ReadRuntime};
#[cfg(test)]
use super::{maybe_run_multipart_snapshot_hook, maybe_run_object_read_snapshot_hook};
use super::{
    segment_payloads_from_object_segments, AuthorizedObjectRead, BucketCorsResult,
    BucketCorsSource, Coordinator, GetObjectAttributesRequest, GetObjectAttributesResult,
    GetObjectPartRequest, GetObjectPartResult, GetObjectRangeRequest, GetObjectRangeResult,
    GetObjectRequest, GetObjectResult, GetSelectionChecksum, HeadObjectPartResult,
    HeadObjectResult, ObjectPartEntry, ObjectPartsInfo, ObjectVersionRequest, ReadHandle,
    ReadObjectContext, TRACE_TARGET,
};
use crate::error::{GetEncryptionError, ServerError};
use crate::range::ResolvedRange;
use crate::system_metadata::SystemMetadata;

/// Only a live object can enter GET condition evaluation and byte selection.
struct LiveGetSnapshot {
    bucket: super::authz::ReadBucketMetadata,
    attribute_permissions: super::authz_results::ObjectAttributePermissions,
    read_runtime: Option<ReadRuntime>,
    record: storage::LiveObjectRecord,
    object_segments: Vec<storage::ObjectPayloadSegment>,
    multipart_parts: Vec<storage::ObjectReadMultipartPart>,
    multipart_part_segments: Vec<storage::ObjectPayloadSegment>,
    object_encryption_subject: Option<Arc<storage::ObjectEncryptionSubject>>,
}

/// Presence controls the listing permission required to disclose an invalid
/// GET version, even when an invalid date leaves no effective predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GetConditionHeaders {
    Absent,
    Present,
}

/// Only a live, authorized object can have an unsatisfied byte or part
/// selection. A full GET has no such failure. Missing targets and markers
/// require disclosure evidence from the original lookup in all three modes.
///
/// ```compile_fail
/// use server_core::coordinator::{GetReadFailure, UnsatisfiedRange, UnsatisfiedPart};
/// fn part_failure(range: UnsatisfiedRange) -> GetReadFailure<UnsatisfiedPart> {
///     GetReadFailure::Unsatisfied(range)
/// }
/// ```
#[derive(Debug)]
pub enum GetReadFailure<S = std::convert::Infallible> {
    Bucket(GetBucketRejection),
    Lookup(GetLookupFailure),
    Shared(ServerError),
    Unsatisfied(S),
}

impl<S> From<SnapshotFailure> for GetReadFailure<S> {
    fn from(failure: SnapshotFailure) -> Self {
        match failure {
            SnapshotFailure::Shared(error) => Self::Shared(error),
            SnapshotFailure::Bucket(error) => Self::Bucket(error),
            SnapshotFailure::Lookup(error) => Self::Lookup(error),
        }
    }
}

impl<S> GetReadFailure<S> {
    pub fn map_selection<T>(self, map: impl FnOnce(S) -> T) -> GetReadFailure<T> {
        match self {
            Self::Bucket(error) => GetReadFailure::Bucket(error),
            Self::Lookup(error) => GetReadFailure::Lookup(error),
            Self::Shared(error) => GetReadFailure::Shared(error),
            Self::Unsatisfied(selection) => GetReadFailure::Unsatisfied(map(selection)),
        }
    }
}

impl<S> From<ServerError> for GetReadFailure<S> {
    fn from(error: ServerError) -> Self {
        Self::Shared(error)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl GetReadFailure {
    pub(super) fn into_full_read_error(self) -> ServerError {
        self.map_selection::<ServerError>(|never| match never {})
            .into_server_error()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl<S: Into<ServerError>> GetReadFailure<S> {
    pub(super) fn into_server_error(self) -> ServerError {
        match self {
            Self::Bucket(error) => error.into(),
            Self::Lookup(error) => error.into(),
            Self::Shared(error) => error,
            Self::Unsatisfied(selection) => selection.into(),
        }
    }
}

#[derive(Debug)]
pub struct UnsatisfiedPart {
    part_number: u32,
    parts_count: u32,
}

impl From<UnsatisfiedPart> for ServerError {
    fn from(part: UnsatisfiedPart) -> Self {
        Self::InvalidPartNumber {
            part_number: part.part_number,
            parts_count: part.parts_count,
        }
    }
}

/// Only read execution can pair a selection with the observed object size.
///
/// ```compile_fail,E0451
/// use server_core::{coordinator::UnsatisfiedRange, range::ByteRange};
/// let range = ByteRange::FromStart { start: 99 };
/// let invented = UnsatisfiedRange { range, total_size: 5 };
/// ```
#[derive(Debug)]
pub struct UnsatisfiedRange {
    range: crate::range::ByteRange,
    total_size: u64,
}

impl From<UnsatisfiedRange> for ServerError {
    fn from(range: UnsatisfiedRange) -> Self {
        Self::InvalidRange {
            range_requested: range.range.to_string(),
            total_size: range.total_size,
        }
    }
}

fn stored_part_checksum(
    part: &storage::ObjectReadMultipartPart,
    metadata: &SystemMetadata,
) -> Result<Option<RawChecksum>, ServerError> {
    let (Some(raw), Some(algorithm)) = (part.checksum(), metadata.checksum_algorithm()) else {
        return Ok(None);
    };
    RawChecksum::new(algorithm, raw.as_slice())
        .map(Some)
        .map_err(|err| ServerError::InternalError {
            reason: format!(
                "stored checksum length {} does not match {} (expected {})",
                err.actual_len,
                err.algorithm.as_str(),
                err.expected_len,
            ),
        })
}

impl GetSelectionChecksum {
    fn for_part(
        metadata: &SystemMetadata,
        part: &storage::ObjectReadMultipartPart,
        count: usize,
    ) -> Result<Self, ServerError> {
        Ok(match stored_part_checksum(part, metadata)? {
            Some(checksum) => Self::Part(checksum),
            // A default whole-object checksum also covers the sole part.
            None if count == 1 => Self::Object,
            None => Self::Unavailable,
        })
    }

    fn for_range(
        metadata: &SystemMetadata,
        range: ResolvedRange,
        size: u64,
        parts: &[SnapshottedMultipartPart],
    ) -> Result<Self, ServerError> {
        let (start, length) = match range {
            ResolvedRange::EmptyObject => (0, 0),
            ResolvedRange::Bytes { start, end } => (start, end - start + 1),
        };
        // For a one-part upload S3 prefers the part checksum. With several
        // parts a full range uses the object checksum even if the last part
        // is empty and the first part spans all bytes.
        if start == 0 && length == size && parts.len() != 1 {
            return Ok(Self::Object);
        }
        match parts
            .iter()
            .find(|p| p.object_offset_start as u64 == start && p.part.size() == length)
        {
            Some(part) => Self::for_part(metadata, &part.part, parts.len()),
            None => Ok(Self::Unavailable),
        }
    }
}

impl Coordinator {
    fn take_authorized_object_read_snapshot(
        snapshot: Arc<storage::ObjectReadSnapshot>,
    ) -> Result<storage::ObjectReadSnapshot, ServerError> {
        #[cfg(test)]
        if let Some(live) = snapshot.stored.as_live() {
            super::maybe_run_object_read_handoff_hook(live.bucket.as_str(), live.key.as_str());
        }
        Arc::try_unwrap(snapshot).map_err(|_| ServerError::InternalError {
            reason: "authorized object snapshot remains shared after payload handoff".to_string(),
        })
    }

    fn retained_read_runtime_for_snapshot(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        object: &ObjectVersionRequest,
        snapshot: &storage::ObjectReadSnapshot,
        payload_handoff: Option<storage::LeasedObjectReadSnapshot>,
    ) -> Result<Option<ReadRuntime>, ServerError> {
        let Some(live) = snapshot.stored.as_live() else {
            return Ok(None);
        };
        if live.size == 0 {
            return Ok(None);
        }
        let payload_handoff = payload_handoff.ok_or_else(|| ServerError::InternalError {
            reason: "live object payload snapshot lacks its leased handoff authority".to_string(),
        })?;
        self.require_storage_route_admission(admission)?;
        let route = admission
            .active_object_read_route(
                object.bucket_name_typed(),
                object.key_typed(),
                object.version_id,
                storage::ObjectReadSnapshotMode::FullPayloadLayout,
            )
            .map_err(super::map_store_failure)?;
        let retained = route
            .retain_object_payload_read(payload_handoff)
            .map_err(super::map_object_read_failure)?
            .ok_or_else(|| ServerError::InternalError {
                reason: "live object snapshot did not produce retained payload authority"
                    .to_string(),
            })?;
        Ok(Some(self.read_runtime_for_retained_payload_read(
            retained,
            object.bucket_name_typed(),
            object.key_typed(),
            live.generation_id,
            snapshot,
        )?))
    }

    fn authorized_tag_count(
        &self,
        attribute_permissions: super::authz_results::ObjectAttributePermissions,
        tags: Option<&storage::SerializedTagSet>,
    ) -> Result<Option<usize>, ServerError> {
        if !attribute_permissions.tag_count_visible() {
            return Ok(None);
        }

        let Some(tags) = tags else {
            return Ok(None);
        };

        let count = tags.tag_set().len();
        Ok((count > 0).then_some(count))
    }

    // Missing customer credentials precede a failed GET condition. A wrong
    // key or an unexpected key on a managed object is checked only after it.
    fn check_get_encryption_and_conditions(
        &self,
        encryption: &storage::ObjectEncryption,
        customer: Option<&crate::sse::SseCustomerRequest>,
        check_conditions: impl FnOnce() -> Result<(), ServerError>,
    ) -> Result<Option<crate::sse::SseCustomerResponseHeaders>, ServerError> {
        use crate::sse::{
            check_customer_read_key, sse_customer_validator_key_unavailable, CustomerReadError,
        };
        use storage::ObjectEncryption;
        let (state, request) = match (encryption, customer) {
            (ObjectEncryption::SseCustomer(_), None) => {
                return Err(ServerError::GetEncryption(GetEncryptionError::MissingKey))
            }
            (ObjectEncryption::SseS3(_), supplied) => {
                check_conditions()?;
                return match supplied {
                    Some(_) => Err(ServerError::GetEncryption(
                        GetEncryptionError::UnexpectedKey,
                    )),
                    None => Ok(None),
                };
            }
            (ObjectEncryption::SseCustomer(state), Some(request)) => (state, request),
        };
        check_conditions()?;
        let validator = self
            .sse_c_validator
            .as_ref()
            .ok_or_else(sse_customer_validator_key_unavailable)?;
        check_customer_read_key(validator, state, request)
            .map(Some)
            .map_err(|error| match error {
                CustomerReadError::WrongKey => {
                    ServerError::GetEncryption(GetEncryptionError::WrongKey)
                }
                CustomerReadError::ValidatorUnavailable => sse_customer_validator_key_unavailable(),
            })
    }

    fn open_get_snapshot_scoped(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        object: &ObjectVersionRequest<'_>,
        with_cors: bool,
    ) -> BucketCorsResult<LiveGetSnapshot, SnapshotFailure> {
        let authorized = if with_cors {
            self.authorize_get_object_with_cors_on_admitted_route(admission, object)
        } else {
            BucketCorsResult::new(
                self.authorize_get_object_on_admitted_route(admission, object),
                BucketCorsSource::before_acquisition(),
            )
        };
        authorized.and_then(|authorized| {
            let AuthorizedObjectRead {
                bucket,
                snapshot,
                attribute_permissions,
                payload_handoff,
            } = authorized;
            #[cfg(test)]
            maybe_run_object_read_snapshot_hook(object.bucket_name(), object.key());
            let read_runtime = self.retained_read_runtime_for_snapshot(
                admission,
                object,
                &snapshot,
                payload_handoff,
            )?;
            let storage::ObjectReadSnapshot {
                stored,
                object_segments,
                multipart_parts,
                multipart_part_segments,
                object_encryption_subject,
            } = Self::take_authorized_object_read_snapshot(snapshot)?;
            let record = stored
                .into_live()
                .ok_or_else(|| ServerError::InternalError {
                    reason: "GET authorization returned a delete marker as a live object".into(),
                })?;
            Ok(LiveGetSnapshot {
                bucket,
                attribute_permissions,
                read_runtime,
                record,
                object_segments,
                multipart_parts,
                multipart_part_segments,
                object_encryption_subject,
            })
        })
    }

    /// Get an object from storage.
    pub fn get_object_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRequest,
    ) -> Result<GetObjectResult, GetReadFailure> {
        self.get_object_scoped(admission, req, false).into_result()
    }

    pub fn get_object_with_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRequest,
    ) -> BucketCorsResult<GetObjectResult, GetReadFailure> {
        self.get_object_scoped(admission, req, true)
    }

    fn get_object_scoped(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRequest,
        with_cors: bool,
    ) -> BucketCorsResult<GetObjectResult, GetReadFailure> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::get_object",
            "bucket={:?} key={:?} version_id={:?}",
            req.object.bucket_name(),
            req.object.key(),
            req.object.version_id
        );
        #[cfg(test)]
        let bucket = req.object.bucket_name();
        #[cfg(test)]
        let key = req.object.key();
        let cond = req.cond;
        let (snapshot, source) = self
            .open_get_snapshot_scoped(admission, &req.object, with_cors)
            .into_parts();
        let result = (|| -> Result<GetObjectResult, GetReadFailure> {
            let LiveGetSnapshot {
                bucket: bucket_summary,
                attribute_permissions,
                mut read_runtime,
                record,
                object_segments,
                multipart_parts,
                multipart_part_segments,
                object_encryption_subject,
            } = snapshot?;

            let etag_str = record.etag.format();
            let sse_customer = self.check_get_encryption_and_conditions(
                &record.encryption,
                req.sse_customer,
                || {
                    req.object
                        .check_read_conditions(cond, &etag_str, record.last_modified)
                },
            )?;

            if matches!(record.layout, ObjectLayout::MultipartManifest { .. }) {
                let obj_parts = snapshotted_multipart_parts_from_storage(
                    multipart_parts,
                    multipart_part_segments,
                    &record.encryption,
                )?;

                let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
                let system_metadata = self.deserialize_visible_system_metadata(
                    record.system_metadata_blob.as_ref(),
                    &record.encryption,
                    object_encryption_subject.as_deref(),
                    req.sse_customer,
                )?;

                let body = if record.size == 0 {
                    ReadHandle::from_buffered_bytes(vec![])
                } else {
                    ReadHandle::from_multipart(
                        read_runtime
                            .take()
                            .expect("nonempty live object must retain payload authority"),
                        req.object.bucket_name_typed(),
                        req.object.key_typed(),
                        record.generation_id,
                        obj_parts,
                        record.size as usize,
                        req.sse_customer.cloned(),
                    )?
                };
                let lifecycle_expiration = bucket_summary.expiration(&record);
                #[cfg(test)]
                maybe_run_multipart_snapshot_hook(bucket, key);

                Ok(GetObjectResult {
                    body,
                    metadata,
                    system_metadata,
                    object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                    etag: etag_str,
                    size: record.size,
                    last_modified: record.last_modified,
                    version_id: record.version_id,
                    bucket_versioning: bucket_summary.versioning,
                    tag_count: self
                        .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                    managed_encryption: record.encryption.managed_encryption_algorithm(),
                    sse_customer,
                    lifecycle_expiration,
                })
            } else {
                let etag_crc = record.etag.crc64();
                let user_size = record.size as usize;

                let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
                let system_metadata = self.deserialize_visible_system_metadata(
                    record.system_metadata_blob.as_ref(),
                    &record.encryption,
                    object_encryption_subject.as_deref(),
                    req.sse_customer,
                )?;

                let body = if user_size == 0 {
                    ReadHandle::from_buffered_bytes(vec![])
                } else {
                    let body = ReadHandle::from_segments(
                        ReadObjectContext {
                            runtime: read_runtime
                                .take()
                                .expect("nonempty live object must retain payload authority"),
                            bucket: req.object.bucket_name_typed(),
                            key: req.object.key_typed(),
                            generation_id: record.generation_id,
                            sse_customer_request: req.sse_customer.cloned(),
                        },
                        segment_payloads_from_object_segments(
                            object_segments,
                            record.encryption.clone(),
                        ),
                        user_size,
                        Some(etag_crc),
                    )?;
                    body
                };
                let lifecycle_expiration = bucket_summary.expiration(&record);

                Ok(GetObjectResult {
                    body,
                    metadata,
                    system_metadata,
                    object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                    etag: etag_str,
                    size: record.size,
                    last_modified: record.last_modified,
                    version_id: record.version_id,
                    bucket_versioning: bucket_summary.versioning,
                    tag_count: self
                        .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                    managed_encryption: record.encryption.managed_encryption_algorithm(),
                    sse_customer,
                    lifecycle_expiration,
                })
            }
        })();
        BucketCorsResult::new(result, source)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn get_object(&self, req: &GetObjectRequest) -> Result<GetObjectResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.get_object_on_admitted_route(&admission, req)
            .map_err(GetReadFailure::into_full_read_error)
    }

    /// Retrieve a single part of an object by part number.
    ///
    /// For multipart objects, returns the data for the specified part along with
    /// its checksum and byte range within the full object.
    /// For non-multipart objects, `part_number == 1` returns the full body.
    pub fn get_object_part_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectPartRequest,
    ) -> Result<GetObjectPartResult, GetReadFailure<UnsatisfiedPart>> {
        self.get_object_part_scoped(admission, req, false)
            .into_result()
    }

    pub fn get_object_part_with_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectPartRequest,
    ) -> BucketCorsResult<GetObjectPartResult, GetReadFailure<UnsatisfiedPart>> {
        self.get_object_part_scoped(admission, req, true)
    }

    fn get_object_part_scoped(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectPartRequest,
        with_cors: bool,
    ) -> BucketCorsResult<GetObjectPartResult, GetReadFailure<UnsatisfiedPart>> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::get_object_part",
            "bucket={:?} key={:?} part_number={} version_id={:?}",
            req.object.bucket_name(),
            req.object.key(),
            req.part_number,
            req.object.version_id
        );
        #[cfg(test)]
        let bucket = req.object.bucket_name();
        #[cfg(test)]
        let key = req.object.key();
        let part_number = req.part_number;
        let cond = req.cond;
        let (snapshot, source) = self
            .open_get_snapshot_scoped(admission, &req.object, with_cors)
            .into_parts();
        let result = (|| -> Result<GetObjectPartResult, GetReadFailure<UnsatisfiedPart>> {
            let LiveGetSnapshot {
                bucket: bucket_summary,
                attribute_permissions,
                mut read_runtime,
                record,
                object_segments,
                multipart_parts,
                multipart_part_segments,
                object_encryption_subject,
            } = snapshot?;

            let etag_str = record.etag.format();
            let sse_customer = self.check_get_encryption_and_conditions(
                &record.encryption,
                req.sse_customer,
                || {
                    req.object
                        .check_read_conditions(cond, &etag_str, record.last_modified)
                },
            )?;

            if matches!(record.layout, ObjectLayout::MultipartManifest { .. }) {
                let obj_parts = snapshotted_multipart_parts_from_storage(
                    multipart_parts,
                    multipart_part_segments,
                    &record.encryption,
                )?;

                let part = obj_parts
                    .iter()
                    .find(|part| part.part.part_number() == part_number)
                    .ok_or(GetReadFailure::Unsatisfied(UnsatisfiedPart {
                        part_number,
                        parts_count: obj_parts.len() as u32,
                    }))?;

                let part_start = part.object_offset_start as u64;
                let part_end = part_start + part.part.size().saturating_sub(1);

                let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
                let system_metadata = self.deserialize_visible_system_metadata(
                    record.system_metadata_blob.as_ref(),
                    &record.encryption,
                    object_encryption_subject.as_deref(),
                    req.sse_customer,
                )?;

                let checksum =
                    GetSelectionChecksum::for_part(&system_metadata, &part.part, obj_parts.len())?;

                let mut part_body = part.clone();
                part_body.object_offset_start = 0;
                let body = if part.part.size() == 0 {
                    ReadHandle::from_buffered_bytes(vec![])
                } else {
                    ReadHandle::from_multipart(
                        read_runtime
                            .take()
                            .expect("nonempty live object must retain payload authority"),
                        req.object.bucket_name_typed(),
                        req.object.key_typed(),
                        record.generation_id,
                        vec![part_body],
                        part.part.size() as usize,
                        req.sse_customer.cloned(),
                    )?
                };
                let lifecycle_expiration = bucket_summary.expiration(&record);
                #[cfg(test)]
                maybe_run_multipart_snapshot_hook(bucket, key);

                Ok(GetObjectPartResult {
                    body,
                    metadata,
                    system_metadata,
                    object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                    etag: etag_str,
                    size: record.size,
                    part_size: part.part.size(),
                    last_modified: record.last_modified,
                    part_start,
                    part_end,
                    parts_count: Some(obj_parts.len() as u32),
                    version_id: record.version_id,
                    bucket_versioning: bucket_summary.versioning,
                    tag_count: self
                        .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                    checksum,
                    managed_encryption: record.encryption.managed_encryption_algorithm(),
                    sse_customer,
                    lifecycle_expiration,
                })
            } else {
                if part_number != 1 {
                    return Err(GetReadFailure::Unsatisfied(UnsatisfiedPart {
                        part_number,
                        parts_count: 1,
                    }));
                }

                let etag_crc = record.etag.crc64();
                let user_size = record.size as usize;

                let body = if user_size == 0 {
                    ReadHandle::from_buffered_bytes(vec![])
                } else {
                    let body = ReadHandle::from_segments(
                        ReadObjectContext {
                            runtime: read_runtime
                                .take()
                                .expect("nonempty live object must retain payload authority"),
                            bucket: req.object.bucket_name_typed(),
                            key: req.object.key_typed(),
                            generation_id: record.generation_id,
                            sse_customer_request: req.sse_customer.cloned(),
                        },
                        segment_payloads_from_object_segments(
                            object_segments,
                            record.encryption.clone(),
                        ),
                        user_size,
                        Some(etag_crc),
                    )?;
                    body
                };
                let lifecycle_expiration = bucket_summary.expiration(&record);

                let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
                let system_metadata = self.deserialize_visible_system_metadata(
                    record.system_metadata_blob.as_ref(),
                    &record.encryption,
                    object_encryption_subject.as_deref(),
                    req.sse_customer,
                )?;

                Ok(GetObjectPartResult {
                    body,
                    metadata,
                    system_metadata,
                    object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                    etag: etag_str,
                    size: record.size,
                    part_size: record.size,
                    last_modified: record.last_modified,
                    part_start: 0,
                    part_end: record.size.saturating_sub(1),
                    parts_count: None,
                    version_id: record.version_id,
                    bucket_versioning: bucket_summary.versioning,
                    tag_count: self
                        .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                    checksum: GetSelectionChecksum::Object,
                    managed_encryption: record.encryption.managed_encryption_algorithm(),
                    sse_customer,
                    lifecycle_expiration,
                })
            }
        })();
        BucketCorsResult::new(result, source)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn get_object_part(
        &self,
        req: &GetObjectPartRequest,
    ) -> Result<GetObjectPartResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.get_object_part_on_admitted_route(&admission, req)
            .map_err(GetReadFailure::into_server_error)
    }

    /// Head a single part of an object by part number (no body).
    pub fn head_object_part_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectPartRequest,
    ) -> Result<HeadObjectPartResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::head_object_part",
            "bucket={:?} key={:?} part_number={} version_id={:?}",
            req.object.bucket_name(),
            req.object.key(),
            req.part_number,
            req.object.version_id
        );
        let bucket = req.object.bucket_name();
        let key = req.object.key();
        let part_number = req.part_number;
        let cond = req.cond;
        let AuthorizedObjectRead {
            bucket: bucket_summary,
            snapshot,
            attribute_permissions,
            payload_handoff: _,
        } = self.authorize_head_object_for_part_on_admitted_route(
            admission,
            &GetObjectRequest {
                object: ObjectVersionRequest::new(
                    req.object.bucket_name_typed().clone(),
                    req.object.key_typed().clone(),
                    req.object.version_id,
                    req.object.requester().clone(),
                    req.expected_bucket_owner(),
                ),
                cond: req.cond,
                sse_customer: req.sse_customer,
            },
        )?;
        let storage::ObjectReadSnapshot {
            stored,
            object_segments: _,
            multipart_parts,
            multipart_part_segments: _,
            object_encryption_subject,
        } = Self::take_authorized_object_read_snapshot(snapshot)?;

        let record = match stored {
            StoredObject::Live(r) => r,
            StoredObject::DeleteMarker(_) => {
                return Err(ServerError::DeleteMarkerHit {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                });
            }
        };

        let etag_str = record.etag.format();
        req.object
            .check_read_conditions(cond, &etag_str, record.last_modified)?;
        let sse_customer =
            self.prepare_sse_customer_read_access(&record.encryption, req.sse_customer)?;

        if matches!(record.layout, ObjectLayout::MultipartManifest { .. }) {
            let obj_parts = multipart_parts;
            let lifecycle_expiration = bucket_summary.expiration(&record);

            let part_index = obj_parts
                .iter()
                .position(|part| part.part_number() == part_number)
                .ok_or(ServerError::InvalidPartNumber {
                    part_number,
                    parts_count: obj_parts.len() as u32,
                })?;
            let part = &obj_parts[part_index];
            let part_start = obj_parts[..part_index]
                .iter()
                .map(storage::ObjectReadMultipartPart::size)
                .sum::<u64>();
            let part_end = part_start + part.size().saturating_sub(1);

            let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
            let system_metadata = self.deserialize_visible_system_metadata(
                record.system_metadata_blob.as_ref(),
                &record.encryption,
                object_encryption_subject.as_deref(),
                req.sse_customer,
            )?;

            let checksum = stored_part_checksum(part, &system_metadata)?;

            Ok(HeadObjectPartResult {
                metadata,
                system_metadata,
                object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                etag: etag_str,
                part_size: part.size(),
                part_start,
                part_end,
                total_size: record.size,
                last_modified: record.last_modified,
                parts_count: Some(obj_parts.len() as u32),
                version_id: record.version_id,
                bucket_versioning: bucket_summary.versioning,
                tag_count: self
                    .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                checksum,
                managed_encryption: record.encryption.managed_encryption_algorithm(),
                sse_customer,
                lifecycle_expiration,
            })
        } else {
            if part_number != 1 {
                return Err(ServerError::InvalidPartNumber {
                    part_number,
                    parts_count: 1,
                });
            }
            let lifecycle_expiration = bucket_summary.expiration(&record);

            let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
            let system_metadata = self.deserialize_visible_system_metadata(
                record.system_metadata_blob.as_ref(),
                &record.encryption,
                object_encryption_subject.as_deref(),
                req.sse_customer,
            )?;

            Ok(HeadObjectPartResult {
                metadata,
                system_metadata,
                object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                etag: etag_str,
                part_size: record.size,
                part_start: 0,
                part_end: record.size.saturating_sub(1),
                total_size: record.size,
                last_modified: record.last_modified,
                parts_count: None,
                version_id: record.version_id,
                bucket_versioning: bucket_summary.versioning,
                tag_count: self
                    .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                checksum: None,
                managed_encryption: record.encryption.managed_encryption_algorithm(),
                sse_customer,
                lifecycle_expiration,
            })
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn head_object_part(
        &self,
        req: &GetObjectPartRequest,
    ) -> Result<HeadObjectPartResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.head_object_part_on_admitted_route(&admission, req)
    }

    /// Head object: returns metadata without body.
    ///
    /// Metadata is always read from the DB row (no shard read needed).
    pub fn head_object_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRequest,
    ) -> Result<HeadObjectResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::head_object",
            "bucket={:?} key={:?} version_id={:?}",
            req.object.bucket_name(),
            req.object.key(),
            req.object.version_id
        );
        let bucket = req.object.bucket_name();
        let key = req.object.key();
        let version_id = req.object.version_id;
        let cond = req.cond;
        let AuthorizedObjectRead {
            bucket: bucket_summary,
            snapshot,
            attribute_permissions,
            payload_handoff: _,
        } = self.authorize_head_object_on_admitted_route(admission, req)?;
        let storage::ObjectReadSnapshot {
            stored,
            object_segments: _,
            multipart_parts: _,
            multipart_part_segments: _,
            object_encryption_subject,
        } = Self::take_authorized_object_read_snapshot(snapshot)?;
        #[cfg(test)]
        maybe_run_object_read_snapshot_hook(bucket, key);

        let record = match stored {
            StoredObject::Live(r) => r,
            StoredObject::DeleteMarker(marker) => {
                return Err(if version_id.is_some() {
                    ServerError::HeadDeleteMarkerMethodNotAllowed {
                        version_id: marker.version_id,
                        last_modified: marker.last_modified,
                    }
                } else {
                    ServerError::DeleteMarkerHit {
                        bucket: bucket.to_string(),
                        key: key.to_string(),
                    }
                });
            }
        };

        let etag_str = record.etag.format();
        req.object
            .check_read_conditions(cond, &etag_str, record.last_modified)?;
        let sse_customer =
            self.prepare_sse_customer_read_access(&record.encryption, req.sse_customer)?;
        let lifecycle_expiration = bucket_summary.expiration(&record);

        let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
        let system_metadata = self.deserialize_visible_system_metadata(
            record.system_metadata_blob.as_ref(),
            &record.encryption,
            object_encryption_subject.as_deref(),
            req.sse_customer,
        )?;

        Ok(HeadObjectResult {
            metadata,
            system_metadata,
            object_lock: attribute_permissions.visible_object_lock(record.object_lock),
            etag: etag_str,
            size: record.size,
            last_modified: record.last_modified,
            version_id: record.version_id,
            bucket_versioning: bucket_summary.versioning,
            tag_count: self.authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
            managed_encryption: record.encryption.managed_encryption_algorithm(),
            sse_customer,
            lifecycle_expiration,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn head_object(&self, req: &GetObjectRequest) -> Result<HeadObjectResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.head_object_on_admitted_route(&admission, req)
    }

    /// Retrieve object attributes, optionally including multipart ObjectParts
    /// with pagination support.
    pub fn get_object_attributes_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectAttributesRequest,
    ) -> Result<GetObjectAttributesResult, ServerError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::get_object_attributes",
            "bucket={:?} key={:?} want_parts={} version_id={:?}",
            req.object.bucket_name(),
            req.object.key(),
            req.want_parts,
            req.object.version_id
        );
        let bucket = req.object.bucket_name();
        let key = req.object.key();
        let cond = req.cond;
        let want_parts = req.want_parts;
        let part_number_marker = req.part_number_marker;
        let max_parts = req.max_parts;
        let AuthorizedObjectRead {
            bucket: _,
            snapshot,
            attribute_permissions: _,
            payload_handoff: _,
        } = self.authorize_get_object_attributes_on_admitted_route(admission, req)?;
        let storage::ObjectReadSnapshot {
            stored,
            object_segments: _,
            multipart_parts,
            multipart_part_segments: _,
            object_encryption_subject,
        } = Self::take_authorized_object_read_snapshot(snapshot)?;

        let record = match stored {
            StoredObject::Live(r) => r,
            StoredObject::DeleteMarker(_) => {
                return Err(ServerError::DeleteMarkerHit {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                });
            }
        };

        let etag_str = record.etag.format();
        req.object
            .check_read_conditions(cond, &etag_str, record.last_modified)?;
        let sse_customer =
            self.prepare_sse_customer_read_access(&record.encryption, req.sse_customer)?;

        let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
        let system_metadata = self.deserialize_visible_system_metadata(
            record.system_metadata_blob.as_ref(),
            &record.encryption,
            object_encryption_subject.as_deref(),
            req.sse_customer,
        )?;

        let object_parts =
            if want_parts && matches!(record.layout, ObjectLayout::MultipartManifest { .. }) {
                let has_checksum = system_metadata.checksum_algorithm().is_some();

                if has_checksum {
                    let all_parts = multipart_parts.clone();
                    let total_parts_count = all_parts.len() as u32;
                    let marker = part_number_marker.unwrap_or(0);

                    let filtered: Vec<_> = all_parts
                        .into_iter()
                        .filter(|part| part.part_number() > marker)
                        .collect();

                    let is_truncated = max_parts > 0 && filtered.len() > max_parts as usize;
                    let take_count = (max_parts as usize).min(filtered.len());
                    let page: Vec<ObjectPartEntry> = filtered
                        .into_iter()
                        .take(take_count)
                        .map(|p| {
                            use base64::Engine;
                            let checksum = p.checksum().map(|bytes| {
                                base64::engine::general_purpose::STANDARD.encode(bytes)
                            });
                            ObjectPartEntry {
                                part_number: p.part_number(),
                                size: p.size(),
                                checksum,
                            }
                        })
                        .collect();

                    let next_part_number_marker = if page.is_empty() {
                        Some(marker)
                    } else {
                        page.last().map(|p| p.part_number)
                    };

                    Some(ObjectPartsInfo {
                        total_parts_count,
                        has_detail: true,
                        parts: page,
                        is_truncated,
                        next_part_number_marker,
                        max_parts,
                        part_number_marker: marker,
                    })
                } else {
                    let all_parts = multipart_parts;
                    let total_parts_count = all_parts.len() as u32;

                    Some(ObjectPartsInfo {
                        total_parts_count,
                        has_detail: false,
                        parts: Vec::new(),
                        is_truncated: false,
                        next_part_number_marker: None,
                        max_parts,
                        part_number_marker: part_number_marker.unwrap_or(0),
                    })
                }
            } else {
                None
            };

        Ok(GetObjectAttributesResult {
            metadata,
            system_metadata,
            etag: etag_str,
            size: record.size,
            last_modified: record.last_modified,
            version_id: record.version_id,
            object_parts,
            managed_encryption: record.encryption.managed_encryption_algorithm(),
            sse_customer,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn get_object_attributes(
        &self,
        req: &GetObjectAttributesRequest,
    ) -> Result<GetObjectAttributesResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.get_object_attributes_on_admitted_route(&admission, req)
    }

    /// Get a byte range of an object from storage (for HTTP Range requests).
    ///
    /// A positive suffix on an empty object returns a full, empty response.
    pub fn get_object_range_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRangeRequest,
    ) -> Result<GetObjectRangeResult, GetReadFailure<UnsatisfiedRange>> {
        self.get_object_range_scoped(admission, req, false)
            .into_result()
    }

    pub fn get_object_range_with_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRangeRequest,
    ) -> BucketCorsResult<GetObjectRangeResult, GetReadFailure<UnsatisfiedRange>> {
        self.get_object_range_scoped(admission, req, true)
    }

    fn get_object_range_scoped(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: &GetObjectRangeRequest,
        with_cors: bool,
    ) -> BucketCorsResult<GetObjectRangeResult, GetReadFailure<UnsatisfiedRange>> {
        observability::trace_scope!(
            TRACE_TARGET,
            "Coordinator::get_object_range",
            "bucket={:?} key={:?} version_id={:?} requested_range={}",
            req.object.bucket_name(),
            req.object.key(),
            req.object.version_id,
            req.range
        );
        let bucket = req.object.bucket_name();
        let key = req.object.key();
        let version_id = req.object.version_id;
        let range = req.range;
        let cond = req.cond;
        let (snapshot, source) = self
            .open_get_snapshot_scoped(admission, &req.object, with_cors)
            .into_parts();
        let result = (|| -> Result<GetObjectRangeResult, GetReadFailure<UnsatisfiedRange>> {
            let LiveGetSnapshot {
                bucket: bucket_summary,
                attribute_permissions,
                read_runtime,
                record,
                object_segments,
                multipart_parts,
                multipart_part_segments,
                object_encryption_subject,
            } = snapshot?;

            let etag_str = record.etag.format();
            let sse_customer = self.check_get_encryption_and_conditions(
                &record.encryption,
                req.sse_customer,
                || {
                    req.object
                        .check_read_conditions(cond, &etag_str, record.last_modified)
                },
            )?;

            let resolved = match range.resolve(record.size) {
                Some(resolved) => resolved,
                None => {
                    #[cfg(feature = "deep-tracing")]
                    if let Some(trace) = observability::current_context() {
                        let _ = observability::event_in_context(
                        &trace,
                        TRACE_TARGET,
                        "get_object_range_invalid",
                        Some(format_args!(
                            "bucket={:?} key={:?} version_id={:?} requested_range={} object_size={}",
                            bucket, key, version_id, range, record.size
                        )),
                    );
                    }
                    return Err(GetReadFailure::Unsatisfied(UnsatisfiedRange {
                        range,
                        total_size: record.size,
                    }));
                }
            };
            let metadata = Self::deserialize_user_metadata(record.metadata_blob.as_ref())?;
            let system_metadata = self.deserialize_visible_system_metadata(
                record.system_metadata_blob.as_ref(),
                &record.encryption,
                object_encryption_subject.as_deref(),
                req.sse_customer,
            )?;

            let parts = if matches!(record.layout, ObjectLayout::MultipartManifest { .. }) {
                Some(snapshotted_multipart_parts_from_storage(
                    multipart_parts,
                    multipart_part_segments,
                    &record.encryption,
                )?)
            } else {
                None
            };
            let checksum = GetSelectionChecksum::for_range(
                &system_metadata,
                resolved,
                record.size,
                parts.as_deref().unwrap_or_default(),
            )?;
            let body = match resolved {
                ResolvedRange::EmptyObject => ReadHandle::from_buffered_bytes(Vec::new()),
                ResolvedRange::Bytes {
                    start: user_start,
                    end: user_end,
                } => {
                    #[cfg(feature = "deep-tracing")]
                    if let Some(trace) = observability::current_context() {
                        let _ = observability::event_in_context(
                            &trace,
                            TRACE_TARGET,
                            "get_object_range_resolved",
                            Some(format_args!(
                                "bucket={bucket:?} key={key:?} version_id={version_id:?} \
                             requested_range={range} object_size={} resolved_start={user_start} \
                             resolved_end={user_end} resolved_len={}",
                                record.size,
                                user_end - user_start + 1
                            )),
                        );
                    }

                    let runtime =
                        read_runtime.expect("nonempty live object must retain payload authority");
                    if let Some(obj_parts) = parts {
                        if !obj_parts.iter().any(|part| {
                            let part_start = part.object_offset_start as u64;
                            let part_end_exclusive = part_start + part.part.size();
                            part_end_exclusive > user_start && part_start <= user_end
                        }) {
                            return Err(GetReadFailure::Shared(ServerError::InternalError {
                                reason: format!(
                                    "multipart range resolved to no parts for {bucket}/{key} \
                                 version {version_id:?} at {user_start}-{user_end}"
                                ),
                            }));
                        }

                        let body = ReadHandle::from_multipart_range(
                            runtime,
                            req.object.bucket_name_typed(),
                            req.object.key_typed(),
                            record.generation_id,
                            obj_parts,
                            (user_start as usize, user_end as usize),
                            req.sse_customer.cloned(),
                        )?;
                        #[cfg(test)]
                        maybe_run_multipart_snapshot_hook(bucket, key);
                        body
                    } else {
                        ReadHandle::from_segments_range(
                            ReadObjectContext {
                                runtime,
                                bucket: req.object.bucket_name_typed(),
                                key: req.object.key_typed(),
                                generation_id: record.generation_id,
                                sse_customer_request: req.sse_customer.cloned(),
                            },
                            segment_payloads_from_object_segments(
                                object_segments,
                                record.encryption.clone(),
                            ),
                            user_start as usize,
                            user_end as usize,
                        )?
                    }
                }
            };
            let lifecycle_expiration = bucket_summary.expiration(&record);

            Ok(GetObjectRangeResult {
                body,
                metadata,
                system_metadata,
                object_lock: attribute_permissions.visible_object_lock(record.object_lock),
                etag: etag_str,
                size: record.size,
                last_modified: record.last_modified,
                range: resolved,
                checksum,
                version_id: record.version_id,
                bucket_versioning: bucket_summary.versioning,
                tag_count: self
                    .authorized_tag_count(attribute_permissions, record.tags.as_ref())?,
                managed_encryption: record.encryption.managed_encryption_algorithm(),
                sse_customer,
                lifecycle_expiration,
            })
        })();
        BucketCorsResult::new(result, source)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn get_object_range(
        &self,
        req: &GetObjectRangeRequest,
    ) -> Result<GetObjectRangeResult, ServerError> {
        let admission = self.admit_storage_route_for_request()?;
        self.get_object_range_on_admitted_route(&admission, req)
            .map_err(GetReadFailure::into_server_error)
    }
}
