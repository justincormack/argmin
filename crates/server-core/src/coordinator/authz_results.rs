// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#![cfg_attr(test, allow(dead_code))]

use std::sync::Arc;

use auth::BucketPolicy;
use checksum::MultipartChecksumConfig;

use super::authz_types::{ActiveWriteEncryption, AuthorizedPutObjectWrite, ValidatedBucket};
use super::request_types::{CreateBucketAcl, Requester};
use super::response_types::{BucketSummary, GetBucketAclResult};
use crate::sse::SseCustomerWriteContext;
use s3_types::{
    AclGrants, BucketLifecycleConfiguration, BucketVersioningState, CanonicalUserId,
    StoredLegalHoldStatus, VersionId,
};
use storage::BucketObjectOwnership;
use storage::{
    AuthorizedMultipartUploadPart, BucketAclSummary, BucketEncryptionConfig, BucketName,
    BucketObjectLockConfig, BucketOwnershipControls, EffectiveBucketEncryptionConfig,
    LeasedObjectReadSnapshot, ObjectKey, ObjectLockState, ObjectReadSnapshot, OwnerIdentity,
    PublicAccessBlockConfig,
};

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketCors {
    pub(super) bucket: BucketName,
    pub(super) body: String,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketCors {
    pub(super) body: Option<String>,
}

#[derive(Debug)]
pub(super) struct AuthorizedLoadBucketCorsConfig {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucketCors {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketTagging {
    pub(super) bucket: BucketName,
    pub(super) incarnation: storage::BucketIncarnationReadSubject,
    pub(super) tags: s3_types::TagSet,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketTagging {
    pub(super) tags: Option<s3_types::TagSet>,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucketTagging {
    pub(super) bucket: BucketName,
    pub(super) incarnation: storage::BucketIncarnationReadSubject,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketPolicy {
    pub(super) body: Option<String>,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucketPolicy {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketLifecycle {
    pub(super) body: Option<String>,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucketLifecycle {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedBucketConfigAccess {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketAbac {
    pub(super) enabled: bool,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketPublicAccessBlock {
    pub(super) config: Option<PublicAccessBlockConfig>,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketOwnershipControls {
    pub(super) config: Option<BucketOwnershipControls>,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketPublicAccessBlock {
    pub(super) bucket: BucketName,
    pub(super) config: PublicAccessBlockConfig,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketOwnershipControls {
    pub(super) bucket: BucketName,
    pub(super) config: BucketOwnershipControls,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketAbac {
    pub(super) bucket: BucketName,
    pub(super) enabled: bool,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketPolicy {
    pub(super) bucket: BucketName,
    pub(super) body: String,
    pub(super) policy_is_public: bool,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketLifecycle {
    pub(super) bucket: BucketName,
    pub(super) body: String,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketEncryption {
    pub(super) bucket: BucketName,
    pub(super) config: BucketEncryptionConfig,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketVersioning {
    pub(super) bucket: BucketName,
    pub(super) state: BucketVersioningState,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketVersioning {
    pub(super) state: BucketVersioningState,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketLocation;

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketObjectLockConfiguration {
    pub(super) bucket: BucketName,
    pub(super) config: BucketObjectLockConfig,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketEncryption {
    pub(super) config: EffectiveBucketEncryptionConfig,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucketEncryption {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedCreateBucket {
    pub(super) name: BucketName,
    pub(super) owner: OwnerIdentity,
    pub(super) locked_to_account_region: bool,
    pub(super) acl: CreateBucketAcl,
    pub(super) ownership: BucketObjectOwnership,
    pub(super) object_lock_enabled: bool,
    pub(super) acl_grants: AclGrants,
}

#[derive(Debug)]
pub(super) struct AuthorizedHeadBucket {
    pub(super) bucket_info: BucketSummary,
}

#[derive(Debug)]
pub(super) struct AuthorizedDeleteBucket {
    pub(super) name: BucketName,
    pub(super) bucket_execution_generation: u64,
    pub(super) bucket_incarnation_generation: u64,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketObjectLockConfiguration {
    pub(super) config: BucketObjectLockConfig,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketPolicyStatus {
    pub(super) is_public: bool,
}

#[derive(Debug)]
pub(super) struct AuthorizedGetBucketAcl {
    pub(super) result: GetBucketAclResult,
}

#[derive(Debug)]
pub(super) struct AuthorizedPutBucketAcl {
    pub(super) bucket: BucketName,
    pub(super) acl_grants: AclGrants,
    pub(super) summary: BucketAclSummary,
}

pub(super) struct AuthorizedObjectRead {
    pub(super) bucket: super::authz::ReadBucketMetadata,
    pub(super) snapshot: Arc<ObjectReadSnapshot>,
    pub(super) attribute_permissions: ObjectAttributePermissions,
    pub(super) payload_handoff: Option<LeasedObjectReadSnapshot>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ObjectAttributePermissions {
    object_lock_retention: bool,
    object_lock_legal_hold: bool,
    tag_count: bool,
}

impl ObjectAttributePermissions {
    pub(super) fn new(
        object_lock_retention: bool,
        object_lock_legal_hold: bool,
        tag_count: bool,
    ) -> Self {
        Self {
            object_lock_retention,
            object_lock_legal_hold,
            tag_count,
        }
    }

    pub(super) fn visible_object_lock(self, object_lock: ObjectLockState) -> ObjectLockState {
        // HeadObject is still authorized as an object read; these bits only
        // gate disclosure of optional Object Lock metadata headers.
        ObjectLockState {
            retention: self
                .object_lock_retention
                .then_some(())
                .and(object_lock.retention),
            legal_hold: if self.object_lock_legal_hold {
                object_lock.legal_hold
            } else {
                StoredLegalHoldStatus::NotSet
            },
        }
    }

    pub(super) fn tag_count_visible(self) -> bool {
        self.tag_count
    }
}

pub(super) struct AuthorizedCopySourceRead {
    pub(super) snapshot: Arc<ObjectReadSnapshot>,
    pub(super) payload_handoff: LeasedObjectReadSnapshot,
}

pub(super) struct AuthorizedCopyObject {
    pub(super) source: AuthorizedCopySourceRead,
    pub(super) destination: AuthorizedPutObjectWrite,
}

#[derive(Debug)]
pub(super) struct AuthorizedCreateMultipartUpload {
    pub(super) lifecycle: Option<BucketLifecycleConfiguration>,
    pub(super) tags: Option<s3_types::TagSet>,
    pub(super) checksum: Option<MultipartChecksumConfig>,
    pub(super) initiator: OwnerIdentity,
    pub(super) owner: OwnerIdentity,
    pub(super) acl_grants: AclGrants,
    pub(super) public_read: bool,
    pub(super) object_lock: ObjectLockState,
    pub(super) write_encryption: ActiveWriteEncryption,
}

pub(super) struct AuthorizedBeginStreamPart {
    pub(super) upload: AuthorizedMultipartUploadPart,
    pub(super) checksum_algorithm: Option<checksum::ChecksumAlgorithm>,
    pub(super) sse_customer: Option<SseCustomerWriteContext>,
}

#[derive(Debug)]
pub(super) struct AuthorizedMultipartPartWrite {
    pub(super) upload: AuthorizedMultipartUploadPart,
    pub(super) checksum_algorithm: Option<checksum::ChecksumAlgorithm>,
    pub(super) sse_customer: Option<SseCustomerWriteContext>,
}

pub(super) struct AuthorizedUploadPartCopy {
    pub(super) source: AuthorizedCopySourceRead,
    pub(super) destination: AuthorizedMultipartPartWrite,
}

#[derive(Debug)]
pub(super) enum AuthorizedCompleteMultipartUpload {
    InProgress {
        bucket_info: BucketSummary,
        lifecycle: Option<Box<BucketLifecycleConfiguration>>,
        upload: Box<storage::AuthorizedMultipartUploadCompletion>,
        completion_context: storage::MultipartUploadCompletionContext,
        multipart_write_encryption: Box<ActiveWriteEncryption>,
    },
    Replay {
        lifecycle: Option<Box<BucketLifecycleConfiguration>>,
        replay: storage::AuthorizedMultipartCompletionReplay,
    },
}

#[derive(Debug)]
pub(super) enum AuthorizedAbortMultipartUpload {
    InProgress {
        upload: Box<storage::AuthorizedMultipartUploadAbort>,
    },
    Terminal,
}

#[derive(Debug)]
pub(super) struct AuthorizedListParts {
    pub(super) bucket_info: BucketSummary,
    pub(super) upload: storage::AuthorizedMultipartUploadListParts,
}

#[derive(Debug)]
pub(super) struct AuthorizedListObjectsV2 {
    pub(super) bucket_info: BucketSummary,
    pub(super) bucket_incarnation_read_subject: storage::BucketIncarnationReadSubject,
}

#[derive(Debug)]
pub(super) struct AuthorizedListObjectVersions {
    pub(super) bucket_info: BucketSummary,
    pub(super) bucket_incarnation_read_subject: storage::BucketIncarnationReadSubject,
}

#[derive(Debug)]
pub(super) struct AuthorizedListMultipartUploads {
    pub(super) bucket: BucketName,
}

#[derive(Debug)]
pub(super) struct AuthorizedListBuckets {
    pub(super) owner_canonical_id: CanonicalUserId,
}

pub(super) enum AuthorizedDeleteObject {
    UnversionedDelete {
        bucket: BucketName,
        key: ObjectKey,
        requester: Requester,
        bucket_info: ValidatedBucket,
        bucket_policy: Option<Arc<BucketPolicy>>,
        bucket_tags: Option<Vec<(String, String)>>,
    },
    SpecificVersionMissing {
        version_id: VersionId,
    },
    SpecificVersion {
        bucket: BucketName,
        key: ObjectKey,
        version_id: VersionId,
        requester: Requester,
        bucket_info: ValidatedBucket,
        bucket_policy: Option<Arc<BucketPolicy>>,
        bucket_tags: Option<Vec<(String, String)>>,
        bypass_governance: bool,
    },
    CurrentDeleteMarkerInsert {
        bucket: BucketName,
        key: ObjectKey,
        owner: OwnerIdentity,
        requester: Requester,
        bucket_info: ValidatedBucket,
        bucket_policy: Option<Arc<BucketPolicy>>,
        bucket_tags: Option<Vec<(String, String)>>,
    },
}

impl std::fmt::Debug for AuthorizedObjectRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedObjectRead")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AuthorizedCopyObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedCopyObject")
            .field("destination", &self.destination)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AuthorizedBeginStreamPart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedBeginStreamPart")
            .field("upload", &self.upload)
            .field("checksum_algorithm", &self.checksum_algorithm)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AuthorizedUploadPartCopy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedUploadPartCopy")
            .field("destination", &self.destination)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for AuthorizedDeleteObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnversionedDelete { bucket, key, .. } => f
                .debug_struct("AuthorizedDeleteObject::UnversionedDelete")
                .field("bucket", bucket)
                .field("key", key)
                .finish_non_exhaustive(),
            Self::SpecificVersionMissing { version_id } => f
                .debug_struct("AuthorizedDeleteObject::SpecificVersionMissing")
                .field("version_id", version_id)
                .finish(),
            Self::SpecificVersion {
                bucket,
                key,
                version_id,
                ..
            } => f
                .debug_struct("AuthorizedDeleteObject::SpecificVersion")
                .field("bucket", bucket)
                .field("key", key)
                .field("version_id", version_id)
                .finish_non_exhaustive(),
            Self::CurrentDeleteMarkerInsert { bucket, key, .. } => f
                .debug_struct("AuthorizedDeleteObject::CurrentDeleteMarkerInsert")
                .field("bucket", bucket)
                .field("key", key)
                .finish_non_exhaustive(),
        }
    }
}
