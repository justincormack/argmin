// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) mod audit;

use std::num::{NonZeroU32, NonZeroU64};

use s3_types::{
    AclGrants, BucketObjectLockConfig, BucketVersioningState, CanonicalUserId,
    ObjectLockDefaultRetention, ObjectLockMode, ObjectLockState, ObjectRetention, RetentionPeriod,
    StoredAclGrants, StoredLegalHoldStatus,
};

use crate::control_plane::{CanonicalStateDigest, MetadataCommandLogHash};
use crate::types::{
    AbortMultipartUploadCleanup, BucketAclSummary, BucketEncryptionConfig, BucketName,
    BucketObjectOwnership, BucketOwnershipControls, BucketState, BucketSubresourceAux,
    BucketSubresourceKind, BucketWriteReservationRecord, ChecksumAlgorithm, ChecksumBytes,
    ChecksumType, ClusterEpoch, CreateBucketConfig, CreateMultipartUploadReq,
    CreateStreamUploadReq, EcShape, EtagKind, GenerationId, LiveObjectRecord,
    ManagedEncryptionAlgorithm, MultipartChecksumConfig, MultipartCompletionFingerprint,
    MultipartPartRecord, MultipartPartSegmentRecord, MultipartReclaimPartRecord,
    MultipartReclaimPartSegmentRecord, MultipartReclaimRecord, MultipartUploadIdKey,
    MultipartUploadRecord, ObjectEncryption, ObjectEncryptionType, ObjectEtag, ObjectKey,
    ObjectLayout, ObjectPartRecord, ObjectPayloadReclaimClaimRecord, ObjectPayloadReclaimKind,
    ObjectSegmentRecord, ObjectSegmentsReclaimRecord, ObjectSegmentsReclaimSegmentRecord,
    OwnerIdentity, PgId, PublicAccessBlockConfig, PutBucketSubresource, PutLiveObjectReq,
    SegmentShardIntegrityRecord, SerializedBucketTagSet, SerializedMetadataBlob,
    SerializedSystemMetadataBlob, SerializedTagSet, SessionId, StorageClass,
    StreamUploadCommandRecord, StreamUploadSegmentRecord, StreamUploadState, StreamUploadTarget,
    TerminalStreamCleanupRecord, UploadId, UploadState, VersionId, MULTIPART_UPLOAD_ID_KEY_LEN,
};

/// Unforgeable authority for hash values produced by the metadata-command
/// hash-chain algorithm.
pub(crate) struct MetadataCommandLogHashIssuer(());

impl MetadataCommandLogHashIssuer {
    const fn new() -> Self {
        Self(())
    }
}

const METADATA_COMMAND_MAGIC: &[u8] = b"argmin-metadata-command";
const METADATA_COMMAND_ENCODING_VERSION: u16 = 21;
const ABANDONED_METADATA_COMMAND_MAGIC: &[u8] = b"argmin-metadata-command-abandoned";
const ABANDONED_METADATA_COMMAND_ENCODING_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataCommandRecordFormat {
    Applied,
    Abandoned,
}

impl MetadataCommandRecordFormat {
    const fn description(self) -> &'static str {
        match self {
            Self::Applied => "metadata command",
            Self::Abandoned => "abandoned metadata command",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MetadataCommandFormatError {
    TruncatedMarkerLength,
    TruncatedMagic,
    UnknownMagic,
    TruncatedVersion {
        format: MetadataCommandRecordFormat,
    },
    UnsupportedVersion {
        format: MetadataCommandRecordFormat,
        version: u16,
    },
    ExpectedAppliedCommand,
    InvalidPayload(String),
    TrailingData,
    NonCanonical,
}

impl std::fmt::Display for MetadataCommandFormatError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TruncatedMarkerLength | Self::TruncatedMagic | Self::TruncatedVersion { .. } => {
                formatter.write_str("truncated metadata command log entry")
            }
            Self::UnknownMagic => formatter.write_str("unknown metadata command log entry magic"),
            Self::UnsupportedVersion { format, version } => write!(
                formatter,
                "unsupported {} encoding version {version}",
                format.description()
            ),
            Self::ExpectedAppliedCommand => formatter
                .write_str("pending metadata command slot does not contain an applied command"),
            Self::InvalidPayload(reason) => formatter.write_str(reason),
            Self::TrailingData => {
                formatter.write_str("metadata command log entry has trailing bytes")
            }
            Self::NonCanonical => {
                formatter.write_str("decoded metadata command did not round-trip canonical bytes")
            }
        }
    }
}

impl std::error::Error for MetadataCommandFormatError {}

impl From<String> for MetadataCommandFormatError {
    fn from(reason: String) -> Self {
        Self::InvalidPayload(reason)
    }
}
const METADATA_COMMAND_CREATE_BUCKET: u16 = 1;
const METADATA_COMMAND_PUT_BUCKET_VERSIONING: u16 = 2;
const METADATA_COMMAND_PUT_BUCKET_ACL: u16 = 3;
const METADATA_COMMAND_PUT_BUCKET_PROPERTY: u16 = 4;
const METADATA_COMMAND_PUT_BUCKET_SUBRESOURCE: u16 = 5;
const METADATA_COMMAND_RESERVE_OBJECT_GENERATION: u16 = 6;
const METADATA_COMMAND_RELEASE_OBJECT_GENERATION: u16 = 7;
const METADATA_COMMAND_COMMIT_DIRECT_PUT_OBJECT: u16 = 8;
const METADATA_COMMAND_DELETE_OBJECT_VERSION: u16 = 9;
const METADATA_COMMAND_INSERT_DELETE_MARKER: u16 = 10;
const METADATA_COMMAND_COMMIT_MULTIPART_OBJECT: u16 = 11;
const METADATA_COMMAND_PUT_OBJECT_METADATA: u16 = 12;
const METADATA_COMMAND_CREATE_STREAM_UPLOAD: u16 = 13;
const METADATA_COMMAND_APPEND_STREAM_SEGMENT: u16 = 14;
const METADATA_COMMAND_ABORT_STREAM_UPLOAD: u16 = 15;
const METADATA_COMMAND_CREATE_MULTIPART_UPLOAD: u16 = 16;
const METADATA_COMMAND_ABORT_MULTIPART_UPLOAD: u16 = 17;
const METADATA_COMMAND_COMMIT_STREAM_PART: u16 = 18;
const METADATA_COMMAND_DELETE_OBJECT_PAYLOAD_RECLAIM: u16 = 19;
const METADATA_COMMAND_ADVANCE_MULTIPART_COMPLETION_BARRIER: u16 = 21;
const METADATA_COMMAND_RESERVE_OBJECT_VERSION: u16 = 22;
const METADATA_COMMAND_MARK_BUCKET_DELETING: u16 = 23;
const METADATA_COMMAND_DELETE_FINALIZED_BUCKET: u16 = 24;

/// The retry/convergence contract owned by a metadata-command publisher.
///
/// This registry is the authoritative publisher classification. Its entries
/// also generate sealed typed tokens used by the callable publication APIs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MetadataCommandPublisherClass {
    SnapshotSensitive,
    ApplyValidated,
    AllocatorCleanup,
    TerminalSessionRetry,
    MatchingOutcomeRetry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCommandPublisherDescriptor {
    pub(crate) canonical_name: &'static str,
    pub(crate) command_kind: &'static str,
    pub(crate) class: MetadataCommandPublisherClass,
}

mod metadata_command_publisher_token_sealed {
    pub trait Sealed {}
}

mod snapshot_sensitive_publisher_token_sealed {
    pub trait Sealed {}
}

mod allocator_cleanup_publisher_token_sealed {
    pub trait Sealed {}
}

mod terminal_session_retry_publisher_token_sealed {
    pub trait Sealed {}
}

mod matching_outcome_retry_publisher_token_sealed {
    pub trait Sealed {}
}

mod apply_validated_publisher_token_sealed {
    pub trait Sealed {}
}

/// Compiler-visible authority owned by every registered metadata-command
/// publisher, independent of its contention class.
///
/// Generic pending-slot progress helpers require this common token so a
/// production owner cannot drain command-stream state without identifying its
/// authoritative registry entry.
pub(crate) trait MetadataCommandPublisher:
    metadata_command_publisher_token_sealed::Sealed + Copy
{
}

/// Compiler-visible authority to use the snapshot-sensitive install path.
///
/// Implementations are generated exclusively from registry entries classified
/// as `SnapshotSensitive`; callers cannot add an implementation or reclassify
/// an existing publisher token.
pub(crate) trait SnapshotSensitiveMetadataCommandPublisher:
    MetadataCommandPublisher + snapshot_sensitive_publisher_token_sealed::Sealed
{
}

/// Compiler-visible authority to use allocator/cleanup publication paths.
///
/// Implementations are generated exclusively from registry entries classified
/// as `AllocatorCleanup`; callers cannot add an implementation or reclassify
/// an existing publisher token.
pub(crate) trait AllocatorCleanupMetadataCommandPublisher:
    MetadataCommandPublisher + allocator_cleanup_publisher_token_sealed::Sealed
{
}

/// Compiler-visible authority to publish a terminal session command.
///
/// Implementations are generated exclusively from registry entries classified
/// as `TerminalSessionRetry`. The matching contender must remain visible until
/// the publisher's retry loop can consume it.
pub(crate) trait TerminalSessionRetryMetadataCommandPublisher:
    MetadataCommandPublisher + terminal_session_retry_publisher_token_sealed::Sealed
{
}

/// Compiler-visible authority to publish a command whose matching contender
/// carries the caller's response outcome.
///
/// Implementations are generated exclusively from registry entries classified
/// as `MatchingOutcomeRetry`. The matching command must remain visible until
/// the publisher extracts its command-owned result.
pub(crate) trait MatchingOutcomeRetryMetadataCommandPublisher:
    MetadataCommandPublisher + matching_outcome_retry_publisher_token_sealed::Sealed
{
}

/// Compiler-visible authority to publish a command whose application validates
/// the durable state it consumes.
///
/// Implementations are generated exclusively from registry entries classified
/// as `ApplyValidated`; callers cannot select this retry behavior with a token
/// from another publisher class.
pub(crate) trait ApplyValidatedMetadataCommandPublisher:
    MetadataCommandPublisher + apply_validated_publisher_token_sealed::Sealed
{
}

macro_rules! define_metadata_command_publisher_token {
    ($id:ident, SnapshotSensitive) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $id {
            _private: (),
        }

        impl $id {
            pub(crate) const fn __from_registry_marker() -> Self {
                Self { _private: () }
            }
        }

        impl super::metadata_command_publisher_token_sealed::Sealed for $id {}
        impl super::MetadataCommandPublisher for $id {}
        impl super::snapshot_sensitive_publisher_token_sealed::Sealed for $id {}
        impl super::SnapshotSensitiveMetadataCommandPublisher for $id {}
    };
    ($id:ident, AllocatorCleanup) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $id {
            _private: (),
        }

        impl $id {
            pub(crate) const fn __from_registry_marker() -> Self {
                Self { _private: () }
            }
        }

        impl super::metadata_command_publisher_token_sealed::Sealed for $id {}
        impl super::MetadataCommandPublisher for $id {}
        impl super::allocator_cleanup_publisher_token_sealed::Sealed for $id {}
        impl super::AllocatorCleanupMetadataCommandPublisher for $id {}
    };
    ($id:ident, TerminalSessionRetry) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $id {
            _private: (),
        }

        impl $id {
            pub(crate) const fn __from_registry_marker() -> Self {
                Self { _private: () }
            }
        }

        impl super::metadata_command_publisher_token_sealed::Sealed for $id {}
        impl super::MetadataCommandPublisher for $id {}
        impl super::terminal_session_retry_publisher_token_sealed::Sealed for $id {}
        impl super::TerminalSessionRetryMetadataCommandPublisher for $id {}
    };
    ($id:ident, MatchingOutcomeRetry) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $id {
            _private: (),
        }

        impl $id {
            pub(crate) const fn __from_registry_marker() -> Self {
                Self { _private: () }
            }
        }

        impl super::metadata_command_publisher_token_sealed::Sealed for $id {}
        impl super::MetadataCommandPublisher for $id {}
        impl super::matching_outcome_retry_publisher_token_sealed::Sealed for $id {}
        impl super::MatchingOutcomeRetryMetadataCommandPublisher for $id {}
    };
    ($id:ident, ApplyValidated) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) struct $id {
            _private: (),
        }

        impl $id {
            pub(crate) const fn __from_registry_marker() -> Self {
                Self { _private: () }
            }
        }

        impl super::metadata_command_publisher_token_sealed::Sealed for $id {}
        impl super::MetadataCommandPublisher for $id {}
        impl super::apply_validated_publisher_token_sealed::Sealed for $id {}
        impl super::ApplyValidatedMetadataCommandPublisher for $id {}
    };
}

macro_rules! define_metadata_command_publishers {
    (
        $(
            $id:ident => ($canonical_name:literal, $command_kind:literal, $class:ident)
        ),+ $(,)?
    ) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub(crate) enum MetadataCommandPublisherId {
            $($id),+
        }

        impl MetadataCommandPublisherId {
            pub(crate) const ALL: &'static [Self] = &[$(Self::$id),+];

            pub(crate) const fn descriptor(self) -> MetadataCommandPublisherDescriptor {
                match self {
                    $(
                        Self::$id => MetadataCommandPublisherDescriptor {
                            canonical_name: $canonical_name,
                            command_kind: $command_kind,
                            class: MetadataCommandPublisherClass::$class,
                        },
                    )+
                }
            }
        }

        pub(crate) mod publisher {
            $(define_metadata_command_publisher_token!($id, $class);)+
        }
    };
}

define_metadata_command_publishers! {
    CreateBucket => (
        "create_bucket_with_config_and_load_info_with_route_validation",
        "CreateBucket",
        ApplyValidated
    ),
    BeginBucketDelete => (
        "begin_bucket_delete_if_current_with_route_validation",
        "MarkBucketDeleting",
        SnapshotSensitive
    ),
    DeleteBucketFromActingSet => (
        "delete_bucket_from_acting_set",
        "DeleteFinalizedBucket",
        SnapshotSensitive
    ),
    PutBucketVersioning => (
        "put_bucket_versioning_with_route_validation",
        "PutBucketVersioning",
        SnapshotSensitive
    ),
    PutBucketAcl => (
        "put_bucket_acl_with_route_validation",
        "PutBucketAcl",
        SnapshotSensitive
    ),
    PutBucketProperty => (
        "put_bucket_property_command_with_route_validation",
        "PutBucketProperty",
        SnapshotSensitive
    ),
    PutBucketSubresource => (
        "put_bucket_subresource_command_with_route_validation",
        "PutBucketSubresource",
        SnapshotSensitive
    ),
    ReservePutObjectGeneration => (
        "reserve_put_object_generation_with_route_validation",
        "ReserveObjectGeneration",
        AllocatorCleanup
    ),
    ReserveNextObjectVersion => (
        "reserve_next_object_version",
        "ReserveObjectVersion",
        AllocatorCleanup
    ),
    ReleaseObjectGenerationReservationCommandRequired => (
        "release_object_generation_reservation_command_required",
        "ReleaseObjectGeneration",
        AllocatorCleanup
    ),
    ReleaseObjectGenerationReservation => (
        "release_object_generation_reservation",
        "ReleaseObjectGeneration",
        AllocatorCleanup
    ),
    CommitDirectPutObjectFromPayloadShards => (
        "commit_direct_put_object_from_payload_shards_with_route_validation",
        "CommitDirectPutObject",
        SnapshotSensitive
    ),
    CreatePutObjectStreamSessionRecordUnderReservation => (
        "create_put_object_stream_session_record_under_reservation",
        "CreateStreamUpload",
        SnapshotSensitive
    ),
    CommitStreamSegmentAppend => (
        "commit_stream_segment_append",
        "AppendStreamSegment",
        ApplyValidated
    ),
    AbortStreamUploadSession => (
        "abort_stream_upload_session",
        "AbortStreamUpload",
        TerminalSessionRetry
    ),
    PutObjectMetadataIf => (
        "put_object_metadata_if_with_route_validation",
        "PutObjectMetadata",
        SnapshotSensitive
    ),
    DeleteSpecificObjectVersionIf => (
        "delete_specific_object_version_if_with_route_validation",
        "DeleteObjectVersion",
        SnapshotSensitive
    ),
    DeleteCurrentObjectIf => (
        "delete_current_object_if_with_route_validation",
        "DeleteObjectVersion",
        SnapshotSensitive
    ),
    InsertCurrentDeleteMarkerIf => (
        "insert_current_delete_marker_if_with_route_validation",
        "InsertDeleteMarker",
        SnapshotSensitive
    ),
    ExpireCurrentObjectIfDue => (
        "expire_current_object_if_due_raw",
        "DeleteObjectVersion/InsertDeleteMarker",
        SnapshotSensitive
    ),
    DeleteNoncurrentLiveVersionsIfDue => (
        "delete_noncurrent_live_versions_if_due_raw",
        "DeleteObjectVersion",
        SnapshotSensitive
    ),
    DeleteExpiredDeleteMarkerIfDue => (
        "delete_expired_delete_marker_if_due_raw",
        "DeleteObjectVersion",
        SnapshotSensitive
    ),
    ReclaimObjectPayloadIfUnleased => (
        "reclaim_object_payload_if_unleased",
        "DeleteObjectPayloadReclaim",
        SnapshotSensitive
    ),
    CreatePutObjectStreamSession => (
        "create_put_object_stream_session_with_route_validation",
        "CreateStreamUpload",
        SnapshotSensitive
    ),
    FinalizePutObjectStream => (
        "finalize_put_object_stream_with_route_validation",
        "CommitDirectPutObject",
        TerminalSessionRetry
    ),
    CreateMultipartUpload => (
        "create_multipart_upload_inner_with_route_validation",
        "CreateMultipartUpload",
        SnapshotSensitive
    ),
    CreateUploadPartStreamSession => (
        "create_upload_part_stream_session_with_route_validation",
        "CreateStreamUpload",
        SnapshotSensitive
    ),
    EstablishMultipartCompletionBarrier => (
        "establish_multipart_completion_barrier_inner",
        "AdvanceMultipartCompletionBarrier",
        AllocatorCleanup
    ),
    CompleteMultipartUploadCommitSerialized => (
        "complete_multipart_upload_commit_serialized_with_route_validation",
        "CommitMultipartObject",
        MatchingOutcomeRetry
    ),
    FinalizeUploadPartStream => (
        "finalize_upload_part_stream_with_route_validation",
        "CommitStreamPart",
        TerminalSessionRetry
    ),
    AbortMultipartUploadLocked => (
        "abort_multipart_upload_locked",
        "AbortMultipartUpload",
        TerminalSessionRetry
    ),
    AbortAuthorizedMultipartUploadLocked => (
        "abort_authorized_multipart_upload_locked",
        "AbortMultipartUpload",
        TerminalSessionRetry
    ),
}

/// Mark a production entry point as the owner of one registered publisher ID.
///
/// The boundary check mechanically pairs these markers with discovered raw
/// pending-slot installation calls, requires markers beside typed install
/// calls, and rejects unregistered or dead entries.
macro_rules! metadata_command_publisher {
    ($id:ident) => {{
        const _: (
            &'static [crate::metadata_command::MetadataCommandPublisherId],
            crate::metadata_command::MetadataCommandPublisherDescriptor,
        ) = (
            crate::metadata_command::MetadataCommandPublisherId::ALL,
            crate::metadata_command::MetadataCommandPublisherId::$id.descriptor(),
        );
        crate::metadata_command::publisher::$id::__from_registry_marker()
    }};
}

pub(crate) use metadata_command_publisher;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct MetadataCommandLogIndex(NonZeroU64);

impl MetadataCommandLogIndex {
    pub(crate) fn new(value: u64) -> Option<Self> {
        NonZeroU64::new(value).map(Self)
    }

    pub(crate) fn get(self) -> u64 {
        self.0.get()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataCommandAcceptance {
    Apply,
    AlreadyApplied,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataCommandLogEntryKind {
    Applied,
    Abandoned { original_command_checksum: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCommandLogEntryHeader {
    id: MetadataCommandId,
    kind: MetadataCommandLogEntryKind,
    command_kind_name: Option<&'static str>,
}

impl MetadataCommandLogEntryHeader {
    pub(crate) fn id(self) -> MetadataCommandId {
        self.id
    }

    pub(crate) fn kind(self) -> MetadataCommandLogEntryKind {
        self.kind
    }

    pub(crate) fn command_kind_name(self) -> Option<&'static str> {
        self.command_kind_name
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCommandReplicaState {
    pub(crate) cluster_epoch: ClusterEpoch,
    pub(crate) applied_log_index: u64,
    pub(crate) applied_log_hash: MetadataCommandLogHash,
    pub(crate) state_digest: CanonicalStateDigest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PendingMetadataCommandInspection {
    Absent,
    Present {
        command: Box<MetadataCommandEnvelope>,
        publication_started: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCommandLogHashRangeEntry {
    pub(crate) log_index: u64,
    pub(crate) previous_log_hash: MetadataCommandLogHash,
    pub(crate) log_hash: MetadataCommandLogHash,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MetadataCommandLogRangeEntry {
    pub(crate) log_index: u64,
    pub(crate) previous_log_hash: MetadataCommandLogHash,
    pub(crate) log_hash: MetadataCommandLogHash,
    pub(crate) pre_state_digest: Option<CanonicalStateDigest>,
    pub(crate) post_state_digest: Option<CanonicalStateDigest>,
    pub(crate) kind: MetadataCommandLogRangeEntryKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MetadataCommandLogRangeEntryKind {
    Applied(Box<MetadataCommandEnvelope>),
    Abandoned { original_command_checksum: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MetadataTransferCommand {
    pub(crate) command: MetadataCommandEnvelope,
    pub(crate) pre_state_digest: CanonicalStateDigest,
    pub(crate) post_state_digest: CanonicalStateDigest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MetadataCommandId {
    cluster_epoch: ClusterEpoch,
    pg_id: PgId,
    log_index: MetadataCommandLogIndex,
}

impl MetadataCommandId {
    pub(crate) fn new(
        cluster_epoch: ClusterEpoch,
        pg_id: PgId,
        log_index: MetadataCommandLogIndex,
    ) -> Self {
        Self {
            cluster_epoch,
            pg_id,
            log_index,
        }
    }

    pub(crate) fn cluster_epoch(self) -> ClusterEpoch {
        self.cluster_epoch
    }

    pub(crate) fn pg_id(self) -> PgId {
        self.pg_id
    }

    pub(crate) fn log_index(self) -> MetadataCommandLogIndex {
        self.log_index
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketRecord {
    pub(crate) name: BucketName,
    pub(crate) owner_principal: String,
    pub(crate) owner_canonical_id: CanonicalUserId,
    pub(crate) created_at: u64,
    pub(crate) region: u16,
    pub(crate) state: BucketState,
    pub(crate) versioning: BucketVersioningState,
    pub(crate) object_lock: BucketObjectLockConfig,
    pub(crate) acl_grants: AclGrants,
    pub(crate) public_read: bool,
    pub(crate) public_write: bool,
    pub(crate) public_access_block: Option<PublicAccessBlockConfig>,
    pub(crate) ownership_controls: Option<BucketOwnershipControls>,
    pub(crate) bucket_policy_public: bool,
    pub(crate) bucket_policy_generation: u64,
    pub(crate) bucket_lifecycle_generation: u64,
    pub(crate) bucket_execution_generation: u64,
    pub(crate) bucket_incarnation_generation: u64,
    pub(crate) multipart_upload_id_key: MultipartUploadIdKey,
    /// Fixed-size synchronization state advanced before each object-PG multipart commit.
    /// It does not identify or retain completed uploads.
    pub(crate) multipart_completion_barrier_sequence: u64,
    pub(crate) bucket_abac_enabled: bool,
    pub(crate) encryption: BucketEncryptionConfig,
}

impl BucketRecord {
    pub(crate) fn from_create_config(
        config: &CreateBucketConfig<'_>,
        created_at_millis: u64,
        bucket_execution_generation: u64,
    ) -> Result<Self, String> {
        let name = BucketName::try_from(config.name.to_string())
            .map_err(|reason| format!("invalid bucket name in create bucket command: {reason}"))?;
        let multipart_upload_id_key = MultipartUploadIdKey::generate()?;
        Ok(Self {
            name,
            owner_principal: config.owner_principal.to_string(),
            owner_canonical_id: config.owner_canonical_id.clone(),
            created_at: created_at_millis,
            region: 0,
            state: BucketState::Active,
            versioning: config.versioning,
            object_lock: config.object_lock,
            acl_grants: config.acl_grants.clone(),
            public_read: config.public_read,
            public_write: config.public_write,
            // S3 creates every new bucket with all four controls enabled.
            // Publish them with the bucket, before any object can be written.
            public_access_block: Some(PublicAccessBlockConfig {
                block_public_acls: true,
                ignore_public_acls: true,
                block_public_policy: true,
                restrict_public_buckets: true,
            }),
            ownership_controls: Some(config.ownership_controls),
            bucket_policy_public: false,
            bucket_policy_generation: 0,
            bucket_lifecycle_generation: 0,
            bucket_execution_generation,
            bucket_incarnation_generation: bucket_execution_generation,
            multipart_upload_id_key,
            multipart_completion_barrier_sequence: 0,
            bucket_abac_enabled: false,
            encryption: BucketEncryptionConfig {
                default_encryption: None,
                sse_c_blocked: true,
            },
        })
    }

    pub(crate) fn matches_create_config(&self, config: &CreateBucketConfig<'_>) -> bool {
        self.name.as_str() == config.name
            && self.owner_principal == config.owner_principal
            && self.owner_canonical_id == *config.owner_canonical_id
            && self.acl_grants == *config.acl_grants
            && self.public_read == config.public_read
            && self.public_write == config.public_write
            && self.versioning == config.versioning
            && self.object_lock == config.object_lock
            && self.ownership_controls == Some(config.ownership_controls)
    }

    pub(crate) fn with_execution_generation(mut self, generation: u64) -> Self {
        self.bucket_execution_generation = generation;
        self
    }

    pub(crate) fn command_metadata_projection(self) -> Self {
        self
    }

    pub(crate) fn command_metadata_eq(&self, other: &Self) -> bool {
        self.clone().command_metadata_projection() == other.clone().command_metadata_projection()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateBucketCommand {
    bucket: BucketRecord,
}

impl CreateBucketCommand {
    pub(crate) fn from_config(
        _authority: crate::node_runtime::CreateBucketCommandBuildAuthority,
        config: &CreateBucketConfig<'_>,
        created_at_millis: u64,
        bucket_execution_generation: u64,
    ) -> Result<Self, String> {
        Ok(Self {
            bucket: BucketRecord::from_create_config(
                config,
                created_at_millis,
                bucket_execution_generation,
            )?,
        })
    }

    #[cfg(test)]
    pub(crate) fn from_config_for_test(
        config: &CreateBucketConfig<'_>,
        created_at_millis: u64,
        bucket_execution_generation: u64,
    ) -> Result<Self, String> {
        Self::from_config(
            crate::node_runtime::CreateBucketCommandBuildAuthority::new_for_test(),
            config,
            created_at_millis,
            bucket_execution_generation,
        )
    }

    #[cfg(test)]
    pub(crate) fn from_config_with_fixed_upload_id_key_for_test(
        config: &CreateBucketConfig<'_>,
        created_at_millis: u64,
        bucket_execution_generation: u64,
    ) -> Result<Self, String> {
        let mut command =
            Self::from_config_for_test(config, created_at_millis, bucket_execution_generation)?;
        command.bucket.multipart_upload_id_key =
            MultipartUploadIdKey::from_bytes([0x42; MULTIPART_UPLOAD_ID_KEY_LEN]);
        Ok(command)
    }

    pub(crate) fn bucket(&self) -> &BucketRecord {
        &self.bucket
    }

    pub(crate) fn matches_create_config(&self, config: &CreateBucketConfig<'_>) -> bool {
        self.bucket.matches_create_config(config)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MetadataCommandPayload {
    CreateBucket(CreateBucketCommand),
    PutBucketVersioning(PutBucketVersioningCommand),
    PutBucketAcl(PutBucketAclCommand),
    PutBucketProperty(PutBucketPropertyCommand),
    PutBucketSubresource(PutBucketSubresourceCommand),
    MarkBucketDeleting(MarkBucketDeletingCommand),
    DeleteFinalizedBucket(DeleteFinalizedBucketCommand),
    ReserveObjectGeneration(ReserveObjectGenerationCommand),
    ReleaseObjectGeneration(ReleaseObjectGenerationCommand),
    ReserveObjectVersion(ReserveObjectVersionCommand),
    CommitDirectPutObject(Box<CommitDirectPutObjectCommand>),
    CommitMultipartObject(Box<CommitMultipartObjectCommand>),
    DeleteObjectVersion(Box<DeleteObjectVersionCommand>),
    InsertDeleteMarker(InsertDeleteMarkerCommand),
    PutObjectMetadata(Box<PutObjectMetadataCommand>),
    CreateStreamUpload(Box<CreateStreamUploadCommand>),
    AppendStreamSegment(Box<AppendStreamSegmentCommand>),
    AbortStreamUpload(Box<AbortStreamUploadCommand>),
    CommitStreamPart(Box<CommitStreamPartCommand>),
    CreateMultipartUpload(Box<CreateMultipartUploadCommand>),
    AbortMultipartUpload(Box<AbortMultipartUploadCommand>),
    DeleteObjectPayloadReclaim(Box<DeleteObjectPayloadReclaimCommand>),
    AdvanceMultipartCompletionBarrier(AdvanceMultipartCompletionBarrierCommand),
}

/// What successful application does with a command-carried bucket reservation.
/// This is command classification, not evidence that a durable release happened.
/// In particular, retaining a proof for a stream does not renew its lease.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MetadataCommandReservationDisposition<'a> {
    NoCommandProof,
    ReleaseOnApply(&'a BucketWriteReservationProof),
    RetainForStream(&'a BucketWriteReservationProof),
    ReleaseStreamCreationOnApply(&'a BucketWriteReservationProof),
}

impl MetadataCommandPayload {
    pub(crate) fn kind_name(&self) -> &'static str {
        metadata_command_payload_kind_name(self.kind_id())
            .expect("every metadata command payload kind must have a diagnostic name")
    }

    fn kind_id(&self) -> u16 {
        match self {
            Self::CreateBucket(_) => METADATA_COMMAND_CREATE_BUCKET,
            Self::PutBucketVersioning(_) => METADATA_COMMAND_PUT_BUCKET_VERSIONING,
            Self::PutBucketAcl(_) => METADATA_COMMAND_PUT_BUCKET_ACL,
            Self::PutBucketProperty(_) => METADATA_COMMAND_PUT_BUCKET_PROPERTY,
            Self::PutBucketSubresource(_) => METADATA_COMMAND_PUT_BUCKET_SUBRESOURCE,
            Self::MarkBucketDeleting(_) => METADATA_COMMAND_MARK_BUCKET_DELETING,
            Self::DeleteFinalizedBucket(_) => METADATA_COMMAND_DELETE_FINALIZED_BUCKET,
            Self::ReserveObjectGeneration(_) => METADATA_COMMAND_RESERVE_OBJECT_GENERATION,
            Self::ReleaseObjectGeneration(_) => METADATA_COMMAND_RELEASE_OBJECT_GENERATION,
            Self::ReserveObjectVersion(_) => METADATA_COMMAND_RESERVE_OBJECT_VERSION,
            Self::CommitDirectPutObject(_) => METADATA_COMMAND_COMMIT_DIRECT_PUT_OBJECT,
            Self::CommitMultipartObject(_) => METADATA_COMMAND_COMMIT_MULTIPART_OBJECT,
            Self::DeleteObjectVersion(_) => METADATA_COMMAND_DELETE_OBJECT_VERSION,
            Self::InsertDeleteMarker(_) => METADATA_COMMAND_INSERT_DELETE_MARKER,
            Self::PutObjectMetadata(_) => METADATA_COMMAND_PUT_OBJECT_METADATA,
            Self::CreateStreamUpload(_) => METADATA_COMMAND_CREATE_STREAM_UPLOAD,
            Self::AppendStreamSegment(_) => METADATA_COMMAND_APPEND_STREAM_SEGMENT,
            Self::AbortStreamUpload(_) => METADATA_COMMAND_ABORT_STREAM_UPLOAD,
            Self::CommitStreamPart(_) => METADATA_COMMAND_COMMIT_STREAM_PART,
            Self::CreateMultipartUpload(_) => METADATA_COMMAND_CREATE_MULTIPART_UPLOAD,
            Self::AbortMultipartUpload(_) => METADATA_COMMAND_ABORT_MULTIPART_UPLOAD,
            Self::DeleteObjectPayloadReclaim(_) => METADATA_COMMAND_DELETE_OBJECT_PAYLOAD_RECLAIM,
            Self::AdvanceMultipartCompletionBarrier(_) => {
                METADATA_COMMAND_ADVANCE_MULTIPART_COMPLETION_BARRIER
            }
        }
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        match self {
            Self::CreateBucket(create) => &create.bucket.name,
            Self::PutBucketVersioning(versioning) => versioning.bucket_name(),
            Self::PutBucketAcl(acl) => acl.bucket_name(),
            Self::PutBucketProperty(property) => property.bucket_name(),
            Self::PutBucketSubresource(subresource) => &subresource.name,
            Self::MarkBucketDeleting(mark) => mark.bucket_name(),
            Self::DeleteFinalizedBucket(delete) => &delete.bucket,
            Self::ReserveObjectGeneration(reservation) => &reservation.bucket,
            Self::ReleaseObjectGeneration(release) => &release.bucket,
            Self::ReserveObjectVersion(reservation) => &reservation.bucket,
            Self::CommitDirectPutObject(commit) => &commit.object.bucket,
            Self::CommitMultipartObject(commit) => &commit.object.bucket,
            Self::DeleteObjectVersion(delete) => &delete.bucket,
            Self::InsertDeleteMarker(insert) => &insert.bucket,
            Self::PutObjectMetadata(metadata) => &metadata.object.bucket,
            Self::CreateStreamUpload(create) => &create.session.bucket,
            Self::AppendStreamSegment(append) => &append.bucket,
            Self::AbortStreamUpload(abort) => &abort.bucket,
            Self::CommitStreamPart(commit) => &commit.bucket,
            Self::CreateMultipartUpload(create) => &create.upload.bucket,
            Self::AbortMultipartUpload(abort) => &abort.bucket,
            Self::DeleteObjectPayloadReclaim(reclaim) => &reclaim.bucket,
            Self::AdvanceMultipartCompletionBarrier(advance) => &advance.bucket,
        }
    }

    pub(crate) fn is_bucket_control_pending_slot_payload(&self) -> bool {
        matches!(
            self,
            Self::PutBucketVersioning(_)
                | Self::PutBucketAcl(_)
                | Self::PutBucketProperty(_)
                | Self::PutBucketSubresource(_)
        )
    }

    /// A terminal log entry proves metadata application. These commands
    /// additionally need their pending envelope for exact physical cleanup.
    pub(crate) fn has_applied_payload_cleanup(&self) -> bool {
        match self {
            Self::ReleaseObjectGeneration(release) => release.staging.is_some(),
            Self::AbortStreamUpload(abort) => {
                !abort.staged_segments.is_empty() || abort.prepared_segment.is_some()
            }
            Self::AbortMultipartUpload(abort) => {
                !abort.cleanup.streaming_segments.is_empty()
                    || !abort.cleanup.stream_upload_segments.is_empty()
                    || !abort.cleanup.prepared_segments.is_empty()
            }
            Self::CommitStreamPart(commit) => !commit.displaced_segments.is_empty(),
            Self::CommitMultipartObject(commit) => {
                !commit.omitted_streaming_segments.is_empty()
                    || !commit.stream_upload_segments.is_empty()
                    || !commit.prepared_segments.is_empty()
            }
            _ => false,
        }
    }

    pub(crate) fn primary_bucket_write_reservation_proof(
        &self,
    ) -> Option<&BucketWriteReservationProof> {
        match self.bucket_write_reservation_disposition() {
            MetadataCommandReservationDisposition::ReleaseOnApply(proof)
            | MetadataCommandReservationDisposition::RetainForStream(proof) => Some(proof),
            MetadataCommandReservationDisposition::NoCommandProof
            | MetadataCommandReservationDisposition::ReleaseStreamCreationOnApply(_) => None,
        }
    }

    /// Keep release timing separate from proof presence and route retention.
    /// New command variants must choose a disposition explicitly.
    pub(crate) fn bucket_write_reservation_disposition(
        &self,
    ) -> MetadataCommandReservationDisposition<'_> {
        use MetadataCommandReservationDisposition::{
            NoCommandProof, ReleaseOnApply, ReleaseStreamCreationOnApply, RetainForStream,
        };
        match self {
            Self::CommitDirectPutObject(commit) => ReleaseOnApply(&commit.bucket_write_reservation),
            Self::CommitMultipartObject(commit) => ReleaseOnApply(&commit.bucket_write_reservation),
            Self::CreateStreamUpload(create) => match create.session.target {
                StreamUploadTarget::PutObject => RetainForStream(&create.bucket_write_reservation),
                StreamUploadTarget::UploadPart { .. } => {
                    ReleaseOnApply(&create.bucket_write_reservation)
                }
            },
            Self::CommitStreamPart(commit) => ReleaseOnApply(&commit.bucket_write_reservation),
            Self::PutObjectMetadata(update) => ReleaseOnApply(&update.bucket_write_reservation),
            Self::DeleteObjectVersion(delete) => ReleaseOnApply(&delete.bucket_write_reservation),
            Self::InsertDeleteMarker(marker) => ReleaseOnApply(&marker.bucket_write_reservation),
            Self::CreateMultipartUpload(create) => {
                ReleaseOnApply(create.bucket_write_reservation())
            }
            Self::AbortMultipartUpload(abort) => ReleaseOnApply(&abort.bucket_write_reservation),
            Self::AbortStreamUpload(abort) => match &abort.stream_create_bucket_write_reservation {
                Some(proof) => ReleaseStreamCreationOnApply(proof),
                None => NoCommandProof,
            },
            // Deliberately destructure every field: adding the planned Direct PUT
            // owner proof must force review of its release timing, even though the
            // command variant itself does not change.
            Self::ReserveObjectGeneration(ReserveObjectGenerationCommand {
                bucket: _,
                key: _,
                reservation_id: _,
                generation_id: _,
                created_at_millis: _,
                direct_put_staging: _,
            }) => NoCommandProof,
            Self::CreateBucket(_)
            | Self::PutBucketVersioning(_)
            | Self::PutBucketAcl(_)
            | Self::PutBucketProperty(_)
            | Self::PutBucketSubresource(_)
            | Self::MarkBucketDeleting(_)
            | Self::DeleteFinalizedBucket(_)
            | Self::ReleaseObjectGeneration(_)
            | Self::ReserveObjectVersion(_)
            | Self::AppendStreamSegment(_)
            | Self::DeleteObjectPayloadReclaim(_)
            | Self::AdvanceMultipartCompletionBarrier(_) => NoCommandProof,
        }
    }

    /// Durable cross-PG resources that may still need cleanup while this command is pending.
    pub(crate) fn bucket_write_reservation_route_dependencies(
        &self,
    ) -> impl Iterator<Item = &BucketWriteReservationProof> {
        let proof = match self.bucket_write_reservation_disposition() {
            MetadataCommandReservationDisposition::NoCommandProof => None,
            MetadataCommandReservationDisposition::ReleaseOnApply(proof)
            | MetadataCommandReservationDisposition::RetainForStream(proof)
            | MetadataCommandReservationDisposition::ReleaseStreamCreationOnApply(proof) => {
                Some(proof)
            }
        };
        proof.into_iter()
    }

    /// Physical cleanup can outlive the manifest or session rows removed by
    /// apply. Keep every placed data route until the pending command retires.
    pub(crate) fn pending_payload_cleanup_route_dependencies(&self) -> Vec<(ClusterEpoch, PgId)> {
        let mut routes = Vec::new();
        let mut add = |epoch, pg_id| routes.push((epoch, PgId::new(pg_id)));
        match self {
            Self::ReleaseObjectGeneration(release) => {
                if let Some(staging) = release.staging {
                    add(staging.placement_cluster_epoch, staging.data_pg_id);
                }
            }
            Self::AbortStreamUpload(abort) => {
                for segment in &abort.staged_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
                if let Some(prepared) = abort.prepared_segment {
                    add(prepared.placement_cluster_epoch, prepared.data_pg_id);
                }
            }
            Self::AbortMultipartUpload(abort) => {
                for segment in &abort.cleanup.streaming_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
                for segment in &abort.cleanup.stream_upload_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
                for (_, prepared) in &abort.cleanup.prepared_segments {
                    add(prepared.placement_cluster_epoch, prepared.data_pg_id);
                }
            }
            Self::CommitStreamPart(commit) => {
                for segment in &commit.displaced_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
            }
            Self::CommitMultipartObject(commit) => {
                for segment in &commit.omitted_streaming_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
                for segment in &commit.stream_upload_segments {
                    add(segment.placement_cluster_epoch, segment.data_pg_id);
                }
                for (_, prepared) in &commit.prepared_segments {
                    add(prepared.placement_cluster_epoch, prepared.data_pg_id);
                }
            }
            Self::DeleteObjectPayloadReclaim(reclaim) => match &reclaim.payload {
                ObjectPayloadReclaimCommand::Segments(record) => {
                    for segment in &record.segments {
                        add(segment.placement_cluster_epoch, segment.data_pg_id);
                    }
                }
                ObjectPayloadReclaimCommand::Multipart(record) => {
                    for part in &record.parts {
                        for segment in &part.segments {
                            add(segment.placement_cluster_epoch, segment.data_pg_id);
                        }
                    }
                }
            },
            _ => {}
        }
        let reclaim = match self {
            Self::CommitDirectPutObject(command) => command.stale_payload.as_ref(),
            Self::CommitMultipartObject(command) => command.stale_payload.as_ref(),
            Self::InsertDeleteMarker(command) => command.stale_payload.as_ref(),
            Self::DeleteObjectVersion(command) => match &command.target {
                DeleteObjectVersionTarget::Live { payload, .. } => Some(payload),
                DeleteObjectVersionTarget::DeleteMarker { .. } => None,
            },
            _ => None,
        };
        if let Some(reclaim) = reclaim {
            match reclaim {
                ObjectPayloadReclaimCommand::Segments(record) => {
                    for segment in &record.segments {
                        routes.push((
                            segment.placement_cluster_epoch,
                            PgId::new(segment.data_pg_id),
                        ));
                    }
                }
                ObjectPayloadReclaimCommand::Multipart(record) => {
                    for part in &record.parts {
                        for segment in &part.segments {
                            routes.push((
                                segment.placement_cluster_epoch,
                                PgId::new(segment.data_pg_id),
                            ));
                        }
                    }
                }
            }
        }
        routes.sort_unstable();
        routes.dedup();
        routes
    }

    pub(crate) fn is_ordinary_pending_slot_reissue_of(&self, source: &Self) -> bool {
        if self.kind_id() != source.kind_id() || self.bucket_name() != source.bucket_name() {
            return false;
        }
        if self == source {
            return true;
        }
        match (self, source) {
            (Self::CommitMultipartObject(replacement), Self::CommitMultipartObject(source)) => {
                replacement.is_reservation_takeover_reissue_of(source)
            }
            _ => false,
        }
    }

    pub(crate) fn stream_upload_no_such_upload_subject(&self) -> Option<(&SessionId, &UploadId)> {
        match self {
            Self::CreateStreamUpload(create) => match &create.session.target {
                StreamUploadTarget::UploadPart { upload_id, .. } => {
                    Some((&create.session.session_id, upload_id))
                }
                StreamUploadTarget::PutObject => None,
            },
            Self::AppendStreamSegment(append) => match &append.target {
                StreamUploadTarget::UploadPart { upload_id, .. } => {
                    Some((&append.segment.session_id, upload_id))
                }
                StreamUploadTarget::PutObject => None,
            },
            Self::CommitStreamPart(commit) => Some((&commit.session_id, &commit.upload.upload_id)),
            _ => None,
        }
    }

    pub(crate) fn stream_upload_terminal_session_subject(&self) -> Option<(&SessionId, &UploadId)> {
        match self {
            Self::AppendStreamSegment(append) => match &append.target {
                StreamUploadTarget::UploadPart { upload_id, .. } => {
                    Some((&append.segment.session_id, upload_id))
                }
                StreamUploadTarget::PutObject => None,
            },
            Self::CommitStreamPart(commit) => Some((&commit.session_id, &commit.upload.upload_id)),
            _ => None,
        }
    }

    pub(crate) fn validate_terminal_generation_owner(&self) -> Result<(), crate::StoreError> {
        if let Self::CommitDirectPutObject(commit) = self {
            commit.generation_owner()?;
        }
        Ok(())
    }

    pub(crate) fn abandoned_recovery_follow_up(&self) -> Result<Option<Self>, crate::StoreError> {
        let release = match self {
            Self::CommitDirectPutObject(commit)
                if commit.generation_owner()? == PutObjectGenerationOwner::Standalone =>
            {
                let mut release = ReleaseObjectGenerationCommand::new(
                    commit.object.bucket.clone(),
                    commit.object.key.clone(),
                    commit.generation_reservation_id.clone(),
                );
                release.staging = commit.staging;
                release
            }
            // Stream creation reserves its generation atomically with the
            // session. Abandoning its terminal command must leave that ownership
            // intact for ordinary stream abort/expiry cleanup, not detach the
            // generation via the Direct PUT derivative. Abandoning creation
            // applied neither resource and likewise cannot release another owner.
            _ => return Ok(None),
        };
        Ok(Some(Self::ReleaseObjectGeneration(release)))
    }

    pub(crate) fn is_authorized_recovery_derivative_of(&self, source: &Self) -> bool {
        match source.abandoned_recovery_follow_up() {
            Ok(follow_up) => self == source || follow_up.as_ref() == Some(self),
            Err(_) => false,
        }
    }
}

fn metadata_command_payload_kind_name(kind_id: u16) -> Option<&'static str> {
    match kind_id {
        METADATA_COMMAND_CREATE_BUCKET => Some("CreateBucket"),
        METADATA_COMMAND_PUT_BUCKET_VERSIONING => Some("PutBucketVersioning"),
        METADATA_COMMAND_PUT_BUCKET_ACL => Some("PutBucketAcl"),
        METADATA_COMMAND_PUT_BUCKET_PROPERTY => Some("PutBucketProperty"),
        METADATA_COMMAND_PUT_BUCKET_SUBRESOURCE => Some("PutBucketSubresource"),
        METADATA_COMMAND_MARK_BUCKET_DELETING => Some("MarkBucketDeleting"),
        METADATA_COMMAND_DELETE_FINALIZED_BUCKET => Some("DeleteFinalizedBucket"),
        METADATA_COMMAND_RESERVE_OBJECT_GENERATION => Some("ReserveObjectGeneration"),
        METADATA_COMMAND_RELEASE_OBJECT_GENERATION => Some("ReleaseObjectGeneration"),
        METADATA_COMMAND_RESERVE_OBJECT_VERSION => Some("ReserveObjectVersion"),
        METADATA_COMMAND_COMMIT_DIRECT_PUT_OBJECT => Some("CommitDirectPutObject"),
        METADATA_COMMAND_COMMIT_MULTIPART_OBJECT => Some("CommitMultipartObject"),
        METADATA_COMMAND_DELETE_OBJECT_VERSION => Some("DeleteObjectVersion"),
        METADATA_COMMAND_INSERT_DELETE_MARKER => Some("InsertDeleteMarker"),
        METADATA_COMMAND_PUT_OBJECT_METADATA => Some("PutObjectMetadata"),
        METADATA_COMMAND_CREATE_STREAM_UPLOAD => Some("CreateStreamUpload"),
        METADATA_COMMAND_APPEND_STREAM_SEGMENT => Some("AppendStreamSegment"),
        METADATA_COMMAND_ABORT_STREAM_UPLOAD => Some("AbortStreamUpload"),
        METADATA_COMMAND_COMMIT_STREAM_PART => Some("CommitStreamPart"),
        METADATA_COMMAND_CREATE_MULTIPART_UPLOAD => Some("CreateMultipartUpload"),
        METADATA_COMMAND_ABORT_MULTIPART_UPLOAD => Some("AbortMultipartUpload"),
        METADATA_COMMAND_DELETE_OBJECT_PAYLOAD_RECLAIM => Some("DeleteObjectPayloadReclaim"),
        METADATA_COMMAND_ADVANCE_MULTIPART_COMPLETION_BARRIER => {
            Some("AdvanceMultipartCompletionBarrier")
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MarkBucketDeletingCommand {
    pub(crate) bucket: BucketRecord,
}

impl MarkBucketDeletingCommand {
    pub(crate) fn from_bucket(mut bucket: BucketRecord) -> Self {
        bucket.state = BucketState::Deleting;
        bucket = bucket.command_metadata_projection();
        Self { bucket }
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        &self.bucket.name
    }

    pub(crate) fn matches_request(&self, bucket: &BucketName) -> bool {
        self.bucket.name == *bucket && self.bucket.state == BucketState::Deleting
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteFinalizedBucketCommand {
    pub(crate) bucket: BucketName,
    pub(crate) bucket_execution_generation: u64,
    pub(crate) bucket_incarnation_generation: u64,
}

impl DeleteFinalizedBucketCommand {
    pub(crate) fn new(
        bucket: BucketName,
        bucket_execution_generation: u64,
        bucket_incarnation_generation: u64,
    ) -> Self {
        Self {
            bucket,
            bucket_execution_generation,
            bucket_incarnation_generation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutBucketVersioningCommand {
    pub(crate) bucket: BucketRecord,
}

impl PutBucketVersioningCommand {
    pub(crate) fn from_bucket(mut bucket: BucketRecord, state: BucketVersioningState) -> Self {
        bucket.versioning = state;
        bucket = bucket.command_metadata_projection();
        Self { bucket }
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        &self.bucket.name
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        state: BucketVersioningState,
    ) -> bool {
        self.bucket.name == *bucket && self.bucket.versioning == state
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutBucketAclCommand {
    pub(crate) bucket: BucketRecord,
}

impl PutBucketAclCommand {
    pub(crate) fn from_bucket(
        mut bucket: BucketRecord,
        acl_grants: AclGrants,
        summary: BucketAclSummary,
    ) -> Self {
        bucket.acl_grants = acl_grants;
        bucket.public_read = summary.public_read;
        bucket.public_write = summary.public_write;
        bucket = bucket.command_metadata_projection();
        Self { bucket }
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        &self.bucket.name
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        acl_grants: &AclGrants,
        summary: BucketAclSummary,
    ) -> bool {
        self.bucket.name == *bucket
            && self.bucket.acl_grants == *acl_grants
            && self.bucket.public_read == summary.public_read
            && self.bucket.public_write == summary.public_write
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutBucketPropertyCommand {
    pub(crate) bucket: BucketRecord,
    pub(crate) effect: BucketPropertyEffect,
}

impl PutBucketPropertyCommand {
    pub(crate) fn from_bucket_and_mutation(
        mut bucket: BucketRecord,
        mutation: BucketPropertyMutation,
    ) -> Self {
        let effect = mutation.effect();
        mutation.apply_to_bucket(&mut bucket);
        bucket = bucket.command_metadata_projection();
        Self { bucket, effect }
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        &self.bucket.name
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        mutation: &BucketPropertyMutation,
    ) -> bool {
        if self.bucket.name != *bucket || self.effect != mutation.effect() {
            return false;
        }
        match mutation {
            BucketPropertyMutation::ObjectLock(config) => self.bucket.object_lock == *config,
            BucketPropertyMutation::Encryption(config) => self.bucket.encryption == *config,
            BucketPropertyMutation::PublicAccessBlock(config) => {
                self.bucket.public_access_block == *config
            }
            BucketPropertyMutation::OwnershipControls(config) => {
                self.bucket.ownership_controls == *config
            }
            BucketPropertyMutation::AbacEnabled(enabled) => {
                self.bucket.bucket_abac_enabled == *enabled
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BucketPropertyMutation {
    ObjectLock(BucketObjectLockConfig),
    Encryption(BucketEncryptionConfig),
    PublicAccessBlock(Option<PublicAccessBlockConfig>),
    OwnershipControls(Option<BucketOwnershipControls>),
    AbacEnabled(bool),
}

impl BucketPropertyMutation {
    pub(crate) fn effect(&self) -> BucketPropertyEffect {
        match self {
            Self::ObjectLock(_) => BucketPropertyEffect::ObjectLock,
            Self::Encryption(_) => BucketPropertyEffect::Encryption,
            Self::PublicAccessBlock(_) => BucketPropertyEffect::PublicAccessBlock,
            Self::OwnershipControls(_) => BucketPropertyEffect::OwnershipControls,
            Self::AbacEnabled(_) => BucketPropertyEffect::AbacEnabled,
        }
    }

    pub(crate) fn apply_to_bucket(self, bucket: &mut BucketRecord) {
        match self {
            Self::ObjectLock(config) => {
                bucket.object_lock = config;
            }
            Self::Encryption(config) => {
                bucket.encryption = config;
            }
            Self::PublicAccessBlock(config) => {
                bucket.public_access_block = config;
            }
            Self::OwnershipControls(config) => {
                bucket.ownership_controls = config;
            }
            Self::AbacEnabled(enabled) => {
                bucket.bucket_abac_enabled = enabled;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum BucketPropertyEffect {
    ObjectLock = 0,
    Encryption = 1,
    PublicAccessBlock = 2,
    OwnershipControls = 3,
    AbacEnabled = 4,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutBucketSubresourceCommand {
    pub(crate) name: BucketName,
    pub(crate) mutation: BucketSubresourceMutation,
    pub(crate) bucket_execution_generation: u64,
}

/// Proof that the pending command and requested mutation compete on tags for
/// the same live bucket generation. Only command comparison can construct it.
#[derive(Debug)]
pub(crate) struct BucketTagConflictProof(());

impl BucketTagConflictProof {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

impl PutBucketSubresourceCommand {
    pub(crate) fn new(
        name: BucketName,
        mutation: BucketSubresourceMutation,
        bucket_execution_generation: u64,
    ) -> Self {
        Self {
            name,
            mutation,
            bucket_execution_generation,
        }
    }

    pub(crate) fn matches_mutation(
        &self,
        bucket: &BucketName,
        mutation: &BucketSubresourceMutation,
    ) -> bool {
        self.name == *bucket && self.mutation == *mutation
    }

    pub(crate) fn conflicting_tags_with(
        &self,
        bucket: &BucketName,
        mutation: &BucketSubresourceMutation,
        current_execution_generation: u64,
    ) -> Option<BucketTagConflictProof> {
        if self.name == *bucket
            && self.bucket_execution_generation == current_execution_generation
            && matches!(
                (mutation, &self.mutation),
                (
                    BucketSubresourceMutation::PutTagging(_),
                    BucketSubresourceMutation::PutTagging(_)
                )
            )
            && self.mutation != *mutation
        {
            Some(BucketTagConflictProof(()))
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BucketSubresourceMutation {
    PutCors(String),
    PutTagging(SerializedBucketTagSet),
    PutPolicy { body: String, is_public: bool },
    PutLifecycle(String),
    Delete { kind: BucketSubresourceKind },
}

impl BucketSubresourceMutation {
    pub(crate) fn from_put_request(request: PutBucketSubresource<'_>) -> Result<Self, String> {
        match (request.kind(), request.aux()) {
            (BucketSubresourceKind::Cors, BucketSubresourceAux::None) => {
                Ok(Self::PutCors(request.body().to_owned()))
            }
            (BucketSubresourceKind::Tagging, BucketSubresourceAux::None) => {
                SerializedBucketTagSet::from_current_storage(request.body().to_owned())
                    .map(Self::PutTagging)
                    .map_err(|error| error.to_string())
            }
            (BucketSubresourceKind::Policy, BucketSubresourceAux::Policy { is_public }) => {
                Ok(Self::PutPolicy {
                    body: request.body().to_owned(),
                    is_public,
                })
            }
            (BucketSubresourceKind::Lifecycle, BucketSubresourceAux::None) => {
                Ok(Self::PutLifecycle(request.body().to_owned()))
            }
            (kind, aux) => Err(format!("{kind:?} does not support aux {aux:?}")),
        }
    }

    #[must_use]
    pub(crate) const fn kind(&self) -> BucketSubresourceKind {
        match self {
            Self::PutCors(_) => BucketSubresourceKind::Cors,
            Self::PutTagging(_) => BucketSubresourceKind::Tagging,
            Self::PutPolicy { .. } => BucketSubresourceKind::Policy,
            Self::PutLifecycle(_) => BucketSubresourceKind::Lifecycle,
            Self::Delete { kind } => *kind,
        }
    }

    #[must_use]
    pub(crate) fn put_body(&self) -> Option<&str> {
        match self {
            Self::PutCors(body) | Self::PutLifecycle(body) | Self::PutPolicy { body, .. } => {
                Some(body)
            }
            Self::PutTagging(tags) => Some(tags.as_str()),
            Self::Delete { .. } => None,
        }
    }

    #[must_use]
    pub(crate) const fn aux(&self) -> BucketSubresourceAux {
        match self {
            Self::PutPolicy { is_public, .. } => BucketSubresourceAux::Policy {
                is_public: *is_public,
            },
            Self::PutCors(_)
            | Self::PutTagging(_)
            | Self::PutLifecycle(_)
            | Self::Delete { .. } => BucketSubresourceAux::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReserveObjectGenerationCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) reservation_id: SessionId,
    pub(crate) generation_id: GenerationId,
    pub(crate) created_at_millis: u64,
    pub(crate) direct_put_staging: Option<DirectPutStaging>,
}

/// The one payload slot issued with a standalone generation reservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirectPutStaging {
    pub(crate) placement: crate::types::StreamSegmentPreparation,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjectGenerationReservationSnapshot {
    pub(crate) generation_id: GenerationId,
    pub(crate) staging: Option<DirectPutStaging>,
}

pub(crate) type DirectPutStagingPage = Vec<(SessionId, DirectPutStaging)>;

impl DirectPutStaging {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = self.placement.encode().to_vec();
        encode_bucket_write_reservation_proof(&mut bytes, &self.bucket_write_reservation);
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut decoder = MetadataCommandLogEntryDecoder::new(bytes);
        let staging = decoder.read_direct_put_staging()?;
        if decoder.offset != bytes.len() {
            return Err("trailing direct PUT staging data".into());
        }
        Ok(staging)
    }
}

impl ReserveObjectGenerationCommand {
    pub(crate) fn new(
        bucket: BucketName,
        key: ObjectKey,
        reservation_id: SessionId,
        generation_id: GenerationId,
        created_at_millis: u64,
    ) -> Self {
        Self {
            bucket,
            key,
            reservation_id,
            generation_id,
            created_at_millis,
            direct_put_staging: None,
        }
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> bool {
        self.bucket == *bucket && self.key == *key && self.reservation_id == *reservation_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReleaseObjectGenerationCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) reservation_id: SessionId,
    pub(crate) staging: Option<crate::types::StreamSegmentPreparation>,
}

impl ReleaseObjectGenerationCommand {
    pub(crate) fn new(bucket: BucketName, key: ObjectKey, reservation_id: SessionId) -> Self {
        Self {
            bucket,
            key,
            reservation_id,
            staging: None,
        }
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> bool {
        self.bucket == *bucket && self.key == *key && self.reservation_id == *reservation_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReserveObjectVersionCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) version_id: VersionId,
}

impl ReserveObjectVersionCommand {
    pub(crate) fn new(bucket: BucketName, key: ObjectKey, version_id: VersionId) -> Self {
        Self {
            bucket,
            key,
            version_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitDirectPutObjectCommand {
    pub(crate) object: PutLiveObjectReq,
    pub(crate) segments: Vec<ObjectSegmentRecord>,
    pub(crate) generation_reservation_id: SessionId,
    pub(crate) write_sequence: u64,
    pub(crate) last_modified_millis: u64,
    pub(crate) stale_payload: Option<ObjectPayloadReclaimCommand>,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) staging: Option<crate::types::StreamSegmentPreparation>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutObjectGenerationOwner {
    Standalone,
    Stream,
}

impl CommitDirectPutObjectCommand {
    pub(crate) fn generation_owner(&self) -> Result<PutObjectGenerationOwner, crate::StoreError> {
        match self.bucket_write_reservation.operation_kind.as_str() {
            PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND => {
                Ok(PutObjectGenerationOwner::Standalone)
            }
            PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND => {
                Ok(PutObjectGenerationOwner::Stream)
            }
            _ => Err(crate::StoreError::RouteCapabilitySubjectMismatch {
                operation: "put-object-terminal-generation-owner",
            }),
        }
    }

    pub(crate) fn matches_stream_session(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
    ) -> bool {
        self.object.bucket == *bucket
            && self.object.key == *key
            && self.generation_reservation_id == *session_id
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
        generation_id: GenerationId,
    ) -> bool {
        self.object.bucket == *bucket
            && self.object.key == *key
            && self.generation_reservation_id == *reservation_id
            && self.object.generation_id == generation_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitMultipartObjectCommand {
    pub(crate) upload_id: UploadId,
    pub(crate) completion_fingerprint: MultipartCompletionFingerprint,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) object: PutLiveObjectReq,
    pub(crate) parts: Vec<ObjectPartRecord>,
    pub(crate) selected_streaming_segments: Vec<MultipartPartSegmentRecord>,
    pub(crate) omitted_parts: Vec<MultipartPartRecord>,
    pub(crate) omitted_streaming_segments: Vec<MultipartPartSegmentRecord>,
    pub(crate) stream_uploads: Vec<TerminalStreamCleanupRecord>,
    pub(crate) stream_upload_segments: Vec<StreamUploadSegmentRecord>,
    pub(crate) published_segment_cutoff: Option<u64>,
    pub(crate) prepared_segments: Vec<(SessionId, crate::types::StreamSegmentPreparation)>,
    pub(crate) write_sequence: u64,
    pub(crate) last_modified_millis: u64,
    pub(crate) stale_payload: Option<ObjectPayloadReclaimCommand>,
}

impl CommitMultipartObjectCommand {
    fn is_reservation_takeover_reissue_of(&self, source: &Self) -> bool {
        let replacement_proof = &self.bucket_write_reservation;
        let source_proof = &source.bucket_write_reservation;
        replacement_proof.bucket == source_proof.bucket
            && replacement_proof.cluster_epoch == source_proof.cluster_epoch
            && replacement_proof.bucket_execution_generation
                == source_proof.bucket_execution_generation
            && replacement_proof.bucket_incarnation_generation
                == source_proof.bucket_incarnation_generation
            && replacement_proof.operation_kind == source_proof.operation_kind
            && replacement_proof.target_context == source_proof.target_context
            && self.upload_id == source.upload_id
            && self.completion_fingerprint == source.completion_fingerprint
            && self.object == source.object
            && self.parts == source.parts
            && self.selected_streaming_segments == source.selected_streaming_segments
            && self.omitted_parts == source.omitted_parts
            && self.omitted_streaming_segments == source.omitted_streaming_segments
            && self.stream_uploads == source.stream_uploads
            && self.stream_upload_segments == source.stream_upload_segments
            && self.published_segment_cutoff == source.published_segment_cutoff
            && self.prepared_segments == source.prepared_segments
            && self.write_sequence == source.write_sequence
            && self.last_modified_millis == source.last_modified_millis
            && self.stale_payload == source.stale_payload
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        upload_id: &UploadId,
        generation_id: GenerationId,
        completion_fingerprint: MultipartCompletionFingerprint,
        parts: &[MultipartPartRecord],
    ) -> bool {
        self.object.bucket == *bucket
            && self.object.key == *key
            && self.upload_id == *upload_id
            && self.object.generation_id == generation_id
            && self.completion_fingerprint == completion_fingerprint
            && self
                .parts
                .iter()
                .zip(parts.iter())
                .all(|(stored, requested)| {
                    stored.part_number == requested.part_number
                        && stored.size == requested.size
                        && stored.etag == requested.etag
                        && stored.etag_kind == requested.etag_kind
                        && stored.part_vid == requested.part_vid
                        && stored.ec_k == requested.ec_k
                        && stored.ec_m == requested.ec_m
                        && stored.checksum == requested.checksum
                })
            && self.parts.len() == parts.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObjectPayloadReclaimCommand {
    Segments(ObjectSegmentsReclaimRecord),
    Multipart(MultipartReclaimRecord),
}

impl ObjectPayloadReclaimCommand {
    pub(crate) fn kind(&self) -> ObjectPayloadReclaimKind {
        match self {
            Self::Segments(_) => ObjectPayloadReclaimKind::ObjectSegments,
            Self::Multipart(_) => ObjectPayloadReclaimKind::Multipart,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjectPayloadReclaimClaimProof {
    pub(crate) bucket_incarnation_generation: u64,
    pub(crate) reclaim_kind: ObjectPayloadReclaimKind,
    pub(crate) claim_id: String,
    pub(crate) owner_token: String,
    pub(crate) cluster_epoch: ClusterEpoch,
}

impl From<&ObjectPayloadReclaimClaimRecord> for ObjectPayloadReclaimClaimProof {
    fn from(claim: &ObjectPayloadReclaimClaimRecord) -> Self {
        Self {
            bucket_incarnation_generation: claim.bucket_incarnation_generation,
            reclaim_kind: claim.reclaim_kind,
            claim_id: claim.claim_id.clone(),
            owner_token: claim.owner_token.clone(),
            cluster_epoch: claim.cluster_epoch,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteObjectPayloadReclaimCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) generation_id: GenerationId,
    pub(crate) payload: ObjectPayloadReclaimCommand,
    pub(crate) reclaim_claim: ObjectPayloadReclaimClaimProof,
}

impl DeleteObjectPayloadReclaimCommand {
    pub(crate) fn new(
        bucket: BucketName,
        key: ObjectKey,
        generation_id: GenerationId,
        payload: ObjectPayloadReclaimCommand,
        reclaim_claim: ObjectPayloadReclaimClaimProof,
    ) -> Self {
        Self {
            bucket,
            key,
            generation_id,
            payload,
            reclaim_claim,
        }
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        generation_id: GenerationId,
    ) -> bool {
        self.bucket == *bucket && self.key == *key && self.generation_id == generation_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeleteObjectVersionTarget {
    DeleteMarker {
        write_sequence: u64,
    },
    Live {
        generation_id: GenerationId,
        layout: ObjectLayout,
        payload: ObjectPayloadReclaimCommand,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteObjectVersionMode {
    Current,
    Specific,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteObjectVersionCommand {
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) version_id: VersionId,
    pub(crate) mode: DeleteObjectVersionMode,
    pub(crate) target: DeleteObjectVersionTarget,
}

impl DeleteObjectVersionCommand {
    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        version_id: VersionId,
    ) -> bool {
        self.bucket == *bucket && self.key == *key && self.version_id == version_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InsertDeleteMarkerCommand {
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) version_id: VersionId,
    pub(crate) owner: OwnerIdentity,
    pub(crate) write_sequence: u64,
    pub(crate) last_modified_millis: u64,
    pub(crate) stale_payload: Option<ObjectPayloadReclaimCommand>,
}

impl InsertDeleteMarkerCommand {
    pub(crate) fn matches_request(&self, bucket: &BucketName, key: &ObjectKey) -> bool {
        self.bucket == *bucket && self.key == *key
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PutObjectMetadataMutation {
    PutTags(SerializedTagSet),
    DeleteTags,
    PutRetention(ObjectRetention),
    PutLegalHold(StoredLegalHoldStatus),
    PutAcl {
        acl_grants: AclGrants,
        public_read: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutObjectMetadataCommand {
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) object: LiveObjectRecord,
}

impl PutObjectMetadataCommand {
    pub(crate) fn from_live_object_and_mutation(
        mut object: LiveObjectRecord,
        mutation: PutObjectMetadataMutation,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        match mutation {
            PutObjectMetadataMutation::PutTags(tags) => {
                object.tags = Some(tags);
            }
            PutObjectMetadataMutation::DeleteTags => {
                object.tags = None;
            }
            PutObjectMetadataMutation::PutRetention(retention) => {
                object.object_lock.retention = Some(retention);
            }
            PutObjectMetadataMutation::PutLegalHold(legal_hold) => {
                object.object_lock.legal_hold = legal_hold;
            }
            PutObjectMetadataMutation::PutAcl {
                acl_grants,
                public_read,
            } => {
                object.acl_grants = acl_grants;
                object.public_read = public_read;
            }
        }
        Self {
            bucket_write_reservation,
            object,
        }
    }

    pub(crate) fn matches_object(&self, object: &LiveObjectRecord) -> bool {
        self.object == *object
    }

    /// The checked request and a pending command differ solely in their tag
    /// post-image. Other mismatches cannot prove a tagging conflict.
    pub(crate) fn conflicting_tags_with(&self, other: &Self) -> Option<ObjectTagConflictProof> {
        if self.bucket_write_reservation != other.bucket_write_reservation
            || self.object.tags == other.object.tags
        {
            return None;
        }
        let mut without_tag_difference = self.object.clone();
        without_tag_difference.tags = other.object.tags.clone();
        (without_tag_difference == other.object).then_some(ObjectTagConflictProof(()))
    }
}

/// Proof that a pending object command and the checked request differ only in
/// their tag post-image. Its constructor stays with command comparison.
#[derive(Debug)]
pub(crate) struct ObjectTagConflictProof(());

impl ObjectTagConflictProof {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketWriteReservationProof {
    pub(crate) bucket: BucketName,
    pub(crate) reservation_id: String,
    pub(crate) owner_token: String,
    pub(crate) cluster_epoch: ClusterEpoch,
    pub(crate) bucket_execution_generation: u64,
    pub(crate) bucket_incarnation_generation: u64,
    pub(crate) operation_kind: String,
    pub(crate) created_at: u64,
    pub(crate) lease_deadline: u64,
    pub(crate) target_context: Option<String>,
}

pub(crate) const COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND: &str =
    "complete-multipart-upload";
pub(crate) const ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND: &str =
    "abort-multipart-upload";
pub(crate) const CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND: &str =
    "create-multipart-upload";
pub(crate) const PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND: &str =
    "put-object-direct-commit";
pub(crate) const PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND: &str =
    "put-object-stream-create";
pub(crate) const UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND: &str =
    "upload-part-stream-create";
pub(crate) const UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND: &str =
    "upload-part-stream-finalize";
pub(crate) const PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND: &str = "put-object-metadata";
pub(crate) const DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND: &str = "delete-current-object";
pub(crate) const DELETE_OBJECT_VERSION_BUCKET_WRITE_OPERATION_KIND: &str = "delete-object-version";
pub(crate) const INSERT_DELETE_MARKER_BUCKET_WRITE_OPERATION_KIND: &str = "insert-delete-marker";

pub(crate) fn is_stream_create_bucket_write_operation_kind(operation_kind: &str) -> bool {
    matches!(
        operation_kind,
        PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            | UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
    )
}

impl From<&BucketWriteReservationRecord> for BucketWriteReservationProof {
    fn from(record: &BucketWriteReservationRecord) -> Self {
        Self {
            bucket: record.bucket.clone(),
            reservation_id: record.reservation_id.clone(),
            owner_token: record.owner_token.clone(),
            cluster_epoch: record.cluster_epoch,
            bucket_execution_generation: record.bucket_execution_generation,
            bucket_incarnation_generation: record.bucket_incarnation_generation,
            operation_kind: record.operation_kind.clone(),
            created_at: record.created_at,
            lease_deadline: record.lease_deadline,
            target_context: record.target_context.clone(),
        }
    }
}

impl BucketWriteReservationProof {
    pub(crate) fn matches_exact_mutation_subject(
        &self,
        cluster_epoch: ClusterEpoch,
        bucket: &BucketName,
        operation_kind: &str,
        target_context: Option<&str>,
    ) -> bool {
        self.bucket == *bucket
            && self.cluster_epoch == cluster_epoch
            && self.operation_kind == operation_kind
            && self.target_context.as_deref() == target_context
    }

    pub(crate) fn has_same_stable_identity(&self, other: &Self) -> bool {
        // lease_deadline is renewable state. Every other field identifies the
        // reservation and its authorized mutation target.
        self.bucket == other.bucket
            && self.reservation_id == other.reservation_id
            && self.owner_token == other.owner_token
            && self.cluster_epoch == other.cluster_epoch
            && self.bucket_execution_generation == other.bucket_execution_generation
            && self.bucket_incarnation_generation == other.bucket_incarnation_generation
            && self.operation_kind == other.operation_kind
            && self.created_at == other.created_at
            && self.target_context == other.target_context
    }

    pub(crate) fn matches_record(&self, record: &BucketWriteReservationRecord) -> bool {
        // The lease deadline is mutable heartbeat state, not stable proof
        // identity. Callers that need freshness validate the deadline
        // separately after matching the stable reservation fields.
        self.bucket == record.bucket
            && self.reservation_id == record.reservation_id
            && self.owner_token == record.owner_token
            && self.cluster_epoch == record.cluster_epoch
            && self.bucket_execution_generation == record.bucket_execution_generation
            && self.bucket_incarnation_generation == record.bucket_incarnation_generation
            && self.operation_kind == record.operation_kind
            && self.created_at == record.created_at
            && self.target_context == record.target_context
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamAllocationIssuer {
    pub(crate) node_id: crate::NodeId,
    pub(crate) lifetime: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateStreamUploadCommand {
    pub(crate) session: StreamUploadCommandRecord,
    pub(crate) payload_generation: GenerationId,
    pub(crate) initial_next_segment_vid: GenerationId,
    pub(crate) cleanup_after: Option<u64>,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
    pub(crate) allocation_issuer: StreamAllocationIssuer,
}

impl CreateStreamUploadCommand {
    pub(crate) fn matches_request(&self, request: &CreateStreamUploadReq) -> bool {
        self.session.session_id == request.session_id
            && self.session.bucket == request.bucket
            && self.session.key == request.key
            && self.session.target == request.target
            && self.session.state == StreamUploadState::InProgress
            && self.session.encryption == request.encryption
            && self.initial_next_segment_vid == GenerationId::MIN
    }

    #[cfg(test)]
    pub(crate) fn from_request_with_bucket_write_reservation(
        request: CreateStreamUploadReq,
        created_at_millis: u64,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self::from_request_with_bucket_write_reservation_and_cleanup_deadline(
            request,
            GenerationId::MIN,
            created_at_millis,
            None,
            bucket_write_reservation,
        )
    }

    /// Protocol/store fixtures may describe a stream whose issuer is no longer
    /// present. Tests that prepare new segments must use the actual primary builder.
    #[cfg(test)]
    pub(crate) fn from_request_with_bucket_write_reservation_and_cleanup_deadline(
        request: CreateStreamUploadReq,
        payload_generation: GenerationId,
        created_at_millis: u64,
        cleanup_after: Option<u64>,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self::from_request_with_bucket_write_reservation_and_cleanup_deadline_and_issuer(
            request,
            payload_generation,
            created_at_millis,
            cleanup_after,
            bucket_write_reservation,
            StreamAllocationIssuer {
                node_id: crate::NodeId::new(0),
                lifetime: [0xA1; 16],
            },
        )
    }

    pub(crate) fn from_request_with_bucket_write_reservation_and_cleanup_deadline_and_issuer(
        request: CreateStreamUploadReq,
        payload_generation: GenerationId,
        created_at_millis: u64,
        cleanup_after: Option<u64>,
        bucket_write_reservation: BucketWriteReservationProof,
        allocation_issuer: StreamAllocationIssuer,
    ) -> Self {
        Self {
            allocation_issuer,
            payload_generation,
            session: StreamUploadCommandRecord {
                session_id: request.session_id,
                bucket: request.bucket,
                key: request.key,
                target: request.target,
                state: StreamUploadState::InProgress,
                created_at: created_at_millis,
                bucket_incarnation_generation: bucket_write_reservation
                    .bucket_incarnation_generation,
                encryption: request.encryption,
            },
            initial_next_segment_vid: GenerationId::MIN,
            cleanup_after,
            bucket_write_reservation,
        }
    }
}

/// Authorized by the existing stream session; PutObject sessions carry their bucket write proof on the session row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppendStreamSegmentCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) target: StreamUploadTarget,
    pub(crate) segment: StreamUploadSegmentRecord,
    pub(crate) publication_cutoff: Option<u64>,
}

/// Authorized by the existing stream session; the optional proof releases a PutObject stream-create reservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AbortStreamUploadCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) session_id: SessionId,
    pub(crate) staged_segments: Vec<StreamUploadSegmentRecord>,
    pub(crate) prepared_segment: Option<crate::types::StreamSegmentPreparation>,
    pub(crate) published_segment_cutoff: Option<u64>,
    pub(crate) stream_create_bucket_write_reservation: Option<BucketWriteReservationProof>,
}

impl AbortStreamUploadCommand {
    pub(crate) fn revokes_stream_shard_writes(&self) -> bool {
        self.prepared_segment.is_some() || self.published_segment_cutoff.is_some()
    }

    pub(crate) fn matches_session(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
    ) -> bool {
        self.bucket == *bucket && self.key == *key && self.session_id == *session_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitStreamPartCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) session_id: SessionId,
    pub(crate) upload: MultipartUploadRecord,
    pub(crate) part: MultipartPartRecord,
    pub(crate) segments: Vec<MultipartPartSegmentRecord>,
    pub(crate) existing_part: Option<MultipartPartRecord>,
    pub(crate) displaced_segments: Vec<MultipartPartSegmentRecord>,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
}

impl CommitStreamPartCommand {
    pub(crate) fn has_consistent_subject(&self) -> bool {
        self.upload.bucket == self.bucket
            && self.upload.key == self.key
            && self.upload.state == crate::UploadState::InProgress
            && self.part.upload_id == self.upload.upload_id
            && self.segments.iter().all(|segment| {
                segment.bucket == self.bucket
                    && segment.key == self.key
                    && segment.upload_id == self.upload.upload_id
                    && segment.part_number == self.part.part_number
            })
            && self.existing_part.as_ref().is_none_or(|part| {
                part.upload_id == self.upload.upload_id && part.part_number == self.part.part_number
            })
            && self.displaced_segments.iter().all(|segment| {
                segment.bucket == self.bucket
                    && segment.key == self.key
                    && segment.upload_id == self.upload.upload_id
                    && segment.part_number == self.part.part_number
            })
    }

    pub(crate) fn matches_request(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        upload_id: &UploadId,
        session_id: &SessionId,
        part_number: u32,
    ) -> bool {
        self.bucket == *bucket
            && self.key == *key
            && self.upload.upload_id == *upload_id
            && self.session_id == *session_id
            && self.part.part_number == part_number
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateMultipartUploadCommand {
    upload: MultipartUploadRecord,
    bucket_write_reservation: BucketWriteReservationProof,
}

impl CreateMultipartUploadCommand {
    pub(crate) fn from_request_with_bucket_write_reservation(
        _authority: crate::node_runtime::CreateMultipartUploadCommandBuildAuthority,
        request: CreateMultipartUploadReq,
        object_generation_id: GenerationId,
        initiated_object_identity: Option<crate::MultipartObjectIdentity>,
        initiated_at_millis: u64,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self {
            upload: MultipartUploadRecord {
                upload_id: request.upload_id,
                bucket: request.bucket,
                key: request.key,
                initiated_at: initiated_at_millis,
                state: crate::UploadState::InProgress,
                tags: request.tags,
                metadata_blob: request.metadata_blob,
                system_metadata_blob: request.system_metadata_blob,
                initiator: request.initiator,
                owner: request.owner,
                acl_grants: request.acl_grants,
                public_read: request.public_read,
                object_generation_id,
                initiated_object_identity,
                object_lock: request.object_lock,
                checksum: request.checksum,
                encryption: request.encryption,
            },
            bucket_write_reservation,
        }
    }

    pub(crate) fn from_decoded_parts(
        _authority: &crate::node_runtime::MetadataCommandDecodeAuthority,
        upload: MultipartUploadRecord,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self {
            upload,
            bucket_write_reservation,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_request_with_bucket_write_reservation_for_test(
        request: CreateMultipartUploadReq,
        object_generation_id: GenerationId,
        initiated_object_identity: Option<crate::MultipartObjectIdentity>,
        initiated_at_millis: u64,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self::from_request_with_bucket_write_reservation(
            crate::node_runtime::CreateMultipartUploadCommandBuildAuthority::new_for_test(),
            request,
            object_generation_id,
            initiated_object_identity,
            initiated_at_millis,
            bucket_write_reservation,
        )
    }

    #[cfg(test)]
    pub(crate) fn from_parts_for_test(
        upload: MultipartUploadRecord,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Self {
        Self::from_decoded_parts(
            &crate::node_runtime::MetadataCommandDecodeAuthority::new_for_test(),
            upload,
            bucket_write_reservation,
        )
    }

    pub(crate) fn upload(&self) -> &MultipartUploadRecord {
        &self.upload
    }

    pub(crate) fn bucket_write_reservation(&self) -> &BucketWriteReservationProof {
        &self.bucket_write_reservation
    }

    pub(crate) fn with_ordered_upload_id(
        mut self,
        upload_id_key: &crate::MultipartUploadIdKey,
        command_id: MetadataCommandId,
    ) -> Self {
        self.upload.upload_id = upload_id_key.with_listing_position(
            &self.upload.bucket,
            &self.upload.key,
            &self.upload.upload_id,
            command_id.cluster_epoch().get(),
            command_id.log_index().get(),
        );
        self
    }

    #[cfg(test)]
    pub(crate) fn upload_mut_for_test(&mut self) -> &mut MultipartUploadRecord {
        &mut self.upload
    }

    #[cfg(test)]
    pub(crate) fn bucket_write_reservation_mut_for_test(
        &mut self,
    ) -> &mut BucketWriteReservationProof {
        &mut self.bucket_write_reservation
    }

    pub(crate) fn matches_request(&self, request: &CreateMultipartUploadReq) -> bool {
        let upload = &self.upload;
        (upload.upload_id == request.upload_id
            || (crate::MultipartUploadIdKey::listing_position(&request.upload_id) == Some((0, 0))
                && crate::MultipartUploadIdKey::has_same_issuance_identity(
                    &upload.upload_id,
                    &request.upload_id,
                )))
            && upload.bucket == request.bucket
            && upload.key == request.key
            && upload.state == crate::UploadState::InProgress
            && upload.tags == request.tags
            && upload.metadata_blob == request.metadata_blob
            && upload.system_metadata_blob == request.system_metadata_blob
            && upload.initiator == request.initiator
            && upload.owner == request.owner
            && upload.acl_grants == request.acl_grants
            && upload.public_read == request.public_read
            && upload.object_lock == request.object_lock
            && upload.checksum == request.checksum
            && upload.encryption == request.encryption
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AbortMultipartUploadCommand {
    pub(crate) bucket: BucketName,
    pub(crate) key: ObjectKey,
    pub(crate) upload_id: UploadId,
    pub(crate) cleanup: AbortMultipartUploadCleanup,
    pub(crate) bucket_write_reservation: BucketWriteReservationProof,
}

impl AbortMultipartUploadCommand {
    pub(crate) fn has_consistent_subject(&self) -> bool {
        self.cleanup
            .matches_upload_subject(&self.bucket, &self.key, &self.upload_id)
    }
}

/// Bucket-PG barrier authorized by CompleteMultipartUpload's bucket write reservation proof.
///
/// The monotonic sequence makes replicated application idempotent without retaining any
/// per-upload terminal state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AdvanceMultipartCompletionBarrierCommand {
    pub(crate) bucket: BucketName,
    pub(crate) barrier_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MetadataCommandEnvelope {
    id: MetadataCommandId,
    payload: MetadataCommandPayload,
    checksum_crc64: u64,
}

impl MetadataCommandEnvelope {
    pub(crate) fn new(id: MetadataCommandId, payload: MetadataCommandPayload) -> Self {
        let checksum_crc64 = checksum::crc64::checksum(&canonical_command_bytes(id, &payload));
        Self {
            id,
            payload,
            checksum_crc64,
        }
    }

    pub(crate) fn id(&self) -> MetadataCommandId {
        self.id
    }

    pub(crate) fn payload(&self) -> &MetadataCommandPayload {
        &self.payload
    }

    pub(crate) fn bucket_name(&self) -> &BucketName {
        self.payload.bucket_name()
    }

    pub(crate) fn checksum_crc64(&self) -> u64 {
        self.checksum_crc64
    }

    pub(crate) fn command_bytes(&self) -> Vec<u8> {
        canonical_command_bytes(self.id, &self.payload)
    }

    #[cfg(test)]
    pub(crate) fn command_bytes_with_encoding_version_for_test(&self, version: u16) -> Vec<u8> {
        let mut bytes = canonical_command_bytes_with_version(self.id, &self.payload, version);
        // Reconstruct the original nested carriers in pre-v21 specimens.
        if version < 21 {
            for frame in [b"ARGMIN-TAGSET/2\n".as_slice(), b"ARGMIN-ACL-GRANTS/2\n"] {
                for offset in 0..=bytes.len().saturating_sub(frame.len()) {
                    if bytes[offset..].starts_with(frame) {
                        bytes[offset + frame.len() - 2] = b'1';
                    }
                }
            }
        }
        if version < 13 && matches!(self.payload, MetadataCommandPayload::CreateStreamUpload(_)) {
            bytes.truncate(bytes.len() - 20);
        }
        // Test-only reconstruction of frozen pre-v12 evidence. Production has
        // one current writer and rejects older versions before decoding.
        if version < 12 {
            if let MetadataCommandPayload::CreateStreamUpload(create) = &self.payload {
                let mut session = Vec::new();
                encode_stream_upload_command_record(&mut session, &create.session);
                let offset = 4 + METADATA_COMMAND_MAGIC.len() + 2 + 8 + 4 + 8 + 2 + session.len();
                bytes.drain(offset..offset + 8);
            }
        }
        bytes
    }

    pub(crate) fn abandoned_log_bytes(&self) -> Vec<u8> {
        abandoned_command_log_bytes(self.id, self.checksum_crc64)
    }

    pub(crate) fn abandoned_log_checksum_crc64(&self) -> u64 {
        checksum::crc64::checksum(&self.abandoned_log_bytes())
    }

    #[cfg(test)]
    pub(crate) fn canonical_bytes(&self) -> Vec<u8> {
        let mut out = self.command_bytes();
        put_u64(&mut out, self.checksum_crc64);
        out
    }

    pub(crate) fn verify_checksum(&self) -> bool {
        checksum::crc64::checksum(&self.command_bytes()) == self.checksum_crc64
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataCommandRecoveryCertificateError {
    CommandNotDerived,
    SamePayloadHasAbandonedSource,
    FollowUpMissingAbandonedSource,
    FollowUpNotBoundToAbandonedSource,
}

impl std::fmt::Display for MetadataCommandRecoveryCertificateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::CommandNotDerived => {
                "metadata command recovery command is not derived from its authorized source"
            }
            Self::SamePayloadHasAbandonedSource => {
                "same-payload metadata command recovery cannot carry an abandoned source"
            }
            Self::FollowUpMissingAbandonedSource => {
                "metadata command recovery follow-up requires its abandoned source"
            }
            Self::FollowUpNotBoundToAbandonedSource => {
                "metadata command recovery follow-up is not bound to its abandoned reissue"
            }
        })
    }
}

pub(crate) fn validate_metadata_command_recovery_certificate(
    authorized_source: &MetadataCommandEnvelope,
    abandoned_source: Option<&MetadataCommandEnvelope>,
    command: &MetadataCommandEnvelope,
) -> Result<(), MetadataCommandRecoveryCertificateError> {
    if command != authorized_source
        && (command.id().cluster_epoch() != authorized_source.id().cluster_epoch()
            || command.id().pg_id() != authorized_source.id().pg_id()
            || !command
                .payload()
                .is_authorized_recovery_derivative_of(authorized_source.payload())
            || command.id().log_index() <= authorized_source.id().log_index())
    {
        return Err(MetadataCommandRecoveryCertificateError::CommandNotDerived);
    }
    if command.payload() == authorized_source.payload() {
        return match abandoned_source {
            None => Ok(()),
            Some(_) => Err(MetadataCommandRecoveryCertificateError::SamePayloadHasAbandonedSource),
        };
    }
    let Some(abandoned_source) = abandoned_source else {
        return Err(MetadataCommandRecoveryCertificateError::FollowUpMissingAbandonedSource);
    };
    if abandoned_source.id().cluster_epoch() != authorized_source.id().cluster_epoch()
        || abandoned_source.id().pg_id() != authorized_source.id().pg_id()
        || abandoned_source.payload() != authorized_source.payload()
        || abandoned_source.id().log_index() < authorized_source.id().log_index()
        || command.id().log_index() <= abandoned_source.id().log_index()
    {
        return Err(MetadataCommandRecoveryCertificateError::FollowUpNotBoundToAbandonedSource);
    }
    Ok(())
}

pub(crate) fn metadata_command_log_hash(
    cluster_epoch: ClusterEpoch,
    pg_id: PgId,
    log_index: MetadataCommandLogIndex,
    previous_log_hash: u64,
    command_checksum: u64,
) -> MetadataCommandLogHash {
    let mut out = Vec::new();
    put_bytes(&mut out, b"ARGMIN-METADATA-COMMAND-LOG-V1");
    put_u64(&mut out, cluster_epoch.get());
    put_u32(&mut out, pg_id.get());
    put_u64(&mut out, log_index.get());
    put_u64(&mut out, previous_log_hash);
    put_u64(&mut out, command_checksum);
    MetadataCommandLogHash::from_hash_owner(
        checksum::crc64::checksum(&out),
        MetadataCommandLogHashIssuer::new(),
    )
}

pub(crate) fn abandoned_command_log_bytes(id: MetadataCommandId, command_checksum: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_bytes(&mut out, ABANDONED_METADATA_COMMAND_MAGIC);
    put_u16(&mut out, ABANDONED_METADATA_COMMAND_ENCODING_VERSION);
    put_u64(&mut out, id.cluster_epoch().get());
    put_u32(&mut out, id.pg_id().get());
    put_u64(&mut out, id.log_index().get());
    put_u64(&mut out, command_checksum);
    out
}

fn metadata_command_record_format(
    bytes: &[u8],
) -> Result<MetadataCommandRecordFormat, MetadataCommandFormatError> {
    let marker_length_bytes: [u8; 4] = bytes
        .get(..4)
        .ok_or(MetadataCommandFormatError::TruncatedMarkerLength)?
        .try_into()
        .expect("four-byte metadata command marker length");
    let marker_length = u32::from_le_bytes(marker_length_bytes) as usize;
    let marker_end = 4_usize
        .checked_add(marker_length)
        .ok_or(MetadataCommandFormatError::TruncatedMagic)?;
    let marker = bytes
        .get(4..marker_end)
        .ok_or(MetadataCommandFormatError::TruncatedMagic)?;
    let format = if marker == METADATA_COMMAND_MAGIC {
        MetadataCommandRecordFormat::Applied
    } else if marker == ABANDONED_METADATA_COMMAND_MAGIC {
        MetadataCommandRecordFormat::Abandoned
    } else {
        return Err(MetadataCommandFormatError::UnknownMagic);
    };
    let version_end = marker_end
        .checked_add(2)
        .ok_or(MetadataCommandFormatError::TruncatedVersion { format })?;
    let version_bytes: [u8; 2] = bytes
        .get(marker_end..version_end)
        .ok_or(MetadataCommandFormatError::TruncatedVersion { format })?
        .try_into()
        .expect("two-byte metadata command version");
    let version = u16::from_le_bytes(version_bytes);
    let current_version = match format {
        MetadataCommandRecordFormat::Applied => METADATA_COMMAND_ENCODING_VERSION,
        MetadataCommandRecordFormat::Abandoned => ABANDONED_METADATA_COMMAND_ENCODING_VERSION,
    };
    if version != current_version {
        return Err(MetadataCommandFormatError::UnsupportedVersion { format, version });
    }
    Ok(format)
}

pub(crate) fn decode_metadata_command_log_entry_header(
    bytes: &[u8],
) -> Result<MetadataCommandLogEntryHeader, MetadataCommandFormatError> {
    let format = metadata_command_record_format(bytes)?;
    let mut decoder = MetadataCommandLogEntryDecoder::new(bytes);
    decoder.read_bytes()?;
    decoder.read_u16()?;
    let id = decoder.read_command_id()?;
    let (kind, command_kind_name) = match format {
        MetadataCommandRecordFormat::Applied => {
            let payload_kind = decoder.read_u16()?;
            decoder.skip_metadata_command_payload(payload_kind)?;
            (
                MetadataCommandLogEntryKind::Applied,
                metadata_command_payload_kind_name(payload_kind),
            )
        }
        MetadataCommandRecordFormat::Abandoned => {
            let original_command_checksum = decoder.read_u64()?;
            (
                MetadataCommandLogEntryKind::Abandoned {
                    original_command_checksum,
                },
                None,
            )
        }
    };
    if decoder.remaining() != 0 {
        return Err(MetadataCommandFormatError::TrailingData);
    }
    Ok(MetadataCommandLogEntryHeader {
        id,
        kind,
        command_kind_name,
    })
}

fn decode_metadata_command_envelope_inner(
    bytes: &[u8],
) -> Result<MetadataCommandEnvelope, MetadataCommandFormatError> {
    if metadata_command_record_format(bytes)? != MetadataCommandRecordFormat::Applied {
        return Err(MetadataCommandFormatError::ExpectedAppliedCommand);
    }
    let mut decoder = MetadataCommandLogEntryDecoder::new(bytes);
    decoder.read_bytes()?;
    decoder.read_u16()?;
    let id = decoder.read_command_id()?;
    let payload_kind = decoder.read_u16()?;
    let payload = decoder.read_metadata_command_payload(payload_kind)?;
    if decoder.remaining() != 0 {
        return Err(MetadataCommandFormatError::TrailingData);
    }
    let envelope = MetadataCommandEnvelope::new(id, payload);
    if envelope.command_bytes() != bytes {
        return Err(MetadataCommandFormatError::NonCanonical);
    }
    Ok(envelope)
}

/// Validates canonical command bytes without conferring a typed command.
pub(crate) fn validate_metadata_command_envelope_bytes(
    bytes: &[u8],
) -> Result<(), MetadataCommandFormatError> {
    decode_metadata_command_envelope_inner(bytes).map(|_| ())
}

/// Decodes a typed command only for a caller admitted by the node runtime.
pub(crate) fn decode_metadata_command_envelope(
    bytes: &[u8],
    _authority: &crate::node_runtime::MetadataCommandDecodeAuthority,
) -> Result<MetadataCommandEnvelope, MetadataCommandFormatError> {
    decode_metadata_command_envelope_inner(bytes)
}

fn canonical_command_bytes(id: MetadataCommandId, payload: &MetadataCommandPayload) -> Vec<u8> {
    canonical_command_bytes_with_version(id, payload, METADATA_COMMAND_ENCODING_VERSION)
}

fn canonical_command_bytes_with_version(
    id: MetadataCommandId,
    payload: &MetadataCommandPayload,
    encoding_version: u16,
) -> Vec<u8> {
    let mut out = Vec::new();
    put_bytes(&mut out, METADATA_COMMAND_MAGIC);
    put_u16(&mut out, encoding_version);
    put_u64(&mut out, id.cluster_epoch().get());
    put_u32(&mut out, id.pg_id().get());
    put_u64(&mut out, id.log_index().get());
    put_u16(&mut out, payload.kind_id());
    match payload {
        MetadataCommandPayload::CreateBucket(command) => encode_create_bucket(&mut out, command),
        MetadataCommandPayload::PutBucketVersioning(command) => {
            encode_put_bucket_versioning(&mut out, command);
        }
        MetadataCommandPayload::PutBucketAcl(command) => {
            encode_put_bucket_acl(&mut out, command);
        }
        MetadataCommandPayload::PutBucketProperty(command) => {
            encode_put_bucket_property(&mut out, command);
        }
        MetadataCommandPayload::PutBucketSubresource(command) => {
            encode_put_bucket_subresource(&mut out, command);
        }
        MetadataCommandPayload::MarkBucketDeleting(command) => {
            encode_mark_bucket_deleting(&mut out, command);
        }
        MetadataCommandPayload::DeleteFinalizedBucket(command) => {
            encode_delete_finalized_bucket(&mut out, command);
        }
        MetadataCommandPayload::ReserveObjectGeneration(command) => {
            encode_reserve_object_generation(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::ReleaseObjectGeneration(command) => {
            encode_release_object_generation(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::ReserveObjectVersion(command) => {
            encode_reserve_object_version(&mut out, command);
        }
        MetadataCommandPayload::CommitDirectPutObject(command) => {
            encode_commit_direct_put_object(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::CommitMultipartObject(command) => {
            encode_commit_multipart_object(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::DeleteObjectVersion(command) => {
            encode_delete_object_version(&mut out, command);
        }
        MetadataCommandPayload::InsertDeleteMarker(command) => {
            encode_insert_delete_marker(&mut out, command);
        }
        MetadataCommandPayload::PutObjectMetadata(command) => {
            encode_put_object_metadata(&mut out, command);
        }
        MetadataCommandPayload::CreateStreamUpload(command) => {
            encode_create_stream_upload(&mut out, command);
        }
        MetadataCommandPayload::AppendStreamSegment(command) => {
            encode_append_stream_segment(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::AbortStreamUpload(command) => {
            encode_abort_stream_upload(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::CommitStreamPart(command) => {
            encode_commit_stream_part(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::CreateMultipartUpload(command) => {
            encode_create_multipart_upload(&mut out, command);
        }
        MetadataCommandPayload::AbortMultipartUpload(command) => {
            encode_abort_multipart_upload(&mut out, command, encoding_version);
        }
        MetadataCommandPayload::DeleteObjectPayloadReclaim(command) => {
            encode_delete_object_payload_reclaim(&mut out, command);
        }
        MetadataCommandPayload::AdvanceMultipartCompletionBarrier(command) => {
            encode_advance_multipart_completion_barrier(&mut out, command);
        }
    }
    out
}

struct MetadataCommandLogEntryDecoder<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> MetadataCommandLogEntryDecoder<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| "metadata command log entry offset overflowed".to_string())?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| "truncated metadata command log entry".to_string())?;
        self.offset = end;
        Ok(slice)
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.read_u32()? as usize;
        self.read_exact(len)
    }

    fn read_u16(&mut self) -> Result<u16, String> {
        let bytes: [u8; 2] = self
            .read_exact(2)?
            .try_into()
            .expect("read_exact returned two bytes");
        Ok(u16::from_le_bytes(bytes))
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, String> {
        let bytes: [u8; 4] = self
            .read_exact(4)?
            .try_into()
            .expect("read_exact returned four bytes");
        Ok(u32::from_le_bytes(bytes))
    }

    fn read_u64(&mut self) -> Result<u64, String> {
        let bytes: [u8; 8] = self
            .read_exact(8)?
            .try_into()
            .expect("read_exact returned eight bytes");
        Ok(u64::from_le_bytes(bytes))
    }

    fn read_command_id(&mut self) -> Result<MetadataCommandId, String> {
        let cluster_epoch = ClusterEpoch::new(self.read_u64()?)
            .ok_or_else(|| "metadata command log entry stores zero cluster epoch".to_string())?;
        let pg_id = PgId::new(self.read_u32()?);
        let log_index = MetadataCommandLogIndex::new(self.read_u64()?)
            .ok_or_else(|| "metadata command log entry stores zero log index".to_string())?;
        Ok(MetadataCommandId::new(cluster_epoch, pg_id, log_index))
    }

    fn skip_metadata_command_payload(&mut self, kind_id: u16) -> Result<(), String> {
        match kind_id {
            METADATA_COMMAND_CREATE_BUCKET
            | METADATA_COMMAND_PUT_BUCKET_VERSIONING
            | METADATA_COMMAND_PUT_BUCKET_ACL
            | METADATA_COMMAND_MARK_BUCKET_DELETING => self.skip_bucket_record(),
            METADATA_COMMAND_DELETE_FINALIZED_BUCKET => {
                self.skip_str()?;
                self.read_u64()?;
                self.read_u64()?;
                Ok(())
            }
            METADATA_COMMAND_PUT_BUCKET_PROPERTY => {
                self.skip_bucket_record()?;
                self.read_valid_u8("bucket property effect", 0..=4)
            }
            METADATA_COMMAND_PUT_BUCKET_SUBRESOURCE => {
                self.skip_str()?;
                self.skip_bucket_subresource_mutation()?;
                self.read_u64()?;
                Ok(())
            }
            METADATA_COMMAND_RESERVE_OBJECT_GENERATION => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_str()?;
                self.read_nonzero_u64("reserved object generation")?;
                self.read_u64()?;
                self.read_optional(Self::read_direct_put_staging)?;
                Ok(())
            }
            METADATA_COMMAND_RELEASE_OBJECT_GENERATION => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_str()?;
                self.read_stream_segment_preparation()?;
                Ok(())
            }
            METADATA_COMMAND_RESERVE_OBJECT_VERSION => {
                self.skip_str()?;
                self.skip_str()?;
                self.read_u64()?;
                Ok(())
            }
            METADATA_COMMAND_COMMIT_DIRECT_PUT_OBJECT => {
                self.skip_put_live_object()?;
                self.skip_repeated(Self::skip_object_segment)?;
                self.skip_str()?;
                self.read_u64()?;
                self.read_u64()?;
                self.skip_optional_stale_payload()?;
                self.skip_required_bucket_write_reservation_proof()?;
                self.read_stream_segment_preparation()?;
                Ok(())
            }
            METADATA_COMMAND_COMMIT_MULTIPART_OBJECT => {
                self.skip_str()?;
                self.read_bytes()?;
                self.skip_put_live_object()?;
                self.skip_repeated(Self::skip_object_part)?;
                self.skip_repeated(Self::skip_multipart_part_segment)?;
                self.skip_repeated(Self::skip_multipart_part)?;
                self.skip_repeated(Self::skip_multipart_part_segment)?;
                self.skip_repeated(Self::skip_terminal_stream_cleanup)?;
                self.skip_repeated(Self::skip_stream_upload_segment)?;
                self.read_u64()?;
                self.read_u64()?;
                self.skip_optional_stale_payload()?;
                self.skip_required_bucket_write_reservation_proof()?;
                self.read_stream_publication_cutoff()?;
                self.skip_repeated(|decoder| {
                    decoder.skip_str()?;
                    decoder
                        .read_required_stream_segment_preparation()
                        .map(|_| ())
                })
            }
            METADATA_COMMAND_DELETE_OBJECT_VERSION => {
                self.skip_str()?;
                self.skip_str()?;
                self.read_u64()?;
                self.read_valid_u8("delete object mode", 1..=2)?;
                match self.read_u8()? {
                    1 => self.read_u64().map(|_| ()),
                    2 => {
                        self.read_nonzero_u64("deleted object generation")?;
                        self.skip_object_layout()?;
                        self.skip_live_payload_reclaim()
                    }
                    tag => Err(format!("invalid delete object target tag {tag}")),
                }?;
                self.skip_required_bucket_write_reservation_proof()
            }
            METADATA_COMMAND_INSERT_DELETE_MARKER => {
                self.skip_str()?;
                self.skip_str()?;
                self.read_u64()?;
                self.skip_owner_identity()?;
                self.read_u64()?;
                self.read_u64()?;
                self.skip_optional_stale_payload()?;
                self.skip_required_bucket_write_reservation_proof()
            }
            METADATA_COMMAND_PUT_OBJECT_METADATA => {
                self.skip_live_object_record()?;
                self.skip_required_bucket_write_reservation_proof()
            }
            METADATA_COMMAND_CREATE_STREAM_UPLOAD => self.skip_create_stream_upload(),
            METADATA_COMMAND_APPEND_STREAM_SEGMENT => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_stream_upload_target()?;
                self.skip_stream_upload_segment()?;
                self.read_stream_publication_cutoff()?;
                Ok(())
            }
            METADATA_COMMAND_ABORT_STREAM_UPLOAD => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_str()?;
                self.skip_repeated(Self::skip_stream_upload_segment)?;
                self.skip_optional(Self::skip_required_bucket_write_reservation_proof)?;
                self.read_stream_segment_preparation()?;
                self.read_stream_publication_cutoff()?;
                Ok(())
            }
            METADATA_COMMAND_COMMIT_STREAM_PART => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_str()?;
                self.skip_multipart_upload()?;
                self.skip_multipart_part()?;
                self.skip_repeated(Self::skip_multipart_part_segment)?;
                self.skip_optional_multipart_part()?;
                self.skip_repeated(Self::skip_multipart_part_segment)?;
                self.skip_required_bucket_write_reservation_proof()
            }
            METADATA_COMMAND_CREATE_MULTIPART_UPLOAD => {
                self.skip_multipart_upload()?;
                self.skip_required_bucket_write_reservation_proof()
            }
            METADATA_COMMAND_ABORT_MULTIPART_UPLOAD => {
                self.skip_str()?;
                self.skip_str()?;
                self.skip_str()?;
                self.skip_abort_multipart_upload_cleanup()?;
                self.skip_required_bucket_write_reservation_proof()?;
                self.read_stream_publication_cutoff()?;
                self.skip_repeated(|decoder| {
                    decoder.skip_str()?;
                    decoder.read_required_stream_segment_preparation()?;
                    Ok(())
                })
            }
            METADATA_COMMAND_DELETE_OBJECT_PAYLOAD_RECLAIM => {
                self.skip_str()?;
                self.skip_str()?;
                self.read_nonzero_u64("payload reclaim generation")?;
                self.skip_object_payload_reclaim()?;
                self.skip_object_payload_reclaim_claim_proof()
            }
            METADATA_COMMAND_ADVANCE_MULTIPART_COMPLETION_BARRIER => {
                self.skip_str()?;
                self.read_u64()?;
                Ok(())
            }
            _ => Err(format!("unknown metadata command payload kind {kind_id}")),
        }
    }

    fn read_metadata_command_payload(
        &mut self,
        kind_id: u16,
    ) -> Result<MetadataCommandPayload, String> {
        match kind_id {
            METADATA_COMMAND_CREATE_BUCKET => {
                Ok(MetadataCommandPayload::CreateBucket(CreateBucketCommand {
                    bucket: self.read_bucket_record()?,
                }))
            }
            METADATA_COMMAND_PUT_BUCKET_VERSIONING => Ok(
                MetadataCommandPayload::PutBucketVersioning(PutBucketVersioningCommand {
                    bucket: self.read_bucket_record()?,
                }),
            ),
            METADATA_COMMAND_PUT_BUCKET_ACL => {
                Ok(MetadataCommandPayload::PutBucketAcl(PutBucketAclCommand {
                    bucket: self.read_bucket_record()?,
                }))
            }
            METADATA_COMMAND_PUT_BUCKET_PROPERTY => {
                let bucket = self.read_bucket_record()?;
                let effect = match self.read_u8()? {
                    0 => BucketPropertyEffect::ObjectLock,
                    1 => BucketPropertyEffect::Encryption,
                    2 => BucketPropertyEffect::PublicAccessBlock,
                    3 => BucketPropertyEffect::OwnershipControls,
                    4 => BucketPropertyEffect::AbacEnabled,
                    effect => return Err(format!("invalid bucket property effect {effect}")),
                };
                Ok(MetadataCommandPayload::PutBucketProperty(
                    PutBucketPropertyCommand { bucket, effect },
                ))
            }
            METADATA_COMMAND_PUT_BUCKET_SUBRESOURCE => Ok(
                MetadataCommandPayload::PutBucketSubresource(PutBucketSubresourceCommand {
                    name: self.read_bucket_name()?,
                    mutation: self.read_bucket_subresource_mutation()?,
                    bucket_execution_generation: self.read_u64()?,
                }),
            ),
            METADATA_COMMAND_MARK_BUCKET_DELETING => Ok(
                MetadataCommandPayload::MarkBucketDeleting(MarkBucketDeletingCommand {
                    bucket: self.read_bucket_record()?,
                }),
            ),
            METADATA_COMMAND_DELETE_FINALIZED_BUCKET => Ok(
                MetadataCommandPayload::DeleteFinalizedBucket(DeleteFinalizedBucketCommand::new(
                    self.read_bucket_name()?,
                    self.read_u64()?,
                    self.read_u64()?,
                )),
            ),
            METADATA_COMMAND_RESERVE_OBJECT_GENERATION => {
                let mut reserve = ReserveObjectGenerationCommand::new(
                    self.read_bucket_name()?,
                    self.read_object_key()?,
                    self.read_session_id()?,
                    self.read_generation_id("reserved object generation")?,
                    self.read_u64()?,
                );
                reserve.direct_put_staging = self.read_optional(Self::read_direct_put_staging)?;
                Ok(MetadataCommandPayload::ReserveObjectGeneration(reserve))
            }
            METADATA_COMMAND_RELEASE_OBJECT_GENERATION => {
                let mut release = ReleaseObjectGenerationCommand::new(
                    self.read_bucket_name()?,
                    self.read_object_key()?,
                    self.read_session_id()?,
                );
                release.staging = self.read_stream_segment_preparation()?;
                Ok(MetadataCommandPayload::ReleaseObjectGeneration(release))
            }
            METADATA_COMMAND_RESERVE_OBJECT_VERSION => Ok(
                MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                    self.read_bucket_name()?,
                    self.read_object_key()?,
                    self.read_version_id()?,
                )),
            ),
            METADATA_COMMAND_COMMIT_DIRECT_PUT_OBJECT => {
                Ok(MetadataCommandPayload::CommitDirectPutObject(Box::new(
                    CommitDirectPutObjectCommand {
                        object: self.read_put_live_object()?,
                        segments: self.read_repeated(Self::read_object_segment)?,
                        generation_reservation_id: self.read_session_id()?,
                        write_sequence: self.read_u64()?,
                        last_modified_millis: self.read_u64()?,
                        stale_payload: self.read_optional_stale_payload()?,
                        bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                        staging: self.read_stream_segment_preparation()?,
                    },
                )))
            }
            METADATA_COMMAND_COMMIT_MULTIPART_OBJECT => {
                let mut command = CommitMultipartObjectCommand {
                    upload_id: self.read_upload_id()?,
                    completion_fingerprint: MultipartCompletionFingerprint::from_bytes(
                        self.read_fixed_bytes("multipart completion fingerprint")?,
                    ),
                    object: self.read_put_live_object()?,
                    parts: self.read_repeated(Self::read_object_part)?,
                    selected_streaming_segments: self
                        .read_repeated(Self::read_multipart_part_segment)?,
                    omitted_parts: self.read_repeated(Self::read_multipart_part)?,
                    omitted_streaming_segments: self
                        .read_repeated(Self::read_multipart_part_segment)?,
                    stream_uploads: self.read_repeated(Self::read_terminal_stream_cleanup)?,
                    stream_upload_segments: self.read_repeated(Self::read_stream_upload_segment)?,
                    published_segment_cutoff: None,
                    prepared_segments: Vec::new(),
                    write_sequence: self.read_u64()?,
                    last_modified_millis: self.read_u64()?,
                    stale_payload: self.read_optional_stale_payload()?,
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                };
                command.published_segment_cutoff = self.read_stream_publication_cutoff()?;
                command.prepared_segments = self.read_repeated(|reader| {
                    Ok((
                        reader.read_session_id()?,
                        reader.read_required_stream_segment_preparation()?,
                    ))
                })?;
                Ok(MetadataCommandPayload::CommitMultipartObject(Box::new(
                    command,
                )))
            }
            METADATA_COMMAND_DELETE_OBJECT_VERSION => Ok(
                MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                    bucket: self.read_bucket_name()?,
                    key: self.read_object_key()?,
                    version_id: self.read_version_id()?,
                    mode: match self.read_u8()? {
                        1 => DeleteObjectVersionMode::Current,
                        2 => DeleteObjectVersionMode::Specific,
                        tag => return Err(format!("invalid delete object mode tag {tag}")),
                    },
                    target: match self.read_u8()? {
                        1 => DeleteObjectVersionTarget::DeleteMarker {
                            write_sequence: self.read_u64()?,
                        },
                        2 => DeleteObjectVersionTarget::Live {
                            generation_id: self.read_generation_id("deleted object generation")?,
                            layout: self.read_object_layout()?,
                            payload: self.read_live_payload_reclaim()?,
                        },
                        tag => return Err(format!("invalid delete object target tag {tag}")),
                    },
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                })),
            ),
            METADATA_COMMAND_INSERT_DELETE_MARKER => Ok(
                MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
                    bucket: self.read_bucket_name()?,
                    key: self.read_object_key()?,
                    version_id: self.read_version_id()?,
                    owner: self.read_owner_identity()?,
                    write_sequence: self.read_u64()?,
                    last_modified_millis: self.read_u64()?,
                    stale_payload: self.read_optional_stale_payload()?,
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                }),
            ),
            METADATA_COMMAND_PUT_OBJECT_METADATA => Ok(MetadataCommandPayload::PutObjectMetadata(
                Box::new(PutObjectMetadataCommand {
                    object: self.read_live_object_record()?,
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                }),
            )),
            METADATA_COMMAND_CREATE_STREAM_UPLOAD => Ok(
                MetadataCommandPayload::CreateStreamUpload(Box::new(CreateStreamUploadCommand {
                    session: self.read_stream_upload_command_record()?,
                    payload_generation: self.read_generation_id("stream payload generation")?,
                    initial_next_segment_vid: self
                        .read_generation_id("initial next stream segment VID")?,
                    cleanup_after: self.read_optional_u64_value()?,
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                    allocation_issuer: StreamAllocationIssuer {
                        node_id: crate::NodeId::new(self.read_u32()?),
                        lifetime: self.read_exact(16)?.try_into().expect("exact length"),
                    },
                })),
            ),
            METADATA_COMMAND_APPEND_STREAM_SEGMENT => Ok(
                MetadataCommandPayload::AppendStreamSegment(Box::new(AppendStreamSegmentCommand {
                    bucket: self.read_bucket_name()?,
                    key: self.read_object_key()?,
                    target: self.read_stream_upload_target()?,
                    segment: self.read_stream_upload_segment()?,
                    publication_cutoff: self.read_stream_publication_cutoff()?,
                })),
            ),
            METADATA_COMMAND_ABORT_STREAM_UPLOAD => Ok(MetadataCommandPayload::AbortStreamUpload(
                Box::new(AbortStreamUploadCommand {
                    bucket: self.read_bucket_name()?,
                    key: self.read_object_key()?,
                    session_id: self.read_session_id()?,
                    staged_segments: self.read_repeated(Self::read_stream_upload_segment)?,
                    stream_create_bucket_write_reservation: self
                        .read_optional_bucket_write_reservation_proof()?,
                    prepared_segment: self.read_stream_segment_preparation()?,
                    published_segment_cutoff: self.read_stream_publication_cutoff()?,
                }),
            )),
            METADATA_COMMAND_COMMIT_STREAM_PART => Ok(MetadataCommandPayload::CommitStreamPart(
                Box::new(CommitStreamPartCommand {
                    bucket: self.read_bucket_name()?,
                    key: self.read_object_key()?,
                    session_id: self.read_session_id()?,
                    upload: self.read_multipart_upload()?,
                    part: self.read_multipart_part()?,
                    segments: self.read_repeated(Self::read_multipart_part_segment)?,
                    existing_part: self.read_optional(Self::read_multipart_part)?,
                    displaced_segments: self.read_repeated(Self::read_multipart_part_segment)?,
                    bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                }),
            )),
            METADATA_COMMAND_CREATE_MULTIPART_UPLOAD => {
                Ok(MetadataCommandPayload::CreateMultipartUpload(Box::new(
                    CreateMultipartUploadCommand {
                        upload: self.read_multipart_upload()?,
                        bucket_write_reservation: self.read_bucket_write_reservation_proof()?,
                    },
                )))
            }
            METADATA_COMMAND_ABORT_MULTIPART_UPLOAD => {
                let bucket = self.read_bucket_name()?;
                let key = self.read_object_key()?;
                let upload_id = self.read_upload_id()?;
                let mut cleanup = self.read_abort_multipart_upload_cleanup()?;
                let bucket_write_reservation = self.read_bucket_write_reservation_proof()?;
                cleanup.published_segment_cutoff = self.read_stream_publication_cutoff()?;
                cleanup.prepared_segments = self.read_repeated(|decoder| {
                    Ok((
                        decoder.read_session_id()?,
                        decoder.read_required_stream_segment_preparation()?,
                    ))
                })?;
                Ok(MetadataCommandPayload::AbortMultipartUpload(Box::new(
                    AbortMultipartUploadCommand {
                        bucket,
                        key,
                        upload_id,
                        cleanup,
                        bucket_write_reservation,
                    },
                )))
            }
            METADATA_COMMAND_DELETE_OBJECT_PAYLOAD_RECLAIM => {
                Ok(MetadataCommandPayload::DeleteObjectPayloadReclaim(
                    Box::new(DeleteObjectPayloadReclaimCommand::new(
                        self.read_bucket_name()?,
                        self.read_object_key()?,
                        self.read_generation_id("payload reclaim generation")?,
                        self.read_object_payload_reclaim()?,
                        self.read_object_payload_reclaim_claim_proof()?,
                    )),
                ))
            }
            METADATA_COMMAND_ADVANCE_MULTIPART_COMPLETION_BARRIER => {
                Ok(MetadataCommandPayload::AdvanceMultipartCompletionBarrier(
                    AdvanceMultipartCompletionBarrierCommand {
                        bucket: self.read_bucket_name()?,
                        barrier_sequence: self.read_u64()?,
                    },
                ))
            }
            _ => Err(format!(
                "pending metadata command payload kind {kind_id} does not have a typed decoder yet"
            )),
        }
    }

    fn read_repeated<T>(
        &mut self,
        mut read_item: impl FnMut(&mut Self) -> Result<T, String>,
    ) -> Result<Vec<T>, String> {
        let count = self.read_u32()? as usize;
        let remaining = self.remaining();
        if count > remaining {
            return Err(format!(
                "metadata command repeated item count {count} exceeds remaining encoded bytes {remaining}"
            ));
        }
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(read_item(self)?);
        }
        Ok(items)
    }

    fn skip_repeated(
        &mut self,
        mut skip_item: impl FnMut(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        let count = self.read_u32()? as usize;
        let remaining = self.remaining();
        if count > remaining {
            return Err(format!(
                "metadata command repeated item count {count} exceeds remaining encoded bytes {remaining}"
            ));
        }
        for _ in 0..count {
            skip_item(self)?;
        }
        Ok(())
    }

    fn skip_optional(
        &mut self,
        skip_value: impl FnOnce(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        match self.read_u8()? {
            0 => Ok(()),
            1 => skip_value(self),
            tag => Err(format!("invalid optional tag {tag}")),
        }
    }

    fn read_optional<T>(
        &mut self,
        read_value: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => read_value(self).map(Some),
            tag => Err(format!("invalid optional tag {tag}")),
        }
    }

    fn skip_str(&mut self) -> Result<(), String> {
        self.read_bytes().map(|_| ())
    }

    fn read_string(&mut self, field: &'static str) -> Result<String, String> {
        std::str::from_utf8(self.read_bytes()?)
            .map(str::to_owned)
            .map_err(|error| format!("{field} is not UTF-8: {error}"))
    }

    fn read_bucket_name(&mut self) -> Result<BucketName, String> {
        BucketName::try_from(self.read_string("bucket name")?)
            .map_err(|reason| format!("invalid bucket name in metadata command: {reason}"))
    }

    fn read_object_key(&mut self) -> Result<ObjectKey, String> {
        ObjectKey::try_from(self.read_string("object key")?)
            .map_err(|reason| format!("invalid object key in metadata command: {reason}"))
    }

    fn read_upload_id(&mut self) -> Result<UploadId, String> {
        UploadId::try_from(self.read_string("upload id")?)
            .map_err(|reason| format!("invalid upload id in metadata command: {reason}"))
    }

    fn read_session_id(&mut self) -> Result<SessionId, String> {
        SessionId::try_from(self.read_string("session id")?)
            .map_err(|reason| format!("invalid session id in metadata command: {reason}"))
    }

    fn read_canonical_user_id(&mut self) -> Result<CanonicalUserId, String> {
        let value = self.read_string("canonical user id")?;
        CanonicalUserId::parse_stored(&value)
            .ok_or_else(|| format!("invalid canonical user id in metadata command: {value}"))
    }

    fn read_acl_grants(&mut self) -> Result<AclGrants, String> {
        StoredAclGrants::parse_current(self.read_string("ACL grants")?)
            .map(StoredAclGrants::into_grants)
            .map_err(|reason| format!("invalid ACL grants in metadata command: {reason}"))
    }

    fn read_bool(&mut self) -> Result<bool, String> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(format!("invalid bool value {tag}")),
        }
    }

    fn read_optional_string(&mut self, field: &'static str) -> Result<Option<String>, String> {
        self.read_optional(|decoder| decoder.read_string(field))
    }

    fn read_optional_object_tags(
        &mut self,
        field: &'static str,
    ) -> Result<Option<SerializedTagSet>, String> {
        self.read_optional_string(field)?
            .map(SerializedTagSet::from_current_storage)
            .transpose()
            .map_err(|error| format!("invalid {field} in metadata command: {error}"))
    }

    fn read_optional_bytes_value(&mut self) -> Result<Option<Vec<u8>>, String> {
        self.read_optional(|decoder| decoder.read_bytes().map(<[u8]>::to_vec))
    }

    fn read_optional_segment_shard_integrity(
        &mut self,
    ) -> Result<Option<SegmentShardIntegrityRecord>, String> {
        self.read_optional_bytes_value()?
            .map(|bytes| {
                SegmentShardIntegrityRecord::decode(&bytes)
                    .map_err(|error| format!("invalid segment shard integrity witness: {error}"))
            })
            .transpose()
    }

    fn read_optional_u64_value(&mut self) -> Result<Option<u64>, String> {
        self.read_optional(Self::read_u64)
    }

    fn read_stream_publication_cutoff(&mut self) -> Result<Option<u64>, String> {
        let cutoff = self.read_optional_u64_value()?;
        if cutoff.is_some_and(|ms| ms == 0 || ms > i64::MAX as u64) {
            return Err("invalid stream publication cutoff".into());
        }
        Ok(cutoff)
    }

    fn read_fixed_bytes<const N: usize>(&mut self, field: &'static str) -> Result<[u8; N], String> {
        let bytes = self.read_bytes()?;
        bytes
            .try_into()
            .map_err(|_| format!("{field} must be exactly {N} bytes"))
    }

    fn read_generation_id(&mut self, field: &'static str) -> Result<GenerationId, String> {
        GenerationId::new(self.read_u64()?).ok_or_else(|| format!("{field} must be non-zero"))
    }

    fn read_cluster_epoch(&mut self, field: &'static str) -> Result<ClusterEpoch, String> {
        ClusterEpoch::new(self.read_u64()?).ok_or_else(|| format!("{field} must be non-zero"))
    }

    fn read_version_id(&mut self) -> Result<VersionId, String> {
        Ok(VersionId::from_u64(self.read_u64()?))
    }

    fn read_ec_shape(&mut self) -> Result<EcShape, String> {
        Ok(EcShape {
            k: self.read_u8()?,
            m: self.read_u8()?,
        })
    }

    fn skip_optional_bytes(&mut self) -> Result<(), String> {
        self.skip_optional(|decoder| decoder.read_bytes().map(|_| ()))
    }

    fn skip_optional_u64(&mut self) -> Result<(), String> {
        self.skip_optional(|decoder| decoder.read_u64().map(|_| ()))
    }

    fn skip_bool(&mut self) -> Result<(), String> {
        self.read_valid_u8("bool", 0..=1)
    }

    fn read_valid_u8(
        &mut self,
        field: &'static str,
        valid: std::ops::RangeInclusive<u8>,
    ) -> Result<(), String> {
        let value = self.read_u8()?;
        if valid.contains(&value) {
            Ok(())
        } else {
            Err(format!("invalid {field} value {value}"))
        }
    }

    fn read_nonzero_u32(&mut self, field: &'static str) -> Result<(), String> {
        let value = self.read_u32()?;
        if value == 0 {
            Err(format!("{field} must be non-zero"))
        } else {
            Ok(())
        }
    }

    fn read_nonzero_u64(&mut self, field: &'static str) -> Result<u64, String> {
        let value = self.read_u64()?;
        if value == 0 {
            Err(format!("{field} must be non-zero"))
        } else {
            Ok(value)
        }
    }

    fn skip_bucket_record(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u16()?;
        self.read_valid_u8("bucket state", 0..=1)?;
        self.read_valid_u8("bucket versioning state", 0..=2)?;
        self.skip_bucket_object_lock()?;
        self.read_acl_grants()?;
        self.skip_bool()?;
        self.skip_bool()?;
        self.skip_public_access_block()?;
        self.skip_ownership_controls()?;
        self.skip_bool()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_u64()?;
        self.skip_bool()?;
        self.skip_bucket_encryption()
    }

    fn read_bucket_record(&mut self) -> Result<BucketRecord, String> {
        Ok(BucketRecord {
            name: self.read_bucket_name()?,
            owner_principal: self.read_string("bucket owner principal")?,
            owner_canonical_id: self.read_canonical_user_id()?,
            created_at: self.read_u64()?,
            region: self.read_u16()?,
            state: BucketState::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid bucket state in metadata command".to_string())?,
            versioning: BucketVersioningState::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid bucket versioning state in metadata command".to_string())?,
            object_lock: self.read_bucket_object_lock()?,
            acl_grants: self.read_acl_grants()?,
            public_read: self.read_bool()?,
            public_write: self.read_bool()?,
            public_access_block: self.read_public_access_block()?,
            ownership_controls: self.read_ownership_controls()?,
            bucket_policy_public: self.read_bool()?,
            bucket_policy_generation: self.read_u64()?,
            bucket_lifecycle_generation: self.read_u64()?,
            bucket_execution_generation: self.read_u64()?,
            bucket_incarnation_generation: self.read_u64()?,
            multipart_upload_id_key: MultipartUploadIdKey::from_bytes(
                self.read_fixed_bytes::<MULTIPART_UPLOAD_ID_KEY_LEN>("multipart upload ID key")?,
            ),
            multipart_completion_barrier_sequence: self.read_u64()?,
            bucket_abac_enabled: self.read_bool()?,
            encryption: self.read_bucket_encryption()?,
        })
    }

    fn read_put_live_object(&mut self) -> Result<PutLiveObjectReq, String> {
        Ok(PutLiveObjectReq {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            version_id: self.read_version_id()?,
            owner: self.read_owner_identity()?,
            acl_grants: self.read_acl_grants()?,
            public_read: self.read_bool()?,
            generation_id: self.read_generation_id("object generation")?,
            size: self.read_u64()?,
            etag: self.read_object_etag()?,
            ec: self.read_ec_shape()?,
            layout: self.read_object_layout()?,
            tags: self.read_optional_object_tags("object tags")?,
            metadata_blob: self
                .read_optional_bytes_value()?
                .map(SerializedMetadataBlob::new),
            system_metadata_blob: self
                .read_optional_bytes_value()?
                .map(SerializedSystemMetadataBlob::new),
            object_lock: self.read_object_lock_state()?,
            encryption: self.read_object_encryption()?,
        })
    }

    fn skip_put_live_object(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.skip_owner_identity()?;
        self.read_acl_grants()?;
        self.skip_bool()?;
        self.read_nonzero_u64("object generation")?;
        self.read_u64()?;
        self.skip_object_etag()?;
        self.read_u8()?;
        self.read_u8()?;
        self.skip_object_layout()?;
        self.read_optional_object_tags("object tags")?;
        self.skip_optional_bytes()?;
        self.skip_optional_bytes()?;
        self.skip_object_lock_state()?;
        self.skip_object_encryption()
    }

    fn read_live_object_record(&mut self) -> Result<LiveObjectRecord, String> {
        Ok(LiveObjectRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            version_id: self.read_version_id()?,
            owner: self.read_owner_identity()?,
            acl_grants: self.read_acl_grants()?,
            public_read: self.read_bool()?,
            generation_id: self.read_generation_id("object generation")?,
            size: self.read_u64()?,
            etag: self.read_object_etag()?,
            last_modified: self.read_u64()?,
            became_noncurrent_at: self.read_optional_u64_value()?,
            storage_class: StorageClass::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid storage class".to_string())?,
            ec: self.read_ec_shape()?,
            layout: self.read_object_layout()?,
            tags: self.read_optional_object_tags("object tags")?,
            metadata_blob: self
                .read_optional_bytes_value()?
                .map(SerializedMetadataBlob::new),
            system_metadata_blob: self
                .read_optional_bytes_value()?
                .map(SerializedSystemMetadataBlob::new),
            object_lock: self.read_object_lock_state()?,
            encryption: self.read_object_encryption()?,
        })
    }

    fn skip_live_object_record(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.skip_owner_identity()?;
        self.read_acl_grants()?;
        self.skip_bool()?;
        self.read_nonzero_u64("object generation")?;
        self.read_u64()?;
        self.skip_object_etag()?;
        self.read_u64()?;
        self.skip_optional_u64()?;
        self.read_valid_u8("storage class", 0..=0)?;
        self.read_u8()?;
        self.read_u8()?;
        self.skip_object_layout()?;
        self.read_optional_object_tags("object tags")?;
        self.skip_optional_bytes()?;
        self.skip_optional_bytes()?;
        self.skip_object_lock_state()?;
        self.skip_object_encryption()
    }

    fn skip_object_segment(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u32()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_nonzero_u64("object segment VID")?;
        self.read_u32()?;
        self.read_cluster_epoch("object segment placement epoch")?;
        self.read_u8()?;
        self.read_u8()?;
        self.skip_optional_bytes()?;
        Ok(())
    }

    fn read_object_segment(&mut self) -> Result<ObjectSegmentRecord, String> {
        Ok(ObjectSegmentRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            version_id: self.read_version_id()?,
            segment_index: self.read_u32()?,
            size: self.read_u64()?,
            segment_crc64: self.read_u64()?,
            segment_okh: self.read_fixed_bytes("object segment OKH")?,
            segment_vid: self.read_generation_id("object segment VID")?,
            data_pg_id: self.read_u32()?,
            placement_cluster_epoch: self.read_cluster_epoch("object segment placement epoch")?,
            ec_k: self.read_u8()?,
            ec_m: self.read_u8()?,
            shard_integrity: self.read_optional_segment_shard_integrity()?,
        })
    }

    fn skip_object_part(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u32()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_valid_u8("etag kind", 0..=1)?;
        self.read_nonzero_u64("object part VID")?;
        self.read_cluster_epoch("object part placement epoch")?;
        self.read_u8()?;
        self.read_u8()?;
        self.read_u32()?;
        self.skip_optional_bytes()
    }

    fn read_object_part(&mut self) -> Result<ObjectPartRecord, String> {
        Ok(ObjectPartRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            version_id: self.read_version_id()?,
            part_number: self.read_u32()?,
            size: self.read_u64()?,
            payload_crc64: self.read_u64()?,
            etag: self.read_bytes()?.to_vec(),
            etag_kind: EtagKind::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid etag kind".to_string())?,
            part_vid: self.read_generation_id("object part VID")?,
            placement_cluster_epoch: self.read_cluster_epoch("object part placement epoch")?,
            ec_k: self.read_u8()?,
            ec_m: self.read_u8()?,
            data_pg_id: self.read_u32()?,
            checksum: self.read_optional_checksum_bytes()?,
        })
    }

    fn skip_multipart_part(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.read_u32()?;
        self.read_u32()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_valid_u8("etag kind", 0..=1)?;
        self.read_nonzero_u64("multipart part VID")?;
        self.read_cluster_epoch("multipart part placement epoch")?;
        self.read_u8()?;
        self.read_u8()?;
        self.read_u64()?;
        self.skip_optional_bytes()?;
        self.read_stream_publication_cutoff()?;
        Ok(())
    }

    fn read_multipart_part(&mut self) -> Result<MultipartPartRecord, String> {
        Ok(MultipartPartRecord {
            upload_id: self.read_upload_id()?,
            part_number: self.read_u32()?,
            generation: self.read_u32()?,
            size: self.read_u64()?,
            payload_crc64: self.read_u64()?,
            etag: self.read_bytes()?.to_vec(),
            etag_kind: EtagKind::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid etag kind".to_string())?,
            part_vid: self.read_generation_id("multipart part VID")?,
            placement_cluster_epoch: self.read_cluster_epoch("multipart part placement epoch")?,
            ec_k: self.read_u8()?,
            ec_m: self.read_u8()?,
            last_modified: self.read_u64()?,
            checksum: self.read_optional_checksum_bytes()?,
            published_segment_cutoff: self.read_stream_publication_cutoff()?,
        })
    }

    fn skip_optional_multipart_part(&mut self) -> Result<(), String> {
        self.skip_optional(Self::skip_multipart_part)
    }

    fn skip_multipart_part_segment(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u32()?;
        self.read_u32()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_nonzero_u64("multipart part segment VID")?;
        self.read_u32()?;
        self.read_cluster_epoch("multipart part segment placement epoch")?;
        self.read_u8()?;
        self.read_u8()?;
        self.skip_optional_bytes()?;
        Ok(())
    }

    fn read_multipart_part_segment(&mut self) -> Result<MultipartPartSegmentRecord, String> {
        Ok(MultipartPartSegmentRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            upload_id: self.read_upload_id()?,
            version_id: self.read_u64()?,
            part_number: self.read_u32()?,
            segment_index: self.read_u32()?,
            size: self.read_u64()?,
            segment_crc64: self.read_u64()?,
            segment_okh: self.read_fixed_bytes("multipart part segment OKH")?,
            segment_vid: self.read_generation_id("multipart part segment VID")?,
            data_pg_id: self.read_u32()?,
            placement_cluster_epoch: self
                .read_cluster_epoch("multipart part segment placement epoch")?,
            ec_k: self.read_u8()?,
            ec_m: self.read_u8()?,
            shard_integrity: self.read_optional_segment_shard_integrity()?,
        })
    }

    fn skip_create_stream_upload(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.skip_stream_upload_target()?;
        self.read_valid_u8("stream upload state", 0..=3)?;
        self.read_u64()?;
        self.read_nonzero_u64("stream upload bucket incarnation generation")?;
        self.skip_object_encryption()?;
        self.read_nonzero_u64("stream payload generation")?;
        self.read_nonzero_u64("next stream segment VID")?;
        self.skip_optional_u64()?;
        self.skip_required_bucket_write_reservation_proof()?;
        self.read_u32()?;
        self.read_exact(16)?;
        Ok(())
    }

    fn skip_required_bucket_write_reservation_proof(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_u64()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_u64()?;
        self.skip_optional(Self::skip_str)
    }

    fn skip_terminal_stream_cleanup(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.skip_stream_upload_target()?;
        self.read_valid_u8("stream upload state", 0..=3)?;
        self.read_u64()?;
        self.read_nonzero_u64("stream upload bucket incarnation generation")?;
        self.skip_object_encryption()
    }

    fn read_stream_upload_command_record(&mut self) -> Result<StreamUploadCommandRecord, String> {
        Ok(StreamUploadCommandRecord {
            session_id: self.read_session_id()?,
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            target: self.read_stream_upload_target()?,
            state: StreamUploadState::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid stream upload state".to_string())?,
            created_at: self.read_u64()?,
            bucket_incarnation_generation: self
                .read_nonzero_u64("stream upload bucket incarnation generation")?,
            encryption: self.read_object_encryption()?,
        })
    }

    fn read_terminal_stream_cleanup(&mut self) -> Result<TerminalStreamCleanupRecord, String> {
        Ok(TerminalStreamCleanupRecord {
            session_id: self.read_session_id()?,
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            target: self.read_stream_upload_target()?,
            state: StreamUploadState::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid stream upload state".to_string())?,
            created_at: self.read_u64()?,
            bucket_incarnation_generation: self
                .read_nonzero_u64("stream cleanup bucket incarnation generation")?,
            encryption: self.read_object_encryption()?,
        })
    }

    fn skip_stream_upload_target(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            0 => Ok(()),
            1 => {
                self.skip_str()?;
                self.read_u32()?;
                Ok(())
            }
            tag => Err(format!("invalid stream upload target tag {tag}")),
        }
    }

    fn read_stream_upload_target(&mut self) -> Result<StreamUploadTarget, String> {
        match self.read_u8()? {
            0 => Ok(StreamUploadTarget::PutObject),
            1 => Ok(StreamUploadTarget::UploadPart {
                upload_id: self.read_upload_id()?,
                part_number: self.read_u32()?,
            }),
            tag => Err(format!("invalid stream upload target tag {tag}")),
        }
    }

    fn skip_stream_upload_segment(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.read_u32()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_u64()?;
        self.read_bytes()?;
        self.read_nonzero_u64("stream upload segment VID")?;
        self.read_u32()?;
        self.read_cluster_epoch("stream upload segment placement epoch")?;
        self.read_u8()?;
        self.read_u8()?;
        self.skip_optional_bytes()?;
        Ok(())
    }

    fn read_stream_upload_segment(&mut self) -> Result<StreamUploadSegmentRecord, String> {
        Ok(StreamUploadSegmentRecord {
            session_id: self.read_session_id()?,
            segment_index: self.read_u32()?,
            size: self.read_u64()?,
            segment_crc64: self.read_u64()?,
            payload_crc64: self.read_u64()?,
            segment_okh: self.read_fixed_bytes("stream upload segment OKH")?,
            segment_vid: self.read_generation_id("stream upload segment VID")?,
            data_pg_id: self.read_u32()?,
            placement_cluster_epoch: self
                .read_cluster_epoch("stream upload segment placement epoch")?,
            ec_k: self.read_u8()?,
            ec_m: self.read_u8()?,
            shard_integrity: self.read_optional_segment_shard_integrity()?,
        })
    }

    fn read_stream_segment_preparation(
        &mut self,
    ) -> Result<Option<crate::types::StreamSegmentPreparation>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => self.read_required_stream_segment_preparation().map(Some),
            _ => Err("invalid issued stream segment tag".into()),
        }
    }

    fn read_required_stream_segment_preparation(
        &mut self,
    ) -> Result<crate::types::StreamSegmentPreparation, String> {
        use crate::types::StreamSegmentPreparation;
        StreamSegmentPreparation::decode(self.read_exact(StreamSegmentPreparation::ENCODED_LEN)?)
            .ok_or_else(|| "invalid issued stream segment".into())
    }

    fn read_direct_put_staging(&mut self) -> Result<DirectPutStaging, String> {
        use crate::types::StreamSegmentPreparation;
        let placement = StreamSegmentPreparation::decode(
            self.read_exact(StreamSegmentPreparation::ENCODED_LEN)?,
        )
        .ok_or_else(|| "invalid direct PUT staging placement".to_owned())?;
        let bucket_write_reservation = self.read_bucket_write_reservation_proof()?;
        if placement.segment_index != 0
            || placement.authority_valid_until_ms != Some(bucket_write_reservation.lease_deadline)
            || placement.placement_cluster_epoch != bucket_write_reservation.cluster_epoch
        {
            return Err("invalid direct PUT staging grant".into());
        }
        Ok(DirectPutStaging {
            placement,
            bucket_write_reservation,
        })
    }

    fn skip_multipart_upload(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        self.read_valid_u8("multipart upload state", 0..=2)?;
        self.read_optional_object_tags("multipart upload tags")?;
        self.read_bytes()?;
        self.read_bytes()?;
        self.skip_owner_identity()?;
        self.skip_owner_identity()?;
        self.read_acl_grants()?;
        self.skip_bool()?;
        self.read_nonzero_u64("multipart upload object generation")?;
        self.skip_multipart_object_identity()?;
        self.skip_object_lock_state()?;
        self.skip_optional_multipart_checksum_config()?;
        self.skip_object_encryption()
    }

    fn read_multipart_upload(&mut self) -> Result<MultipartUploadRecord, String> {
        Ok(MultipartUploadRecord {
            upload_id: self.read_upload_id()?,
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            initiated_at: self.read_u64()?,
            state: UploadState::from_u8(self.read_u8()?)
                .ok_or_else(|| "invalid multipart upload state".to_string())?,
            tags: self.read_optional_object_tags("multipart upload tags")?,
            metadata_blob: SerializedMetadataBlob::new(self.read_bytes()?.to_vec()),
            system_metadata_blob: SerializedSystemMetadataBlob::new(self.read_bytes()?.to_vec()),
            initiator: self.read_owner_identity()?,
            owner: self.read_owner_identity()?,
            acl_grants: self.read_acl_grants()?,
            public_read: self.read_bool()?,
            object_generation_id: self.read_generation_id("multipart upload object generation")?,
            initiated_object_identity: self.read_multipart_object_identity()?,
            object_lock: self.read_object_lock_state()?,
            checksum: self.read_optional_multipart_checksum_config()?,
            encryption: self.read_object_encryption()?,
        })
    }

    fn skip_multipart_object_identity(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            0 => Ok(()),
            1 => {
                self.read_version_id()?;
                self.read_nonzero_u64("multipart initiation live generation")?;
                Ok(())
            }
            2 => {
                self.read_version_id()?;
                self.read_u64()?;
                Ok(())
            }
            tag => Err(format!("invalid multipart object identity tag {tag}")),
        }
    }

    fn read_multipart_object_identity(
        &mut self,
    ) -> Result<Option<crate::MultipartObjectIdentity>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(crate::MultipartObjectIdentity::Live {
                version_id: self.read_version_id()?,
                generation_id: self.read_generation_id("multipart initiation live generation")?,
            })),
            2 => Ok(Some(crate::MultipartObjectIdentity::DeleteMarker {
                version_id: self.read_version_id()?,
                write_sequence: self.read_u64()?,
            })),
            tag => Err(format!("invalid multipart object identity tag {tag}")),
        }
    }

    fn skip_object_payload_reclaim(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            0 => self.skip_object_segments_reclaim(),
            1 => self.skip_multipart_reclaim(),
            tag => Err(format!("invalid object payload reclaim tag {tag}")),
        }
    }

    fn read_object_payload_reclaim(&mut self) -> Result<ObjectPayloadReclaimCommand, String> {
        match self.read_u8()? {
            0 => self
                .read_object_segments_reclaim()
                .map(ObjectPayloadReclaimCommand::Segments),
            1 => self
                .read_multipart_reclaim()
                .map(ObjectPayloadReclaimCommand::Multipart),
            tag => Err(format!("invalid object payload reclaim tag {tag}")),
        }
    }

    fn skip_live_payload_reclaim(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            1 => self.skip_object_segments_reclaim(),
            2 => self.skip_multipart_reclaim(),
            tag => Err(format!("invalid live payload reclaim tag {tag}")),
        }
    }

    fn read_live_payload_reclaim(&mut self) -> Result<ObjectPayloadReclaimCommand, String> {
        match self.read_u8()? {
            1 => self
                .read_object_segments_reclaim()
                .map(ObjectPayloadReclaimCommand::Segments),
            2 => self
                .read_multipart_reclaim()
                .map(ObjectPayloadReclaimCommand::Multipart),
            tag => Err(format!("invalid live payload reclaim tag {tag}")),
        }
    }

    fn skip_optional_stale_payload(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            0 => Ok(()),
            1 => self.skip_object_segments_reclaim(),
            2 => self.skip_multipart_reclaim(),
            tag => Err(format!("invalid stale payload tag {tag}")),
        }
    }

    fn read_optional_stale_payload(
        &mut self,
    ) -> Result<Option<ObjectPayloadReclaimCommand>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => self
                .read_object_segments_reclaim()
                .map(ObjectPayloadReclaimCommand::Segments)
                .map(Some),
            2 => self
                .read_multipart_reclaim()
                .map(ObjectPayloadReclaimCommand::Multipart)
                .map(Some),
            tag => Err(format!("invalid stale payload tag {tag}")),
        }
    }

    fn skip_object_segments_reclaim(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_nonzero_u64("object segments reclaim generation")?;
        self.read_u64()?;
        self.skip_repeated(|decoder| {
            decoder.read_u32()?;
            decoder.read_bytes()?;
            decoder.read_nonzero_u64("object segments reclaim segment VID")?;
            decoder.read_u32()?;
            decoder.read_nonzero_u64("object segments reclaim placement epoch")?;
            decoder.read_u8()?;
            decoder.read_u8()?;
            Ok(())
        })
    }

    fn read_object_segments_reclaim(&mut self) -> Result<ObjectSegmentsReclaimRecord, String> {
        Ok(ObjectSegmentsReclaimRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            generation_id: self.read_generation_id("object segments reclaim generation")?,
            created_at: self.read_u64()?,
            segments: self.read_repeated(|decoder| {
                Ok(ObjectSegmentsReclaimSegmentRecord {
                    segment_index: decoder.read_u32()?,
                    segment_okh: decoder.read_fixed_bytes("object segments reclaim segment OKH")?,
                    segment_vid: decoder
                        .read_generation_id("object segments reclaim segment VID")?,
                    data_pg_id: decoder.read_u32()?,
                    placement_cluster_epoch: decoder
                        .read_cluster_epoch("object segments reclaim placement epoch")?,
                    ec: decoder.read_ec_shape()?,
                })
            })?,
        })
    }

    fn skip_multipart_reclaim(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()?;
        self.read_nonzero_u64("multipart reclaim generation")?;
        self.read_u64()?;
        self.skip_repeated(|decoder| {
            decoder.read_u32()?;
            decoder.skip_repeated(|decoder| {
                decoder.read_u32()?;
                decoder.read_u32()?;
                decoder.read_bytes()?;
                decoder.read_nonzero_u64("multipart reclaim segment VID")?;
                decoder.read_u32()?;
                decoder.read_nonzero_u64("multipart reclaim placement epoch")?;
                decoder.read_u8()?;
                decoder.read_u8()?;
                Ok(())
            })
        })
    }

    fn read_multipart_reclaim(&mut self) -> Result<MultipartReclaimRecord, String> {
        Ok(MultipartReclaimRecord {
            bucket: self.read_bucket_name()?,
            key: self.read_object_key()?,
            generation_id: self.read_generation_id("multipart reclaim generation")?,
            created_at: self.read_u64()?,
            parts: self.read_repeated(|decoder| {
                Ok(MultipartReclaimPartRecord {
                    part_number: decoder.read_u32()?,
                    segments: decoder.read_repeated(|decoder| {
                        Ok(MultipartReclaimPartSegmentRecord {
                            part_number: decoder.read_u32()?,
                            segment_index: decoder.read_u32()?,
                            segment_okh: decoder
                                .read_fixed_bytes("multipart reclaim segment OKH")?,
                            segment_vid: decoder
                                .read_generation_id("multipart reclaim segment VID")?,
                            data_pg_id: decoder.read_u32()?,
                            placement_cluster_epoch: decoder
                                .read_cluster_epoch("multipart reclaim placement epoch")?,
                            ec: decoder.read_ec_shape()?,
                        })
                    })?,
                })
            })?,
        })
    }

    fn skip_abort_multipart_upload_cleanup(&mut self) -> Result<(), String> {
        self.skip_multipart_upload()?;
        self.skip_repeated(Self::skip_multipart_part)?;
        self.skip_repeated(Self::skip_multipart_part_segment)?;
        self.skip_repeated(Self::skip_terminal_stream_cleanup)?;
        self.skip_repeated(Self::skip_stream_upload_segment)
    }

    fn read_abort_multipart_upload_cleanup(
        &mut self,
    ) -> Result<AbortMultipartUploadCleanup, String> {
        Ok(AbortMultipartUploadCleanup {
            upload: self.read_multipart_upload()?,
            parts: self.read_repeated(Self::read_multipart_part)?,
            streaming_segments: self.read_repeated(Self::read_multipart_part_segment)?,
            stream_uploads: self.read_repeated(Self::read_terminal_stream_cleanup)?,
            stream_upload_segments: self.read_repeated(Self::read_stream_upload_segment)?,
            published_segment_cutoff: None,
            prepared_segments: Vec::new(),
        })
    }

    fn skip_object_etag(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            1 => {
                self.read_crc64_bytes("single-part etag CRC64")?;
                Ok(())
            }
            2 => {
                self.read_crc64_bytes("multipart etag CRC64")?;
                self.read_nonzero_u32("multipart etag parts count")
            }
            tag => Err(format!("invalid object etag tag {tag}")),
        }
    }

    fn read_object_etag(&mut self) -> Result<ObjectEtag, String> {
        match self.read_u8()? {
            1 => Ok(ObjectEtag::SinglePart(
                self.read_fixed_bytes("single-part etag CRC64")?,
            )),
            2 => Ok(ObjectEtag::MultipartComposite {
                crc64: self.read_fixed_bytes("multipart etag CRC64")?,
                parts: NonZeroU32::new(self.read_u32()?)
                    .ok_or_else(|| "multipart etag parts count must be non-zero".to_string())?,
            }),
            tag => Err(format!("invalid object etag tag {tag}")),
        }
    }

    fn read_crc64_bytes(&mut self, field: &'static str) -> Result<(), String> {
        let bytes = self.read_bytes()?;
        if bytes.len() == 8 {
            Ok(())
        } else {
            Err(format!("{field} must be exactly 8 bytes"))
        }
    }

    fn read_optional_checksum_bytes(&mut self) -> Result<Option<ChecksumBytes>, String> {
        self.read_optional(|decoder| {
            ChecksumBytes::new(decoder.read_bytes()?)
                .map_err(|reason| format!("invalid checksum bytes: {reason}"))
        })
    }

    fn skip_object_layout(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            1 => Ok(()),
            2 => self.read_nonzero_u32("multipart layout parts count"),
            tag => Err(format!("invalid object layout tag {tag}")),
        }
    }

    fn read_object_layout(&mut self) -> Result<ObjectLayout, String> {
        match self.read_u8()? {
            1 => Ok(ObjectLayout::Standard),
            2 => Ok(ObjectLayout::MultipartManifest {
                parts_count: NonZeroU32::new(self.read_u32()?)
                    .ok_or_else(|| "multipart layout parts count must be non-zero".to_string())?,
            }),
            tag => Err(format!("invalid object layout tag {tag}")),
        }
    }

    fn skip_object_lock_state(&mut self) -> Result<(), String> {
        self.read_object_lock_state().map(|_| ())
    }

    fn read_object_lock_state(&mut self) -> Result<ObjectLockState, String> {
        let retention = match self.read_u8()? {
            0 => None,
            1 => {
                let retain_until_unix_millis = self.read_u64()?;
                let mode = ObjectLockMode::from_u8(self.read_u8()?)
                    .ok_or_else(|| "invalid object lock retention mode".to_string())?;
                Some(
                    ObjectRetention::new(mode, retain_until_unix_millis)
                        .ok_or_else(|| "invalid object lock retention deadline".to_string())?,
                )
            }
            tag => return Err(format!("invalid object retention tag {tag}")),
        };
        let legal_hold = StoredLegalHoldStatus::from_u8(self.read_u8()?)
            .ok_or_else(|| "invalid stored legal hold status".to_string())?;
        Ok(ObjectLockState {
            retention,
            legal_hold,
        })
    }

    fn skip_object_encryption(&mut self) -> Result<(), String> {
        self.read_object_encryption().map(|_| ())
    }

    fn read_object_encryption(&mut self) -> Result<ObjectEncryption, String> {
        let encryption_type = ObjectEncryptionType::from_u8(self.read_u8()?)
            .ok_or_else(|| "invalid object encryption type".to_string())?;
        let state = self.read_optional_bytes_value()?;
        ObjectEncryption::decode(encryption_type, state)
            .map_err(|reason| format!("invalid object encryption state: {reason}"))
    }

    fn skip_owner_identity(&mut self) -> Result<(), String> {
        self.skip_str()?;
        self.skip_str()
    }

    fn read_owner_identity(&mut self) -> Result<OwnerIdentity, String> {
        Ok(OwnerIdentity::new(
            self.read_string("owner principal")?,
            self.read_canonical_user_id()?,
        ))
    }

    fn skip_optional_multipart_checksum_config(&mut self) -> Result<(), String> {
        self.read_optional_multipart_checksum_config().map(|_| ())
    }

    fn read_optional_multipart_checksum_config(
        &mut self,
    ) -> Result<Option<MultipartChecksumConfig>, String> {
        self.read_optional(|decoder| {
            let algorithm = ChecksumAlgorithm::from_wire_tag(decoder.read_u8()?)
                .ok_or_else(|| "invalid multipart checksum algorithm".to_string())?;
            let checksum_type = ChecksumType::from_wire_tag(decoder.read_u8()?)
                .ok_or_else(|| "invalid multipart checksum type".to_string())?;
            MultipartChecksumConfig::new(algorithm, Some(checksum_type))
                .map_err(|error| format!("invalid multipart checksum config: {error}"))
        })
    }

    fn read_bucket_write_reservation_proof(
        &mut self,
    ) -> Result<BucketWriteReservationProof, String> {
        Ok(BucketWriteReservationProof {
            bucket: self.read_bucket_name()?,
            reservation_id: self.read_string("bucket write reservation id")?,
            owner_token: self.read_string("bucket write reservation owner token")?,
            cluster_epoch: ClusterEpoch::new(self.read_u64()?)
                .ok_or_else(|| "invalid bucket write reservation cluster epoch".to_string())?,
            bucket_execution_generation: self.read_u64()?,
            bucket_incarnation_generation: self.read_u64()?,
            operation_kind: self.read_string("bucket write reservation operation kind")?,
            created_at: self.read_u64()?,
            lease_deadline: self.read_u64()?,
            target_context: self.read_optional_string("bucket write reservation target")?,
        })
    }

    fn read_optional_bucket_write_reservation_proof(
        &mut self,
    ) -> Result<Option<BucketWriteReservationProof>, String> {
        self.read_optional(Self::read_bucket_write_reservation_proof)
    }

    fn skip_object_payload_reclaim_claim_proof(&mut self) -> Result<(), String> {
        self.read_u64()?;
        self.read_u8()?;
        self.skip_str()?;
        self.skip_str()?;
        self.read_u64()?;
        Ok(())
    }

    fn read_object_payload_reclaim_claim_proof(
        &mut self,
    ) -> Result<ObjectPayloadReclaimClaimProof, String> {
        let bucket_incarnation_generation = self.read_u64()?;
        let reclaim_kind = ObjectPayloadReclaimKind::from_u8(self.read_u8()?)
            .ok_or_else(|| "invalid object payload reclaim claim kind".to_string())?;
        let claim_id = self.read_string("object payload reclaim claim id")?;
        let owner_token = self.read_string("object payload reclaim owner token")?;
        let cluster_epoch = ClusterEpoch::new(self.read_u64()?)
            .ok_or_else(|| "invalid object payload reclaim claim cluster epoch".to_string())?;
        Ok(ObjectPayloadReclaimClaimProof {
            bucket_incarnation_generation,
            reclaim_kind,
            claim_id,
            owner_token,
            cluster_epoch,
        })
    }

    fn skip_bucket_subresource_mutation(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            1 => {
                let kind = self.read_bucket_subresource_kind()?;
                if kind == BucketSubresourceKind::Tagging {
                    SerializedBucketTagSet::from_current_storage(self.read_string("bucket tags")?)
                        .map_err(|error| format!("invalid bucket tags: {error}"))?;
                } else {
                    self.skip_str()?;
                }
                self.skip_bucket_subresource_aux(kind)
            }
            2 => {
                self.read_bucket_subresource_kind()?;
                Ok(())
            }
            tag => Err(format!("invalid bucket subresource mutation tag {tag}")),
        }
    }

    fn read_bucket_subresource_mutation(&mut self) -> Result<BucketSubresourceMutation, String> {
        match self.read_u8()? {
            1 => {
                let kind = self.read_bucket_subresource_kind()?;
                let body = self.read_string("bucket subresource body")?;
                let aux = self.read_bucket_subresource_aux(kind)?;
                match (kind, aux) {
                    (BucketSubresourceKind::Cors, BucketSubresourceAux::None) => {
                        Ok(BucketSubresourceMutation::PutCors(body))
                    }
                    (BucketSubresourceKind::Tagging, BucketSubresourceAux::None) => {
                        SerializedBucketTagSet::from_current_storage(body)
                            .map(BucketSubresourceMutation::PutTagging)
                            .map_err(|error| format!("invalid bucket tags: {error}"))
                    }
                    (BucketSubresourceKind::Policy, BucketSubresourceAux::Policy { is_public }) => {
                        Ok(BucketSubresourceMutation::PutPolicy { body, is_public })
                    }
                    (BucketSubresourceKind::Lifecycle, BucketSubresourceAux::None) => {
                        Ok(BucketSubresourceMutation::PutLifecycle(body))
                    }
                    _ => Err("bucket subresource kind and auxiliary data disagree".to_string()),
                }
            }
            2 => Ok(BucketSubresourceMutation::Delete {
                kind: self.read_bucket_subresource_kind()?,
            }),
            tag => Err(format!("invalid bucket subresource mutation tag {tag}")),
        }
    }

    fn read_bucket_subresource_kind(&mut self) -> Result<BucketSubresourceKind, String> {
        BucketSubresourceKind::from_u8(self.read_u8()?)
            .ok_or_else(|| "invalid bucket subresource kind".to_string())
    }

    fn skip_bucket_subresource_aux(&mut self, kind: BucketSubresourceKind) -> Result<(), String> {
        match self.read_u8()? {
            0 if matches!(
                kind,
                BucketSubresourceKind::Cors
                    | BucketSubresourceKind::Tagging
                    | BucketSubresourceKind::Lifecycle
            ) =>
            {
                Ok(())
            }
            1 if kind == BucketSubresourceKind::Policy => self.skip_bool(),
            tag => Err(format!(
                "bucket subresource kind {kind:?} does not support aux tag {tag}"
            )),
        }
    }

    fn read_bucket_subresource_aux(
        &mut self,
        kind: BucketSubresourceKind,
    ) -> Result<BucketSubresourceAux, String> {
        match self.read_u8()? {
            0 if matches!(
                kind,
                BucketSubresourceKind::Cors
                    | BucketSubresourceKind::Tagging
                    | BucketSubresourceKind::Lifecycle
            ) =>
            {
                Ok(BucketSubresourceAux::None)
            }
            1 if kind == BucketSubresourceKind::Policy => {
                Ok(BucketSubresourceAux::policy(self.read_bool()?))
            }
            tag => Err(format!(
                "bucket subresource kind {kind:?} does not support aux tag {tag}"
            )),
        }
    }

    fn skip_bucket_encryption(&mut self) -> Result<(), String> {
        match self.read_u8()? {
            0 => {}
            1 => self.read_valid_u8("managed encryption algorithm", 1..=1)?,
            tag => return Err(format!("invalid bucket encryption tag {tag}")),
        }
        self.skip_bool()
    }

    fn read_bucket_encryption(&mut self) -> Result<BucketEncryptionConfig, String> {
        let default_encryption = match self.read_u8()? {
            0 => None,
            1 => Some(
                ManagedEncryptionAlgorithm::from_u8(self.read_u8()?)
                    .ok_or_else(|| "invalid managed encryption algorithm".to_string())?,
            ),
            tag => return Err(format!("invalid bucket encryption tag {tag}")),
        };
        Ok(BucketEncryptionConfig {
            default_encryption,
            sse_c_blocked: self.read_bool()?,
        })
    }

    fn skip_public_access_block(&mut self) -> Result<(), String> {
        self.skip_optional(|decoder| {
            decoder.skip_bool()?;
            decoder.skip_bool()?;
            decoder.skip_bool()?;
            decoder.skip_bool()
        })
    }

    fn read_public_access_block(&mut self) -> Result<Option<PublicAccessBlockConfig>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(PublicAccessBlockConfig {
                block_public_acls: self.read_bool()?,
                ignore_public_acls: self.read_bool()?,
                block_public_policy: self.read_bool()?,
                restrict_public_buckets: self.read_bool()?,
            })),
            tag => Err(format!("invalid public access block optional tag {tag}")),
        }
    }

    fn skip_ownership_controls(&mut self) -> Result<(), String> {
        self.skip_optional(|decoder| decoder.read_valid_u8("bucket object ownership", 0..=2))
    }

    fn read_ownership_controls(&mut self) -> Result<Option<BucketOwnershipControls>, String> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(BucketOwnershipControls {
                object_ownership: BucketObjectOwnership::from_u8(self.read_u8()?)
                    .ok_or_else(|| "invalid bucket object ownership".to_string())?,
            })),
            tag => Err(format!("invalid ownership controls optional tag {tag}")),
        }
    }

    fn skip_bucket_object_lock(&mut self) -> Result<(), String> {
        self.skip_bool()?;
        match self.read_u8()? {
            0 => Ok(()),
            1 => {
                self.read_valid_u8("object lock default retention mode", 0..=1)?;
                match self.read_u8()? {
                    1 | 2 => self.read_nonzero_u32("object lock default retention period"),
                    tag => Err(format!(
                        "invalid object lock default retention period tag {tag}"
                    )),
                }
            }
            tag => Err(format!("invalid bucket object lock retention tag {tag}")),
        }
    }

    fn read_bucket_object_lock(&mut self) -> Result<BucketObjectLockConfig, String> {
        let enabled = self.read_bool()?;
        let default_retention = match self.read_u8()? {
            0 => None,
            1 => {
                let mode = ObjectLockMode::from_u8(self.read_u8()?)
                    .ok_or_else(|| "invalid object lock default retention mode".to_string())?;
                let period =
                    match self.read_u8()? {
                        1 => RetentionPeriod::Days(NonZeroU32::new(self.read_u32()?).ok_or_else(
                            || "object lock default days must be non-zero".to_string(),
                        )?),
                        2 => RetentionPeriod::Years(NonZeroU32::new(self.read_u32()?).ok_or_else(
                            || "object lock default years must be non-zero".to_string(),
                        )?),
                        tag => {
                            return Err(format!(
                                "invalid object lock default retention period tag {tag}"
                            ))
                        }
                    };
                Some(ObjectLockDefaultRetention { mode, period })
            }
            tag => return Err(format!("invalid bucket object lock retention tag {tag}")),
        };
        Ok(BucketObjectLockConfig {
            enabled,
            default_retention,
        })
    }
}

fn encode_create_bucket(out: &mut Vec<u8>, command: &CreateBucketCommand) {
    encode_bucket_record(out, &command.bucket);
}

fn encode_put_bucket_versioning(out: &mut Vec<u8>, command: &PutBucketVersioningCommand) {
    encode_bucket_record(out, &command.bucket);
}

fn encode_put_bucket_acl(out: &mut Vec<u8>, command: &PutBucketAclCommand) {
    encode_bucket_record(out, &command.bucket);
}

fn encode_put_bucket_property(out: &mut Vec<u8>, command: &PutBucketPropertyCommand) {
    encode_bucket_record(out, &command.bucket);
    put_u8(out, command.effect as u8);
}

fn encode_put_bucket_subresource(out: &mut Vec<u8>, command: &PutBucketSubresourceCommand) {
    put_str(out, command.name.as_str());
    encode_bucket_subresource_mutation(out, &command.mutation);
    put_u64(out, command.bucket_execution_generation);
}

fn encode_mark_bucket_deleting(out: &mut Vec<u8>, command: &MarkBucketDeletingCommand) {
    encode_bucket_record(out, &command.bucket);
}

fn encode_delete_finalized_bucket(out: &mut Vec<u8>, command: &DeleteFinalizedBucketCommand) {
    put_str(out, command.bucket.as_str());
    put_u64(out, command.bucket_execution_generation);
    put_u64(out, command.bucket_incarnation_generation);
}

fn encode_reserve_object_generation(
    out: &mut Vec<u8>,
    command: &ReserveObjectGenerationCommand,
    version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_str(out, command.reservation_id.as_str());
    put_u64(out, command.generation_id.get());
    put_u64(out, command.created_at_millis);
    if version >= 16 {
        if let Some(staging) = &command.direct_put_staging {
            put_u8(out, 1);
            out.extend_from_slice(&staging.encode());
        } else {
            put_u8(out, 0);
        }
    }
}

fn encode_release_object_generation(
    out: &mut Vec<u8>,
    command: &ReleaseObjectGenerationCommand,
    version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_str(out, command.reservation_id.as_str());
    if version >= 16 {
        encode_prepared_segment(out, command.staging);
    }
}

fn encode_prepared_segment(
    out: &mut Vec<u8>,
    segment: Option<crate::types::StreamSegmentPreparation>,
) {
    if let Some(segment) = segment {
        put_u8(out, 1);
        out.extend_from_slice(&segment.encode());
    } else {
        put_u8(out, 0);
    }
}

fn encode_reserve_object_version(out: &mut Vec<u8>, command: &ReserveObjectVersionCommand) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    encode_version_id(out, command.version_id);
}

fn encode_commit_direct_put_object(
    out: &mut Vec<u8>,
    command: &CommitDirectPutObjectCommand,
    encoding_version: u16,
) {
    encode_put_live_object(out, &command.object);
    put_u32(out, command.segments.len() as u32);
    for segment in &command.segments {
        encode_object_segment(out, segment, encoding_version);
    }
    put_str(out, command.generation_reservation_id.as_str());
    put_u64(out, command.write_sequence);
    put_u64(out, command.last_modified_millis);
    match &command.stale_payload {
        None => put_u8(out, 0),
        Some(ObjectPayloadReclaimCommand::Segments(reclaim)) => {
            put_u8(out, 1);
            encode_object_segments_reclaim(out, reclaim);
        }
        Some(ObjectPayloadReclaimCommand::Multipart(reclaim)) => {
            put_u8(out, 2);
            encode_multipart_reclaim(out, reclaim);
        }
    }
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
    if encoding_version >= 16 {
        encode_prepared_segment(out, command.staging);
    }
}

fn encode_commit_multipart_object(
    out: &mut Vec<u8>,
    command: &CommitMultipartObjectCommand,
    encoding_version: u16,
) {
    put_str(out, command.upload_id.as_str());
    put_bytes(out, command.completion_fingerprint.as_bytes());
    encode_put_live_object(out, &command.object);
    put_u32(out, command.parts.len() as u32);
    for part in &command.parts {
        encode_object_part(out, part);
    }
    put_u32(out, command.selected_streaming_segments.len() as u32);
    for segment in &command.selected_streaming_segments {
        encode_multipart_part_segment(out, segment, encoding_version);
    }
    put_u32(out, command.omitted_parts.len() as u32);
    for part in &command.omitted_parts {
        encode_multipart_part(out, part, encoding_version);
    }
    put_u32(out, command.omitted_streaming_segments.len() as u32);
    for segment in &command.omitted_streaming_segments {
        encode_multipart_part_segment(out, segment, encoding_version);
    }
    put_u32(out, command.stream_uploads.len() as u32);
    for session in &command.stream_uploads {
        encode_terminal_stream_cleanup(out, session);
    }
    put_u32(out, command.stream_upload_segments.len() as u32);
    for segment in &command.stream_upload_segments {
        encode_stream_upload_segment(out, segment, encoding_version);
    }
    put_u64(out, command.write_sequence);
    put_u64(out, command.last_modified_millis);
    match &command.stale_payload {
        None => put_u8(out, 0),
        Some(ObjectPayloadReclaimCommand::Segments(reclaim)) => {
            put_u8(out, 1);
            encode_object_segments_reclaim(out, reclaim);
        }
        Some(ObjectPayloadReclaimCommand::Multipart(reclaim)) => {
            put_u8(out, 2);
            encode_multipart_reclaim(out, reclaim);
        }
    }
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
    if encoding_version >= 19 {
        encode_optional_u64(out, command.published_segment_cutoff);
        put_u32(out, command.prepared_segments.len() as u32);
        for (session_id, preparation) in &command.prepared_segments {
            put_str(out, session_id.as_str());
            out.extend_from_slice(&preparation.encode());
        }
    }
}

fn encode_delete_object_version(out: &mut Vec<u8>, command: &DeleteObjectVersionCommand) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    encode_version_id(out, command.version_id);
    put_u8(
        out,
        match command.mode {
            DeleteObjectVersionMode::Current => 1,
            DeleteObjectVersionMode::Specific => 2,
        },
    );
    match &command.target {
        DeleteObjectVersionTarget::DeleteMarker { write_sequence } => {
            put_u8(out, 1);
            put_u64(out, *write_sequence);
        }
        DeleteObjectVersionTarget::Live {
            generation_id,
            layout,
            payload,
        } => {
            put_u8(out, 2);
            put_u64(out, generation_id.get());
            encode_object_layout(out, *layout);
            match payload {
                ObjectPayloadReclaimCommand::Segments(reclaim) => {
                    put_u8(out, 1);
                    encode_object_segments_reclaim(out, reclaim);
                }
                ObjectPayloadReclaimCommand::Multipart(reclaim) => {
                    put_u8(out, 2);
                    encode_multipart_reclaim(out, reclaim);
                }
            }
        }
    }
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
}

fn encode_insert_delete_marker(out: &mut Vec<u8>, command: &InsertDeleteMarkerCommand) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    encode_version_id(out, command.version_id);
    put_str(out, &command.owner.principal);
    put_str(out, command.owner.canonical_id.as_str());
    put_u64(out, command.write_sequence);
    put_u64(out, command.last_modified_millis);
    match &command.stale_payload {
        None => put_u8(out, 0),
        Some(ObjectPayloadReclaimCommand::Segments(reclaim)) => {
            put_u8(out, 1);
            encode_object_segments_reclaim(out, reclaim);
        }
        Some(ObjectPayloadReclaimCommand::Multipart(reclaim)) => {
            put_u8(out, 2);
            encode_multipart_reclaim(out, reclaim);
        }
    }
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
}

fn encode_put_object_metadata(out: &mut Vec<u8>, command: &PutObjectMetadataCommand) {
    encode_live_object_record(out, &command.object);
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
}

fn encode_create_stream_upload(out: &mut Vec<u8>, command: &CreateStreamUploadCommand) {
    encode_stream_upload_command_record(out, &command.session);
    put_u64(out, command.payload_generation.get());
    put_u64(out, command.initial_next_segment_vid.get());
    encode_optional_u64(out, command.cleanup_after);
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
    put_u32(out, command.allocation_issuer.node_id.as_u32());
    out.extend_from_slice(&command.allocation_issuer.lifetime);
}

fn encode_append_stream_segment(
    out: &mut Vec<u8>,
    command: &AppendStreamSegmentCommand,
    encoding_version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    encode_stream_upload_target(out, &command.target);
    encode_stream_upload_segment(out, &command.segment, encoding_version);
    if encoding_version >= 15 {
        encode_optional_u64(out, command.publication_cutoff);
    }
}

fn encode_abort_stream_upload(
    out: &mut Vec<u8>,
    command: &AbortStreamUploadCommand,
    encoding_version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_str(out, command.session_id.as_str());
    put_u32(out, command.staged_segments.len() as u32);
    for segment in &command.staged_segments {
        encode_stream_upload_segment(out, segment, encoding_version);
    }
    encode_optional_bucket_write_reservation_proof(
        out,
        command.stream_create_bucket_write_reservation.as_ref(),
    );
    if encoding_version >= 14 {
        if let Some(preparation) = command.prepared_segment {
            put_u8(out, 1);
            out.extend_from_slice(&preparation.encode());
        } else {
            put_u8(out, 0);
        }
    }
    if encoding_version >= 15 {
        encode_optional_u64(out, command.published_segment_cutoff);
    }
}

fn encode_commit_stream_part(
    out: &mut Vec<u8>,
    command: &CommitStreamPartCommand,
    encoding_version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_str(out, command.session_id.as_str());
    encode_multipart_upload(out, &command.upload);
    encode_multipart_part(out, &command.part, encoding_version);
    put_u32(out, command.segments.len() as u32);
    for segment in &command.segments {
        encode_multipart_part_segment(out, segment, encoding_version);
    }
    match &command.existing_part {
        None => put_u8(out, 0),
        Some(part) => {
            put_u8(out, 1);
            encode_multipart_part(out, part, encoding_version);
        }
    }
    put_u32(out, command.displaced_segments.len() as u32);
    for segment in &command.displaced_segments {
        encode_multipart_part_segment(out, segment, encoding_version);
    }
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
}

fn encode_create_multipart_upload(out: &mut Vec<u8>, command: &CreateMultipartUploadCommand) {
    encode_multipart_upload(out, &command.upload);
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
}

fn encode_abort_multipart_upload(
    out: &mut Vec<u8>,
    command: &AbortMultipartUploadCommand,
    encoding_version: u16,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_str(out, command.upload_id.as_str());
    encode_abort_multipart_upload_cleanup(out, &command.cleanup, encoding_version);
    encode_bucket_write_reservation_proof(out, &command.bucket_write_reservation);
    if encoding_version >= 17 {
        encode_optional_u64(out, command.cleanup.published_segment_cutoff);
        put_u32(out, command.cleanup.prepared_segments.len() as u32);
        for (session_id, preparation) in &command.cleanup.prepared_segments {
            put_str(out, session_id.as_str());
            out.extend_from_slice(&preparation.encode());
        }
    }
}

fn encode_delete_object_payload_reclaim(
    out: &mut Vec<u8>,
    command: &DeleteObjectPayloadReclaimCommand,
) {
    put_str(out, command.bucket.as_str());
    put_str(out, command.key.as_str());
    put_u64(out, command.generation_id.get());
    encode_object_payload_reclaim(out, &command.payload);
    encode_object_payload_reclaim_claim_proof(out, &command.reclaim_claim);
}

fn encode_advance_multipart_completion_barrier(
    out: &mut Vec<u8>,
    command: &AdvanceMultipartCompletionBarrierCommand,
) {
    put_str(out, command.bucket.as_str());
    put_u64(out, command.barrier_sequence);
}

fn encode_object_payload_reclaim(out: &mut Vec<u8>, reclaim: &ObjectPayloadReclaimCommand) {
    match reclaim {
        ObjectPayloadReclaimCommand::Segments(reclaim) => {
            put_u8(out, 0);
            encode_object_segments_reclaim(out, reclaim);
        }
        ObjectPayloadReclaimCommand::Multipart(reclaim) => {
            put_u8(out, 1);
            encode_multipart_reclaim(out, reclaim);
        }
    }
}

fn encode_abort_multipart_upload_cleanup(
    out: &mut Vec<u8>,
    cleanup: &AbortMultipartUploadCleanup,
    encoding_version: u16,
) {
    encode_multipart_upload(out, &cleanup.upload);
    put_u32(out, cleanup.parts.len() as u32);
    for part in &cleanup.parts {
        encode_multipart_part(out, part, encoding_version);
    }
    put_u32(out, cleanup.streaming_segments.len() as u32);
    for segment in &cleanup.streaming_segments {
        encode_multipart_part_segment(out, segment, encoding_version);
    }
    put_u32(out, cleanup.stream_uploads.len() as u32);
    for session in &cleanup.stream_uploads {
        encode_terminal_stream_cleanup(out, session);
    }
    put_u32(out, cleanup.stream_upload_segments.len() as u32);
    for segment in &cleanup.stream_upload_segments {
        encode_stream_upload_segment(out, segment, encoding_version);
    }
}

fn encode_stream_upload_command_record(out: &mut Vec<u8>, session: &StreamUploadCommandRecord) {
    put_str(out, session.session_id.as_str());
    put_str(out, session.bucket.as_str());
    put_str(out, session.key.as_str());
    encode_stream_upload_target(out, &session.target);
    put_u8(out, session.state as u8);
    put_u64(out, session.created_at);
    put_u64(out, session.bucket_incarnation_generation);
    encode_object_encryption(out, &session.encryption);
}

fn encode_terminal_stream_cleanup(out: &mut Vec<u8>, session: &TerminalStreamCleanupRecord) {
    put_str(out, session.session_id.as_str());
    put_str(out, session.bucket.as_str());
    put_str(out, session.key.as_str());
    encode_stream_upload_target(out, &session.target);
    put_u8(out, session.state as u8);
    put_u64(out, session.created_at);
    put_u64(out, session.bucket_incarnation_generation);
    encode_object_encryption(out, &session.encryption);
}

fn encode_multipart_upload(out: &mut Vec<u8>, upload: &MultipartUploadRecord) {
    put_str(out, upload.upload_id.as_str());
    put_str(out, upload.bucket.as_str());
    put_str(out, upload.key.as_str());
    put_u64(out, upload.initiated_at);
    put_u8(out, upload.state as u8);
    encode_optional_str(out, upload.tags.as_ref().map(|tags| tags.as_str()));
    put_bytes(out, upload.metadata_blob.as_slice());
    put_bytes(out, upload.system_metadata_blob.as_slice());
    encode_owner_identity(out, &upload.initiator);
    encode_owner_identity(out, &upload.owner);
    encode_acl_grants(out, &upload.acl_grants);
    put_bool(out, upload.public_read);
    put_u64(out, upload.object_generation_id.get());
    encode_multipart_object_identity(out, upload.initiated_object_identity);
    encode_object_lock_state(out, upload.object_lock);
    encode_optional_multipart_checksum_config(out, upload.checksum);
    encode_object_encryption(out, &upload.encryption);
}

fn encode_multipart_object_identity(
    out: &mut Vec<u8>,
    identity: Option<crate::MultipartObjectIdentity>,
) {
    match identity {
        None => put_u8(out, 0),
        Some(crate::MultipartObjectIdentity::Live {
            version_id,
            generation_id,
        }) => {
            put_u8(out, 1);
            encode_version_id(out, version_id);
            put_u64(out, generation_id.get());
        }
        Some(crate::MultipartObjectIdentity::DeleteMarker {
            version_id,
            write_sequence,
        }) => {
            put_u8(out, 2);
            encode_version_id(out, version_id);
            put_u64(out, write_sequence);
        }
    }
}

fn encode_put_live_object(out: &mut Vec<u8>, object: &PutLiveObjectReq) {
    put_str(out, object.bucket.as_str());
    put_str(out, object.key.as_str());
    encode_version_id(out, object.version_id);
    put_str(out, &object.owner.principal);
    put_str(out, object.owner.canonical_id.as_str());
    encode_acl_grants(out, &object.acl_grants);
    put_bool(out, object.public_read);
    put_u64(out, object.generation_id.get());
    put_u64(out, object.size);
    encode_object_etag(out, object.etag);
    put_u8(out, object.ec.k);
    put_u8(out, object.ec.m);
    encode_object_layout(out, object.layout);
    encode_optional_str(out, object.tags.as_ref().map(SerializedTagSet::as_str));
    encode_optional_bytes(
        out,
        object.metadata_blob.as_ref().map(|blob| blob.as_slice()),
    );
    encode_optional_bytes(
        out,
        object
            .system_metadata_blob
            .as_ref()
            .map(|blob| blob.as_slice()),
    );
    encode_object_lock_state(out, object.object_lock);
    encode_object_encryption(out, &object.encryption);
}

fn encode_live_object_record(out: &mut Vec<u8>, object: &LiveObjectRecord) {
    put_str(out, object.bucket.as_str());
    put_str(out, object.key.as_str());
    encode_version_id(out, object.version_id);
    encode_owner_identity(out, &object.owner);
    encode_acl_grants(out, &object.acl_grants);
    put_bool(out, object.public_read);
    put_u64(out, object.generation_id.get());
    put_u64(out, object.size);
    encode_object_etag(out, object.etag);
    put_u64(out, object.last_modified);
    encode_optional_u64(out, object.became_noncurrent_at);
    put_u8(out, object.storage_class as u8);
    put_u8(out, object.ec.k);
    put_u8(out, object.ec.m);
    encode_object_layout(out, object.layout);
    encode_optional_str(out, object.tags.as_ref().map(SerializedTagSet::as_str));
    encode_optional_bytes(
        out,
        object.metadata_blob.as_ref().map(|blob| blob.as_slice()),
    );
    encode_optional_bytes(
        out,
        object
            .system_metadata_blob
            .as_ref()
            .map(|blob| blob.as_slice()),
    );
    encode_object_lock_state(out, object.object_lock);
    encode_object_encryption(out, &object.encryption);
}

fn encode_bucket_record(out: &mut Vec<u8>, bucket: &BucketRecord) {
    put_str(out, bucket.name.as_str());
    put_str(out, &bucket.owner_principal);
    put_str(out, bucket.owner_canonical_id.as_str());
    put_u64(out, bucket.created_at);
    put_u16(out, bucket.region);
    put_u8(out, bucket.state as u8);
    put_u8(out, bucket.versioning as u8);
    encode_object_lock(out, bucket.object_lock);
    encode_acl_grants(out, &bucket.acl_grants);
    put_bool(out, bucket.public_read);
    put_bool(out, bucket.public_write);
    encode_public_access_block(out, bucket.public_access_block);
    encode_ownership_controls(out, bucket.ownership_controls);
    put_bool(out, bucket.bucket_policy_public);
    put_u64(out, bucket.bucket_policy_generation);
    put_u64(out, bucket.bucket_lifecycle_generation);
    put_u64(out, bucket.bucket_execution_generation);
    put_u64(out, bucket.bucket_incarnation_generation);
    put_bytes(out, bucket.multipart_upload_id_key.as_bytes());
    put_u64(out, bucket.multipart_completion_barrier_sequence);
    put_bool(out, bucket.bucket_abac_enabled);
    encode_bucket_encryption(out, bucket.encryption);
}

fn encode_object_segment(out: &mut Vec<u8>, segment: &ObjectSegmentRecord, encoding_version: u16) {
    put_str(out, segment.bucket.as_str());
    put_str(out, segment.key.as_str());
    encode_version_id(out, segment.version_id);
    put_u32(out, segment.segment_index);
    put_u64(out, segment.size);
    put_u64(out, segment.segment_crc64);
    put_bytes(out, &segment.segment_okh);
    put_u64(out, segment.segment_vid.get());
    put_u32(out, segment.data_pg_id);
    put_u64(out, segment.placement_cluster_epoch.get());
    put_u8(out, segment.ec_k);
    put_u8(out, segment.ec_m);
    if encoding_version >= 11 {
        encode_optional_bytes(
            out,
            segment
                .shard_integrity
                .as_ref()
                .map(|witness| witness.encode())
                .as_deref(),
        );
    }
}

fn encode_object_part(out: &mut Vec<u8>, part: &ObjectPartRecord) {
    put_str(out, part.bucket.as_str());
    put_str(out, part.key.as_str());
    encode_version_id(out, part.version_id);
    put_u32(out, part.part_number);
    put_u64(out, part.size);
    put_u64(out, part.payload_crc64);
    put_bytes(out, &part.etag);
    put_u8(out, part.etag_kind as u8);
    put_u64(out, part.part_vid.get());
    put_u64(out, part.placement_cluster_epoch.get());
    put_u8(out, part.ec_k);
    put_u8(out, part.ec_m);
    put_u32(out, part.data_pg_id);
    encode_optional_bytes(
        out,
        part.checksum.as_ref().map(|checksum| checksum.as_slice()),
    );
}

fn encode_multipart_part(out: &mut Vec<u8>, part: &MultipartPartRecord, encoding_version: u16) {
    put_str(out, part.upload_id.as_str());
    put_u32(out, part.part_number);
    put_u32(out, part.generation);
    put_u64(out, part.size);
    put_u64(out, part.payload_crc64);
    put_bytes(out, &part.etag);
    put_u8(out, part.etag_kind as u8);
    put_u64(out, part.part_vid.get());
    put_u64(out, part.placement_cluster_epoch.get());
    put_u8(out, part.ec_k);
    put_u8(out, part.ec_m);
    put_u64(out, part.last_modified);
    encode_optional_bytes(
        out,
        part.checksum.as_ref().map(|checksum| checksum.as_slice()),
    );
    if encoding_version >= 18 {
        encode_optional_u64(out, part.published_segment_cutoff);
    }
}

fn encode_multipart_part_segment(
    out: &mut Vec<u8>,
    segment: &MultipartPartSegmentRecord,
    encoding_version: u16,
) {
    put_str(out, segment.bucket.as_str());
    put_str(out, segment.key.as_str());
    put_str(out, segment.upload_id.as_str());
    put_u64(out, segment.version_id);
    put_u32(out, segment.part_number);
    put_u32(out, segment.segment_index);
    put_u64(out, segment.size);
    put_u64(out, segment.segment_crc64);
    put_bytes(out, &segment.segment_okh);
    put_u64(out, segment.segment_vid.get());
    put_u32(out, segment.data_pg_id);
    put_u64(out, segment.placement_cluster_epoch.get());
    put_u8(out, segment.ec_k);
    put_u8(out, segment.ec_m);
    if encoding_version >= 11 {
        encode_optional_bytes(
            out,
            segment
                .shard_integrity
                .as_ref()
                .map(|witness| witness.encode())
                .as_deref(),
        );
    }
}

fn encode_stream_upload_target(out: &mut Vec<u8>, target: &StreamUploadTarget) {
    match target {
        StreamUploadTarget::PutObject => put_u8(out, 0),
        StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } => {
            put_u8(out, 1);
            put_str(out, upload_id.as_str());
            put_u32(out, *part_number);
        }
    }
}

fn encode_stream_upload_segment(
    out: &mut Vec<u8>,
    segment: &StreamUploadSegmentRecord,
    encoding_version: u16,
) {
    put_str(out, segment.session_id.as_str());
    put_u32(out, segment.segment_index);
    put_u64(out, segment.size);
    put_u64(out, segment.segment_crc64);
    put_u64(out, segment.payload_crc64);
    put_bytes(out, &segment.segment_okh);
    put_u64(out, segment.segment_vid.get());
    put_u32(out, segment.data_pg_id);
    put_u64(out, segment.placement_cluster_epoch.get());
    put_u8(out, segment.ec_k);
    put_u8(out, segment.ec_m);
    if encoding_version >= 11 {
        encode_optional_bytes(
            out,
            segment
                .shard_integrity
                .as_ref()
                .map(|witness| witness.encode())
                .as_deref(),
        );
    }
}

fn encode_object_segments_reclaim(out: &mut Vec<u8>, reclaim: &ObjectSegmentsReclaimRecord) {
    put_str(out, reclaim.bucket.as_str());
    put_str(out, reclaim.key.as_str());
    put_u64(out, reclaim.generation_id.get());
    put_u64(out, reclaim.created_at);
    put_u32(out, reclaim.segments.len() as u32);
    for segment in &reclaim.segments {
        put_u32(out, segment.segment_index);
        put_bytes(out, &segment.segment_okh);
        put_u64(out, segment.segment_vid.get());
        put_u32(out, segment.data_pg_id);
        put_u64(out, segment.placement_cluster_epoch.get());
        put_u8(out, segment.ec.k);
        put_u8(out, segment.ec.m);
    }
}

fn encode_multipart_reclaim(out: &mut Vec<u8>, reclaim: &MultipartReclaimRecord) {
    put_str(out, reclaim.bucket.as_str());
    put_str(out, reclaim.key.as_str());
    put_u64(out, reclaim.generation_id.get());
    put_u64(out, reclaim.created_at);
    put_u32(out, reclaim.parts.len() as u32);
    for part in &reclaim.parts {
        put_u32(out, part.part_number);
        put_u32(out, part.segments.len() as u32);
        for segment in &part.segments {
            put_u32(out, segment.part_number);
            put_u32(out, segment.segment_index);
            put_bytes(out, &segment.segment_okh);
            put_u64(out, segment.segment_vid.get());
            put_u32(out, segment.data_pg_id);
            put_u64(out, segment.placement_cluster_epoch.get());
            put_u8(out, segment.ec.k);
            put_u8(out, segment.ec.m);
        }
    }
}

fn encode_version_id(out: &mut Vec<u8>, version_id: VersionId) {
    put_u64(out, version_id.to_u64());
}

fn encode_object_etag(out: &mut Vec<u8>, etag: ObjectEtag) {
    match etag {
        ObjectEtag::SinglePart(crc64) => {
            put_u8(out, 1);
            put_bytes(out, &crc64);
        }
        ObjectEtag::MultipartComposite { crc64, parts } => {
            put_u8(out, 2);
            put_bytes(out, &crc64);
            put_u32(out, parts.get());
        }
    }
}

fn encode_object_layout(out: &mut Vec<u8>, layout: ObjectLayout) {
    match layout {
        ObjectLayout::Standard => put_u8(out, 1),
        ObjectLayout::MultipartManifest { parts_count } => {
            put_u8(out, 2);
            put_u32(out, parts_count.get());
        }
    }
}

fn encode_object_lock_state(out: &mut Vec<u8>, object_lock: ObjectLockState) {
    match object_lock.retention {
        None => put_u8(out, 0),
        Some(retention) => {
            put_u8(out, 1);
            put_u64(out, retention.retain_until_unix_millis());
            put_u8(
                out,
                match retention.mode {
                    ObjectLockMode::Governance => 0,
                    ObjectLockMode::Compliance => 1,
                },
            );
        }
    }
    put_u8(out, object_lock.legal_hold as u8);
}

fn encode_object_encryption(out: &mut Vec<u8>, encryption: &ObjectEncryption) {
    put_u8(out, encryption.encryption_type() as u8);
    encode_optional_bytes(out, encryption.encode_state().as_deref());
}

fn encode_owner_identity(out: &mut Vec<u8>, owner: &OwnerIdentity) {
    put_str(out, &owner.principal);
    put_str(out, owner.canonical_id.as_str());
}

fn encode_optional_multipart_checksum_config(
    out: &mut Vec<u8>,
    checksum: Option<crate::MultipartChecksumConfig>,
) {
    match checksum {
        None => put_u8(out, 0),
        Some(checksum) => {
            put_u8(out, 1);
            put_u8(out, checksum.algorithm().wire_tag());
            put_u8(out, checksum.checksum_type().wire_tag());
        }
    }
}

fn encode_optional_str(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => put_u8(out, 0),
        Some(value) => {
            put_u8(out, 1);
            put_str(out, value);
        }
    }
}

fn encode_optional_bytes(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        None => put_u8(out, 0),
        Some(value) => {
            put_u8(out, 1);
            put_bytes(out, value);
        }
    }
}

fn encode_optional_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => put_u8(out, 0),
        Some(value) => {
            put_u8(out, 1);
            put_u64(out, value);
        }
    }
}

fn encode_optional_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => put_u8(out, 0),
        Some(value) => {
            put_u8(out, 1);
            put_str(out, value);
        }
    }
}

fn encode_bucket_write_reservation_proof(out: &mut Vec<u8>, proof: &BucketWriteReservationProof) {
    put_str(out, proof.bucket.as_str());
    put_str(out, &proof.reservation_id);
    put_str(out, &proof.owner_token);
    put_u64(out, proof.cluster_epoch.get());
    put_u64(out, proof.bucket_execution_generation);
    put_u64(out, proof.bucket_incarnation_generation);
    put_str(out, &proof.operation_kind);
    put_u64(out, proof.created_at);
    put_u64(out, proof.lease_deadline);
    encode_optional_string(out, proof.target_context.as_deref());
}

fn encode_optional_bucket_write_reservation_proof(
    out: &mut Vec<u8>,
    proof: Option<&BucketWriteReservationProof>,
) {
    match proof {
        Some(proof) => {
            put_u8(out, 1);
            encode_bucket_write_reservation_proof(out, proof);
        }
        None => put_u8(out, 0),
    }
}

fn encode_object_payload_reclaim_claim_proof(
    out: &mut Vec<u8>,
    proof: &ObjectPayloadReclaimClaimProof,
) {
    put_u64(out, proof.bucket_incarnation_generation);
    put_u8(out, proof.reclaim_kind as u8);
    put_str(out, &proof.claim_id);
    put_str(out, &proof.owner_token);
    put_u64(out, proof.cluster_epoch.get());
}

fn encode_bucket_subresource_mutation(out: &mut Vec<u8>, mutation: &BucketSubresourceMutation) {
    match mutation {
        BucketSubresourceMutation::PutCors(body) => {
            put_u8(out, 1);
            encode_bucket_subresource_kind(out, BucketSubresourceKind::Cors);
            put_str(out, body);
            encode_bucket_subresource_aux(out, BucketSubresourceAux::None);
        }
        BucketSubresourceMutation::PutTagging(tags) => {
            put_u8(out, 1);
            encode_bucket_subresource_kind(out, BucketSubresourceKind::Tagging);
            put_str(out, tags.as_str());
            encode_bucket_subresource_aux(out, BucketSubresourceAux::None);
        }
        BucketSubresourceMutation::PutPolicy { body, is_public } => {
            put_u8(out, 1);
            encode_bucket_subresource_kind(out, BucketSubresourceKind::Policy);
            put_str(out, body);
            encode_bucket_subresource_aux(out, BucketSubresourceAux::policy(*is_public));
        }
        BucketSubresourceMutation::PutLifecycle(body) => {
            put_u8(out, 1);
            encode_bucket_subresource_kind(out, BucketSubresourceKind::Lifecycle);
            put_str(out, body);
            encode_bucket_subresource_aux(out, BucketSubresourceAux::None);
        }
        BucketSubresourceMutation::Delete { kind } => {
            put_u8(out, 2);
            encode_bucket_subresource_kind(out, *kind);
        }
    }
}

fn encode_bucket_subresource_kind(out: &mut Vec<u8>, kind: BucketSubresourceKind) {
    put_u8(out, kind as u8);
}

fn encode_bucket_subresource_aux(out: &mut Vec<u8>, aux: BucketSubresourceAux) {
    match aux {
        BucketSubresourceAux::None => put_u8(out, 0),
        BucketSubresourceAux::Policy { is_public } => {
            put_u8(out, 1);
            put_bool(out, is_public);
        }
    }
}

fn encode_bucket_encryption(out: &mut Vec<u8>, config: BucketEncryptionConfig) {
    match config.default_encryption {
        None => put_u8(out, 0),
        Some(ManagedEncryptionAlgorithm::Aes256) => {
            put_u8(out, 1);
            put_u8(out, ManagedEncryptionAlgorithm::Aes256 as u8);
        }
    }
    put_bool(out, config.sse_c_blocked);
}

fn encode_public_access_block(out: &mut Vec<u8>, config: Option<PublicAccessBlockConfig>) {
    match config {
        None => put_u8(out, 0),
        Some(config) => {
            put_u8(out, 1);
            put_bool(out, config.block_public_acls);
            put_bool(out, config.ignore_public_acls);
            put_bool(out, config.block_public_policy);
            put_bool(out, config.restrict_public_buckets);
        }
    }
}

fn encode_ownership_controls(out: &mut Vec<u8>, config: Option<BucketOwnershipControls>) {
    match config {
        None => put_u8(out, 0),
        Some(config) => {
            put_u8(out, 1);
            put_u8(
                out,
                match config.object_ownership {
                    BucketObjectOwnership::BucketOwnerEnforced => 0,
                    BucketObjectOwnership::BucketOwnerPreferred => 1,
                    BucketObjectOwnership::ObjectWriter => 2,
                },
            );
        }
    }
}

fn encode_object_lock(out: &mut Vec<u8>, object_lock: BucketObjectLockConfig) {
    put_bool(out, object_lock.enabled);
    match object_lock.default_retention {
        None => put_u8(out, 0),
        Some(ObjectLockDefaultRetention { mode, period }) => {
            put_u8(out, 1);
            put_u8(
                out,
                match mode {
                    ObjectLockMode::Governance => 0,
                    ObjectLockMode::Compliance => 1,
                },
            );
            match period {
                RetentionPeriod::Days(days) => {
                    put_u8(out, 1);
                    put_u32(out, days.get());
                }
                RetentionPeriod::Years(years) => {
                    put_u8(out, 2);
                    put_u32(out, years.get());
                }
            }
        }
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    put_bytes(out, value.as_bytes());
}

fn encode_acl_grants(out: &mut Vec<u8>, grants: &AclGrants) {
    let stored = StoredAclGrants::from_grants(grants);
    put_str(out, stored.as_storage_str());
}

fn put_bool(out: &mut Vec<u8>, value: bool) {
    put_u8(out, u8::from(value));
}

fn put_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::types::{
        ChecksumAlgorithm, ChecksumType, EcShape, MultipartChecksumConfig,
        MultipartReclaimPartSegmentRecord, ObjectSegmentsReclaimSegmentRecord, OwnerIdentity,
        SerializedMetadataBlob, SerializedSystemMetadataBlob, SseS3ObjectState, StorageClass,
        SSE_S3_CHECKSUM_NONCE_LEN, SSE_S3_SEGMENT_NONCE_PREFIX_LEN, SSE_S3_WRAPPED_DEK_LEN,
        SSE_S3_WRAP_NONCE_LEN,
    };

    const IMMUTABLE_V8_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        0x71a9bbc9ce6a4fd0,
        0x8697ef94149db4bc,
        0x61e7f8e2afd78c9f,
        0x0412af3aa90e32ca,
        0xc4a86c877b1c0c2c,
        0x66d202f5d9712865,
        0xaa66d925e5636dad,
        0x8d57d9e2b7f4a004,
        0x6a3fdd87a4c32dc6,
        0xa7e13d241790dd39,
        0x21cafc8ba2f6aeec,
        0x58de2febf2be7113,
        0x5557a041275887df,
        0xb4670776e325241e,
        0x1ec1fe03d7650627,
        0x0959cfe7ac8f5973,
        0x9d60968757eaf6b3,
        0x28f9b55e7857054b,
        0x23e3a99024fcc267,
        0x47e5a0e3e83cb014,
        0x6b109e9e9ffa40f0,
        0x79e56095cf71ee33,
        0x161da0cc5f64396a,
        0x3ab8eb397b567b2c,
        0x826e52beae0fedb3,
        0x444848e146e7aa8f,
        0xa6b95fe10fa3193c,
        0x51fb982ed65dc1a6,
        0xf0cac1d2c9877f40,
        0xe3f90eee6e075dbd,
    ];
    const IMMUTABLE_V9_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        0x560b92ed27206719,
        0x73f31f71b0768f45,
        0xa54d6796eed17c66,
        0x3f2b08a56ce4b720,
        0x2965bbd38603c665,
        0xcff8d9c66eeae3c9,
        0x4badc6c95dbb83c8,
        0xc0c61800736607cf,
        0xde032085ff9700ab,
        0xdbe56a55330c853f,
        0x54f2176004fde949,
        0xa8e28bddc869006b,
        0xa7d06b75c54d9165,
        0xa5ee3b52193411b5,
        0xc96729af359631c9,
        0x474e24dda919ae87,
        0xfb2100bea73327c0,
        0x218688cd6c394aee,
        0xe74f7ba138ebc000,
        0xf0dad41b5838eed2,
        0x3de7e7bf451096fb,
        0x4113393c1d6c0f79,
        0xa4e2faf23d9c73ba,
        0x0895a2a73cef327a,
        0x353e3a18274cb6fc,
        0x26b4d61219b7db7d,
        0x1bd6b489d18901a8,
        0xcd05f457ba38e599,
        0xed6b3fe9aa005ae5,
        0xbab1ba7d2cabcfed,
    ];
    const V8_PLAINTEXT_ALL_VARIANT_INDICES: [usize; 14] =
        [3, 4, 5, 12, 13, 14, 15, 16, 17, 18, 19, 20, 24, 27];
    const V9_STREAM_SESSION_VARIANT_INDICES: [usize; 5] = [5, 18, 19, 20, 21];
    const IMMUTABLE_V10_SSE_S3_V1_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        0x3eede9801cfe1e42,
        0x5887280c05dc5025,
        0xdc6be059754dfe06,
        0xf8b0e7b21f92730a,
        0xb8eff0fa52f168d3,
        0x41d09b39d9189d8a,
        0x5d29c0afcc45220c,
        0x16745a273ed1ef92,
        0x369f01d04afce477,
        0x5fe993c65ea86d35,
        0xcbbb2b5ceee021a6,
        0x8c7e41d4df870088,
        0x1fff77945fc492d1,
        0xb20aff9aa7c196d7,
        0xac6a53153bdf3c01,
        0x50aae01517ec29e5,
        0x5ff7aefea9d7c581,
        0x808236379c74e1f7,
        0xed41ae2b9b0e0d5a,
        0xf6450668c308d33f,
        0x8c6503dad056ef7a,
        0x6a1c8716af07d6ae,
        0x473a32e3c2033fa1,
        0x5ee27805f424e980,
        0x94236a1a1c2d80f8,
        0x81b17507f847496b,
        0xe8bfaf63eb60bb7f,
        0xdae1309f04cd62fb,
        0xcb893da40e89340a,
        0x516867c8eb5e791d,
    ];
    const IMMUTABLE_V11_SSE_S3_V2_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        1_823_888_188_837_738_123,
        12_530_097_086_218_595_292,
        1_783_846_759_543_017_215,
        10_050_672_025_233_015_300,
        16_534_724_818_661_857_159,
        2_700_264_224_357_224_519,
        13_610_686_504_679_361_641,
        6_621_870_101_727_758_425,
        9_413_645_625_304_074_522,
        2_588_941_653_116_204_339,
        13_728_027_982_590_338_563,
        8_953_971_771_838_591_472,
        3_839_912_953_839_916_107,
        17_270_698_009_279_100_277,
        18_217_185_878_674_340_207,
        11_003_306_087_498_250_939,
        13_020_660_153_053_595_592,
        15_764_866_958_061_579_827,
        10_940_282_028_130_375_869,
        17_764_028_679_422_752_289,
        11_189_014_126_277_639_198,
        10_341_524_258_151_998_188,
        17_598_587_499_391_051_976,
        15_555_201_368_631_162_286,
        1_081_647_283_440_392_892,
        16_379_006_855_824_226_457,
        6_183_517_103_309_104_107,
        8_177_063_759_163_616_889,
        15_431_799_212_681_859_503,
        585_700_342_204_918_605,
    ];
    const IMMUTABLE_V11_SSE_S3_V3_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        1_823_888_188_837_738_123,
        12_530_097_086_218_595_292,
        1_783_846_759_543_017_215,
        4_212_210_670_036_808_465,
        14_450_515_335_841_250_778,
        10_622_006_085_364_840_456,
        13_610_686_504_679_361_641,
        6_621_870_101_727_758_425,
        9_413_645_625_304_074_522,
        2_588_941_653_116_204_339,
        13_728_027_982_590_338_563,
        8_953_971_771_838_591_472,
        1_830_763_345_913_125_222,
        16_403_971_120_307_090_655,
        15_379_492_619_039_414_092,
        3_904_435_545_353_880_419,
        4_337_984_595_722_888_047,
        13_052_227_853_169_847_736,
        10_812_074_239_725_525_635,
        971_627_406_072_573_580,
        13_500_251_228_179_067_718,
        9_071_341_850_110_681_024,
        17_598_587_499_391_051_976,
        15_555_201_368_631_162_286,
        8_459_477_688_494_080_135,
        16_379_006_855_824_226_457,
        6_183_517_103_309_104_107,
        10_883_620_844_368_546_849,
        15_431_799_212_681_859_503,
        585_700_342_204_918_605,
    ];
    const IMMUTABLE_V11_SSE_S3_V4_ALL_VARIANT_CHECKSUMS: [u64; 30] = [
        1_823_888_188_837_738_123,
        12_530_097_086_218_595_292,
        1_783_846_759_543_017_215,
        17_858_848_157_294_608_060,
        7_134_733_398_828_026_607,
        1_843_562_537_221_042_982,
        13_610_686_504_679_361_641,
        6_621_870_101_727_758_425,
        9_413_645_625_304_074_522,
        2_588_941_653_116_204_339,
        13_728_027_982_590_338_563,
        8_953_971_771_838_591_472,
        17_631_579_246_827_314_322,
        4_497_604_267_552_394_245,
        6_729_229_385_669_463_065,
        4_795_384_904_553_294_974,
        3_312_595_607_235_474_276,
        5_798_076_562_073_984_309,
        16_678_183_066_430_423_000,
        2_337_570_449_713_525_698,
        5_265_562_070_442_450_937,
        16_430_862_501_248_150_941,
        17_598_587_499_391_051_976,
        15_555_201_368_631_162_286,
        7_565_154_432_215_251_451,
        16_379_006_855_824_226_457,
        6_183_517_103_309_104_107,
        7_758_223_525_012_698_668,
        15_431_799_212_681_859_503,
        585_700_342_204_918_605,
    ];

    fn decode_metadata_command_envelope_for_test(
        bytes: &[u8],
    ) -> Result<MetadataCommandEnvelope, MetadataCommandFormatError> {
        decode_metadata_command_envelope(
            bytes,
            &crate::node_runtime::MetadataCommandDecodeAuthority::new_for_test(),
        )
    }

    fn object_encryption_carrier_count(payload: &MetadataCommandPayload) -> usize {
        match payload {
            MetadataCommandPayload::CommitDirectPutObject(_) => 1,
            MetadataCommandPayload::CommitMultipartObject(command) => {
                1 + command.stream_uploads.len()
            }
            MetadataCommandPayload::PutObjectMetadata(_) => 1,
            MetadataCommandPayload::CreateStreamUpload(_) => 1,
            MetadataCommandPayload::CommitStreamPart(_) => 1,
            MetadataCommandPayload::CreateMultipartUpload(_) => 1,
            MetadataCommandPayload::AbortMultipartUpload(command) => {
                1 + command.cleanup.stream_uploads.len()
            }
            MetadataCommandPayload::CreateBucket(_)
            | MetadataCommandPayload::PutBucketVersioning(_)
            | MetadataCommandPayload::PutBucketAcl(_)
            | MetadataCommandPayload::PutBucketProperty(_)
            | MetadataCommandPayload::PutBucketSubresource(_)
            | MetadataCommandPayload::MarkBucketDeleting(_)
            | MetadataCommandPayload::DeleteFinalizedBucket(_)
            | MetadataCommandPayload::ReserveObjectGeneration(_)
            | MetadataCommandPayload::ReleaseObjectGeneration(_)
            | MetadataCommandPayload::ReserveObjectVersion(_)
            | MetadataCommandPayload::DeleteObjectVersion(_)
            | MetadataCommandPayload::InsertDeleteMarker(_)
            | MetadataCommandPayload::AppendStreamSegment(_)
            | MetadataCommandPayload::AbortStreamUpload(_)
            | MetadataCommandPayload::DeleteObjectPayloadReclaim(_)
            | MetadataCommandPayload::AdvanceMultipartCompletionBarrier(_) => 0,
        }
    }

    fn assert_every_encryption_carrier_rejects_malformed_profile(
        envelope: &MetadataCommandEnvelope,
        encryption: &ObjectEncryption,
    ) {
        let expected_carriers = object_encryption_carrier_count(envelope.payload());
        let mut encoded_encryption = Vec::new();
        encode_object_encryption(&mut encoded_encryption, encryption);
        let carrier_offsets = envelope
            .command_bytes()
            .windows(encoded_encryption.len())
            .enumerate()
            .filter_map(|(offset, window)| (window == encoded_encryption).then_some(offset))
            .collect::<Vec<_>>();
        assert_eq!(
            carrier_offsets.len(),
            expected_carriers,
            "{} encryption-carrier inventory changed",
            envelope.payload().kind_name()
        );

        // ObjectEncryption is encoded as its one-byte mode, an optional-value tag,
        // a four-byte state length, and then the self-describing state. The state
        // version, payload-codec tag, and key-binding tag are its first three bytes.
        let state_offset_within_carrier = 1 + 1 + 4;
        for (carrier_ordinal, carrier_offset) in carrier_offsets.into_iter().enumerate() {
            for (case, state_offset, value) in [
                ("historical nested version", 0, 1),
                ("former plaintext codec", 1, 0),
                ("unknown codec", 1, 3),
                ("zero key binding", 2, 0),
                ("unknown key binding", 2, 3),
            ] {
                let mut malformed = envelope.command_bytes();
                malformed[carrier_offset + state_offset_within_carrier + state_offset] = value;

                assert!(
                    decode_metadata_command_log_entry_header(&malformed).is_err(),
                    "{} carrier {carrier_ordinal} {case} passed header inspection",
                    envelope.payload().kind_name()
                );
                assert!(
                    decode_metadata_command_envelope_for_test(&malformed).is_err(),
                    "{} carrier {carrier_ordinal} {case} passed full decoding",
                    envelope.payload().kind_name()
                );
            }
        }
    }

    fn assert_immutable_v11_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_checksum: u64,
    ) {
        let bytes = current.command_bytes_with_encoding_version_for_test(11);
        assert_eq!(
            checksum::crc64::checksum(&bytes),
            expected_checksum,
            "historical v11 evidence changed"
        );
        assert_unsupported_applied_command(&bytes, 11);
    }

    fn assert_immutable_v8_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_v8_checksum: u64,
    ) {
        let v8_bytes = current.command_bytes_with_encoding_version_for_test(8);
        assert_eq!(
            checksum::crc64::checksum(&v8_bytes),
            expected_v8_checksum,
            "the historical v8 command specimen changed"
        );
        let expected = MetadataCommandFormatError::UnsupportedVersion {
            format: MetadataCommandRecordFormat::Applied,
            version: 8,
        };
        assert_eq!(
            decode_metadata_command_log_entry_header(&v8_bytes),
            Err(expected.clone())
        );
        assert_eq!(
            decode_metadata_command_envelope_for_test(&v8_bytes),
            Err(expected)
        );
    }

    fn command_bytes_with_historical_sse_s3_state(
        current: &MetadataCommandEnvelope,
        encoding_version: u16,
        current_encryption: &ObjectEncryption,
        historical_version: u8,
    ) -> Vec<u8> {
        const SSE_S3_V3_INSTANCE_ID_LEN: usize = crate::OBJECT_ENCRYPTION_INSTANCE_RANDOM_LEN;

        let current_state = current_encryption.encode_state().unwrap();
        assert_eq!(current_state[0], 5, "fixture must use SSE-S3 state v5");
        assert!(matches!(historical_version, 1..=4));
        let omitted_instance_len = usize::from(historical_version <= 2) * SSE_S3_V3_INSTANCE_ID_LEN;
        let omitted_codec_len = usize::from(historical_version == 1);
        let mut historical_state =
            Vec::with_capacity(current_state.len() - 1 - omitted_instance_len - omitted_codec_len);
        historical_state.push(historical_version);
        if historical_version >= 2 {
            historical_state.push(1);
        }
        let remaining_offset = match historical_version {
            1 | 2 => 3 + SSE_S3_V3_INSTANCE_ID_LEN,
            3 => 3,
            4 => 2,
            _ => unreachable!("historical version range is checked above"),
        };
        historical_state.extend_from_slice(&current_state[remaining_offset..]);

        let mut current_framed_state = vec![ObjectEncryptionType::SseS3 as u8, 1];
        current_framed_state
            .extend_from_slice(&u32::try_from(current_state.len()).unwrap().to_le_bytes());
        current_framed_state.extend_from_slice(&current_state);
        let mut historical_framed_state = vec![ObjectEncryptionType::SseS3 as u8, 1];
        historical_framed_state
            .extend_from_slice(&u32::try_from(historical_state.len()).unwrap().to_le_bytes());
        historical_framed_state.extend_from_slice(&historical_state);

        let current_bytes = current.command_bytes_with_encoding_version_for_test(encoding_version);
        let mut historical_bytes = Vec::with_capacity(current_bytes.len());
        let mut remaining = current_bytes.as_slice();
        while let Some(offset) = remaining
            .windows(current_framed_state.len())
            .position(|window| window == current_framed_state)
        {
            historical_bytes.extend_from_slice(&remaining[..offset]);
            historical_bytes.extend_from_slice(&historical_framed_state);
            remaining = &remaining[offset + current_framed_state.len()..];
        }
        historical_bytes.extend_from_slice(remaining);
        historical_bytes
    }

    fn assert_immutable_v9_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_v9_checksum: u64,
        current_encryption: &ObjectEncryption,
    ) {
        let v9_bytes =
            command_bytes_with_historical_sse_s3_state(current, 9, current_encryption, 1);
        assert_eq!(
            checksum::crc64::checksum(&v9_bytes),
            expected_v9_checksum,
            "the historical v9 command specimen changed"
        );
        assert_unsupported_applied_command(&v9_bytes, 9);
    }

    fn assert_unsupported_applied_command(bytes: &[u8], version: u16) {
        let expected = MetadataCommandFormatError::UnsupportedVersion {
            format: MetadataCommandRecordFormat::Applied,
            version,
        };
        assert_eq!(
            decode_metadata_command_log_entry_header(bytes),
            Err(expected.clone())
        );
        assert_eq!(
            decode_metadata_command_envelope_for_test(bytes),
            Err(expected)
        );
    }

    fn assert_immutable_v10_sse_s3_v1_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_checksum: u64,
        current_encryption: &ObjectEncryption,
    ) {
        let historical_bytes =
            command_bytes_with_historical_sse_s3_state(current, 10, current_encryption, 1);
        assert_eq!(
            checksum::crc64::checksum(&historical_bytes),
            expected_checksum,
            "the historical v10/SSE-S3-v1 command specimen changed"
        );
        assert_unsupported_applied_command(&historical_bytes, 10);
    }

    fn assert_immutable_v11_sse_s3_v2_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_checksum: u64,
        current_encryption: &ObjectEncryption,
    ) {
        let historical_bytes =
            command_bytes_with_historical_sse_s3_state(current, 11, current_encryption, 2);
        assert_eq!(
            checksum::crc64::checksum(&historical_bytes),
            expected_checksum,
            "the historical v11/SSE-S3-v2 command specimen changed"
        );
        let current_bytes = current.command_bytes_with_encoding_version_for_test(11);
        if historical_bytes == current_bytes {
            assert_applied_log_decoder_accepts(current);
        } else {
            assert!(decode_metadata_command_log_entry_header(&historical_bytes).is_err());
            assert!(decode_metadata_command_envelope_for_test(&historical_bytes).is_err());
        }
    }

    fn assert_immutable_v11_sse_s3_v3_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_checksum: u64,
        current_encryption: &ObjectEncryption,
    ) {
        let historical_bytes =
            command_bytes_with_historical_sse_s3_state(current, 11, current_encryption, 3);
        assert_eq!(
            checksum::crc64::checksum(&historical_bytes),
            expected_checksum,
            "the historical v11/SSE-S3-v3 command specimen changed"
        );
        let current_bytes = current.command_bytes_with_encoding_version_for_test(11);
        if historical_bytes == current_bytes {
            assert_applied_log_decoder_accepts(current);
        } else {
            assert!(decode_metadata_command_envelope_for_test(&historical_bytes).is_err());
        }
    }

    fn assert_immutable_v11_sse_s3_v4_command_is_rejected(
        current: &MetadataCommandEnvelope,
        expected_checksum: u64,
        current_encryption: &ObjectEncryption,
    ) {
        let historical_bytes =
            command_bytes_with_historical_sse_s3_state(current, 11, current_encryption, 4);
        assert_eq!(
            checksum::crc64::checksum(&historical_bytes),
            expected_checksum,
            "the historical v11/SSE-S3-v4 command specimen changed"
        );
        let current_bytes = current.command_bytes_with_encoding_version_for_test(11);
        if historical_bytes == current_bytes {
            assert_applied_log_decoder_accepts(current);
        } else {
            assert!(decode_metadata_command_envelope_for_test(&historical_bytes).is_err());
        }
    }

    // Append-only evidence for the existing object/session corpus. Keep these
    // checksums and its independent byte fixture when the owner/window formats
    // advance; do not reconstruct this vector using the replacement structs.
    const IMMUTABLE_V11_SSE_S3_V5_OBJECT_CHECKSUMS: [u64; 30] = [
        1_823_888_188_837_738_123,
        12_530_097_086_218_595_292,
        1_783_846_759_543_017_215,
        1_596_200_477_502_775_117,
        18_344_400_800_674_143_463,
        3_506_871_500_002_470_127,
        13_610_686_504_679_361_641,
        6_621_870_101_727_758_425,
        9_413_645_625_304_074_522,
        2_588_941_653_116_204_339,
        13_728_027_982_590_338_563,
        8_953_971_771_838_591_472,
        10_310_589_748_364_560_869,
        5_031_596_208_149_928_306,
        2_799_663_565_977_786_734,
        4_122_412_684_973_717_769,
        6_215_483_639_263_487_507,
        3_156_890_018_081_359_938,
        65_095_186_959_146_435,
        9_573_292_260_627_646_549,
        7_069_855_164_291_583_981,
        14_918_179_802_415_316_361,
        17_598_587_499_391_051_976,
        15_555_201_368_631_162_286,
        852_872_343_901_668_487,
        16_379_006_855_824_226_457,
        6_183_517_103_309_104_107,
        1_158_514_066_553_217_883,
        15_431_799_212_681_859_503,
        585_700_342_204_918_605,
    ];

    fn immutable_v12_sse_s3_v5_object_command_bytes() -> Vec<Vec<u8>> {
        immutable_object_command_bytes(include_str!(
            "metadata_command_v12_sse_s3_v5_object_corpus.hex"
        ))
    }

    fn immutable_v21_sse_s3_v5_object_command_bytes() -> Vec<Vec<u8>> {
        immutable_object_command_bytes(include_str!(
            "metadata_command_v21_sse_s3_v5_object_corpus_tagset_v2_acl_v2.hex"
        ))
    }

    #[test]
    fn immutable_v19_reclaim_predecessor_corpora_are_rejected() {
        let mut specimens = immutable_object_command_bytes(include_str!(
            "metadata_command_v19_sse_s3_v5_object_corpus.hex"
        ));
        for (corpus, count) in [
            (
                include_str!("metadata_command_v19_cleanup_branches.hex"),
                13,
            ),
            (
                include_str!("metadata_command_v19_terminal_transfers.hex"),
                20,
            ),
            (
                include_str!("metadata_command_v19_owner_record_branches.hex"),
                28,
            ),
            (
                include_str!("metadata_command_v19_direct_put_staging.hex"),
                2,
            ),
            (
                include_str!("metadata_command_v19_published_stream_cutoff.hex"),
                2,
            ),
        ] {
            specimens.extend(immutable_named_command_bytes(corpus, count).into_values());
        }
        specimens.push(crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v19_prepared_abort.hex"
        )));
        specimens.push(crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v19_completion_active_cleanup.hex"
        )));
        for bytes in specimens {
            assert_unsupported_applied_command(&bytes, 19);
        }
    }

    #[test]
    fn immutable_v20_seconds_predecessor_corpora_are_rejected() {
        let mut specimens = immutable_object_command_bytes(include_str!(
            "metadata_command_v20_sse_s3_v5_object_corpus.hex"
        ));
        for (corpus, count) in [
            (
                include_str!("metadata_command_v20_cleanup_branches.hex"),
                13,
            ),
            (
                include_str!("metadata_command_v20_terminal_transfers.hex"),
                20,
            ),
            (
                include_str!("metadata_command_v20_owner_record_branches.hex"),
                28,
            ),
            (
                include_str!("metadata_command_v20_direct_put_staging.hex"),
                2,
            ),
            (
                include_str!("metadata_command_v20_published_stream_cutoff.hex"),
                2,
            ),
        ] {
            specimens.extend(immutable_named_command_bytes(corpus, count).into_values());
        }
        specimens.push(crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v20_prepared_abort.hex"
        )));
        specimens.push(crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v20_completion_active_cleanup.hex"
        )));
        for bytes in specimens {
            assert_unsupported_applied_command(&bytes, 20);
        }
    }

    #[test]
    fn immutable_v13_corpora_are_rejected_by_current_readers() {
        let mut specimens = immutable_object_command_bytes(include_str!(
            "metadata_command_v13_sse_s3_v5_object_corpus.hex"
        ));
        for (corpus, count) in [
            (
                include_str!("metadata_command_v13_cleanup_branches.hex"),
                13,
            ),
            (
                include_str!("metadata_command_v13_terminal_transfers.hex"),
                20,
            ),
            (
                include_str!("metadata_command_v13_owner_record_branches.hex"),
                28,
            ),
        ] {
            specimens.extend(immutable_named_command_bytes(corpus, count).into_values());
        }
        for bytes in specimens {
            assert_unsupported_applied_command(&bytes, 13);
        }
    }

    #[test]
    fn immutable_v14_stream_commands_are_rejected_by_current_readers() {
        let specimens = immutable_object_command_bytes(include_str!(
            "metadata_command_v14_sse_s3_v5_object_corpus.hex"
        ));
        for bytes in specimens {
            assert_unsupported_applied_command(&bytes, 14);
        }
    }

    #[test]
    fn immutable_v15_stream_commands_are_rejected_by_current_readers() {
        for bytes in immutable_object_command_bytes(include_str!(
            "metadata_command_v15_sse_s3_v5_object_corpus.hex"
        )) {
            assert_unsupported_applied_command(&bytes, 15);
        }
    }

    #[test]
    fn immutable_v16_stream_commands_are_rejected_by_current_readers() {
        for bytes in immutable_object_command_bytes(include_str!(
            "metadata_command_v16_sse_s3_v5_object_corpus.hex"
        )) {
            assert_unsupported_applied_command(&bytes, 16);
        }
    }

    #[test]
    fn immutable_v17_multipart_abort_commands_are_rejected_by_current_readers() {
        for bytes in immutable_object_command_bytes(include_str!(
            "metadata_command_v17_sse_s3_v5_object_corpus.hex"
        )) {
            assert_unsupported_applied_command(&bytes, 17);
        }
    }

    #[test]
    fn immutable_v18_command_corpora_are_rejected_by_current_readers() {
        let mut specimens = immutable_object_command_bytes(include_str!(
            "metadata_command_v18_sse_s3_v5_object_corpus.hex"
        ));
        for (corpus, count) in [
            (
                include_str!("metadata_command_v18_cleanup_branches.hex"),
                13,
            ),
            (
                include_str!("metadata_command_v18_terminal_transfers.hex"),
                20,
            ),
            (
                include_str!("metadata_command_v18_owner_record_branches.hex"),
                28,
            ),
            (
                include_str!("metadata_command_v18_direct_put_staging.hex"),
                2,
            ),
            (
                include_str!("metadata_command_v18_published_stream_cutoff.hex"),
                2,
            ),
        ] {
            specimens.extend(immutable_named_command_bytes(corpus, count).into_values());
        }
        specimens.push(crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v18_prepared_abort.hex"
        )));
        for bytes in specimens {
            assert_unsupported_applied_command(&bytes, 18);
        }
    }

    #[test]
    fn published_stream_cutoff_v21_is_preserved_by_both_readers() {
        for (name, bytes) in immutable_named_command_bytes(
            include_str!("metadata_command_v21_published_stream_cutoff.hex"),
            2,
        ) {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let cutoff = match command.payload() {
                MetadataCommandPayload::AppendStreamSegment(append) => append.publication_cutoff,
                MetadataCommandPayload::AbortStreamUpload(abort) => {
                    assert!(!abort.staged_segments.is_empty());
                    abort.published_segment_cutoff
                }
                _ => panic!("unexpected command for {name}"),
            };
            assert_eq!(cutoff, Some(31_000));
            assert_eq!(command.command_bytes(), bytes);
            assert_applied_log_decoder_accepts(&command);
            let mut invalid = bytes;
            let cutoff_offset = invalid.len() - size_of::<u64>();
            invalid[cutoff_offset..].fill(0);
            assert!(decode_metadata_command_envelope_for_test(&invalid).is_err());
            assert!(decode_metadata_command_log_entry_header(&invalid).is_err());
        }
    }

    #[test]
    fn prepared_abort_v21_retains_placement_without_published_segments() {
        let bytes = crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v21_prepared_abort.hex"
        ));
        let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
        assert_eq!(command.command_bytes(), bytes);
        assert_applied_log_decoder_accepts(&command);
        let MetadataCommandPayload::AbortStreamUpload(abort) = command.payload() else {
            panic!("expected an abort");
        };
        assert!(abort.staged_segments.is_empty());
        assert!(command.payload().has_applied_payload_cleanup());
        let preparation = abort.prepared_segment.unwrap();
        assert_eq!(
            preparation,
            crate::types::StreamSegmentPreparation {
                segment_index: 0,
                segment_vid: GenerationId::MIN,
                data_pg_id: 4,
                placement_cluster_epoch: ClusterEpoch::INITIAL,
                ec: crate::EcShape { k: 2, m: 1 },
                authority_valid_until_ms: Some(31_000),
            }
        );
        assert!(decode_metadata_command_envelope_for_test(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn direct_put_staging_v21_preserves_the_issued_subject_through_release() {
        let specimens = immutable_named_command_bytes(
            include_str!("metadata_command_v21_direct_put_staging.hex"),
            2,
        );
        let reserve = decode_metadata_command_envelope_for_test(&specimens["reserve"]).unwrap();
        let release = decode_metadata_command_envelope_for_test(&specimens["release"]).unwrap();
        let MetadataCommandPayload::ReserveObjectGeneration(issued) = reserve.payload() else {
            panic!("expected a generation reservation");
        };
        let MetadataCommandPayload::ReleaseObjectGeneration(cleanup) = release.payload() else {
            panic!("expected a generation release");
        };
        let staging = issued.direct_put_staging.as_ref().unwrap();
        assert_eq!(cleanup.reservation_id, issued.reservation_id);
        assert_eq!(cleanup.staging, Some(staging.placement));
        assert_eq!(staging.placement.authority_valid_until_ms, Some(31_000));
        assert_eq!(staging.placement.segment_vid, issued.generation_id);
        assert_eq!(
            staging.bucket_write_reservation.target_context.as_deref(),
            Some("key")
        );
        assert_eq!(reserve.command_bytes(), specimens["reserve"]);
        assert_eq!(release.command_bytes(), specimens["release"]);
        assert_applied_log_decoder_accepts(&reserve);
        assert_applied_log_decoder_accepts(&release);
    }

    fn immutable_object_command_bytes(corpus: &str) -> Vec<Vec<u8>> {
        let specimens = corpus
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .enumerate()
            .map(|(index, line)| {
                let mut fields = line.split_ascii_whitespace();
                assert_eq!(fields.next().unwrap().parse::<usize>().unwrap(), index);
                let checksum = u64::from_str_radix(fields.next().unwrap(), 16).unwrap();
                let bytes = decode_fixture_hex(fields.next().unwrap());
                assert_eq!(fields.next(), None);
                assert_eq!(checksum::crc64::checksum(&bytes), checksum);
                bytes
            })
            .collect::<Vec<_>>();
        assert_eq!(specimens.len(), 30);
        specimens
    }

    #[test]
    fn immutable_v12_sse_s3_v5_object_specimens_are_rejected() {
        for bytes in immutable_v12_sse_s3_v5_object_command_bytes() {
            assert_unsupported_applied_command(&bytes, 12);
        }
    }

    #[test]
    fn v21_commands_reject_v1_and_future_tag_frames() {
        let mut old = immutable_object_command_bytes(include_str!(
            "metadata_command_v21_sse_s3_v5_object_corpus.hex"
        ));
        for (corpus, count) in [
            (
                include_str!("metadata_command_v21_terminal_transfers.hex"),
                20,
            ),
            (
                include_str!("metadata_command_v21_owner_record_branches.hex"),
                28,
            ),
        ] {
            old.extend(immutable_named_command_bytes(corpus, count).into_values());
        }
        let mut rejected = 0;
        for mut bytes in old {
            // Keep the nested ACL at the current version so only the tag
            // reader can reject this historical command.
            replace_frame_version(&mut bytes, b"ARGMIN-ACL-GRANTS/", b'2');
            if assert_rejects_nested_versions(&bytes, b"ARGMIN-TAGSET/", "unsupported version") {
                rejected += 1;
            }
        }
        assert_eq!(rejected, 22);
    }

    #[test]
    fn v21_commands_reject_v1_and_future_acl_frames() {
        let mut old = immutable_object_command_bytes(include_str!(
            "metadata_command_v21_sse_s3_v5_object_corpus_tagset_v2.hex"
        ));
        old.extend(
            immutable_named_command_bytes(
                include_str!("metadata_command_v21_owner_record_branches_tagset_v2.hex"),
                28,
            )
            .into_values(),
        );
        old.extend(
            immutable_named_command_bytes(
                include_str!("metadata_command_v21_terminal_transfers_tagset_v2.hex"),
                20,
            )
            .into_values(),
        );
        let rejected = old
            .iter()
            .filter(|bytes| {
                assert_rejects_nested_versions(bytes, b"ARGMIN-ACL-GRANTS/", "invalid ACL grants")
            })
            .count();
        assert!(rejected > 0);
    }

    fn replace_frame_version(bytes: &mut [u8], marker: &[u8], version: u8) {
        for i in marker.len()..bytes.len() {
            if &bytes[i - marker.len()..i] == marker {
                bytes[i] = version;
            }
        }
    }

    fn assert_rejects_nested_versions(bytes: &[u8], marker: &[u8], diagnostic: &str) -> bool {
        let mut future = bytes.to_vec();
        replace_frame_version(&mut future, marker, b'3');
        if future == bytes {
            return false;
        }
        for command in [bytes, &future] {
            let header = decode_metadata_command_log_entry_header(command).unwrap_err();
            let full = decode_metadata_command_envelope_for_test(command).unwrap_err();
            for error in [header, full] {
                assert!(
                    matches!(&error, MetadataCommandFormatError::InvalidPayload(detail)
                    if detail.contains(diagnostic)),
                    "{error}"
                );
            }
        }
        true
    }

    #[test]
    fn immutable_v21_sse_s3_v5_object_specimens_decode_independently_of_builders() {
        for bytes in immutable_v21_sse_s3_v5_object_command_bytes() {
            let decoded = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            assert_eq!(decoded.command_bytes(), bytes);
        }
    }

    #[test]
    fn immutable_v21_multipart_abort_retains_active_publication_authority() {
        let bytes = &immutable_v21_sse_s3_v5_object_command_bytes()[18];
        let decoded = decode_metadata_command_envelope_for_test(bytes).unwrap();
        let MetadataCommandPayload::AbortMultipartUpload(abort) = decoded.payload() else {
            panic!("expected frozen whole-upload abort");
        };
        assert_eq!(abort.cleanup.published_segment_cutoff, Some(32_000));
        assert_eq!(abort.cleanup.prepared_segments.len(), 1);
        assert_eq!(
            abort.cleanup.prepared_segments[0].0.as_str(),
            "31".repeat(16)
        );
        let preparation = abort.cleanup.prepared_segments[0].1;
        assert_eq!(preparation.segment_index, 4);
        assert_eq!(preparation.segment_vid.get(), 2);
        assert_eq!(preparation.authority_valid_until_ms, Some(31_000));
        assert!(abort
            .cleanup
            .matches_upload_subject(&abort.bucket, &abort.key, &abort.upload_id));
        assert_applied_log_decoder_accepts(&decoded);
    }

    // These branches are changed by owner/window integration but were absent
    // from the original 30-command literal corpus. Capture them while v13 is
    // still the production writer, not by reconstructing v13 after a bump.
    fn cleanup_branch_specimens() -> std::collections::BTreeMap<String, MetadataCommandEnvelope> {
        let commands = immutable_v21_sse_s3_v5_object_command_bytes()
            .into_iter()
            .map(|bytes| decode_metadata_command_envelope_for_test(&bytes).unwrap())
            .collect::<Vec<_>>();
        let MetadataCommandPayload::AbortStreamUpload(abort) = commands[23].payload() else {
            panic!("expected frozen abort")
        };
        let MetadataCommandPayload::AppendStreamSegment(append) = commands[22].payload() else {
            panic!("expected frozen append")
        };
        let original = commands[19]
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap();
        let mut specimens = std::collections::BTreeMap::new();
        // Empty and multi-segment manifests, with each integrity option arm.
        // Proof without target context pins accepted wire grammar only; it is
        // not evidence that a bucket-wide proof authorizes stream creation.
        for proof_kind in ["absent", "bucket", "key"] {
            for manifest_kind in ["empty", "plain", "integrity"] {
                let mut segments = Vec::new();
                if manifest_kind != "empty" {
                    for index in 0..2 {
                        let ec = EcShape { k: 2, m: 1 };
                        segments.push(StreamUploadSegmentRecord {
                            session_id: abort.session_id.clone(),
                            segment_index: index,
                            size: 11,
                            segment_crc64: 9,
                            payload_crc64: 17,
                            segment_okh: [u8::try_from(index + 7).unwrap(); 16],
                            segment_vid: GenerationId::new(u64::from(index) + 1).unwrap(),
                            data_pg_id: 2,
                            placement_cluster_epoch: ClusterEpoch::new(7).unwrap(),
                            ec_k: ec.k,
                            ec_m: ec.m,
                            shard_integrity: (manifest_kind == "integrity").then(|| {
                                crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
                                    ec, 11,
                                )
                                .1
                            }),
                        });
                    }
                }
                let proof = (proof_kind != "absent").then(|| BucketWriteReservationProof {
                    bucket: abort.bucket.clone(),
                    reservation_id: original.reservation_id.clone(),
                    owner_token: original.owner_token.clone(),
                    cluster_epoch: original.cluster_epoch,
                    bucket_execution_generation: original.bucket_execution_generation,
                    bucket_incarnation_generation: original.bucket_incarnation_generation,
                    operation_kind: PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.into(),
                    created_at: original.created_at,
                    lease_deadline: original.lease_deadline,
                    target_context: (proof_kind == "key").then(|| abort.key.as_str().to_owned()),
                });
                let command = AbortStreamUploadCommand {
                    published_segment_cutoff: None,
                    bucket: abort.bucket.clone(),
                    key: abort.key.clone(),
                    session_id: abort.session_id.clone(),
                    staged_segments: segments,
                    prepared_segment: None,
                    stream_create_bucket_write_reservation: proof,
                };
                assert!(specimens
                    .insert(
                        format!("abort-{proof_kind}-{manifest_kind}"),
                        MetadataCommandEnvelope::new(
                            commands[23].id(),
                            MetadataCommandPayload::AbortStreamUpload(Box::new(command))
                        ),
                    )
                    .is_none());
            }
        }
        for part in [false, true] {
            for integrity in [false, true] {
                let source = &append.segment;
                let segment = StreamUploadSegmentRecord {
                    session_id: source.session_id.clone(),
                    segment_index: source.segment_index,
                    size: source.size,
                    segment_crc64: source.segment_crc64,
                    payload_crc64: source.payload_crc64,
                    segment_okh: source.segment_okh,
                    segment_vid: source.segment_vid,
                    data_pg_id: source.data_pg_id,
                    placement_cluster_epoch: source.placement_cluster_epoch,
                    ec_k: source.ec_k,
                    ec_m: source.ec_m,
                    shard_integrity: integrity.then(|| {
                        crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
                            EcShape {
                                k: source.ec_k,
                                m: source.ec_m,
                            },
                            source.size,
                        )
                        .1
                    }),
                };
                let command = AppendStreamSegmentCommand {
                    publication_cutoff: None,
                    bucket: append.bucket.clone(),
                    key: append.key.clone(),
                    target: if part {
                        StreamUploadTarget::UploadPart {
                            upload_id: UploadId::try_from("ab".repeat(crate::UPLOAD_ID_LEN / 2))
                                .unwrap(),
                            part_number: 2,
                        }
                    } else {
                        StreamUploadTarget::PutObject
                    },
                    segment,
                };
                assert!(specimens
                    .insert(
                        format!(
                            "append-{}-{}",
                            if part { "part" } else { "put" },
                            if integrity { "integrity" } else { "plain" }
                        ),
                        MetadataCommandEnvelope::new(
                            commands[22].id(),
                            MetadataCommandPayload::AppendStreamSegment(Box::new(command))
                        ),
                    )
                    .is_none());
            }
        }
        specimens
    }

    fn immutable_v21_cleanup_branch_bytes() -> std::collections::BTreeMap<String, Vec<u8>> {
        immutable_named_command_bytes(
            include_str!("metadata_command_v21_cleanup_branches.hex"),
            13,
        )
    }

    fn immutable_named_command_bytes(
        corpus: &str,
        expected_count: usize,
    ) -> std::collections::BTreeMap<String, Vec<u8>> {
        let mut specimens = std::collections::BTreeMap::new();
        for line in corpus
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let mut fields = line.split_ascii_whitespace();
            let name = fields.next().unwrap().to_owned();
            let checksum = u64::from_str_radix(fields.next().unwrap(), 16).unwrap();
            let bytes = decode_fixture_hex(fields.next().unwrap());
            assert_eq!(fields.next(), None);
            assert_eq!(checksum::crc64::checksum(&bytes), checksum, "{name}");
            assert!(
                specimens.insert(name, bytes).is_none(),
                "duplicate specimen"
            );
        }
        assert_eq!(specimens.len(), expected_count);
        specimens
    }

    #[test]
    fn cleanup_branch_v21_writer_and_decoder_match_immutable_evidence() {
        assert_eq!(METADATA_COMMAND_ENCODING_VERSION, 21);
        let frozen = immutable_v21_cleanup_branch_bytes();
        let expected = cleanup_branch_specimens();
        assert_eq!(
            frozen.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (name, bytes) in &frozen {
            let command = &expected[name];
            assert_eq!(*bytes, command.command_bytes(), "{name}");
            let decoded = decode_metadata_command_envelope_for_test(bytes).unwrap();
            assert_eq!(decoded, *command, "{name}");
            assert_eq!(decoded.command_bytes(), *bytes, "{name}");
            assert_applied_log_decoder_accepts(command);
            for end in 0..bytes.len() {
                assert!(
                    decode_metadata_command_envelope_for_test(&bytes[..end]).is_err(),
                    "{name}: truncated at {end}"
                );
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(
                decode_metadata_command_envelope_for_test(&trailing).is_err(),
                "{name}: trailing data"
            );
        }
    }

    #[test]
    fn cleanup_branch_v21_literal_proofs_preserve_exact_release_disposition() {
        for (name, bytes) in immutable_v21_cleanup_branch_bytes() {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let payload = command.payload();
            let disposition = payload.bucket_write_reservation_disposition();
            match payload {
                MetadataCommandPayload::AbortStreamUpload(abort) => {
                    assert_eq!(
                        abort.staged_segments.len(),
                        if name.ends_with("empty") { 0 } else { 2 }
                    );
                    for segment in &abort.staged_segments {
                        assert_eq!(
                            segment.shard_integrity.is_some(),
                            name.ends_with("integrity")
                        );
                    }
                    if name.starts_with("abort-absent-") {
                        assert_eq!(abort.stream_create_bucket_write_reservation, None);
                        assert!(matches!(
                            disposition,
                            MetadataCommandReservationDisposition::NoCommandProof
                        ));
                        assert_eq!(
                            payload
                                .bucket_write_reservation_route_dependencies()
                                .count(),
                            0
                        );
                    } else {
                        let proof = abort
                            .stream_create_bucket_write_reservation
                            .as_ref()
                            .unwrap();
                        assert_eq!(proof.bucket, abort.bucket);
                        assert_eq!(
                            proof.operation_kind,
                            PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                        );
                        assert_eq!(
                            proof.target_context.as_deref(),
                            name.starts_with("abort-key-").then_some(abort.key.as_str())
                        );
                        assert!(
                            matches!(disposition, MetadataCommandReservationDisposition::ReleaseStreamCreationOnApply(actual) if actual == proof)
                        );
                        assert_eq!(
                            payload
                                .bucket_write_reservation_route_dependencies()
                                .collect::<Vec<_>>(),
                            vec![proof]
                        );
                    }
                    // An unstarted abort cannot claim the live session's proof.
                    assert_eq!(payload.primary_bucket_write_reservation_proof(), None);
                }
                MetadataCommandPayload::AppendStreamSegment(append) => {
                    assert_eq!(
                        matches!(append.target, StreamUploadTarget::UploadPart { .. }),
                        name.starts_with("append-part-")
                    );
                    assert_eq!(
                        append.segment.shard_integrity.is_some(),
                        name.ends_with("integrity")
                    );
                    assert!(matches!(
                        disposition,
                        MetadataCommandReservationDisposition::NoCommandProof
                    ));
                    assert_eq!(
                        payload
                            .bucket_write_reservation_route_dependencies()
                            .count(),
                        0
                    );
                }
                _ => panic!("unexpected cleanup specimen: {name}"),
            }
        }
    }

    #[test]
    fn cleanup_branch_v21_noncurrent_versions_and_invalid_proof_tags_are_rejected() {
        let frozen = immutable_v21_cleanup_branch_bytes();
        for (name, bytes) in &frozen {
            let offset = 4 + METADATA_COMMAND_MAGIC.len();
            assert_eq!(&bytes[offset..offset + 2], &21_u16.to_le_bytes());
            for version in [19_u16, 20, 22] {
                let mut noncurrent = bytes.clone();
                noncurrent[offset..offset + 2].copy_from_slice(&version.to_le_bytes());
                assert_unsupported_applied_command(&noncurrent, version);
            }
            if name.starts_with("abort-") {
                let manifest = name.rsplit_once('-').unwrap().1;
                let absent = &frozen[&format!("abort-absent-{manifest}")];
                let proof_tag = absent.len() - 3;
                assert_eq!(absent[proof_tag], 0);
                assert_eq!(
                    bytes[proof_tag],
                    u8::from(!name.starts_with("abort-absent-"))
                );
                let mut malformed = bytes.clone();
                malformed[proof_tag] = 2;
                assert!(
                    decode_metadata_command_envelope_for_test(&malformed).is_err(),
                    "{name}: invalid proof tag"
                );
            }
        }
    }

    // Current-writer evidence for the terminal ownership transfers which the
    // owner/window slice must change atomically. The original v13 object corpus
    // has only displaced parts and nonempty completion cleanup with stale data.
    fn terminal_transfer_specimens() -> std::collections::BTreeMap<String, MetadataCommandEnvelope>
    {
        let commands = immutable_v21_sse_s3_v5_object_command_bytes()
            .into_iter()
            .map(|bytes| decode_metadata_command_envelope_for_test(&bytes).unwrap())
            .collect::<Vec<_>>();
        let MetadataCommandPayload::CommitDirectPutObject(direct) = commands[3].payload() else {
            panic!("expected frozen direct commit")
        };
        let MetadataCommandPayload::CommitMultipartObject(complete) = commands[5].payload() else {
            panic!("expected frozen completion")
        };
        let MetadataCommandPayload::CommitStreamPart(part) = commands[24].payload() else {
            panic!("expected frozen part commit")
        };
        let mut specimens = std::collections::BTreeMap::new();
        for stale_kind in ["none", "standard", "multipart"] {
            let stale_payload = match stale_kind {
                "none" => None,
                "standard" => direct.stale_payload.clone(),
                "multipart" => complete.stale_payload.clone(),
                _ => unreachable!(),
            };
            for stream in [false, true] {
                let source = &direct.bucket_write_reservation;
                let command = CommitDirectPutObjectCommand {
                    staging: None,
                    object: direct.object.clone(),
                    segments: direct.segments.clone(),
                    generation_reservation_id: direct.generation_reservation_id.clone(),
                    write_sequence: direct.write_sequence,
                    last_modified_millis: direct.last_modified_millis,
                    stale_payload: stale_payload.clone(),
                    bucket_write_reservation: BucketWriteReservationProof {
                        bucket: source.bucket.clone(),
                        reservation_id: source.reservation_id.clone(),
                        owner_token: source.owner_token.clone(),
                        cluster_epoch: source.cluster_epoch,
                        bucket_execution_generation: source.bucket_execution_generation,
                        bucket_incarnation_generation: source.bucket_incarnation_generation,
                        operation_kind: if stream {
                            PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                        } else {
                            PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
                        }
                        .into(),
                        created_at: source.created_at,
                        lease_deadline: source.lease_deadline,
                        target_context: Some(direct.object.key.as_str().into()),
                    },
                };
                assert!(specimens
                    .insert(
                        format!(
                            "{}-stale-{stale_kind}",
                            if stream { "stream-put" } else { "direct-put" }
                        ),
                        MetadataCommandEnvelope::new(
                            commands[3].id(),
                            MetadataCommandPayload::CommitDirectPutObject(Box::new(command))
                        ),
                    )
                    .is_none());
            }
            for omitted in [false, true] {
                for active in [false, true] {
                    let command = CommitMultipartObjectCommand {
                        upload_id: complete.upload_id.clone(),
                        completion_fingerprint: complete.completion_fingerprint,
                        bucket_write_reservation: complete.bucket_write_reservation.clone(),
                        object: complete.object.clone(),
                        parts: complete.parts.clone(),
                        selected_streaming_segments: complete.selected_streaming_segments.clone(),
                        omitted_parts: if omitted {
                            complete.omitted_parts.clone()
                        } else {
                            Vec::new()
                        },
                        omitted_streaming_segments: if omitted {
                            complete.omitted_streaming_segments.clone()
                        } else {
                            Vec::new()
                        },
                        stream_uploads: if active {
                            complete.stream_uploads.clone()
                        } else {
                            Vec::new()
                        },
                        stream_upload_segments: if active {
                            complete.stream_upload_segments.clone()
                        } else {
                            Vec::new()
                        },
                        published_segment_cutoff: None,
                        prepared_segments: Vec::new(),
                        write_sequence: complete.write_sequence,
                        last_modified_millis: complete.last_modified_millis,
                        stale_payload: stale_payload.clone(),
                    };
                    assert!(specimens
                        .insert(
                            format!(
                                "complete-{}-{}-stale-{stale_kind}",
                                if omitted { "omitted" } else { "no-omitted" },
                                if active { "active" } else { "no-active" }
                            ),
                            MetadataCommandEnvelope::new(
                                commands[5].id(),
                                MetadataCommandPayload::CommitMultipartObject(Box::new(command))
                            ),
                        )
                        .is_none());
                }
            }
        }
        for existing in [false, true] {
            let command = CommitStreamPartCommand {
                bucket: part.bucket.clone(),
                key: part.key.clone(),
                session_id: part.session_id.clone(),
                upload: part.upload.clone(),
                part: part.part.clone(),
                segments: part.segments.clone(),
                existing_part: if existing {
                    part.existing_part.clone()
                } else {
                    None
                },
                displaced_segments: if existing {
                    part.displaced_segments.clone()
                } else {
                    Vec::new()
                },
                bucket_write_reservation: part.bucket_write_reservation.clone(),
            };
            assert!(specimens
                .insert(
                    format!("part-{}", if existing { "replacement" } else { "first" }),
                    MetadataCommandEnvelope::new(
                        commands[24].id(),
                        MetadataCommandPayload::CommitStreamPart(Box::new(command))
                    ),
                )
                .is_none());
        }
        assert_eq!(specimens.len(), 20);
        specimens
    }

    fn immutable_v21_terminal_transfer_bytes() -> std::collections::BTreeMap<String, Vec<u8>> {
        immutable_named_command_bytes(
            include_str!("metadata_command_v21_terminal_transfers_tagset_v2_acl_v2.hex"),
            20,
        )
    }

    #[test]
    fn completion_active_preparation_v21_encoding_is_frozen() {
        let original = terminal_transfer_specimens()
            .remove("complete-no-omitted-active-stale-multipart")
            .unwrap();
        let MetadataCommandPayload::CommitMultipartObject(mut complete) =
            original.payload().clone()
        else {
            panic!("expected completion command");
        };
        let session_id = complete.stream_uploads[0].session_id.clone();
        let preparation = crate::types::StreamSegmentPreparation {
            segment_index: 1,
            segment_vid: GenerationId::new(2).unwrap(),
            data_pg_id: 4,
            placement_cluster_epoch: ClusterEpoch::INITIAL,
            ec: crate::EcShape { k: 2, m: 1 },
            authority_valid_until_ms: Some(31_000),
        };
        complete.published_segment_cutoff = Some(31_000);
        complete.prepared_segments = vec![(session_id.clone(), preparation)];
        let command = MetadataCommandEnvelope::new(
            original.id(),
            MetadataCommandPayload::CommitMultipartObject(complete),
        );
        let bytes = crate::tests::frozen_hex_fixture(include_str!(
            "metadata_command_v21_completion_active_cleanup_acl_v2.hex"
        ));
        assert_eq!(command.command_bytes(), bytes);
        let decoded = decode_metadata_command_envelope_for_test(&bytes).unwrap();
        let MetadataCommandPayload::CommitMultipartObject(decoded) = decoded.payload() else {
            panic!("expected completion command");
        };
        assert_eq!(decoded.published_segment_cutoff, Some(31_000));
        assert_eq!(decoded.prepared_segments, vec![(session_id, preparation)]);
        assert_applied_log_decoder_accepts(&command);
    }

    #[test]
    fn terminal_transfer_v21_writer_and_decoder_match_immutable_evidence() {
        assert_eq!(METADATA_COMMAND_ENCODING_VERSION, 21);
        let frozen = immutable_v21_terminal_transfer_bytes();
        let expected = terminal_transfer_specimens();
        assert_eq!(
            frozen.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (name, bytes) in &frozen {
            assert_eq!(*bytes, expected[name].command_bytes(), "{name}");
            let decoded = decode_metadata_command_envelope_for_test(bytes).unwrap();
            assert_eq!(decoded, expected[name], "{name}");
            assert_eq!(decoded.command_bytes(), *bytes, "{name}");
            assert_applied_log_decoder_accepts(&decoded);
            for end in 0..bytes.len() {
                assert!(
                    decode_metadata_command_envelope_for_test(&bytes[..end]).is_err(),
                    "{name}: truncation at {end}"
                );
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(
                decode_metadata_command_envelope_for_test(&trailing).is_err(),
                "{name}: trailing bytes"
            );
        }
    }

    #[test]
    fn terminal_transfer_v21_literal_selected_cleanup_and_generation_ownership_are_distinct() {
        for (name, bytes) in immutable_v21_terminal_transfer_bytes() {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let payload = command.payload();
            let proof = payload.primary_bucket_write_reservation_proof().unwrap();
            assert!(
                matches!(payload.bucket_write_reservation_disposition(), MetadataCommandReservationDisposition::ReleaseOnApply(actual) if actual == proof)
            );
            assert_eq!(
                payload
                    .bucket_write_reservation_route_dependencies()
                    .collect::<Vec<_>>(),
                vec![proof]
            );
            let stale = match payload {
                MetadataCommandPayload::CommitDirectPutObject(commit) => {
                    let expected = if name.starts_with("stream-put-") {
                        PutObjectGenerationOwner::Stream
                    } else {
                        assert!(name.starts_with("direct-put-"));
                        PutObjectGenerationOwner::Standalone
                    };
                    assert!(commit.generation_owner().unwrap() == expected, "{name}");
                    assert_eq!(commit.segments.len(), 1);
                    assert_eq!(commit.segments[0].bucket, commit.object.bucket);
                    assert_eq!(commit.segments[0].key, commit.object.key);
                    &commit.stale_payload
                }
                MetadataCommandPayload::CommitMultipartObject(commit) => {
                    let omitted = !name.starts_with("complete-no-omitted-");
                    let active = !name.contains("-no-active-");
                    assert_eq!(commit.parts.len(), 1);
                    assert_eq!(commit.selected_streaming_segments.len(), 1);
                    assert_eq!(commit.omitted_parts.len(), usize::from(omitted));
                    assert_eq!(
                        commit.omitted_streaming_segments.len(),
                        usize::from(omitted)
                    );
                    assert_eq!(commit.stream_uploads.len(), usize::from(active));
                    assert_eq!(commit.stream_upload_segments.len(), usize::from(active));
                    let selected = &commit.selected_streaming_segments[0];
                    assert_eq!(selected.bucket, commit.object.bucket);
                    assert_eq!(selected.key, commit.object.key);
                    assert_eq!(selected.upload_id, commit.upload_id);
                    for omitted in &commit.omitted_streaming_segments {
                        assert_ne!(
                            (selected.segment_okh, selected.segment_vid),
                            (omitted.segment_okh, omitted.segment_vid)
                        );
                    }
                    for staged in &commit.stream_upload_segments {
                        assert_ne!(
                            (selected.segment_okh, selected.segment_vid),
                            (staged.segment_okh, staged.segment_vid)
                        );
                    }
                    &commit.stale_payload
                }
                MetadataCommandPayload::CommitStreamPart(commit) => {
                    let existing = name == "part-replacement";
                    assert_eq!(commit.existing_part.is_some(), existing);
                    assert_eq!(commit.displaced_segments.len(), usize::from(existing));
                    assert_eq!(commit.segments.len(), 1);
                    assert_eq!(commit.segments[0].upload_id, commit.upload.upload_id);
                    // The original format corpus uses part 2 with a part-3
                    // segment. Preserve its bytes, not a claim
                    // that this codec specimen is valid for command apply.
                    assert_eq!(commit.part.part_number, 2);
                    assert_eq!(commit.segments[0].part_number, 3);
                    assert!(!commit.has_consistent_subject());
                    continue;
                }
                _ => panic!("unexpected terminal specimen: {name}"),
            };
            match stale {
                None => assert!(name.ends_with("-stale-none"), "{name}"),
                Some(ObjectPayloadReclaimCommand::Segments(_)) => {
                    assert!(name.ends_with("-stale-standard"), "{name}")
                }
                Some(ObjectPayloadReclaimCommand::Multipart(_)) => {
                    assert!(name.ends_with("-stale-multipart"), "{name}")
                }
            }
        }
    }

    #[test]
    fn terminal_transfer_v21_literal_noncurrent_versions_are_rejected() {
        for bytes in immutable_v21_terminal_transfer_bytes().values() {
            let offset = 4 + METADATA_COMMAND_MAGIC.len();
            assert_eq!(&bytes[offset..offset + 2], &21_u16.to_le_bytes());
            for version in [19_u16, 20, 22] {
                let mut noncurrent = bytes.clone();
                noncurrent[offset..offset + 2].copy_from_slice(&version.to_le_bytes());
                assert_unsupported_applied_command(&noncurrent, version);
            }
        }
    }

    // Consolidated predecessor evidence for shared object/cleanup record branches.
    // Seeds retain the original codec-only profiles, including deliberately
    // inconsistent subjects. Neither these specimens nor decoding authorize apply.
    fn owner_record_branch_specimens() -> BTreeMap<String, MetadataCommandEnvelope> {
        let commands = immutable_v21_sse_s3_v5_object_command_bytes()
            .into_iter()
            .map(|bytes| decode_metadata_command_envelope_for_test(&bytes).unwrap())
            .collect::<Vec<_>>();
        let mut specimens = BTreeMap::new();
        macro_rules! specimen {
            ($name:literal, $index:literal, $variant:ident, $command:ident, $change:block) => {{
                let mut payload = commands[$index].payload().clone();
                let MetadataCommandPayload::$variant($command) = &mut payload else {
                    panic!("wrong seed for {}", $name)
                };
                $change
                assert!(specimens.insert(
                    $name.to_owned(),
                    MetadataCommandEnvelope::new(commands[$index].id(), payload),
                ).is_none());
            }};
        }
        let retention = |mode| Some(ObjectRetention::new(mode, 987_654).unwrap());
        let witness = |k, m, size| {
            Some(
                crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
                    EcShape { k, m },
                    size,
                )
                .1,
            )
        };
        let checksum = || Some(checksum::ChecksumBytes::new([0x12, 0x34, 0x56, 0x78]).unwrap());
        specimen!("put-tags", 3, CommitDirectPutObject, c, {
            c.object.tags = Some(SerializedTagSet::default());
        });
        specimen!("put-no-metadata", 3, CommitDirectPutObject, c, {
            c.object.metadata_blob = None;
        });
        specimen!("put-no-system-metadata", 3, CommitDirectPutObject, c, {
            c.object.system_metadata_blob = None;
        });
        specimen!("put-governance", 3, CommitDirectPutObject, c, {
            c.object.object_lock.retention = retention(ObjectLockMode::Governance);
        });
        specimen!("put-compliance", 3, CommitDirectPutObject, c, {
            c.object.object_lock.retention = retention(ObjectLockMode::Compliance);
        });
        specimen!("put-hold-on", 3, CommitDirectPutObject, c, {
            c.object.object_lock.legal_hold = StoredLegalHoldStatus::On;
        });
        specimen!("put-hold-off", 3, CommitDirectPutObject, c, {
            c.object.object_lock.legal_hold = StoredLegalHoldStatus::Off;
        });
        specimen!("put-integrity", 3, CommitDirectPutObject, c, {
            let s = &mut c.segments[0];
            s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
        });
        specimen!("metadata-no-metadata", 12, PutObjectMetadata, c, {
            c.object.metadata_blob = None;
        });
        specimen!("metadata-no-system-metadata", 12, PutObjectMetadata, c, {
            c.object.system_metadata_blob = None;
        });
        specimen!("metadata-noncurrent", 12, PutObjectMetadata, c, {
            c.object.became_noncurrent_at = Some(876_543);
        });
        specimen!("metadata-compliance", 12, PutObjectMetadata, c, {
            c.object.object_lock.retention = retention(ObjectLockMode::Compliance);
        });
        specimen!("metadata-hold-off", 12, PutObjectMetadata, c, {
            c.object.object_lock.legal_hold = StoredLegalHoldStatus::Off;
        });
        specimen!("upload-no-tags", 17, CreateMultipartUpload, c, {
            c.upload.tags = None;
        });
        specimen!("upload-marker-identity", 17, CreateMultipartUpload, c, {
            c.upload.initiated_object_identity =
                Some(crate::MultipartObjectIdentity::DeleteMarker {
                    version_id: VersionId::from_u64(71),
                    write_sequence: 83,
                });
        });
        specimen!("upload-governance", 17, CreateMultipartUpload, c, {
            c.upload.object_lock.retention = retention(ObjectLockMode::Governance);
        });
        specimen!("upload-compliance", 17, CreateMultipartUpload, c, {
            c.upload.object_lock.retention = retention(ObjectLockMode::Compliance);
        });
        specimen!("upload-hold-on", 17, CreateMultipartUpload, c, {
            c.upload.object_lock.legal_hold = StoredLegalHoldStatus::On;
        });
        specimen!("upload-hold-off", 17, CreateMultipartUpload, c, {
            c.upload.object_lock.legal_hold = StoredLegalHoldStatus::Off;
        });
        specimen!("complete-selected-checksum", 5, CommitMultipartObject, c, {
            c.parts[0].checksum = checksum();
        });
        specimen!("complete-omitted-checksum", 5, CommitMultipartObject, c, {
            c.omitted_parts[0].checksum = checksum();
        });
        specimen!(
            "complete-selected-integrity",
            5,
            CommitMultipartObject,
            c,
            {
                let s = &mut c.selected_streaming_segments[0];
                s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
            }
        );
        specimen!("complete-omitted-integrity", 5, CommitMultipartObject, c, {
            let s = &mut c.omitted_streaming_segments[0];
            s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
        });
        specimen!("complete-active-integrity", 5, CommitMultipartObject, c, {
            let s = &mut c.stream_upload_segments[0];
            s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
        });
        specimen!("part-new-checksum", 24, CommitStreamPart, c, {
            c.part.checksum = checksum();
        });
        specimen!("part-old-checksum", 24, CommitStreamPart, c, {
            c.existing_part.as_mut().unwrap().checksum = checksum();
        });
        specimen!("part-selected-integrity", 24, CommitStreamPart, c, {
            let s = &mut c.segments[0];
            s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
        });
        specimen!("part-displaced-integrity", 24, CommitStreamPart, c, {
            let s = &mut c.displaced_segments[0];
            s.shard_integrity = witness(s.ec_k, s.ec_m, s.size);
        });
        specimens
    }

    fn immutable_v21_owner_record_branch_bytes() -> BTreeMap<String, Vec<u8>> {
        immutable_named_command_bytes(
            include_str!("metadata_command_v21_owner_record_branches_tagset_v2_acl_v2.hex"),
            28,
        )
    }

    #[test]
    fn owner_record_v21_writer_and_decoder_match_immutable_evidence() {
        assert_eq!(METADATA_COMMAND_ENCODING_VERSION, 21);
        let expected = owner_record_branch_specimens();
        let frozen = immutable_v21_owner_record_branch_bytes();
        assert_eq!(
            frozen.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (name, bytes) in &frozen {
            assert_eq!(*bytes, expected[name].command_bytes(), "{name}");
            let decoded = decode_metadata_command_envelope_for_test(bytes).unwrap();
            assert_eq!(decoded, expected[name], "{name}");
            assert_applied_log_decoder_accepts(&decoded);
            for end in 0..bytes.len() {
                assert!(
                    decode_metadata_command_envelope_for_test(&bytes[..end]).is_err(),
                    "{name}: truncation at {end}"
                );
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(
                decode_metadata_command_envelope_for_test(&trailing).is_err(),
                "{name}"
            );
            let offset = 4 + METADATA_COMMAND_MAGIC.len();
            assert_eq!(&bytes[offset..offset + 2], &21_u16.to_le_bytes());
            for version in [19_u16, 20, 22] {
                let mut noncurrent = bytes.clone();
                noncurrent[offset..offset + 2].copy_from_slice(&version.to_le_bytes());
                assert_unsupported_applied_command(&noncurrent, version);
            }
        }
    }

    #[test]
    fn owner_record_v21_literal_optional_tags_are_checked_by_both_readers() {
        let originals = immutable_v21_sse_s3_v5_object_command_bytes();
        for (name, bytes) in immutable_v21_owner_record_branch_bytes() {
            let index = if name.starts_with("put-") {
                3
            } else if name.starts_with("metadata-") {
                12
            } else if name.starts_with("upload-") {
                17
            } else if name.starts_with("complete-") {
                5
            } else {
                assert!(name.starts_with("part-"));
                24
            };
            // Each specimen changes exactly one field. Framing has no enclosing
            // length/checksum prefix that could obscure its first changed tag.
            let offset = originals[index]
                .iter()
                .zip(&bytes)
                .position(|(old, new)| old != new)
                .unwrap();
            let mut malformed = bytes;
            if name == "upload-marker-identity" {
                // Seed 17 has a live initiated object (tag 1), not absence.
                assert_eq!((originals[index][offset], malformed[offset]), (1, 2));
                malformed[offset] = 3;
            } else if name.contains("-hold-") {
                assert_eq!(originals[index][offset], 0);
                assert!(matches!(malformed[offset], 1 | 2));
                malformed[offset] = 3;
            } else {
                assert!(
                    matches!(
                        (originals[index][offset], malformed[offset]),
                        (0, 1) | (1, 0)
                    ),
                    "{name}"
                );
                malformed[offset] = 2;
            }
            assert!(
                decode_metadata_command_envelope_for_test(&malformed).is_err(),
                "{name}"
            );
            assert!(
                decode_metadata_command_log_entry_header(&malformed).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn owner_record_v21_literal_values_do_not_imply_publication_authority() {
        for (name, bytes) in immutable_v21_owner_record_branch_bytes() {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let expected_checksum = [0x12, 0x34, 0x56, 0x78];
            match command.payload() {
                MetadataCommandPayload::CreateMultipartUpload(c)
                    if name == "upload-marker-identity" =>
                {
                    assert_eq!(
                        c.upload.initiated_object_identity,
                        Some(crate::MultipartObjectIdentity::DeleteMarker {
                            version_id: VersionId::from_u64(71),
                            write_sequence: 83,
                        })
                    );
                }
                MetadataCommandPayload::PutObjectMetadata(c) if name == "metadata-noncurrent" => {
                    assert_eq!(c.object.became_noncurrent_at, Some(876_543));
                }
                MetadataCommandPayload::CommitMultipartObject(c)
                    if name == "complete-selected-checksum" =>
                {
                    assert_eq!(
                        c.parts[0].checksum.as_ref().unwrap().as_slice(),
                        expected_checksum
                    );
                    assert_eq!(c.omitted_parts[0].checksum, None);
                }
                MetadataCommandPayload::CommitMultipartObject(c)
                    if name == "complete-omitted-checksum" =>
                {
                    assert_eq!(
                        c.omitted_parts[0].checksum.as_ref().unwrap().as_slice(),
                        expected_checksum
                    );
                    assert_eq!(c.parts[0].checksum, None);
                }
                MetadataCommandPayload::CommitStreamPart(c) => {
                    // Preserve the predecessor's part-2 record / part-3 segment
                    // mismatch as codec evidence, never a valid apply fixture.
                    assert_eq!(c.part.part_number, 2);
                    assert_eq!(c.segments[0].part_number, 3);
                    assert!(!c.has_consistent_subject());
                    if name == "part-new-checksum" {
                        assert_eq!(
                            c.part.checksum.as_ref().unwrap().as_slice(),
                            expected_checksum
                        );
                        assert_eq!(c.existing_part.as_ref().unwrap().checksum, None);
                    } else if name == "part-old-checksum" {
                        assert_eq!(
                            c.existing_part
                                .as_ref()
                                .unwrap()
                                .checksum
                                .as_ref()
                                .unwrap()
                                .as_slice(),
                            expected_checksum
                        );
                        assert_eq!(c.part.checksum, None);
                    }
                }
                _ => {}
            }
        }
    }

    // Shared record fields, not a Cartesian product of every command occurrence.
    // This inventory makes the audit executable: each distinct optional field has
    // both arms in independently frozen commands. Retention and initiated-object
    // identity additionally distinguish all of their nested sum alternatives.
    #[test]
    fn owner_record_v21_literal_inventory_covers_each_optional_field() {
        use std::collections::BTreeSet;
        let mut seen = BTreeMap::<&str, BTreeSet<&str>>::new();
        let mut option = |field, present| {
            seen.entry(field)
                .or_default()
                .insert(if present { "some" } else { "none" });
        };
        // Keep non-option alternatives separate from the presence inventory.
        let mut retention_modes = BTreeSet::new();
        let mut identities = BTreeSet::new();
        let mut holds = BTreeSet::new();
        let mut bytes = immutable_v21_sse_s3_v5_object_command_bytes();
        bytes.extend(immutable_v21_cleanup_branch_bytes().into_values());
        bytes.extend(immutable_v21_terminal_transfer_bytes().into_values());
        bytes.extend(immutable_v21_owner_record_branch_bytes().into_values());
        for bytes in bytes {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let payload = command.payload();
            let mut locks = Vec::new();
            let mut uploads = Vec::new();
            let mut parts = Vec::new();
            let mut part_segments = Vec::new();
            let mut stream_segments = Vec::new();
            let object = match payload {
                MetadataCommandPayload::CommitDirectPutObject(c) => {
                    for s in &c.segments {
                        option("object_segment.integrity", s.shard_integrity.is_some());
                    }
                    Some(&c.object)
                }
                MetadataCommandPayload::CommitMultipartObject(c) => {
                    for p in &c.parts {
                        option("object_part.checksum", p.checksum.is_some());
                    }
                    parts.extend(&c.omitted_parts);
                    part_segments.extend(&c.selected_streaming_segments);
                    part_segments.extend(&c.omitted_streaming_segments);
                    stream_segments.extend(&c.stream_upload_segments);
                    Some(&c.object)
                }
                MetadataCommandPayload::PutObjectMetadata(c) => {
                    let o = &c.object;
                    option("live.tags", o.tags.is_some());
                    option("live.metadata", o.metadata_blob.is_some());
                    option("live.system_metadata", o.system_metadata_blob.is_some());
                    option("live.noncurrent", o.became_noncurrent_at.is_some());
                    locks.push(("live.retention", o.object_lock));
                    None
                }
                MetadataCommandPayload::CreateMultipartUpload(c) => {
                    uploads.push(&c.upload);
                    None
                }
                MetadataCommandPayload::AbortMultipartUpload(c) => {
                    uploads.push(&c.cleanup.upload);
                    parts.extend(&c.cleanup.parts);
                    part_segments.extend(&c.cleanup.streaming_segments);
                    stream_segments.extend(&c.cleanup.stream_upload_segments);
                    None
                }
                MetadataCommandPayload::CommitStreamPart(c) => {
                    option("part.existing_part", c.existing_part.is_some());
                    uploads.push(&c.upload);
                    parts.push(&c.part);
                    parts.extend(&c.existing_part);
                    part_segments.extend(&c.segments);
                    part_segments.extend(&c.displaced_segments);
                    None
                }
                MetadataCommandPayload::CreateStreamUpload(c) => {
                    option("create.cleanup_after", c.cleanup_after.is_some());
                    None
                }
                MetadataCommandPayload::AppendStreamSegment(c) => {
                    stream_segments.push(&c.segment);
                    None
                }
                MetadataCommandPayload::AbortStreamUpload(c) => {
                    option(
                        "abort.proof",
                        c.stream_create_bucket_write_reservation.is_some(),
                    );
                    stream_segments.extend(&c.staged_segments);
                    None
                }
                MetadataCommandPayload::CreateBucket(_)
                | MetadataCommandPayload::PutBucketVersioning(_)
                | MetadataCommandPayload::PutBucketAcl(_)
                | MetadataCommandPayload::PutBucketProperty(_)
                | MetadataCommandPayload::PutBucketSubresource(_)
                | MetadataCommandPayload::MarkBucketDeleting(_)
                | MetadataCommandPayload::DeleteFinalizedBucket(_)
                | MetadataCommandPayload::ReserveObjectGeneration(_)
                | MetadataCommandPayload::ReleaseObjectGeneration(_)
                | MetadataCommandPayload::ReserveObjectVersion(_)
                | MetadataCommandPayload::DeleteObjectVersion(_)
                | MetadataCommandPayload::InsertDeleteMarker(_)
                | MetadataCommandPayload::DeleteObjectPayloadReclaim(_)
                | MetadataCommandPayload::AdvanceMultipartCompletionBarrier(_) => None,
            };
            if let Some(o) = object {
                option("put.tags", o.tags.is_some());
                option("put.metadata", o.metadata_blob.is_some());
                option("put.system_metadata", o.system_metadata_blob.is_some());
                locks.push(("put.retention", o.object_lock));
            }
            for u in uploads {
                option("upload.tags", u.tags.is_some());
                option("upload.checksum", u.checksum.is_some());
                option("upload.identity", u.initiated_object_identity.is_some());
                identities.insert(match u.initiated_object_identity {
                    None => "none",
                    Some(crate::MultipartObjectIdentity::Live { .. }) => "live",
                    Some(crate::MultipartObjectIdentity::DeleteMarker { .. }) => "marker",
                });
                locks.push(("upload.retention", u.object_lock));
            }
            for (field, lock) in locks {
                holds.insert((field, lock.legal_hold as u8));
                option(field, lock.retention.is_some());
                if let Some(retention) = lock.retention {
                    retention_modes.insert((
                        field,
                        match retention.mode {
                            ObjectLockMode::Governance => "governance",
                            ObjectLockMode::Compliance => "compliance",
                        },
                    ));
                }
            }
            for p in parts {
                option("multipart_part.checksum", p.checksum.is_some());
            }
            for s in part_segments {
                option("part_segment.integrity", s.shard_integrity.is_some());
            }
            for s in stream_segments {
                option("stream_segment.integrity", s.shard_integrity.is_some());
            }
            for proof in payload.bucket_write_reservation_route_dependencies() {
                option("proof.target", proof.target_context.is_some());
            }
        }
        let fields = [
            "abort.proof",
            "create.cleanup_after",
            "live.metadata",
            "live.noncurrent",
            "live.retention",
            "live.system_metadata",
            "live.tags",
            "multipart_part.checksum",
            "object_part.checksum",
            "object_segment.integrity",
            "part.existing_part",
            "part_segment.integrity",
            "proof.target",
            "put.metadata",
            "put.retention",
            "put.system_metadata",
            "put.tags",
            "stream_segment.integrity",
            "upload.checksum",
            "upload.identity",
            "upload.retention",
            "upload.tags",
        ];
        let expected = fields
            .into_iter()
            .map(|field| (field, BTreeSet::from(["none", "some"])))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(seen, expected);
        assert_eq!(identities, BTreeSet::from(["none", "live", "marker"]));
        assert_eq!(
            holds,
            ["put.retention", "live.retention", "upload.retention"]
                .into_iter()
                .flat_map(|field| [(field, 0), (field, 1), (field, 2)])
                .collect()
        );
        assert_eq!(
            retention_modes,
            ["put.retention", "live.retention", "upload.retention"]
                .into_iter()
                .flat_map(|field| [(field, "governance"), (field, "compliance")])
                .collect()
        );
    }

    #[test]
    fn reservation_dispositions_keep_authorization_release_and_route_retention_distinct() {
        // Independent expectations for the immutable object-command corpus:
        // no proof, ordinary release, or stream retention. These bytes also pin
        // behavior for decoded/recovered envelopes, not only builder output.
        let expected = [
            "none", "none", "none", "release", "release", "release", "release", "release",
            "release", "release", "release", "release", "release", "release", "release", "release",
            "release", "release", "release", "retain", "release", "retain", "none", "none",
            "release", "none", "none", "release", "none", "none",
        ];
        let commands = immutable_v21_sse_s3_v5_object_command_bytes()
            .into_iter()
            .map(|bytes| decode_metadata_command_envelope_for_test(&bytes).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(commands.len(), expected.len());
        for (command, expected) in commands.iter().zip(expected) {
            let payload = command.payload();
            let (actual, proof) = match payload.bucket_write_reservation_disposition() {
                MetadataCommandReservationDisposition::NoCommandProof => ("none", None),
                MetadataCommandReservationDisposition::ReleaseOnApply(proof) => {
                    ("release", Some(proof))
                }
                MetadataCommandReservationDisposition::RetainForStream(proof) => {
                    ("retain", Some(proof))
                }
                MetadataCommandReservationDisposition::ReleaseStreamCreationOnApply(_) => {
                    panic!("corpus abort has no proof")
                }
            };
            assert_eq!(actual, expected, "{}", payload.kind_name());
            assert_eq!(payload.primary_bucket_write_reservation_proof(), proof);
            assert_eq!(
                payload
                    .bucket_write_reservation_route_dependencies()
                    .collect::<Vec<_>>(),
                proof.into_iter().collect::<Vec<_>>()
            );
        }

        let proof = commands[19]
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap()
            .clone();
        let MetadataCommandPayload::AbortStreamUpload(mut abort) = commands[23].payload().clone()
        else {
            panic!("expected abort fixture")
        };
        abort.stream_create_bucket_write_reservation = Some(proof.clone());
        let payload = MetadataCommandPayload::AbortStreamUpload(abort);
        assert!(matches!(payload.bucket_write_reservation_disposition(),
            MetadataCommandReservationDisposition::ReleaseStreamCreationOnApply(actual) if *actual == proof));
        // An unstarted abort is not the owner of the still-live session proof.
        assert_eq!(payload.primary_bucket_write_reservation_proof(), None);
        // But a pending abort must pin the cleanup proof's historical bucket route.
        assert_eq!(
            payload
                .bucket_write_reservation_route_dependencies()
                .collect::<Vec<_>>(),
            vec![&proof]
        );
    }

    fn immutable_v11_sse_s3_v5_object_command_bytes() -> Vec<Vec<u8>> {
        let specimens = include_str!("metadata_command_v11_sse_s3_v5_object_corpus.hex")
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .enumerate()
            .map(|(index, line)| {
                let mut fields = line.split_ascii_whitespace();
                assert_eq!(
                    fields
                        .next()
                        .expect("fixture index")
                        .parse::<usize>()
                        .unwrap(),
                    index,
                    "frozen corpus has a missing, duplicated or reordered case"
                );
                let checksum = u64::from_str_radix(fields.next().expect("fixture checksum"), 16)
                    .expect("hexadecimal fixture checksum");
                assert_eq!(checksum, IMMUTABLE_V11_SSE_S3_V5_OBJECT_CHECKSUMS[index]);
                let bytes = decode_fixture_hex(fields.next().expect("fixture bytes"));
                assert_eq!(fields.next(), None, "fixture has trailing fields");
                assert_eq!(checksum::crc64::checksum(&bytes), checksum);
                bytes
            })
            .collect::<Vec<_>>();
        assert_eq!(
            specimens.len(),
            IMMUTABLE_V11_SSE_S3_V5_OBJECT_CHECKSUMS.len()
        );
        specimens
    }

    #[test]
    fn immutable_v11_sse_s3_v5_object_specimens_are_rejected() {
        for bytes in immutable_v11_sse_s3_v5_object_command_bytes() {
            assert_unsupported_applied_command(&bytes, 11);
        }
    }

    fn decode_fixture_hex(encoded: &str) -> Vec<u8> {
        assert_eq!(encoded.len() % 2, 0, "hex fixture must contain whole bytes");
        encoded
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|digits| {
                let high = char::from(digits[0]).to_digit(16).expect("hex digit");
                let low = char::from(digits[1]).to_digit(16).expect("hex digit");
                u8::try_from((high << 4) | low).expect("decoded hex byte")
            })
            .collect()
    }

    #[test]
    fn plaintext_bearing_metadata_command_v8_specimens_are_immutable_and_rejected() {
        let mut observed_indices = Vec::new();
        for line in include_str!("metadata_command_v8_plaintext_rejection.hex").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut fields = line.split_ascii_whitespace();
            let index = fields
                .next()
                .expect("fixture index")
                .parse::<usize>()
                .expect("numeric fixture index");
            let expected_checksum =
                u64::from_str_radix(fields.next().expect("fixture checksum"), 16)
                    .expect("hexadecimal fixture checksum");
            let bytes = decode_fixture_hex(fields.next().expect("fixture command bytes"));
            assert_eq!(fields.next(), None, "fixture line has trailing fields");
            assert_eq!(
                expected_checksum, IMMUTABLE_V8_ALL_VARIANT_CHECKSUMS[index],
                "fixture checksum does not match the v8 all-variant corpus"
            );
            assert_eq!(
                checksum::crc64::checksum(&bytes),
                expected_checksum,
                "fixture command bytes changed"
            );
            let expected = MetadataCommandFormatError::UnsupportedVersion {
                format: MetadataCommandRecordFormat::Applied,
                version: 8,
            };
            assert_eq!(
                decode_metadata_command_log_entry_header(&bytes),
                Err(expected.clone())
            );
            assert_eq!(
                decode_metadata_command_envelope_for_test(&bytes),
                Err(expected)
            );
            observed_indices.push(index);
        }
        assert_eq!(observed_indices, V8_PLAINTEXT_ALL_VARIANT_INDICES);
    }

    #[test]
    fn stream_session_metadata_command_v9_specimens_are_immutable_and_rejected() {
        let fixture_lines: Vec<_> = include_str!("metadata_command_v9_stream_rejection.hex")
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .collect();
        assert_eq!(fixture_lines.len(), V9_STREAM_SESSION_VARIANT_INDICES.len());

        for (line, index) in fixture_lines
            .into_iter()
            .zip(V9_STREAM_SESSION_VARIANT_INDICES)
        {
            let bytes = decode_fixture_hex(line);
            assert_eq!(
                checksum::crc64::checksum(&bytes),
                IMMUTABLE_V9_ALL_VARIANT_CHECKSUMS[index],
                "historical v9 stream command {index} changed"
            );
            assert_unsupported_applied_command(&bytes, 9);
        }
    }

    #[test]
    fn snapshot_sensitive_publisher_marker_returns_typed_registry_token() {
        fn require_snapshot_sensitive(_publisher: impl SnapshotSensitiveMetadataCommandPublisher) {}

        require_snapshot_sensitive(metadata_command_publisher!(PutObjectMetadataIf));
    }

    #[test]
    fn allocator_cleanup_publisher_marker_returns_typed_registry_token() {
        fn require_allocator_cleanup(_publisher: impl AllocatorCleanupMetadataCommandPublisher) {}

        require_allocator_cleanup(metadata_command_publisher!(ReservePutObjectGeneration));
        require_allocator_cleanup(metadata_command_publisher!(ReserveNextObjectVersion));
        require_allocator_cleanup(metadata_command_publisher!(
            ReleaseObjectGenerationReservationCommandRequired
        ));
        require_allocator_cleanup(metadata_command_publisher!(
            ReleaseObjectGenerationReservation
        ));
        require_allocator_cleanup(metadata_command_publisher!(
            EstablishMultipartCompletionBarrier
        ));
    }

    #[test]
    fn terminal_session_publisher_marker_returns_typed_registry_token() {
        fn require_terminal_session_retry(
            _publisher: impl TerminalSessionRetryMetadataCommandPublisher,
        ) {
        }

        require_terminal_session_retry(metadata_command_publisher!(AbortStreamUploadSession));
        require_terminal_session_retry(metadata_command_publisher!(FinalizePutObjectStream));
        require_terminal_session_retry(metadata_command_publisher!(FinalizeUploadPartStream));
        require_terminal_session_retry(metadata_command_publisher!(AbortMultipartUploadLocked));
        require_terminal_session_retry(metadata_command_publisher!(
            AbortAuthorizedMultipartUploadLocked
        ));
    }

    #[test]
    fn matching_outcome_publisher_marker_returns_typed_registry_token() {
        fn require_matching_outcome_retry(
            _publisher: impl MatchingOutcomeRetryMetadataCommandPublisher,
        ) {
        }

        require_matching_outcome_retry(metadata_command_publisher!(
            CompleteMultipartUploadCommitSerialized
        ));
    }

    #[test]
    fn apply_validated_publisher_marker_returns_typed_registry_token() {
        fn require_apply_validated(_publisher: impl ApplyValidatedMetadataCommandPublisher) {}

        require_apply_validated(metadata_command_publisher!(CreateBucket));
        require_apply_validated(metadata_command_publisher!(CommitStreamSegmentAppend));
    }

    #[test]
    fn metadata_command_publisher_registry_matches_guide() {
        let registered = MetadataCommandPublisherId::ALL
            .iter()
            .map(|id| {
                let descriptor = id.descriptor();
                (
                    descriptor.canonical_name.to_string(),
                    (
                        descriptor.command_kind.to_string(),
                        format!("{:?}", descriptor.class),
                    ),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            registered.len(),
            MetadataCommandPublisherId::ALL.len(),
            "canonical publisher names must be unique"
        );

        let guide = include_str!("../../../guides/metadata-command-stream.md");
        let table = guide
            .split("Current production pending-command publishers:")
            .nth(1)
            .expect("publisher table heading")
            .split("Adding a production call site")
            .next()
            .expect("publisher table terminator");
        let documented = table
            .lines()
            .filter(|line| line.starts_with("| `"))
            .map(|line| {
                let columns = line.split('|').map(str::trim).collect::<Vec<_>>();
                assert!(columns.len() >= 5, "malformed publisher table row: {line}");
                (
                    columns[1].trim_matches('`').to_string(),
                    (
                        columns[2].replace('`', ""),
                        columns[3].trim_matches('`').to_string(),
                    ),
                )
            })
            .collect::<BTreeMap<_, _>>();

        assert_eq!(
            documented.len(),
            table.lines().filter(|line| line.starts_with("| `")).count(),
            "guide publisher names must be unique"
        );
        assert_eq!(documented, registered);
    }

    fn historical_bucket_creation(name: &str, generation: u64) -> CreateBucketCommand {
        let owner = CanonicalUserId::from_principal("owner");
        let acl_grants = AclGrants::default();
        let mut command = CreateBucketCommand::from_config_with_fixed_upload_id_key_for_test(
            &CreateBucketConfig {
                name,
                owner_principal: "owner",
                owner_canonical_id: &owner,
                acl_grants: &acl_grants,
                public_read: false,
                public_write: true,
                versioning: BucketVersioningState::Enabled,
                object_lock: BucketObjectLockConfig::default(),
                ownership_controls: crate::BucketOwnershipControls {
                    object_ownership: crate::BucketObjectOwnership::ObjectWriter,
                },
            },
            123,
            generation,
        )
        .unwrap();
        // The immutable v8–v13 specimens have no bucket public access block.
        // Keep their input independent of current CreateBucket defaults.
        command.bucket.public_access_block = None;
        command
    }

    fn test_bucket_record(name: &str, generation: u64) -> BucketRecord {
        historical_bucket_creation(name, generation).bucket
    }

    fn assert_applied_log_decoder_accepts(envelope: &MetadataCommandEnvelope) {
        let header = decode_metadata_command_log_entry_header(&envelope.command_bytes())
            .unwrap_or_else(|error| {
                panic!(
                    "applied {} command bytes must decode: {error}",
                    envelope.payload().kind_name()
                )
            });
        assert_eq!(header.id(), envelope.id());
        assert_eq!(header.kind(), MetadataCommandLogEntryKind::Applied);

        let mut trailing_bytes = envelope.command_bytes();
        trailing_bytes.push(0);
        assert!(
            decode_metadata_command_log_entry_header(&trailing_bytes).is_err(),
            "applied command decoder must reject trailing bytes"
        );
    }

    fn assert_full_envelope_decoder_round_trips(envelope: &MetadataCommandEnvelope) {
        let decoded = decode_metadata_command_envelope_for_test(&envelope.command_bytes())
            .unwrap_or_else(|error| {
                panic!(
                    "full {} metadata command envelope must decode: {error}",
                    envelope.payload().kind_name()
                )
            });
        assert_eq!(decoded, *envelope);
    }

    #[test]
    fn metadata_command_object_tags_require_current_canonical_xml() {
        let noncanonical =
            "<Tagging><TagSet><Tag><Key>key</Key><Value>value</Value></Tag></TagSet></Tagging>";
        let mut encoded = Vec::new();
        encode_optional_str(&mut encoded, Some(noncanonical));
        let error = MetadataCommandLogEntryDecoder::new(&encoded)
            .read_optional_object_tags("object tags")
            .unwrap_err();
        assert_eq!(
            error,
            "invalid object tags in metadata command: stored value has unknown magic"
        );

        let tags = s3_types::TagSet::from_pairs(
            vec![("key".to_string(), "value".to_string())],
            s3_types::MAX_OBJECT_TAGS,
        )
        .unwrap();
        let canonical = s3_types::StoredTagSet::from_tag_set(tags);
        let mut encoded = Vec::new();
        encode_optional_str(&mut encoded, Some(canonical.as_storage_str()));
        let decoded = MetadataCommandLogEntryDecoder::new(&encoded)
            .read_optional_object_tags("object tags")
            .unwrap()
            .unwrap();
        assert_eq!(
            decoded.tag_set().clone().into_pairs(),
            vec![("key".into(), "value".into())]
        );
    }

    #[test]
    fn metadata_command_rejects_noncurrent_bucket_tags_in_both_readers() {
        for body in crate::types::noncurrent_tag_frames() {
            let mut encoded = Vec::new();
            put_u8(&mut encoded, 1);
            encode_bucket_subresource_kind(&mut encoded, BucketSubresourceKind::Tagging);
            put_str(&mut encoded, &body);
            encode_bucket_subresource_aux(&mut encoded, BucketSubresourceAux::None);
            let mut header = MetadataCommandLogEntryDecoder::new(&encoded);
            let mut full = MetadataCommandLogEntryDecoder::new(&encoded);
            let error = header.skip_bucket_subresource_mutation().unwrap_err();
            assert!(error.contains("unsupported version"), "{error}");
            assert_eq!(error, full.read_bucket_subresource_mutation().unwrap_err());
        }
    }

    #[test]
    fn metadata_command_bucket_tags_require_current_canonical_xml() {
        let noncanonical =
            "<Tagging><TagSet><Tag><Key>key</Key><Value>value</Value></Tag></TagSet></Tagging>";
        let mut encoded = Vec::new();
        put_u8(&mut encoded, 1);
        encode_bucket_subresource_kind(&mut encoded, BucketSubresourceKind::Tagging);
        put_str(&mut encoded, noncanonical);
        encode_bucket_subresource_aux(&mut encoded, BucketSubresourceAux::None);
        let error = MetadataCommandLogEntryDecoder::new(&encoded)
            .read_bucket_subresource_mutation()
            .unwrap_err();
        assert_eq!(error, "invalid bucket tags: stored value has unknown magic");

        let tags = s3_types::TagSet::from_pairs(
            vec![("key".to_string(), "value".to_string())],
            s3_types::MAX_BUCKET_TAGS,
        )
        .unwrap();
        let canonical = s3_types::StoredTagSet::from_tag_set(tags);
        let mut encoded = Vec::new();
        put_u8(&mut encoded, 1);
        encode_bucket_subresource_kind(&mut encoded, BucketSubresourceKind::Tagging);
        put_str(&mut encoded, canonical.as_storage_str());
        encode_bucket_subresource_aux(&mut encoded, BucketSubresourceAux::None);
        let decoded = MetadataCommandLogEntryDecoder::new(&encoded)
            .read_bucket_subresource_mutation()
            .unwrap();
        assert!(
            matches!(decoded, BucketSubresourceMutation::PutTagging(tags) if tags.tag_set().clone().into_pairs() == vec![("key".into(), "value".into())])
        );
    }

    #[test]
    fn metadata_command_requires_representable_retention_even_when_skipping_lock_state() {
        let state = ObjectLockState {
            retention: Some(
                ObjectRetention::new(ObjectLockMode::Governance, i64::MAX as u64).unwrap(),
            ),
            legal_hold: StoredLegalHoldStatus::Off,
        };
        let mut encoded = Vec::new();
        encode_object_lock_state(&mut encoded, state);
        assert_eq!(
            MetadataCommandLogEntryDecoder::new(&encoded)
                .read_object_lock_state()
                .unwrap(),
            state
        );
        for invalid in [0, i64::MAX as u64 + 1, u64::MAX] {
            encoded[1..9].copy_from_slice(&invalid.to_le_bytes());
            let error = MetadataCommandLogEntryDecoder::new(&encoded)
                .skip_object_lock_state()
                .unwrap_err();
            assert_eq!(error, "invalid object lock retention deadline");
        }
    }

    #[test]
    fn metadata_command_acl_grants_require_current_canonical_representation() {
        for noncanonical in [
            "group:all_users:READ\n",
            "ARGMIN-ACL-GRANTS/1\ngroup:all_users:READ\n",
            "ARGMIN-ACL-GRANTS/3\ngroup:all_users:READ\n",
            "ARGMIN-ACL-GRANTS/2\ngroup:all_users:READ",
            "ARGMIN-ACL-GRANTS/2\ngroup:all_users:WRITE\ngroup:all_users:READ\n",
        ] {
            let mut encoded = Vec::new();
            put_str(&mut encoded, noncanonical);
            let error = MetadataCommandLogEntryDecoder::new(&encoded)
                .read_acl_grants()
                .unwrap_err();
            assert!(error.contains("invalid ACL grants in metadata command"));
        }

        let canonical = "ARGMIN-ACL-GRANTS/2\ngroup:all_users:READ\n";
        let mut encoded = Vec::new();
        put_str(&mut encoded, canonical);
        let decoded = MetadataCommandLogEntryDecoder::new(&encoded)
            .read_acl_grants()
            .unwrap();
        assert_eq!(
            StoredAclGrants::from_grants(&decoded).as_storage_str(),
            canonical
        );
    }

    #[test]
    fn commit_direct_put_object_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("direct-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "direct-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "direct-put-commit".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
                staging: None,
                object: PutLiveObjectReq {
                    bucket,
                    key,
                    version_id: VersionId::Null,
                    owner: OwnerIdentity::from_principal("owner"),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    generation_id: GenerationId::MIN,
                    size: 0,
                    etag: ObjectEtag::single_part(0),
                    ec: EcShape { k: 2, m: 1 },
                    layout: ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: Some(SerializedMetadataBlob::default()),
                    system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                    object_lock: ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                segments: Vec::new(),
                generation_reservation_id: SessionId::try_from("53".repeat(16)).unwrap(),
                write_sequence: 1,
                last_modified_millis: 2,
                stale_payload: None,
                bucket_write_reservation: proof.clone(),
            })),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        proof_bytes.push(0); // absent Direct PUT staging placement
        let required_proof_suffix = proof_bytes;
        let mut proofless_bytes = command.command_bytes();
        assert!(proofless_bytes.ends_with(&required_proof_suffix));
        proofless_bytes.truncate(proofless_bytes.len() - required_proof_suffix.len());

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless direct PUT command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless direct PUT command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn direct_put_stream_session_match_ignores_object_generation() {
        let bucket = BucketName::try_from("direct-stream-session-match").unwrap();
        let key = ObjectKey::try_from("key").unwrap();
        let session_id = SessionId::try_from("54".repeat(16)).unwrap();
        let generation_id = GenerationId::new(10).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "direct-stream-session-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "direct-put-commit".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id,
                size: 0,
                etag: ObjectEtag::single_part(0),
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: Some(SerializedMetadataBlob::default()),
                system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                object_lock: ObjectLockState::default(),
                encryption: crate::tests::metadata_only_test_encryption(),
            },
            segments: Vec::new(),
            generation_reservation_id: session_id.clone(),
            write_sequence: 1,
            last_modified_millis: 2,
            stale_payload: None,
            bucket_write_reservation: proof,
        };
        let other_generation_id = GenerationId::new(generation_id.get() + 1).unwrap();

        assert!(command.matches_stream_session(&bucket, &key, &session_id));
        assert!(
            !command.matches_request(&bucket, &key, &session_id, other_generation_id),
            "request matching must still include object generation"
        );
    }

    #[test]
    fn create_stream_upload_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("stream-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "stream-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation(
                    CreateStreamUploadReq {
                        session_id: SessionId::try_from("54".repeat(16)).unwrap(),
                        bucket,
                        key,
                        target: StreamUploadTarget::PutObject,
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                    11,
                    proof.clone(),
                ),
            )),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        let mut proofless_bytes = command.command_bytes();
        let issuer_bytes = proofless_bytes.split_off(proofless_bytes.len() - 20);
        assert!(proofless_bytes.ends_with(&proof_bytes));
        proofless_bytes.truncate(proofless_bytes.len() - proof_bytes.len());
        proofless_bytes.extend_from_slice(&issuer_bytes);

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless stream-create command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless stream-create command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn commit_multipart_object_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("multipart-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "multipart-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "complete-multipart-upload".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let parts_count = std::num::NonZeroU32::new(1).unwrap();
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CommitMultipartObject(Box::new(CommitMultipartObjectCommand {
                upload_id: UploadId::try_from("u".repeat(128)).unwrap(),
                completion_fingerprint: MultipartCompletionFingerprint::from_bytes([0x33; 32]),
                bucket_write_reservation: proof.clone(),
                object: PutLiveObjectReq {
                    bucket,
                    key,
                    version_id: VersionId::Null,
                    owner: OwnerIdentity::from_principal("owner"),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    generation_id: GenerationId::MIN,
                    size: 0,
                    etag: ObjectEtag::MultipartComposite {
                        crc64: [0; 8],
                        parts: parts_count,
                    },
                    ec: EcShape { k: 0, m: 0 },
                    layout: ObjectLayout::MultipartManifest { parts_count },
                    tags: None,
                    metadata_blob: Some(SerializedMetadataBlob::default()),
                    system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                    object_lock: ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                parts: Vec::new(),
                selected_streaming_segments: Vec::new(),
                omitted_parts: Vec::new(),
                omitted_streaming_segments: Vec::new(),
                stream_uploads: Vec::new(),
                stream_upload_segments: Vec::new(),
                published_segment_cutoff: None,
                prepared_segments: Vec::new(),
                write_sequence: 1,
                last_modified_millis: 2,
                stale_payload: None,
            })),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        let mut proofless_bytes = command.command_bytes();
        let cleanup_suffix = [0_u8; 5];
        assert!(proofless_bytes.ends_with(&cleanup_suffix));
        proofless_bytes.truncate(proofless_bytes.len() - cleanup_suffix.len());
        assert!(proofless_bytes.ends_with(&proof_bytes));
        proofless_bytes.truncate(proofless_bytes.len() - proof_bytes.len());
        proofless_bytes.extend_from_slice(&cleanup_suffix);

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless complete-multipart command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless complete-multipart command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn put_object_metadata_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("metadata-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "metadata-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "put-object-metadata".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: proof.clone(),
                object: LiveObjectRecord {
                    bucket,
                    key,
                    version_id: VersionId::Null,
                    owner: OwnerIdentity::from_principal("owner"),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    generation_id: GenerationId::MIN,
                    size: 0,
                    etag: ObjectEtag::single_part(0),
                    last_modified: 1,
                    became_noncurrent_at: None,
                    storage_class: StorageClass::Standard,
                    ec: EcShape { k: 0, m: 0 },
                    layout: ObjectLayout::Standard,
                    tags: Some(SerializedTagSet::default()),
                    metadata_blob: Some(SerializedMetadataBlob::default()),
                    system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                    object_lock: ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
            })),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        let mut proofless_bytes = command.command_bytes();
        assert!(proofless_bytes.ends_with(&proof_bytes));
        proofless_bytes.truncate(proofless_bytes.len() - proof_bytes.len());

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless put-object-metadata command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless put-object-metadata command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn delete_object_version_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("delete-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "delete-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "delete-object-version".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                bucket_write_reservation: proof.clone(),
                bucket,
                key,
                version_id: VersionId::from_u64(7),
                mode: DeleteObjectVersionMode::Specific,
                target: DeleteObjectVersionTarget::DeleteMarker { write_sequence: 9 },
            })),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        let mut proofless_bytes = command.command_bytes();
        assert!(proofless_bytes.ends_with(&proof_bytes));
        proofless_bytes.truncate(proofless_bytes.len() - proof_bytes.len());

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless delete-object-version command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless delete-object-version command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn insert_delete_marker_rejects_missing_bucket_write_reservation_proof() {
        let bucket = BucketName::try_from("marker-proof-required".to_string()).unwrap();
        let key = ObjectKey::try_from("key".to_string()).unwrap();
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "marker-proof-required-reservation".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 7,
            bucket_incarnation_generation: 7,
            operation_kind: "insert-delete-marker".to_string(),
            created_at: 10,
            lease_deadline: 20,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
                bucket_write_reservation: proof.clone(),
                bucket,
                key,
                version_id: VersionId::from_u64(7),
                owner: OwnerIdentity::from_principal("owner"),
                write_sequence: 1,
                last_modified_millis: 2,
                stale_payload: None,
            }),
        );

        let mut proof_bytes = Vec::new();
        encode_bucket_write_reservation_proof(&mut proof_bytes, &proof);
        let mut proofless_bytes = command.command_bytes();
        assert!(proofless_bytes.ends_with(&proof_bytes));
        proofless_bytes.truncate(proofless_bytes.len() - proof_bytes.len());

        assert!(
            decode_metadata_command_envelope_for_test(&proofless_bytes).is_err(),
            "proofless insert-delete-marker command bytes must fail full envelope decode"
        );
        assert!(
            decode_metadata_command_log_entry_header(&proofless_bytes).is_err(),
            "proofless insert-delete-marker command bytes must fail applied-row validation"
        );
    }

    #[test]
    fn metadata_command_canonical_encoding_is_stable() {
        let command = historical_bucket_creation("bucket", 7);
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(9).unwrap(),
        );
        let envelope =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::CreateBucket(command.clone()));
        let duplicate =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::CreateBucket(command));

        assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
        assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
        assert!(envelope.verify_checksum());
        assert_applied_log_decoder_accepts(&envelope);
        assert_full_envelope_decoder_round_trips(&envelope);
        assert_immutable_v11_command_is_rejected(&envelope, 9_984_392_612_141_401_546);
        let historical = envelope.command_bytes_with_encoding_version_for_test(12);
        assert_eq!(checksum::crc64::checksum(&historical), 5340925160279046424);
        assert_unsupported_applied_command(&historical, 12);
        assert_eq!(
            checksum::crc64::checksum(&envelope.command_bytes_with_encoding_version_for_test(13)),
            14868097638223044961
        );
        assert_immutable_v8_command_is_rejected(&envelope, 0x328ff7137ea3be2a);
    }

    #[test]
    fn current_metadata_command_v21_checksum_tags_match_frozen_owner_encoding_and_require_version_bump(
    ) {
        assert_eq!(METADATA_COMMAND_ENCODING_VERSION, 21);

        let cases = [
            (None, &[0_u8][..]),
            (
                Some(
                    MultipartChecksumConfig::new(
                        ChecksumAlgorithm::Sha256,
                        Some(ChecksumType::Composite),
                    )
                    .unwrap(),
                ),
                &[1, 3, 0][..],
            ),
            (
                Some(
                    MultipartChecksumConfig::new(
                        ChecksumAlgorithm::Crc64nvme,
                        Some(ChecksumType::FullObject),
                    )
                    .unwrap(),
                ),
                &[1, 4, 1][..],
            ),
        ];

        for (checksum, expected) in cases {
            let mut encoded = Vec::new();
            encode_optional_multipart_checksum_config(&mut encoded, checksum);
            assert_eq!(encoded, expected);

            let mut decoder = MetadataCommandLogEntryDecoder::new(expected);
            assert_eq!(
                decoder.read_optional_multipart_checksum_config().unwrap(),
                checksum
            );
            assert_eq!(decoder.remaining(), 0);
        }
    }

    #[test]
    fn metadata_command_log_hash_v1_encoding_is_stable() {
        let hash = metadata_command_log_hash(
            ClusterEpoch::new(0x0102_0304_0506_0708).unwrap(),
            PgId::new(0x1112_1314),
            MetadataCommandLogIndex::new(0x2122_2324_2526_2728).unwrap(),
            0x3132_3334_3536_3738,
            0x4142_4344_4546_4748,
        );

        assert_eq!(hash, 0x4fb4_2acb_1485_311e);
    }

    #[test]
    fn abandoned_metadata_command_v1_encoding_and_format_errors_are_stable() {
        let id = MetadataCommandId::new(
            ClusterEpoch::new(0x0102_0304_0506_0708).unwrap(),
            PgId::new(0x1122_3344),
            MetadataCommandLogIndex::new(0x1112_1314_1516_1718).unwrap(),
        );
        let expected = b"\x21\x00\x00\x00argmin-metadata-command-abandoned\
            \x01\x00\x08\x07\x06\x05\x04\x03\x02\x01\
            \x44\x33\x22\x11\x18\x17\x16\x15\x14\x13\x12\x11\
            \x28\x27\x26\x25\x24\x23\x22\x21";
        assert_eq!(
            abandoned_command_log_bytes(id, 0x2122_2324_2526_2728),
            expected
        );
        let header = decode_metadata_command_log_entry_header(expected).unwrap();
        assert_eq!(header.id(), id);
        assert_eq!(
            header.kind(),
            MetadataCommandLogEntryKind::Abandoned {
                original_command_checksum: 0x2122_2324_2526_2728,
            }
        );

        for truncated in [&[][..], &[0x21][..], &[0x21, 0][..], &[0x21, 0, 0][..]] {
            assert_eq!(
                decode_metadata_command_log_entry_header(truncated),
                Err(MetadataCommandFormatError::TruncatedMarkerLength)
            );
        }
        assert_eq!(
            decode_metadata_command_log_entry_header(&expected[..4 + 32]),
            Err(MetadataCommandFormatError::TruncatedMagic)
        );
        for truncated_version_length in [4 + 33, 4 + 33 + 1] {
            assert_eq!(
                decode_metadata_command_log_entry_header(&expected[..truncated_version_length]),
                Err(MetadataCommandFormatError::TruncatedVersion {
                    format: MetadataCommandRecordFormat::Abandoned,
                })
            );
        }

        let mut unknown_magic = expected.to_vec();
        unknown_magic[4] ^= 1;
        assert_eq!(
            decode_metadata_command_log_entry_header(&unknown_magic),
            Err(MetadataCommandFormatError::UnknownMagic)
        );
        for version in [0_u16, 2] {
            let mut unsupported = expected.to_vec();
            unsupported[4 + 33..4 + 33 + 2].copy_from_slice(&version.to_le_bytes());
            assert_eq!(
                decode_metadata_command_log_entry_header(&unsupported),
                Err(MetadataCommandFormatError::UnsupportedVersion {
                    format: MetadataCommandRecordFormat::Abandoned,
                    version,
                })
            );
        }
        let mut trailing = expected.to_vec();
        trailing.push(0);
        assert_eq!(
            decode_metadata_command_log_entry_header(&trailing),
            Err(MetadataCommandFormatError::TrailingData)
        );
    }

    #[test]
    fn metadata_command_log_entry_header_decodes_applied_and_abandoned_rows() {
        let owner = CanonicalUserId::from_principal("owner");
        let acl_grants = AclGrants::default();
        let command = CreateBucketCommand::from_config_for_test(
            &CreateBucketConfig {
                name: "bucket",
                owner_principal: "owner",
                owner_canonical_id: &owner,
                acl_grants: &acl_grants,
                public_read: false,
                public_write: true,
                versioning: BucketVersioningState::Enabled,
                object_lock: BucketObjectLockConfig::default(),
                ownership_controls: crate::BucketOwnershipControls {
                    object_ownership: crate::BucketObjectOwnership::ObjectWriter,
                },
            },
            123,
            7,
        )
        .unwrap();
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(9).unwrap(),
        );
        let envelope =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::CreateBucket(command));

        let applied_header = decode_metadata_command_log_entry_header(&envelope.command_bytes())
            .expect("applied command bytes decode");
        assert_eq!(applied_header.id(), id);
        assert_eq!(applied_header.kind(), MetadataCommandLogEntryKind::Applied);
        assert_eq!(applied_header.command_kind_name(), Some("CreateBucket"));

        let version_offset = 4 + METADATA_COMMAND_MAGIC.len();
        for version in [
            6_u16, 7_u16, 8_u16, 9_u16, 10_u16, 11_u16, 12_u16, 13_u16, 14_u16, 15_u16, 16_u16,
            17_u16, 18_u16, 19_u16, 20_u16, 22_u16,
        ] {
            let mut unsupported_version = envelope.command_bytes();
            unsupported_version[version_offset..version_offset + 2]
                .copy_from_slice(&version.to_le_bytes());
            let expected = MetadataCommandFormatError::UnsupportedVersion {
                format: MetadataCommandRecordFormat::Applied,
                version,
            };
            assert_eq!(
                decode_metadata_command_envelope_for_test(&unsupported_version),
                Err(expected.clone())
            );
            assert_eq!(
                decode_metadata_command_log_entry_header(&unsupported_version),
                Err(expected)
            );
        }

        let mut applied_with_trailing_bytes = envelope.command_bytes();
        applied_with_trailing_bytes.push(0);
        assert!(
            decode_metadata_command_log_entry_header(&applied_with_trailing_bytes).is_err(),
            "applied command decoder must reject trailing bytes"
        );

        let mut applied_with_unknown_kind = envelope.command_bytes();
        let kind_offset = 4 + METADATA_COMMAND_MAGIC.len() + 2 + 8 + 4 + 8;
        applied_with_unknown_kind[kind_offset..kind_offset + 2]
            .copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(
            decode_metadata_command_log_entry_header(&applied_with_unknown_kind).is_err(),
            "applied command decoder must reject unknown payload kinds"
        );

        let abandoned_header =
            decode_metadata_command_log_entry_header(&envelope.abandoned_log_bytes())
                .expect("abandoned command bytes decode");
        assert_eq!(abandoned_header.id(), id);
        assert_eq!(
            abandoned_header.kind(),
            MetadataCommandLogEntryKind::Abandoned {
                original_command_checksum: envelope.checksum_crc64()
            }
        );
        assert_eq!(abandoned_header.command_kind_name(), None);

        for version in [0, ABANDONED_METADATA_COMMAND_ENCODING_VERSION + 1] {
            let mut abandoned = envelope.abandoned_log_bytes();
            let version_offset = 4 + ABANDONED_METADATA_COMMAND_MAGIC.len();
            abandoned[version_offset..version_offset + 2].copy_from_slice(&version.to_le_bytes());
            assert_eq!(
                decode_metadata_command_log_entry_header(&abandoned),
                Err(MetadataCommandFormatError::UnsupportedVersion {
                    format: MetadataCommandRecordFormat::Abandoned,
                    version,
                })
            );
        }
    }

    #[test]
    fn metadata_command_header_checksum_validation_matches_full_decoder() {
        for (encoded, expected_error) in [
            (&[0][..], None),
            (&[1, 0, 0][..], None),
            (
                &[1, 10, 0][..],
                Some("invalid multipart checksum algorithm"),
            ),
            (&[1, 0, 2][..], Some("invalid multipart checksum type")),
            (
                &[1, 3, 1][..],
                Some(
                    "invalid multipart checksum config: FULL_OBJECT checksum type is not supported for SHA256",
                ),
            ),
            (
                &[1, 4, 0][..],
                Some(
                    "invalid multipart checksum config: COMPOSITE checksum type is not supported for CRC64NVME",
                ),
            ),
        ] {
            let mut header_decoder = MetadataCommandLogEntryDecoder::new(encoded);
            let header_result = header_decoder.skip_optional_multipart_checksum_config();

            let mut full_decoder = MetadataCommandLogEntryDecoder::new(encoded);
            let full_result = full_decoder
                .read_optional_multipart_checksum_config()
                .map(|_| ());

            assert_eq!(header_result, full_result, "encoded checksum {encoded:?}");
            assert_eq!(header_decoder.remaining(), full_decoder.remaining());
            match expected_error {
                None => assert_eq!(header_result, Ok(())),
                Some(expected_error) => {
                    assert_eq!(header_result, Err(expected_error.to_string()));
                }
            }
        }
    }

    #[test]
    fn metadata_command_header_and_full_decoders_reject_former_plaintext_tag() {
        for encoded in [&[0, 0][..], &[0, 1, 0, 0, 0, 0][..]] {
            let mut header_decoder = MetadataCommandLogEntryDecoder::new(encoded);
            assert_eq!(
                header_decoder.skip_object_encryption(),
                Err("invalid object encryption type".to_owned())
            );

            let mut full_decoder = MetadataCommandLogEntryDecoder::new(encoded);
            assert_eq!(
                full_decoder.read_object_encryption(),
                Err("invalid object encryption type".to_owned())
            );
        }
    }

    #[test]
    fn metadata_command_header_and_full_decoders_reject_malformed_payload_profiles_identically() {
        let encryption = ObjectEncryption::SseS3(SseS3ObjectState::new(
            9,
            [10; SSE_S3_WRAP_NONCE_LEN],
            [11; SSE_S3_WRAPPED_DEK_LEN],
            [12; SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
        ));
        let mut encoded = Vec::new();
        encode_object_encryption(&mut encoded, &encryption);

        for (case, state_offset, value) in [
            ("historical nested version", 0, 1),
            ("former plaintext codec", 1, 0),
            ("unknown codec", 1, 3),
        ] {
            let mut malformed = encoded.clone();
            let framed_state_offset = 1 + 1 + 4;
            malformed[framed_state_offset + state_offset] = value;

            let mut header_decoder = MetadataCommandLogEntryDecoder::new(&malformed);
            let header_result = header_decoder.skip_object_encryption();
            let mut full_decoder = MetadataCommandLogEntryDecoder::new(&malformed);
            let full_result = full_decoder.read_object_encryption().map(|_| ());

            assert_eq!(header_result, full_result, "{case}");
            assert!(header_result.is_err(), "{case} unexpectedly decoded");
            assert_eq!(
                header_decoder.remaining(),
                full_decoder.remaining(),
                "{case}"
            );
        }
    }

    #[test]
    fn metadata_command_versioning_encoding_is_stable() {
        let command = PutBucketVersioningCommand::from_bucket(
            test_bucket_record("bucket", 11),
            BucketVersioningState::Enabled,
        );
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(10).unwrap(),
        );
        let envelope = MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::PutBucketVersioning(command.clone()),
        );
        let duplicate =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::PutBucketVersioning(command));

        assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
        assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
        assert_immutable_v11_command_is_rejected(&envelope, 15_935_521_339_035_943_997);
        let historical = envelope.command_bytes_with_encoding_version_for_test(12);
        assert_eq!(checksum::crc64::checksum(&historical), 2141232060927113455);
        assert_unsupported_applied_command(&historical, 12);
        assert_eq!(
            checksum::crc64::checksum(&envelope.command_bytes_with_encoding_version_for_test(13)),
            11096851972186693782
        );
        assert!(envelope.verify_checksum());
        assert_applied_log_decoder_accepts(&envelope);
        assert_full_envelope_decoder_round_trips(&envelope);
        assert_immutable_v8_command_is_rejected(&envelope, 0x65261f074dffbfdd);
    }

    #[test]
    fn metadata_command_bucket_acl_encoding_is_stable() {
        let command = PutBucketAclCommand::from_bucket(
            test_bucket_record("bucket", 12),
            AclGrants::default(),
            BucketAclSummary {
                public_read: true,
                public_write: false,
            },
        );
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(11).unwrap(),
        );
        let envelope =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::PutBucketAcl(command.clone()));
        let duplicate =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::PutBucketAcl(command));

        assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
        assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
        assert_immutable_v11_command_is_rejected(&envelope, 5_778_476_916_891_768_401);
        let historical = envelope.command_bytes_with_encoding_version_for_test(12);
        assert_eq!(checksum::crc64::checksum(&historical), 10421383616758622851);
        assert_unsupported_applied_command(&historical, 12);
        assert_eq!(
            checksum::crc64::checksum(&envelope.command_bytes_with_encoding_version_for_test(13)),
            1506715804262085370
        );
        assert!(envelope.verify_checksum());
        assert_applied_log_decoder_accepts(&envelope);
        assert_full_envelope_decoder_round_trips(&envelope);
        assert_immutable_v8_command_is_rejected(&envelope, 0xe831011ef83a6db1);
    }

    #[test]
    fn bucket_command_encoding_preserves_multipart_completion_barrier_sequence() {
        let mut current = test_bucket_record("bucket", 13);
        current.multipart_completion_barrier_sequence = 11;
        let duplicate_current = current.clone();

        let command = PutBucketAclCommand::from_bucket(
            current,
            AclGrants::default(),
            BucketAclSummary {
                public_read: true,
                public_write: false,
            },
        );
        assert_eq!(command.bucket.multipart_completion_barrier_sequence, 11);

        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(13).unwrap(),
        );
        let envelope =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::PutBucketAcl(command));
        let duplicate = MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::PutBucketAcl(PutBucketAclCommand::from_bucket(
                duplicate_current,
                AclGrants::default(),
                BucketAclSummary {
                    public_read: true,
                    public_write: false,
                },
            )),
        );

        assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
        assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
        assert!(envelope.verify_checksum());
        assert_applied_log_decoder_accepts(&envelope);
        assert_full_envelope_decoder_round_trips(&envelope);
    }

    #[test]
    fn metadata_command_mark_bucket_deleting_encoding_is_stable() {
        let command = MarkBucketDeletingCommand::from_bucket(test_bucket_record("bucket", 14));
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(14).unwrap(),
        );
        let envelope = MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::MarkBucketDeleting(command.clone()),
        );
        let duplicate =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::MarkBucketDeleting(command));

        assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
        assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
        assert_immutable_v11_command_is_rejected(&envelope, 595_941_723_278_502_698);
        let historical = envelope.command_bytes_with_encoding_version_for_test(12);
        assert_eq!(checksum::crc64::checksum(&historical), 14471265013765019640);
        assert_unsupported_applied_command(&historical, 12);
        assert_eq!(
            checksum::crc64::checksum(&envelope.command_bytes_with_encoding_version_for_test(13)),
            5520460959216013185
        );
        assert!(envelope.verify_checksum());
        assert_applied_log_decoder_accepts(&envelope);
        assert_full_envelope_decoder_round_trips(&envelope);
        assert_immutable_v8_command_is_rejected(&envelope, 0xb04572ea1cc3d0ca);
    }

    #[test]
    fn metadata_command_bucket_property_encoding_is_stable() {
        const IMMUTABLE_V8_CHECKSUMS: [u64; 7] = [
            0xf70e404a89d91598,
            0x755df7dfe3db5f5b,
            0x8f0e46bd03e32f95,
            0x5bbe010b382a95ab,
            0x8f74aaf5db9d8fcf,
            0x03d9d254468ac211,
            0x24311600a316ccee,
        ];
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(12).unwrap(),
        );
        let mutations = [
            BucketPropertyMutation::ObjectLock(BucketObjectLockConfig {
                enabled: true,
                default_retention: Some(ObjectLockDefaultRetention {
                    mode: ObjectLockMode::Governance,
                    period: RetentionPeriod::days(7).unwrap(),
                }),
            }),
            BucketPropertyMutation::Encryption(BucketEncryptionConfig {
                default_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
                sse_c_blocked: false,
            }),
            BucketPropertyMutation::PublicAccessBlock(Some(PublicAccessBlockConfig {
                block_public_acls: true,
                ignore_public_acls: false,
                block_public_policy: true,
                restrict_public_buckets: false,
            })),
            BucketPropertyMutation::PublicAccessBlock(None),
            BucketPropertyMutation::OwnershipControls(Some(BucketOwnershipControls {
                object_ownership: BucketObjectOwnership::BucketOwnerPreferred,
            })),
            BucketPropertyMutation::OwnershipControls(None),
            BucketPropertyMutation::AbacEnabled(true),
        ];

        let mut checksums = Vec::new();
        let mut current_checksums = Vec::new();
        let mut v12_checksums = Vec::new();
        for (offset, mutation) in mutations.into_iter().enumerate() {
            let command = PutBucketPropertyCommand::from_bucket_and_mutation(
                test_bucket_record("bucket", 20 + offset as u64),
                mutation.clone(),
            );
            let id = MetadataCommandId::new(
                id.cluster_epoch(),
                id.pg_id(),
                MetadataCommandLogIndex::new(id.log_index().get() + offset as u64).unwrap(),
            );
            let envelope = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::PutBucketProperty(command.clone()),
            );
            let duplicate = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::PutBucketProperty(command),
            );

            assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
            assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
            assert!(envelope.verify_checksum());
            assert_applied_log_decoder_accepts(&envelope);
            assert_full_envelope_decoder_round_trips(&envelope);
            assert_immutable_v8_command_is_rejected(&envelope, IMMUTABLE_V8_CHECKSUMS[offset]);
            let old_bytes = envelope.command_bytes_with_encoding_version_for_test(11);
            assert_unsupported_applied_command(&old_bytes, 11);
            checksums.push(checksum::crc64::checksum(&old_bytes));
            let v12 = envelope.command_bytes_with_encoding_version_for_test(12);
            assert_unsupported_applied_command(&v12, 12);
            v12_checksums.push(checksum::crc64::checksum(&v12));
            current_checksums.push(checksum::crc64::checksum(
                &envelope.command_bytes_with_encoding_version_for_test(13),
            ));
        }
        assert_eq!(
            checksums,
            [
                15_502_722_064_325_344_209,
                15_188_827_325_252_596_124,
                5_311_061_317_790_959_643,
                16_713_340_558_146_122_952,
                3_691_576_553_857_789_612,
                13_536_014_434_728_704_497,
                10_988_397_868_075_838_861,
            ]
        );
        assert_eq!(
            v12_checksums,
            [
                9842364773350212228,
                14678486834036300484,
                6789489733344446415,
                3186983827788264605,
                17938078216565354233,
                8883599192674108707,
                6031841541038255576
            ]
        );
        assert_eq!(
            current_checksums,
            [
                10912587109789017923,
                12193601415835729785,
                17300676144819950700,
                12373639655931012453,
                9186591498383359745,
                18374753825768775002,
                15292228441593101344
            ]
        );
    }

    #[test]
    fn metadata_command_bucket_subresource_encoding_is_stable() {
        const IMMUTABLE_V8_CHECKSUMS: [u64; 8] = [
            0xffd8c35832d7b06e,
            0xf21830fe61ba0a46,
            0xed4d0bc49b68701f,
            0xae834c1ed8772f89,
            0xd7d22787168b5a1d,
            0x3d44ed501cbbe617,
            0x460a2616c108e19a,
            0xc32270dff10719e9,
        ];
        let bucket = BucketName::try_from("bucket").unwrap();
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(3),
            MetadataCommandLogIndex::new(19).unwrap(),
        );
        let bucket_tags = SerializedBucketTagSet::from_tag_set(
            s3_types::TagSet::from_pairs(
                vec![("environment".to_owned(), "test".to_owned())],
                s3_types::MAX_BUCKET_TAGS,
            )
            .unwrap(),
        )
        .unwrap();
        let mutations = [
            BucketSubresourceMutation::PutPolicy {
                body: r#"{"Statement":[]}"#.to_owned(),
                is_public: true,
            },
            BucketSubresourceMutation::Delete {
                kind: BucketSubresourceKind::Policy,
            },
            BucketSubresourceMutation::PutTagging(bucket_tags),
            BucketSubresourceMutation::Delete {
                kind: BucketSubresourceKind::Tagging,
            },
            BucketSubresourceMutation::PutLifecycle("<LifecycleConfiguration/>".to_owned()),
            BucketSubresourceMutation::Delete {
                kind: BucketSubresourceKind::Lifecycle,
            },
            BucketSubresourceMutation::PutCors("<CORSConfiguration/>".to_owned()),
            BucketSubresourceMutation::Delete {
                kind: BucketSubresourceKind::Cors,
            },
        ];

        let mut checksums = Vec::new();
        let mut current_checksums = Vec::new();
        let mut v12_checksums = Vec::new();
        for (offset, mutation) in mutations.into_iter().enumerate() {
            let command =
                PutBucketSubresourceCommand::new(bucket.clone(), mutation, 30 + offset as u64);
            let id = MetadataCommandId::new(
                id.cluster_epoch(),
                id.pg_id(),
                MetadataCommandLogIndex::new(id.log_index().get() + offset as u64).unwrap(),
            );
            let envelope = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::PutBucketSubresource(command.clone()),
            );
            let duplicate = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::PutBucketSubresource(command),
            );

            assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
            assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
            assert!(envelope.verify_checksum());
            assert_applied_log_decoder_accepts(&envelope);
            assert_full_envelope_decoder_round_trips(&envelope);
            assert_immutable_v8_command_is_rejected(&envelope, IMMUTABLE_V8_CHECKSUMS[offset]);
            let old_bytes = envelope.command_bytes_with_encoding_version_for_test(11);
            assert_unsupported_applied_command(&old_bytes, 11);
            checksums.push(checksum::crc64::checksum(&old_bytes));
            let v12 = envelope.command_bytes_with_encoding_version_for_test(12);
            assert_unsupported_applied_command(&v12, 12);
            v12_checksums.push(checksum::crc64::checksum(&v12));
            current_checksums.push(checksum::crc64::checksum(
                &envelope.command_bytes_with_encoding_version_for_test(13),
            ));
        }
        assert_eq!(
            checksums,
            [
                12_933_831_130_824_656_095,
                11_594_063_224_019_010_126,
                16_592_609_381_666_078_469,
                18_193_733_201_319_421_825,
                16_543_295_276_200_127_386,
                8_050_957_004_951_465_503,
                8_658_000_718_020_969_719,
                10_510_314_330_509_005_281,
            ]
        );
        assert_eq!(
            v12_checksums,
            [
                18295482942162702091,
                3796804497177253286,
                1938540413282817310,
                7506244328240853097,
                8975820056844462384,
                18152928438784817655,
                18289611886067522607,
                399331299382658569
            ]
        );
        assert_eq!(
            current_checksums,
            [
                3041004612619120061,
                367822690477888094,
                17318391703964459313,
                6449638629744474001,
                9303019181127764116,
                14575365177345228303,
                323663674642877997,
                3756148222653776369
            ]
        );
    }

    #[test]
    fn audit_distinguishes_publications_from_reclaim_and_abandonment() {
        let mut puts = 0;
        let mut deletes = 0;
        for bytes in immutable_v21_sse_s3_v5_object_command_bytes() {
            let command = decode_metadata_command_envelope_for_test(&bytes).unwrap();
            let observed = audit::inspect_command(&bytes, 123).unwrap();
            assert_eq!(observed.checksum, command.checksum_crc64());
            assert_eq!(observed.index, command.id().log_index().get());
            assert_eq!(observed.kind, command.payload().kind_name());
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(c) => {
                    let expected = match &c.stale_payload {
                        None => Some(None),
                        Some(ObjectPayloadReclaimCommand::Segments(r)) => {
                            Some(Some(r.generation_id.get()))
                        }
                        Some(ObjectPayloadReclaimCommand::Multipart(_)) => None,
                    };
                    assert_eq!(
                        observed.reclaim,
                        expected.map(|retired| audit::ReclaimChange::Put {
                            generation: c.object.generation_id.get(),
                            retired,
                        })
                    );
                }
                MetadataCommandPayload::DeleteObjectVersion(c) => {
                    if let DeleteObjectVersionTarget::Live {
                        payload: ObjectPayloadReclaimCommand::Segments(r),
                        ..
                    } = &c.target
                    {
                        assert_eq!(
                            observed.reclaim,
                            Some(audit::ReclaimChange::Delete {
                                retired: r.generation_id.get()
                            })
                        );
                    } else {
                        assert!(observed.reclaim.is_none());
                    }
                }
                MetadataCommandPayload::DeleteObjectPayloadReclaim(c) => {
                    if matches!(c.payload, ObjectPayloadReclaimCommand::Segments(_)) {
                        assert_eq!(
                            observed.reclaim,
                            Some(audit::ReclaimChange::Remove(
                                c.bucket.clone(),
                                c.key.clone(),
                                c.generation_id.get()
                            ))
                        );
                    } else {
                        assert!(observed.reclaim.is_none());
                    }
                }
                _ => assert!(observed.reclaim.is_none()),
            }
            match (command.payload(), observed.publication) {
                (
                    MetadataCommandPayload::CommitDirectPutObject(c),
                    Some(audit::Publication::Put(b, k, m)),
                ) => {
                    assert_eq!(
                        (&b, &k, &m),
                        (&c.object.bucket, &c.object.key, &c.object.metadata_blob)
                    );
                    puts += 1;
                }
                (
                    MetadataCommandPayload::DeleteObjectVersion(c),
                    Some(audit::Publication::Delete(b, k)),
                ) => {
                    assert_eq!((&b, &k), (&c.bucket, &c.key));
                    deletes += 1;
                }
                (
                    MetadataCommandPayload::CommitDirectPutObject(_)
                    | MetadataCommandPayload::DeleteObjectVersion(_),
                    _,
                )
                | (_, Some(_)) => panic!("incorrect publication classification"),
                (_, None) => {}
            }
            let abandoned = audit::inspect_command(&command.abandoned_log_bytes(), 123).unwrap();
            assert_eq!(abandoned.kind, "Abandoned");
            assert!(abandoned.publication.is_none());
            assert!(abandoned.reclaim.is_none());
            assert!(audit::inspect_command(&bytes[..bytes.len() - 1], 123).is_err());
        }
        assert!(puts > 0 && deletes > 0);
    }

    #[test]
    fn metadata_command_object_encoding_is_stable() {
        let bucket = BucketName::try_from("bucket").unwrap();
        let key = ObjectKey::try_from("key").unwrap();
        let reservation_id = SessionId::try_from("21".repeat(16)).unwrap();
        let id = MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(4),
            MetadataCommandLogIndex::new(40).unwrap(),
        );
        let generation_id = GenerationId::MIN;
        let segment = ObjectSegmentRecord {
            shard_integrity: None,
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            segment_index: 0,
            size: 11,
            segment_crc64: 9,
            segment_okh: [7; 16],
            segment_vid: generation_id,
            data_pg_id: 2,
            placement_cluster_epoch: ClusterEpoch::new(7).unwrap(),
            ec_k: 2,
            ec_m: 1,
        };
        let sse_s3_encryption = ObjectEncryption::SseS3(
            SseS3ObjectState::new(
                9,
                [10; SSE_S3_WRAP_NONCE_LEN],
                [11; SSE_S3_WRAPPED_DEK_LEN],
                [12; SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
            )
            .with_encrypted_checksum_metadata([13; SSE_S3_CHECKSUM_NONCE_LEN], vec![14, 15, 16])
            .unwrap(),
        );
        let object = PutLiveObjectReq {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner: OwnerIdentity::from_principal("owner"),
            acl_grants: AclGrants::default(),
            public_read: true,
            generation_id,
            size: 11,
            etag: ObjectEtag::single_part(8),
            ec: EcShape { k: 2, m: 1 },
            layout: ObjectLayout::Standard,
            tags: None,
            metadata_blob: Some(SerializedMetadataBlob::default()),
            system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
            object_lock: ObjectLockState::default(),
            encryption: sse_s3_encryption.clone(),
        };
        let multipart_object = PutLiveObjectReq {
            layout: ObjectLayout::MultipartManifest {
                parts_count: std::num::NonZeroU32::new(1).unwrap(),
            },
            etag: ObjectEtag::multipart([3; 8], 1),
            ..object.clone()
        };
        let metadata_object = LiveObjectRecord {
            bucket: object.bucket.clone(),
            key: object.key.clone(),
            version_id: object.version_id,
            owner: object.owner.clone(),
            acl_grants: object.acl_grants.clone(),
            public_read: object.public_read,
            generation_id: object.generation_id,
            size: object.size,
            etag: object.etag,
            last_modified: 555,
            became_noncurrent_at: None,
            storage_class: StorageClass::Standard,
            ec: object.ec,
            layout: object.layout,
            tags: object.tags.clone(),
            metadata_blob: object.metadata_blob.clone(),
            system_metadata_blob: object.system_metadata_blob.clone(),
            object_lock: object.object_lock,
            encryption: object.encryption.clone(),
        };
        let part = ObjectPartRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            part_number: 2,
            size: 13,
            payload_crc64: 99,
            etag: vec![4; 8],
            etag_kind: crate::types::EtagKind::Crc64,
            part_vid: generation_id,
            placement_cluster_epoch: ClusterEpoch::new(10).unwrap(),
            ec_k: 2,
            ec_m: 1,
            data_pg_id: 2,
            checksum: None,
        };
        let upload_id = UploadId::try_from(format!("{}{}", "upload", ".".repeat(122))).unwrap();
        let multipart_checksum =
            MultipartChecksumConfig::new(ChecksumAlgorithm::Sha256, Some(ChecksumType::Composite))
                .unwrap();
        let multipart_upload = MultipartUploadRecord {
            upload_id: upload_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            initiated_at: 560,
            state: crate::UploadState::Aborting,
            tags: Some(crate::SerializedTagSet::default()),
            metadata_blob: SerializedMetadataBlob::new(vec![1, 2, 3]),
            system_metadata_blob: SerializedSystemMetadataBlob::new(vec![4, 5, 6]),
            initiator: OwnerIdentity::from_principal("initiator"),
            owner: OwnerIdentity::from_principal("owner"),
            acl_grants: AclGrants::default(),
            public_read: true,
            object_generation_id: generation_id,
            initiated_object_identity: Some(crate::MultipartObjectIdentity::Live {
                version_id: VersionId::from_u64(7),
                generation_id,
            }),
            object_lock: ObjectLockState::default(),
            checksum: None,
            encryption: sse_s3_encryption.clone(),
        };
        let multipart_upload_with_checksum = MultipartUploadRecord {
            checksum: Some(multipart_checksum),
            ..multipart_upload.clone()
        };
        let uploaded_part = MultipartPartRecord {
            upload_id: upload_id.clone(),
            part_number: 2,
            generation: 1,
            size: 13,
            payload_crc64: 99,
            etag: vec![4; 8],
            etag_kind: crate::types::EtagKind::Crc64,
            part_vid: generation_id,
            placement_cluster_epoch: ClusterEpoch::new(11).unwrap(),
            ec_k: 2,
            ec_m: 1,
            last_modified: 444,
            checksum: None,
            published_segment_cutoff: Some(31_000),
        };
        let stream_session_id = SessionId::try_from("31".repeat(16)).unwrap();
        let stream_segment = StreamUploadSegmentRecord {
            shard_integrity: None,
            session_id: stream_session_id.clone(),
            segment_index: 3,
            size: 17,
            segment_crc64: 12,
            payload_crc64: 12,
            segment_okh: [12; 16],
            segment_vid: generation_id,
            data_pg_id: 2,
            placement_cluster_epoch: ClusterEpoch::new(8).unwrap(),
            ec_k: 2,
            ec_m: 1,
        };
        let selected_streaming_segment = MultipartPartSegmentRecord {
            shard_integrity: None,
            bucket: bucket.clone(),
            key: key.clone(),
            upload_id: upload_id.clone(),
            version_id: VersionId::Null.to_u64(),
            part_number: 2,
            segment_index: 0,
            size: 13,
            segment_crc64: 10,
            segment_okh: [10; 16],
            segment_vid: generation_id,
            data_pg_id: 2,
            placement_cluster_epoch: ClusterEpoch::new(9).unwrap(),
            ec_k: 2,
            ec_m: 1,
        };
        let omitted_streaming_segment = MultipartPartSegmentRecord {
            shard_integrity: None,
            version_id: u64::MAX,
            part_number: 3,
            segment_index: 1,
            segment_okh: [11; 16],
            ..selected_streaming_segment.clone()
        };
        let segment_reclaim = ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 222,
            segments: vec![ObjectSegmentsReclaimSegmentRecord {
                segment_index: 0,
                segment_okh: [6; 16],
                segment_vid: generation_id,
                data_pg_id: 2,
                placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                ec: EcShape { k: 2, m: 1 },
            }],
        });
        let multipart_reclaim = ObjectPayloadReclaimCommand::Multipart(MultipartReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 333,
            parts: vec![MultipartReclaimPartRecord {
                part_number: 1,
                segments: vec![MultipartReclaimPartSegmentRecord {
                    part_number: 1,
                    segment_index: 0,
                    segment_okh: [5; 16],
                    segment_vid: generation_id,
                    data_pg_id: 2,
                    placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                    ec: EcShape { k: 2, m: 1 },
                }],
            }],
        });
        let bucket_write_reservation = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "direct-put-proof".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
            bucket_execution_generation: 9,
            bucket_incarnation_generation: 9,
            operation_kind: "direct-put-commit".to_string(),
            created_at: 444,
            lease_deadline: 555,
            target_context: Some(key.as_str().to_string()),
        };
        let segment_reclaim_claim = ObjectPayloadReclaimClaimProof {
            bucket_incarnation_generation: 9,
            reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
            claim_id: "segment-reclaim-claim".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
        };
        let multipart_reclaim_claim = ObjectPayloadReclaimClaimProof {
            bucket_incarnation_generation: 9,
            reclaim_kind: ObjectPayloadReclaimKind::Multipart,
            claim_id: "multipart-reclaim-claim".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::INITIAL,
        };
        let payloads = [
            MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
                bucket.clone(),
                key.clone(),
                reservation_id.clone(),
                generation_id,
                111,
            )),
            MetadataCommandPayload::ReleaseObjectGeneration(ReleaseObjectGenerationCommand::new(
                bucket.clone(),
                key.clone(),
                reservation_id.clone(),
            )),
            MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                bucket.clone(),
                key.clone(),
                VersionId::from_u64(7),
            )),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
                staging: None,
                object: object.clone(),
                segments: vec![segment.clone()],
                generation_reservation_id: reservation_id.clone(),
                write_sequence: 44,
                last_modified_millis: 555,
                stale_payload: Some(segment_reclaim.clone()),
                bucket_write_reservation: bucket_write_reservation.clone(),
            })),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
                staging: None,
                object: object.clone(),
                segments: vec![segment.clone()],
                generation_reservation_id: reservation_id.clone(),
                write_sequence: 45,
                last_modified_millis: 556,
                stale_payload: Some(multipart_reclaim.clone()),
                bucket_write_reservation: bucket_write_reservation.clone(),
            })),
            MetadataCommandPayload::CommitMultipartObject(Box::new(CommitMultipartObjectCommand {
                upload_id: upload_id.clone(),
                completion_fingerprint: MultipartCompletionFingerprint::from_bytes([0x44; 32]),
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: multipart_object,
                parts: vec![part],
                selected_streaming_segments: vec![selected_streaming_segment.clone()],
                omitted_parts: vec![uploaded_part.clone()],
                omitted_streaming_segments: vec![omitted_streaming_segment.clone()],
                stream_uploads: vec![TerminalStreamCleanupRecord {
                    session_id: stream_session_id.clone(),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    target: StreamUploadTarget::UploadPart {
                        upload_id: upload_id.clone(),
                        part_number: 3,
                    },
                    state: StreamUploadState::InProgress,
                    created_at: 558,
                    bucket_incarnation_generation: 1,
                    encryption: sse_s3_encryption.clone(),
                }],
                stream_upload_segments: vec![stream_segment.clone()],
                published_segment_cutoff: None,
                prepared_segments: Vec::new(),
                write_sequence: 43,
                last_modified_millis: 557,
                stale_payload: Some(multipart_reclaim.clone()),
            })),
            MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::from_u64(7),
                mode: DeleteObjectVersionMode::Specific,
                target: DeleteObjectVersionTarget::DeleteMarker { write_sequence: 49 },
            })),
            MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                mode: DeleteObjectVersionMode::Current,
                target: DeleteObjectVersionTarget::Live {
                    generation_id,
                    layout: ObjectLayout::Standard,
                    payload: segment_reclaim.clone(),
                },
            })),
            MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::from_u64(11),
                mode: DeleteObjectVersionMode::Specific,
                target: DeleteObjectVersionTarget::Live {
                    generation_id,
                    layout: ObjectLayout::MultipartManifest {
                        parts_count: std::num::NonZeroU32::new(1).unwrap(),
                    },
                    payload: multipart_reclaim.clone(),
                },
            })),
            MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::from_u64(8),
                owner: OwnerIdentity::from_principal("owner"),
                write_sequence: 46,
                last_modified_millis: 558,
                stale_payload: None,
            }),
            MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::from_u64(9),
                owner: OwnerIdentity::from_principal("owner"),
                write_sequence: 47,
                last_modified_millis: 559,
                stale_payload: Some(segment_reclaim.clone()),
            }),
            MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::from_u64(10),
                owner: OwnerIdentity::from_principal("owner"),
                write_sequence: 48,
                last_modified_millis: 560,
                stale_payload: Some(multipart_reclaim.clone()),
            }),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: LiveObjectRecord {
                    version_id: VersionId::from_u64(8),
                    tags: Some(SerializedTagSet::default()),
                    ..metadata_object.clone()
                },
            })),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: LiveObjectRecord {
                    version_id: VersionId::from_u64(8),
                    tags: None,
                    ..metadata_object.clone()
                },
            })),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: LiveObjectRecord {
                    version_id: VersionId::from_u64(8),
                    object_lock: ObjectLockState {
                        retention: Some(ObjectRetention::new(ObjectLockMode::Governance, 999).unwrap()),
                        ..ObjectLockState::default()
                    },
                    ..metadata_object.clone()
                },
            })),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: LiveObjectRecord {
                    version_id: VersionId::from_u64(8),
                    object_lock: ObjectLockState {
                        legal_hold: StoredLegalHoldStatus::On,
                        ..ObjectLockState::default()
                    },
                    ..metadata_object.clone()
                },
            })),
            MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                    CreateMultipartUploadReq {
                        upload_id: upload_id.clone(),
                        bucket: bucket.clone(),
                        key: key.clone(),
                        tags: Some(crate::SerializedTagSet::default()),
                        metadata_blob: SerializedMetadataBlob::new(vec![1, 2, 3]),
                        system_metadata_blob: SerializedSystemMetadataBlob::new(vec![4, 5, 6]),
                        initiator: OwnerIdentity::from_principal("initiator"),
                        owner: OwnerIdentity::from_principal("owner"),
                        acl_grants: AclGrants::default(),
                        public_read: true,
                        object_lock: ObjectLockState::default(),
                        checksum: None,
                        encryption: sse_s3_encryption.clone(),
                    },
                    generation_id,
                    None,
                    560,
                    bucket_write_reservation.clone(),
                ),
            )),
            MetadataCommandPayload::CreateMultipartUpload(Box::new(CreateMultipartUploadCommand {
                upload: multipart_upload_with_checksum,
                bucket_write_reservation: bucket_write_reservation.clone(),
            })),
            MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id: upload_id.clone(),
                cleanup: AbortMultipartUploadCleanup {
                    prepared_segments: vec![(
                        stream_session_id.clone(),
                        crate::types::StreamSegmentPreparation {
                            segment_index: 4,
                            segment_vid: GenerationId::new(2).unwrap(),
                            data_pg_id: 2,
                            placement_cluster_epoch: ClusterEpoch::new(8).unwrap(),
                            ec: crate::EcShape { k: 2, m: 1 },
                            authority_valid_until_ms: Some(31_000),
                        },
                    )],
                    published_segment_cutoff: Some(32_000),
                    upload: multipart_upload.clone(),
                    parts: vec![uploaded_part.clone()],
                    streaming_segments: vec![omitted_streaming_segment.clone()],
                    stream_uploads: vec![TerminalStreamCleanupRecord {
                        session_id: stream_session_id.clone(),
                        bucket: bucket.clone(),
                        key: key.clone(),
                        target: StreamUploadTarget::UploadPart {
                            upload_id: upload_id.clone(),
                            part_number: 2,
                        },
                        state: StreamUploadState::InProgress,
                        created_at: 562,
                        bucket_incarnation_generation: 1,
                        encryption: sse_s3_encryption.clone(),
                    }],
                    stream_upload_segments: vec![stream_segment.clone()],
                },
                bucket_write_reservation: bucket_write_reservation.clone(),
            })),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                    CreateStreamUploadReq {
                        session_id: stream_session_id.clone(),
                        bucket: bucket.clone(),
                        key: key.clone(),
                        target: StreamUploadTarget::PutObject,
                    encryption: sse_s3_encryption.clone(),
                    },
                    GenerationId::new(557).unwrap(),
                    561,
                    Some(9_999),
                    bucket_write_reservation.clone(),
                ),
            )),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation(
                    CreateStreamUploadReq {
                        session_id: SessionId::try_from("32".repeat(16)).unwrap(),
                        bucket: bucket.clone(),
                        key: key.clone(),
                        target: StreamUploadTarget::UploadPart {
                            upload_id: upload_id.clone(),
                            part_number: 2,
                        },
                        encryption: sse_s3_encryption.clone(),
                    },
                    562,
                    bucket_write_reservation.clone(),
                ),
            )),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation(
                    CreateStreamUploadReq {
                        session_id: SessionId::try_from("33".repeat(16)).unwrap(),
                        bucket: bucket.clone(),
                        key: key.clone(),
                        target: StreamUploadTarget::PutObject,
                        encryption: sse_s3_encryption.clone(),
                    },
                    563,
                    bucket_write_reservation.clone(),
                ),
            )),
            MetadataCommandPayload::AppendStreamSegment(Box::new(AppendStreamSegmentCommand {
                publication_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::PutObject,
                segment: stream_segment.clone(),
            })),
            MetadataCommandPayload::AbortStreamUpload(Box::new(AbortStreamUploadCommand {
                published_segment_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: stream_session_id.clone(),
                staged_segments: vec![stream_segment.clone()],
                prepared_segment: None,
                stream_create_bucket_write_reservation: None,
            })),
            MetadataCommandPayload::CommitStreamPart(Box::new(CommitStreamPartCommand {
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: stream_session_id,
                upload: multipart_upload,
                part: uploaded_part.clone(),
                segments: vec![omitted_streaming_segment.clone()],
                existing_part: Some(uploaded_part),
                displaced_segments: vec![omitted_streaming_segment],
                bucket_write_reservation: bucket_write_reservation.clone(),
            })),
            MetadataCommandPayload::DeleteObjectPayloadReclaim(Box::new(
                DeleteObjectPayloadReclaimCommand::new(
                    bucket.clone(),
                    key.clone(),
                    generation_id,
                    segment_reclaim,
                    segment_reclaim_claim,
                ),
            )),
            MetadataCommandPayload::DeleteObjectPayloadReclaim(Box::new(
                DeleteObjectPayloadReclaimCommand::new(
                    bucket.clone(),
                    key.clone(),
                    generation_id,
                    multipart_reclaim,
                    multipart_reclaim_claim,
                ),
            )),
            MetadataCommandPayload::PutObjectMetadata(Box::new(PutObjectMetadataCommand {
                bucket_write_reservation: bucket_write_reservation.clone(),
                object: LiveObjectRecord {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    version_id: VersionId::from_u64(8),
                    acl_grants: AclGrants::default(),
                    public_read: true,
                    ..metadata_object
                },
            })),
            MetadataCommandPayload::DeleteFinalizedBucket(DeleteFinalizedBucketCommand::new(
                bucket.clone(),
                14,
                7,
            )),
            MetadataCommandPayload::AdvanceMultipartCompletionBarrier(
                AdvanceMultipartCompletionBarrierCommand {
                    bucket: BucketName::try_from("bucket".to_string()).unwrap(),
                    barrier_sequence: 13,
                },
            ),
        ];

        let frozen_commands = immutable_v11_sse_s3_v5_object_command_bytes();
        let current_frozen_commands = immutable_v21_sse_s3_v5_object_command_bytes();
        assert_eq!(payloads.len(), frozen_commands.len());
        assert_eq!(payloads.len(), current_frozen_commands.len());
        let mut checksums = Vec::new();
        for (offset, payload) in payloads.into_iter().enumerate() {
            let id = MetadataCommandId::new(
                id.cluster_epoch(),
                id.pg_id(),
                MetadataCommandLogIndex::new(id.log_index().get() + offset as u64).unwrap(),
            );
            let envelope = MetadataCommandEnvelope::new(id, payload.clone());
            let duplicate = MetadataCommandEnvelope::new(id, payload);

            assert_eq!(envelope.canonical_bytes(), duplicate.canonical_bytes());
            assert_eq!(envelope.checksum_crc64(), duplicate.checksum_crc64());
            assert!(envelope.verify_checksum());
            assert_applied_log_decoder_accepts(&envelope);
            assert_full_envelope_decoder_round_trips(&envelope);
            assert_every_encryption_carrier_rejects_malformed_profile(
                &envelope,
                &sse_s3_encryption,
            );
            assert_eq!(
                envelope.command_bytes(),
                current_frozen_commands[offset],
                "v21 case {offset}"
            );
            // The new reclaim epoch changes nested bytes even when a test
            // writer is asked to stamp an older command version. Historical
            // reconstruction remains meaningful only for unaffected cases.
            if envelope.command_bytes_with_encoding_version_for_test(11) == frozen_commands[offset]
            {
                assert_immutable_v10_sse_s3_v1_command_is_rejected(
                    &envelope,
                    IMMUTABLE_V10_SSE_S3_V1_ALL_VARIANT_CHECKSUMS[offset],
                    &sse_s3_encryption,
                );
                assert_immutable_v11_sse_s3_v2_command_is_rejected(
                    &envelope,
                    IMMUTABLE_V11_SSE_S3_V2_ALL_VARIANT_CHECKSUMS[offset],
                    &sse_s3_encryption,
                );
                assert_immutable_v11_sse_s3_v3_command_is_rejected(
                    &envelope,
                    IMMUTABLE_V11_SSE_S3_V3_ALL_VARIANT_CHECKSUMS[offset],
                    &sse_s3_encryption,
                );
                assert_immutable_v11_sse_s3_v4_command_is_rejected(
                    &envelope,
                    IMMUTABLE_V11_SSE_S3_V4_ALL_VARIANT_CHECKSUMS[offset],
                    &sse_s3_encryption,
                );
                if !V9_STREAM_SESSION_VARIANT_INDICES.contains(&offset) {
                    assert_immutable_v9_command_is_rejected(
                        &envelope,
                        IMMUTABLE_V9_ALL_VARIANT_CHECKSUMS[offset],
                        &sse_s3_encryption,
                    );
                }
                if !V8_PLAINTEXT_ALL_VARIANT_INDICES.contains(&offset)
                    && !V9_STREAM_SESSION_VARIANT_INDICES.contains(&offset)
                {
                    assert_immutable_v8_command_is_rejected(
                        &envelope,
                        IMMUTABLE_V8_ALL_VARIANT_CHECKSUMS[offset],
                    );
                }
            }
            checksums.push(envelope.checksum_crc64());
        }
        assert_eq!(
            checksums.len(),
            IMMUTABLE_V11_SSE_S3_V5_OBJECT_CHECKSUMS.len()
        );

        assert_eq!(IMMUTABLE_V8_ALL_VARIANT_CHECKSUMS.len(), checksums.len());
        assert_eq!(IMMUTABLE_V9_ALL_VARIANT_CHECKSUMS.len(), checksums.len());
        assert_eq!(
            IMMUTABLE_V10_SSE_S3_V1_ALL_VARIANT_CHECKSUMS.len(),
            checksums.len()
        );
        assert_eq!(
            IMMUTABLE_V11_SSE_S3_V2_ALL_VARIANT_CHECKSUMS.len(),
            checksums.len()
        );
        assert_eq!(
            IMMUTABLE_V11_SSE_S3_V3_ALL_VARIANT_CHECKSUMS.len(),
            checksums.len()
        );
        assert_eq!(
            IMMUTABLE_V11_SSE_S3_V4_ALL_VARIANT_CHECKSUMS.len(),
            checksums.len()
        );
        assert_ne!(
            IMMUTABLE_V8_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );
        assert_ne!(
            IMMUTABLE_V9_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );
        assert_ne!(
            IMMUTABLE_V10_SSE_S3_V1_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );
        assert_ne!(
            IMMUTABLE_V11_SSE_S3_V2_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );
        assert_ne!(
            IMMUTABLE_V11_SSE_S3_V3_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );
        assert_ne!(
            IMMUTABLE_V11_SSE_S3_V4_ALL_VARIANT_CHECKSUMS.as_slice(),
            checksums.as_slice()
        );

        let append_id = MetadataCommandId::new(
            id.cluster_epoch(),
            id.pg_id(),
            MetadataCommandLogIndex::new(id.log_index().get() + 22).unwrap(),
        );
        let mut v7_append = Vec::new();
        put_bytes(&mut v7_append, METADATA_COMMAND_MAGIC);
        put_u16(&mut v7_append, 7);
        put_u64(&mut v7_append, append_id.cluster_epoch().get());
        put_u32(&mut v7_append, append_id.pg_id().get());
        put_u64(&mut v7_append, append_id.log_index().get());
        put_u16(&mut v7_append, METADATA_COMMAND_APPEND_STREAM_SEGMENT);
        put_str(&mut v7_append, bucket.as_str());
        put_str(&mut v7_append, key.as_str());
        encode_stream_upload_segment(&mut v7_append, &stream_segment, 7);
        assert_eq!(checksum::crc64::checksum(&v7_append), 0x90918496a8aa4bc2);
        let expected_error = MetadataCommandFormatError::UnsupportedVersion {
            format: MetadataCommandRecordFormat::Applied,
            version: 7,
        };
        assert_eq!(
            decode_metadata_command_envelope_for_test(&v7_append),
            Err(expected_error.clone())
        );
        assert_eq!(
            decode_metadata_command_log_entry_header(&v7_append),
            Err(expected_error)
        );
    }
}
