// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::io;
use std::num::{NonZeroU16, NonZeroU64};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ec::{EcConfig, ErasureCodec};
use placement::NodeId;

pub use crate::node_client::LocalUnixStorageNodeClientAdmissionSettings;
pub use local::{
    LocalClusterMap, LocalNodeStoreConfig, LocalPgRoute, LocalUnixMetadataCommandNodeClientConfig,
    LocalUnixShardNodeClientConfig, LocalUnixStorageNodeClientConfig,
};
use local::{
    LocalClusterRuntimeState, LocalPlacedSegmentShardReadHandles, LocalPlacedSegmentShardReader,
    LocalRouteMapLeaseSnapshot, MetadataCommandRecoveryAdmission, MetadataCommandRecoveryGuard,
    MetadataCommandRecoveryResolution, MetadataCommandRecoveryRootDisposition,
};
pub use request_ops::leased_object_snapshot::{
    LeasedObjectReadSnapshot, LeasedObjectReadSnapshotOutcome,
};
pub use request_ops::BucketIdentityGenerations;
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) use request_ops::{
    metadata_command_apply_test_context, MetadataCommandAfterApplyTestHookGuard,
};
pub(crate) use request_ops::{DurableReclaimScanBatch, DurableReclaimScanOutcome};

use crate::control_plane::{
    CanonicalStateDigest, ClusterRuntimeMapSnapshot, ControlPlaneError,
    ControlPlaneRuntimeMapSource, ControlPlaneRuntimeMapStatus, MetadataCommandLogHash,
    PendingMetadataCommandObservation, PgMetadataProof, PgRouteSnapshot, RuntimeMapContentDigest,
    RuntimeMapFreshnessProof,
};
use crate::control_plane_lease::BoundRouteMapLease;
use crate::error::{
    ClusterBuildError, ObjectMetadataMutationFailure, ObjectReadFailure, PgMetadataTransferError,
    ShardIoError, StoreError,
};
use crate::metadata_command::{
    metadata_command_log_hash, AbortStreamUploadCommand, BucketPropertyMutation,
    BucketWriteReservationProof, CommitDirectPutObjectCommand, CreateMultipartUploadCommand,
    CreateStreamUploadCommand, DeleteObjectVersionTarget, MetadataCommandAcceptance,
    MetadataCommandEnvelope, MetadataCommandId, MetadataCommandLogIndex, MetadataCommandPayload,
    MetadataCommandReplicaState, MetadataTransferCommand, ObjectPayloadReclaimCommand,
    PendingMetadataCommandInspection, PutObjectMetadataMutation, ReleaseObjectGenerationCommand,
    ReserveObjectVersionCommand, PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
    PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node::BucketMutationReceipt;
#[cfg(any(test, feature = "test-hooks"))]
use crate::node::SharedStorageNode;
use crate::node_client::{
    BucketMetadataRoute, BuildCreateStreamUploadCommandReq, BuildDirectPutCommitCommandReq,
    CreateStreamUploadPrecondition, MetadataCommandApplyErrorKind,
    MetadataCommandInspectionNodeClient, MetadataCommandNodeClient,
    MetadataCommandPeeringNodeClient, MetadataCommandPendingSlotInsertError,
    MetadataReadAuthorization, ObjectListingMetadataRoute, ObjectPayloadLeaseNodeLease,
    ShardAckRoute,
};
pub(crate) use crate::peering::PgMetadataTransferArtifact;
use crate::peering::{
    build_pg_metadata_transfer_artifact_from_retained_log_entries,
    build_pg_peering_replay_plan_from_retained_log_entries,
    rebase_pg_metadata_transfer_artifact_commands,
    reconstruct_pg_peering_from_primary_retained_log, PgMetadataTransferBaseKind,
    PgPeeringReconstructionDecision, PgPeeringReconstructionError, PgPeeringReconstructionFailure,
    PgPeeringReplicaReconstructionInput,
};
#[cfg(test)]
use crate::pg_store::PgClusterMapHistoryReferenceSummary;
use crate::pg_store::{
    canonical_empty_metadata_state_digest, MetadataCommandCheckpoint,
    MetadataCommandLogCompactionStatus,
};
use crate::storage_rpc::{
    StorageRpcErrorCode, STORAGE_RPC_MAX_METADATA_COMMAND_CHECKPOINT_CANDIDATES,
    STORAGE_RPC_MAX_METADATA_COMMAND_LOG_ENTRY_RANGE_ENTRIES, STORAGE_RPC_MAX_PAYLOAD_LEN,
};
#[cfg(test)]
use crate::traits::PgMetadataStore;
use crate::types::systematic_data_shard_acks_match_segment;
#[cfg(test)]
use crate::types::PlacedSegmentShardBackfillRecord;
use crate::types::{
    AclGrants, AdmittedRouteEffectFence, AuthorizedMultipartUploadRecord, BucketAclSummary,
    BucketEncryptionConfig, BucketIncarnationReadSubject, BucketInfo, BucketName,
    BucketObjectLockConfig, BucketOwnershipControls, BucketSnapshot, BucketSnapshotRequest,
    BucketSubresourceKind, BucketVersioningState, BucketWriteDrainRecord,
    BucketWriteReservationRecord, CanonicalUserId, ClusterEpoch, CommitDirectPutObjectReq,
    CompleteMultipartCommitOutcome, CompleteMultipartCommitRequest, CreateStreamUploadReq,
    DeleteCurrentObjectOutcome, DeleteSpecificObjectVersionOutcome, DirectPutCommitSnapshot,
    DirectPutPayloadWrite, DirectPutWrittenSegment, EcShape, FinalizeDirectPutObjectOutcome,
    FinalizeStreamPartOutcome, FinalizeStreamPutOutcome, GenerationId,
    InsertCurrentDeleteMarkerOutcome, ListedBucketMultipartUploads, ListedBucketObjectVersions,
    ListedBucketObjects, ListedMultipartParts, MultipartUploadRecord, ObjectEncryption,
    ObjectEncryptionSubject, ObjectKey, ObjectLayout, ObjectPayloadSegment, ObjectReadSnapshotMode,
    ObjectReadSnapshotOutcome, ObjectRetention, ObjectSegmentRecord, OwnerIdentity, PgId, PgState,
    PlacedSegmentShardBackfillClaimAcquire, PlacedSegmentShardBackfillClaimAcquireParams,
    PlacedSegmentShardBackfillClaimRecord, PlacedSegmentShardBackfillWorkItem,
    PlacedSegmentShardRepairClaimAcquire, PlacedSegmentShardRepairClaimAcquireParams,
    PlacedSegmentShardRepairClaimRecord, PlacedSegmentShardRepairRecord,
    PlacedSegmentShardRepairWorkItem, PrepareStreamUploadSegmentAppendReq,
    PreparedDirectPutObjectCommit, PreparedStreamPartCommit, PreparedStreamPutCommit,
    PublicAccessBlockConfig, RouteMapValidity, SegmentEncryptionSubject,
    SegmentShardIntegrityWitness, SegmentStoredBytesRequest, SerializedBucketTagSet,
    SerializedTagSet, SessionId, ShardIndex, ShardKey, ShardScavengerObservation,
    ShardScavengerObservationKey, ShardScavengerObservationReason, ShardScavengerObservationRecord,
    ShardScavengerPayloadReference, ShardScavengerPlacedShardSetReference,
    ShardScavengerReferenceCursor, StoredLegalHoldStatus, StoredObject, StreamPartFinalizeInput,
    StreamPartFinalizeSnapshot, StreamPutFinalizeSnapshot, StreamSegmentAppendInput,
    StreamSegmentAppendOutcome, StreamUploadCommandRecord, StreamUploadRecord,
    StreamUploadSegmentRecord, StreamUploadState, StreamUploadTarget, UploadId, UploadState,
    VersionId, WriteAck, WrittenShardAck, SHARD_SCAVENGER_REFERENCE_PAGE_LIMIT,
};
#[cfg(test)]
use crate::types::{
    MultipartReclaimRecord, ObjectSegmentsReclaimRecord, ObjectSegmentsReclaimSegmentRecord,
    PutLiveObjectReq,
};
use crate::DataPgId;
use crate::ObjectEtag;
use crate::PutBucketSubresource;
use crate::{BucketPgId, ObjectMetadataPgId, ObjectMetadataScanPgId};
use crate::{BucketSnapshotLoadError, MetadataError, ObjectPgActionError};

mod local;
mod request_ops;
mod scavenger_progress;

// Candidate complete publication, not yet selected by production publishers.
#[allow(dead_code)]
mod complete_publication_route;
pub(crate) use complete_publication_route::{
    EmbeddedApplicationTarget, EmbeddedPublicationSection, EmbeddedPublicationSectionIdentity,
    HistoricalRemoteApplicationRoute,
};

#[allow(dead_code)] // Candidate fanout; live publisher selection remains gated.
mod complete_fanout_route;
pub(crate) use complete_fanout_route::{
    CompleteFanoutRoute, DirectPutTerminalWork, ParkedAppendRouteIdentity,
};

include!("cluster/core.rs");

include!("cluster/route_admission.rs");

include!("cluster/operation_routes.rs");

#[allow(dead_code)] // Candidate UploadPart preparation; no live publisher switch.
mod stream_part_finalization_scope;
pub(crate) use stream_part_finalization_scope::{
    StreamPartAcquisitionOutcome, StreamPartFinalizationBinding, StreamPartFinalizationScope,
    StreamPartScopeExit, UnconfirmedStreamPartRelease,
};

#[allow(dead_code)] // Candidate creation custody; no live publisher switch.
mod stream_introduction_scope;
pub(crate) use stream_introduction_scope::StreamIntroductionScope;
pub(crate) use stream_introduction_scope::StreamIntroductionScopeExit;

include!("cluster/runtime_map.rs");

include!("cluster/runtime_map_tests.rs");

include!("cluster/metadata_support.rs");

include!("cluster/metadata_operations.rs");

include!("cluster/payload_operations.rs");

include!("cluster/shard_maintenance.rs");

include!("cluster/repair_helpers_tests.rs");
