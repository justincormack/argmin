// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Storage layer error types.
use std::path::PathBuf;

#[cfg(test)]
use crate::storage_rpc::StorageRpcErrorCode;
use crate::storage_rpc::{StorageNodeFailure, StorageRpcWireErrorCode};
use crate::types::{BucketName, ClusterEpoch, PgState, RouteMapValidity};

mod semantic;
pub use semantic::{StorageExecutionCause, StoragePressureCause};

/// Opaque diagnostic for a failure inside the metadata database implementation.
///
/// The concrete database driver and its error types are private to `PgStore`.
/// Callers may preserve and report this diagnostic, but cannot construct or
/// classify it by backend-specific details.
pub struct DatabaseError {
    detail: Box<str>,
}

impl DatabaseError {
    pub(crate) fn new(detail: impl Into<Box<str>>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

impl std::fmt::Debug for DatabaseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("DatabaseError")
            .field(&self.detail)
            .finish()
    }
}

impl std::fmt::Display for DatabaseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.detail)
    }
}

impl std::error::Error for DatabaseError {}

/// Semantic classification of a transient failure reported by a storage node.
///
/// This is an owner-internal intermediate classification. Public callers receive
/// the operation-level [`StoreOperationFailureClass`] instead of reconstructing
/// policy from storage-node behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StorageNodeFailureClass {
    ShardLocationStale,
    PgRouteUnavailable,
    MetadataCommandContention,
    MetadataTransferHistoricalRouteActive,
    TransportInterrupted,
}

/// Exhaustive semantic classification of a failed storage operation.
///
/// This is the only storage failure policy exposed to higher layers. It is
/// deliberately independent of PG, shard, database, route, command-log, and RPC
/// representations. Adding a `StoreError` variant requires an explicit decision
/// in [`StoreError::operation_failure_class`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOperationFailureClass {
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    Other,
}

/// Bounded operator diagnostic retained when a concrete storage error crosses
/// its ownership boundary.
///
/// This is deliberately separate from [`StoreOperationFailureClass`]: request
/// policy must not depend on operational diagnosis, while operators still need
/// to distinguish broad failure domains. The category contains no resource
/// names, physical identifiers, paths, database text, or remote messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreFailureDiagnosticCategory {
    NotFound,
    Integrity,
    Topology,
    MetadataContention,
    MetadataConsistency,
    ResourceExhausted,
    RpcTransport,
    RpcProtocol,
    Schema,
    Io,
    Database,
    Codec,
    InternalInvariant,
}

impl StoreFailureDiagnosticCategory {
    const fn cause_label(self) -> &'static str {
        match self {
            Self::NotFound => "store_not_found",
            Self::Integrity => "store_integrity_failure",
            Self::Topology => "store_topology_failure",
            Self::MetadataContention => "store_metadata_command_contention",
            Self::MetadataConsistency => "store_metadata_consistency_failure",
            Self::ResourceExhausted => "store_resource_exhausted",
            Self::RpcTransport => "store_rpc_transport_failure",
            Self::RpcProtocol => "store_rpc_protocol_failure",
            Self::Schema => "store_schema_failure",
            Self::Io => "store_io_failure",
            Self::Database => "store_database_failure",
            Self::Codec => "store_codec_failure",
            Self::InternalInvariant => "store_internal_failure",
        }
    }
}

/// A storage failure summarized for diagnosis without exposing its
/// implementation representation to another crate.
///
/// Public formatting and the error chain are intentionally redacted. Callers may
/// use [`StoreFailure::class`] to translate the semantic outcome into their own
/// protocol response, but cannot inspect the original PG, shard, database,
/// command-log, route, or RPC error. Operator diagnostics retain only a bounded
/// storage-owned category.
pub struct StoreFailure {
    class: StoreOperationFailureClass,
    diagnostic_category: StoreFailureDiagnosticCategory,
    publication: PutPublicationKnowledge,
    cause: StorageExecutionCause,
    #[cfg(test)]
    retained_error: Option<Box<StoreError>>,
}

impl StoreFailure {
    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    /// Knowledge about the underlying mutation, not a guarantee about the
    /// enclosing HTTP request. Opaque class conversion must not erase it.
    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub const fn class(&self) -> StoreOperationFailureClass {
        self.class
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    #[cfg(test)]
    pub(crate) fn retained_store_error(&self) -> Option<&StoreError> {
        self.retained_error.as_deref()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    const fn from_categories(
        class: StoreOperationFailureClass,
        diagnostic_category: StoreFailureDiagnosticCategory,
    ) -> Self {
        Self {
            class,
            diagnostic_category,
            publication: PutPublicationKnowledge::Unspecified,
            cause: StorageExecutionCause::Unclassified,
            #[cfg(test)]
            retained_error: None,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_metadata(error: MetadataError) -> Self {
        match error {
            MetadataError::BucketWriteReservationConflict { .. }
            | MetadataError::BucketWriteReservationNotFound { .. }
            | MetadataError::ObjectGenerationReservationConflict { .. }
            | MetadataError::ObjectVersionReservationConflict { .. }
            | MetadataError::StaleBucketMetadataCommand { .. }
            | MetadataError::StaleObjectWriteCommand { .. } => Self::from_categories(
                StoreOperationFailureClass::MetadataCommandContention,
                StoreFailureDiagnosticCategory::MetadataContention,
            ),
            MetadataError::RouteEffectRejected { source } => source.into(),
            MetadataError::Db { .. } => Self::from_categories(
                StoreOperationFailureClass::Other,
                StoreFailureDiagnosticCategory::Database,
            ),
            MetadataError::BucketNotFound { .. }
            | MetadataError::InvalidBucketName { .. }
            | MetadataError::BucketAlreadyExists
            | MetadataError::BucketNotEmpty
            | MetadataError::BucketNotFinalizedForDelete { .. }
            | MetadataError::BucketWriteDraining
            | MetadataError::BucketWriteDrainConflict { .. }
            | MetadataError::BucketWriteDrainNotFound { .. }
            | MetadataError::ReclaimClaimConflict { .. }
            | MetadataError::ReclaimClaimNotFound { .. }
            | MetadataError::ObjectNotFound
            | MetadataError::MethodNotAllowedOnDeleteMarker
            | MetadataError::InvalidVersioningTransition { .. }
            | MetadataError::NoSuchUpload { .. }
            | MetadataError::UploadNotInProgress { .. }
            | MetadataError::PartNotFound { .. }
            | MetadataError::StreamSessionNotFound { .. }
            | MetadataError::StreamSessionNotInProgress { .. }
            | MetadataError::StreamSegmentConflict { .. }
            | MetadataError::ObjectGenerationReservationNotFound { .. }
            | MetadataError::InvariantViolation { .. } => Self::from_categories(
                StoreOperationFailureClass::Other,
                StoreFailureDiagnosticCategory::InternalInvariant,
            ),
        }
    }
}

impl From<StoreError> for StoreFailure {
    fn from(error: StoreError) -> Self {
        let class = error.operation_failure_class();
        let diagnostic_category = error.failure_diagnostic_category();
        let publication = store_publication_knowledge(&error);
        let cause = semantic::store_cause(&error);
        Self {
            class,
            diagnostic_category,
            publication,
            cause,
            #[cfg(test)]
            retained_error: Some(Box::new(error)),
        }
    }
}

impl std::fmt::Debug for StoreFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoreFailure")
            .field("class", &self.class)
            .field(
                "diagnostic_category",
                &self.diagnostic_category.cause_label(),
            )
            .finish()
    }
}

impl std::fmt::Display for StoreFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("storage operation failed")
    }
}

impl std::error::Error for StoreFailure {}

/// Opaque diagnostic detail reported by a storage node.
///
/// The remote text is retained for storage-owned diagnosis, but its public
/// formatting is deliberately redacted so it cannot become an API or leak
/// through an outer error renderer.
pub struct StorageNodeFailureDetail(Box<str>);

impl StorageNodeFailureDetail {
    pub(crate) fn new(detail: impl Into<Box<str>>) -> Self {
        Self(detail.into())
    }

    #[cfg(test)]
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for StorageNodeFailureDetail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(_retained_detail) = self;
        formatter.write_str("StorageNodeFailureDetail(<redacted>)")
    }
}

impl std::fmt::Display for StorageNodeFailureDetail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(_retained_detail) = self;
        formatter.write_str("storage-node diagnostic redacted")
    }
}

/// Shard-level storage errors.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreError {
    #[error("shard not found")]
    NotFound,

    #[error("integrity error: expected CRC {expected:#018X}, got {actual:#018X}")]
    IntegrityError { expected: u64, actual: u64 },

    #[error(
        "shard {shard} ack mismatch: expected size {expected_size} CRC {expected_crc:#018X}, got size {actual_size} CRC {actual_crc:#018X}"
    )]
    ShardAckMismatch {
        shard: crate::types::ShardKey,
        expected_size: u64,
        expected_crc: u64,
        actual_size: u64,
        actual_crc: u64,
    },

    #[error("payload shard set mismatch: {reason}")]
    PayloadShardSetMismatch { reason: String },

    #[error("placed segment backfill source payload is unavailable")]
    PlacedSegmentBackfillSourceUnavailable,

    #[error("PG {pg_id} route for cluster epoch {cluster_epoch} is not retained")]
    HistoricalPgRouteNotRetained {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("object payload reclaim fence authority does not match the active reclaim")]
    ObjectPayloadReclaimFenceAuthorityMismatch,

    #[error("PG {pg_id} durable identity is invalid: {reason}")]
    PgDurableIdentityInvalid { pg_id: u32, reason: String },

    #[error("PG {pg_id} has no live allocation lifetime")]
    PgAllocationLifetimeUnavailable { pg_id: u32 },

    #[error("cluster-map history route reference count {count} exceeds maximum {max}")]
    ClusterMapHistoryReferenceLimitExceeded { count: usize, max: usize },

    #[error("PG {pg_id} not found on this node")]
    PgNotFound { pg_id: u32 },

    #[error("invalid PG topology: {source}")]
    InvalidPgTopology {
        #[source]
        source: crate::pg_topology::PgTopologyError,
    },

    #[error("PG {pg_id} is not present in cluster epoch {cluster_epoch}")]
    ClusterPgNotFound {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("PG {pg_id} for local node {node_id} is not present in cluster epoch {cluster_epoch}")]
    ShardPgNotFound {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("PG {pg_id} is {state} in cluster epoch {cluster_epoch}")]
    PgNotActive {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        state: PgState,
    },

    #[error("PG {pg_id} for local node {node_id} is {state} in cluster epoch {cluster_epoch}")]
    ShardPgNotActive {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        state: PgState,
    },

    #[error(
        "shard store failed on local node {node_id} PG {pg_id} epoch {cluster_epoch}: {source}"
    )]
    ShardStore {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        #[source]
        source: Box<StoreError>,
    },

    #[error("storage-node {operation} failed on node {node_id}: {detail}")]
    StorageRpc {
        node_id: u32,
        operation: &'static str,
        failure: StorageNodeFailure,
        detail: StorageNodeFailureDetail,
    },

    #[error("shard has active read handles")]
    ShardReadInProgress,

    #[error("shard publication or deletion in progress")]
    ShardMutationInProgress,

    /// The node replied that its deadline expired. A transport timeout while
    /// awaiting a reply has different command publication and retry semantics.
    #[error("storage-node {operation} on node {node_id} reached its deadline: {detail}")]
    StorageRpcDeadlineExceeded {
        node_id: u32,
        operation: &'static str,
        detail: StorageNodeFailureDetail,
    },

    #[error("storage-node {operation} on node {node_id} exhausted resources: {detail}")]
    StorageRpcResourceExhausted {
        node_id: u32,
        operation: &'static str,
        detail: StorageNodeFailureDetail,
    },

    #[error(
        "storage-node {operation} on node {node_id} found shard deletion in progress: {detail}"
    )]
    StorageRpcShardDeleteInProgress {
        node_id: u32,
        operation: &'static str,
        detail: StorageNodeFailureDetail,
    },

    #[error(
        "payload operation for PG {pg_id} has cluster epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    StalePayloadOperation {
        pg_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "metadata-primary bridge for local node {metadata_node_id} has operation epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    #[cfg_attr(
        not(any(test, feature = "test-hooks")),
        expect(dead_code, reason = "the metadata-primary bridge is test support")
    )]
    StaleMetadataPrimaryBridge {
        metadata_node_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "metadata operation for PG {pg_id} has cluster epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleMetadataOperation {
        pg_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "metadata route for PG {pg_id} has cluster epoch {route_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleMetadataRoute {
        pg_id: u32,
        route_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "local node {node_id} no longer matches the certified metadata read proof for PG {pg_id}"
    )]
    StaleMetadataReadProof { node_id: u32, pg_id: u32 },

    #[error(
        "runtime route map for cluster epoch {cluster_epoch} expired at {valid_until_ms}; current time is {now_ms}"
    )]
    RouteMapExpired {
        cluster_epoch: ClusterEpoch,
        valid_until_ms: u64,
        now_ms: u64,
    },

    #[error(
        "route admission for cluster epoch {admitted_epoch} was used with a different publication domain or runtime-map generation at epoch {operation_epoch}"
    )]
    RouteAdmissionClusterMismatch {
        admitted_epoch: ClusterEpoch,
        operation_epoch: ClusterEpoch,
    },

    #[error("{operation} subject does not match its admitted route capability")]
    RouteCapabilitySubjectMismatch { operation: &'static str },

    #[error("failed to issue a multipart upload ID")]
    MultipartUploadIdIssuanceFailed,

    #[error(
        "metadata command for local node {node_id} PG {pg_id} has epoch {command_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleMetadataCommand {
        node_id: u32,
        pg_id: u32,
        command_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "metadata command for local node {node_id} targets PG {command_pg_id}, but was delivered to PG {target_pg_id} in epoch {cluster_epoch}"
    )]
    MetadataCommandWrongPg {
        node_id: u32,
        command_pg_id: u32,
        target_pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "metadata command for local node {node_id} PG {pg_id} epoch {cluster_epoch} came from node {origin_node_id}, expected primary node {primary_node_id}"
    )]
    MetadataCommandFromNonPrimary {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        origin_node_id: u32,
        primary_node_id: u32,
    },

    #[error(
        "metadata command for local node {node_id} PG {pg_id} epoch {cluster_epoch} conflicts with already-applied log index {log_index}"
    )]
    MetadataCommandLogConflict {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
    },

    #[error(
        "metadata command for local node {node_id} PG {pg_id} epoch {cluster_epoch} log index {log_index} is not terminal yet"
    )]
    MetadataCommandTerminalEntryPending {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
    },

    #[error(
        "metadata command for local node {node_id} PG {pg_id} epoch {cluster_epoch} has non-contiguous log index {log_index}, expected {expected_log_index}"
    )]
    MetadataCommandLogGap {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
        expected_log_index: u64,
    },

    #[error(
        "metadata command pending slot for PG {pg_id} epoch {cluster_epoch} already contains log index {existing_log_index}, cannot install log index {candidate_log_index}"
    )]
    MetadataCommandPendingConflict {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        existing_log_index: u64,
        candidate_log_index: u64,
    },

    #[error("metadata command contention during {context}")]
    MetadataCommandContention { context: &'static str },

    // Distinct evidence minted by RequestWorkBudget, not inferred from the
    // broad metadata-contention class or the diagnostic context string.
    #[error("metadata command retry work exhausted during {context}")]
    MetadataCommandRetryWorkExhausted {
        context: &'static str,
        publication: PutPublicationKnowledge,
        // Set only by the PUT owner from an observed same-subject identity
        // change. The actual exhausted budget and observation remain intact.
        observed_put_mutation: bool,
        #[source]
        observation: Option<Box<MetadataRetryObservation>>,
    },

    #[error(
        "metadata command outcome is unconfirmed for PG {pg_id} epoch {cluster_epoch} log index {log_index}"
    )]
    MetadataCommandOutcomeUnconfirmed {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
    },

    #[error(
        "metadata command is irrevocable but awaiting convergence for PG {pg_id} epoch {cluster_epoch} log index {log_index}"
    )]
    MetadataCommandIrrevocableConvergencePending {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
    },

    #[error(
        "metadata command dependency is published but not converged for PG {pg_id} epoch {cluster_epoch} log index {log_index}"
    )]
    MetadataCommandDependencyConvergencePending {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
    },

    #[error(
        "metadata transfer adoption for PG {pg_id} epoch {cluster_epoch} requires at least one retained command"
    )]
    MetadataTransferEmpty {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "metadata command pending slot for PG {pg_id} epoch {cluster_epoch} exists on local node {node_id}, expected primary node {primary_node_id}"
    )]
    MetadataCommandPendingOnNonPrimary {
        node_id: u32,
        primary_node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "metadata command log checksum mismatch for local node {node_id} PG {pg_id} epoch {cluster_epoch} log index {log_index}: stored checksum {stored_checksum:#018X}, computed checksum {computed_checksum:#018X}"
    )]
    MetadataCommandLogChecksumMismatch {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
        stored_checksum: u64,
        computed_checksum: u64,
    },

    #[error(
        "metadata command log hash mismatch for local node {node_id} PG {pg_id} epoch {cluster_epoch} log index {log_index}: expected previous hash {expected_previous_log_hash:#018X} and log hash {expected_log_hash:#018X}, found previous hash {actual_previous_log_hash:#018X} and log hash {actual_log_hash:#018X}"
    )]
    MetadataCommandLogHashMismatch {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        log_index: u64,
        expected_previous_log_hash: u64,
        actual_previous_log_hash: u64,
        expected_log_hash: u64,
        actual_log_hash: u64,
    },

    #[error("metadata command replica state is missing for PG {pg_id}")]
    MetadataCommandReplicaStateMissing { pg_id: u32 },

    #[error(
        "metadata command replica state for PG {pg_id} has unsupported {carrier} encoding version {actual}"
    )]
    MetadataCommandReplicaStateEncodingVersion {
        pg_id: u32,
        carrier: &'static str,
        actual: u64,
    },

    #[error(
        "metadata command replica state diverged for PG {pg_id}: local node {node_id} has epoch {cluster_epoch}, log index {applied_log_index}, log hash {applied_log_hash:#018X}, digest {state_digest:#018X}; reference local node {reference_node_id} has epoch {reference_cluster_epoch}, log index {reference_applied_log_index}, log hash {reference_applied_log_hash:#018X}, digest {reference_state_digest:#018X}"
    )]
    MetadataCommandReplicaStateDiverged {
        node_id: u32,
        reference_node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        reference_cluster_epoch: ClusterEpoch,
        applied_log_index: u64,
        reference_applied_log_index: u64,
        applied_log_hash: u64,
        reference_applied_log_hash: u64,
        state_digest: u64,
        reference_state_digest: u64,
    },

    #[error(
        "metadata state digest mismatch for local node {node_id} PG {pg_id} epoch {cluster_epoch}: expected {expected_digest:#018X}, got {actual_digest:#018X}"
    )]
    MetadataStateDigestMismatch {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        expected_digest: u64,
        actual_digest: u64,
    },

    #[error(
        "metadata transfer for local node {node_id} PG {pg_id} epoch {cluster_epoch} supplied unsupported unproven proof tuple log index {applied_log_index}, log hash {applied_log_hash:#018X}"
    )]
    MetadataTransferUnsupportedProof {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        applied_log_index: u64,
        applied_log_hash: u64,
    },

    #[error("metadata checkpoint for local node {node_id} PG {pg_id} epoch {cluster_epoch} is invalid: {reason}")]
    MetadataCheckpointInvalid {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        reason: String,
    },

    #[error(
        "shard operation for local node {node_id} PG {pg_id} has epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleShardOperation {
        node_id: u32,
        pg_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "shard location for local node {node_id} PG {pg_id} has epoch {location_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleShardLocation {
        node_id: u32,
        pg_id: u32,
        location_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "shard location references unknown local node {node_id} for PG {pg_id} in epoch {cluster_epoch}"
    )]
    NodeNotFound {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "local node {node_id} is not in the acting set for PG {pg_id} in cluster epoch {cluster_epoch}"
    )]
    NodeNotInActingSet {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "shard location for local node {node_id} PG {pg_id} epoch {cluster_epoch} has index {location_shard_index}, shard key has index {key_shard_index}"
    )]
    ShardIndexMismatch {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        location_shard_index: u8,
        key_shard_index: u8,
    },

    #[error(
        "shard scavenger observation targets data PG {observation_pg_id}, but was recorded on PG {store_pg_id}"
    )]
    ShardScavengerObservationWrongPg {
        store_pg_id: u32,
        observation_pg_id: u32,
    },

    #[error(
        "shard scavenger observation shard index {observation_shard_index} does not match shard key index {key_shard_index}"
    )]
    ShardScavengerObservationShardIndexMismatch {
        observation_shard_index: u8,
        key_shard_index: u8,
    },

    #[error(
        "shard scavenger observation reason {reason:?} is inconsistent with file_exists={file_exists} shard_row_exists={shard_row_exists}"
    )]
    ShardScavengerObservationInconsistentReason {
        reason: crate::types::ShardScavengerObservationReason,
        file_exists: bool,
        shard_row_exists: bool,
    },

    #[error("invalid shard key length: {len} (expected {expected})")]
    InvalidKeyLength { len: usize, expected: usize },

    #[error("invalid shard key hex")]
    InvalidShardKeyHex,

    #[error("shard scavenger scan incomplete during {context}: {errors}")]
    ShardScavengerScanIncomplete {
        context: &'static str,
        errors: String,
    },

    #[error("PG database schema is invalid: {reason}")]
    PgSchemaInvalid { reason: String },

    #[error("metadata digest bootstrap state is invalid: {reason}")]
    MetadataDigestBootstrapInvalid { reason: String },

    #[error("storage operation deadline expired: {context}")]
    OperationDeadlineExceeded { context: &'static str },

    #[error("IO error: {context}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },

    #[error("database error: {context}: {source}")]
    Db {
        context: &'static str,
        #[source]
        source: DatabaseError,
    },

    #[error("erasure coding error: {context}: {reason}")]
    ErasureCoding {
        context: &'static str,
        reason: String,
    },
}

impl StoreError {
    #[must_use]
    pub(crate) fn is_operation_deadline_exhaustion(&self) -> bool {
        match self {
            Self::OperationDeadlineExceeded { .. } | Self::StorageRpcDeadlineExceeded { .. } => {
                true
            }
            Self::StorageRpc { failure, .. } => {
                failure.wire_code() == StorageRpcWireErrorCode::TransportTimeout
            }
            Self::ShardStore { source, .. } => source.is_operation_deadline_exhaustion(),
            _ => false,
        }
    }

    /// Only acquisition reports a competing deletion as read contention.
    /// The same wire code on unrelated operations remains a hard failure.
    pub(crate) fn is_read_handle_delete_conflict(&self) -> bool {
        matches!(
            self,
            Self::StorageRpcShardDeleteInProgress {
                operation: "read handles acquire" | "retained read handles acquire",
                ..
            }
        )
    }

    /// Classify this failure for a higher-layer request operation.
    ///
    /// The match is intentionally exhaustive. Storage owns recursive adapter and
    /// RPC interpretation; callers make protocol-specific decisions from this
    /// bounded semantic result only.
    #[must_use]
    pub fn operation_failure_class(&self) -> StoreOperationFailureClass {
        match self {
            _ if self.is_read_handle_delete_conflict() => {
                StoreOperationFailureClass::ResourceExhausted
            }
            Self::ClusterMapHistoryReferenceLimitExceeded { .. }
            | Self::ShardReadInProgress
            | Self::ShardMutationInProgress
            | Self::StorageRpcResourceExhausted { .. } => {
                StoreOperationFailureClass::ResourceExhausted
            }
            Self::MetadataCommandLogConflict { .. }
            | Self::MetadataCommandLogGap { .. }
            | Self::MetadataCommandPendingConflict { .. }
            | Self::MetadataCommandContention { .. }
            | Self::MetadataCommandRetryWorkExhausted { .. } => {
                StoreOperationFailureClass::MetadataCommandContention
            }
            Self::StalePayloadOperation { .. }
            | Self::StaleMetadataPrimaryBridge { .. }
            | Self::StaleMetadataOperation { .. }
            | Self::StaleMetadataRoute { .. }
            | Self::StaleMetadataReadProof { .. }
            | Self::RouteMapExpired { .. }
            | Self::RouteAdmissionClusterMismatch { .. }
            | Self::StaleMetadataCommand { .. }
            | Self::StaleShardOperation { .. }
            | Self::StaleShardLocation { .. }
            | Self::PgNotActive { .. }
            | Self::ShardPgNotActive { .. }
            | Self::MetadataCommandTerminalEntryPending { .. }
            | Self::PgAllocationLifetimeUnavailable { .. }
            | Self::StorageRpcDeadlineExceeded { .. }
            | Self::OperationDeadlineExceeded { .. } => {
                StoreOperationFailureClass::RetryableConvergence
            }
            Self::ShardStore { source, .. } => source.operation_failure_class(),
            Self::StorageRpc { failure, .. } => match failure.wire_code() {
                StorageRpcWireErrorCode::MetadataCommandContention => {
                    StoreOperationFailureClass::MetadataCommandContention
                }
                StorageRpcWireErrorCode::ResourceExhausted => {
                    StoreOperationFailureClass::ResourceExhausted
                }
                StorageRpcWireErrorCode::StaleShardLocation
                | StorageRpcWireErrorCode::InactivePgRoute
                | StorageRpcWireErrorCode::NonActingSetAccess
                | StorageRpcWireErrorCode::WrongClusterEpoch
                | StorageRpcWireErrorCode::TransportTimeout
                | StorageRpcWireErrorCode::TransportClosed
                | StorageRpcWireErrorCode::MetadataCommandMutationUncertain => {
                    StoreOperationFailureClass::RetryableConvergence
                }
                StorageRpcWireErrorCode::FrameDecode
                | StorageRpcWireErrorCode::PayloadDecode
                | StorageRpcWireErrorCode::UnknownNode
                | StorageRpcWireErrorCode::UnknownPg
                | StorageRpcWireErrorCode::UnsupportedOperation
                | StorageRpcWireErrorCode::Internal
                | StorageRpcWireErrorCode::ReclaimClaimNotFound
                | StorageRpcWireErrorCode::ShardDeleteInProgress
                | StorageRpcWireErrorCode::BucketWriteDrainConflict
                | StorageRpcWireErrorCode::BucketWriteDrainNotFound
                | StorageRpcWireErrorCode::ReclaimClaimConflict
                | StorageRpcWireErrorCode::NotFound
                | StorageRpcWireErrorCode::BucketWriteReservationConflict
                | StorageRpcWireErrorCode::BucketWriteReservationNotFound
                | StorageRpcWireErrorCode::ShardIntegrity
                | StorageRpcWireErrorCode::MetadataCommandIntegrity
                | StorageRpcWireErrorCode::MultipartConditionalRequestConflict
                | StorageRpcWireErrorCode::MetadataTransferHistoricalRouteActive => {
                    StoreOperationFailureClass::Other
                }
            },
            Self::NotFound
            | Self::IntegrityError { .. }
            | Self::ShardAckMismatch { .. }
            | Self::PayloadShardSetMismatch { .. }
            | Self::PlacedSegmentBackfillSourceUnavailable
            | Self::HistoricalPgRouteNotRetained { .. }
            | Self::ObjectPayloadReclaimFenceAuthorityMismatch
            | Self::PgDurableIdentityInvalid { .. }
            | Self::PgNotFound { .. }
            | Self::InvalidPgTopology { .. }
            | Self::ClusterPgNotFound { .. }
            | Self::ShardPgNotFound { .. }
            | Self::StorageRpcShardDeleteInProgress { .. }
            | Self::RouteCapabilitySubjectMismatch { .. }
            | Self::MultipartUploadIdIssuanceFailed
            | Self::MetadataCommandWrongPg { .. }
            | Self::MetadataCommandFromNonPrimary { .. }
            | Self::MetadataTransferEmpty { .. }
            | Self::MetadataCommandPendingOnNonPrimary { .. }
            | Self::MetadataCommandOutcomeUnconfirmed { .. }
            | Self::MetadataCommandIrrevocableConvergencePending { .. }
            | Self::MetadataCommandDependencyConvergencePending { .. }
            | Self::MetadataCommandLogChecksumMismatch { .. }
            | Self::MetadataCommandLogHashMismatch { .. }
            | Self::MetadataCommandReplicaStateEncodingVersion { .. }
            | Self::MetadataCommandReplicaStateMissing { .. }
            | Self::MetadataCommandReplicaStateDiverged { .. }
            | Self::MetadataStateDigestMismatch { .. }
            | Self::MetadataTransferUnsupportedProof { .. }
            | Self::MetadataCheckpointInvalid { .. }
            | Self::NodeNotFound { .. }
            | Self::NodeNotInActingSet { .. }
            | Self::ShardIndexMismatch { .. }
            | Self::ShardScavengerObservationWrongPg { .. }
            | Self::ShardScavengerObservationShardIndexMismatch { .. }
            | Self::ShardScavengerObservationInconsistentReason { .. }
            | Self::InvalidKeyLength { .. }
            | Self::InvalidShardKeyHex
            | Self::ShardScavengerScanIncomplete { .. }
            | Self::PgSchemaInvalid { .. }
            | Self::MetadataDigestBootstrapInvalid { .. }
            | Self::Io { .. }
            | Self::Db { .. }
            | Self::ErasureCoding { .. } => StoreOperationFailureClass::Other,
        }
    }

    /// Return a bounded storage-owned operator diagnostic label.
    ///
    /// This label is for reporting only. Request outcome and retry policy must
    /// use [`Self::operation_failure_class`] instead. The label never contains
    /// values retained by the concrete error.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        self.failure_diagnostic_category().cause_label()
    }

    fn failure_diagnostic_category(&self) -> StoreFailureDiagnosticCategory {
        match self {
            _ if self.is_read_handle_delete_conflict() => {
                StoreFailureDiagnosticCategory::ResourceExhausted
            }
            Self::NotFound | Self::PlacedSegmentBackfillSourceUnavailable => {
                StoreFailureDiagnosticCategory::NotFound
            }
            Self::IntegrityError { .. }
            | Self::ShardAckMismatch { .. }
            | Self::PayloadShardSetMismatch { .. }
            | Self::PgDurableIdentityInvalid { .. }
            | Self::MetadataCommandLogChecksumMismatch { .. }
            | Self::MetadataCommandLogHashMismatch { .. }
            | Self::MetadataCommandReplicaStateEncodingVersion { .. }
            | Self::MetadataCommandReplicaStateDiverged { .. }
            | Self::MetadataStateDigestMismatch { .. }
            | Self::MetadataCheckpointInvalid { .. } => StoreFailureDiagnosticCategory::Integrity,
            Self::HistoricalPgRouteNotRetained { .. }
            | Self::PgNotFound { .. }
            | Self::InvalidPgTopology { .. }
            | Self::ClusterPgNotFound { .. }
            | Self::ShardPgNotFound { .. }
            | Self::PgNotActive { .. }
            | Self::ShardPgNotActive { .. }
            | Self::StalePayloadOperation { .. }
            | Self::PgAllocationLifetimeUnavailable { .. }
            | Self::StaleMetadataPrimaryBridge { .. }
            | Self::StaleMetadataOperation { .. }
            | Self::StaleMetadataRoute { .. }
            | Self::StaleMetadataReadProof { .. }
            | Self::RouteMapExpired { .. }
            | Self::RouteAdmissionClusterMismatch { .. }
            | Self::RouteCapabilitySubjectMismatch { .. }
            | Self::StaleMetadataCommand { .. }
            | Self::MetadataCommandWrongPg { .. }
            | Self::MetadataCommandFromNonPrimary { .. }
            | Self::MetadataCommandPendingOnNonPrimary { .. }
            | Self::StaleShardOperation { .. }
            | Self::StaleShardLocation { .. }
            | Self::NodeNotFound { .. }
            | Self::NodeNotInActingSet { .. }
            | Self::ShardIndexMismatch { .. } => StoreFailureDiagnosticCategory::Topology,
            Self::MetadataCommandLogConflict { .. }
            | Self::MetadataCommandLogGap { .. }
            | Self::MetadataCommandPendingConflict { .. }
            | Self::MetadataCommandContention { .. }
            | Self::MetadataCommandRetryWorkExhausted { .. } => {
                StoreFailureDiagnosticCategory::MetadataContention
            }
            Self::ObjectPayloadReclaimFenceAuthorityMismatch
            | Self::MetadataTransferEmpty { .. }
            | Self::MetadataCommandTerminalEntryPending { .. }
            | Self::MetadataCommandOutcomeUnconfirmed { .. }
            | Self::MetadataCommandIrrevocableConvergencePending { .. }
            | Self::MetadataCommandDependencyConvergencePending { .. }
            | Self::MetadataCommandReplicaStateMissing { .. }
            | Self::MetadataTransferUnsupportedProof { .. }
            | Self::ShardScavengerObservationWrongPg { .. }
            | Self::ShardScavengerObservationShardIndexMismatch { .. }
            | Self::ShardScavengerObservationInconsistentReason { .. }
            | Self::ShardScavengerScanIncomplete { .. }
            | Self::StorageRpcShardDeleteInProgress { .. } => {
                StoreFailureDiagnosticCategory::MetadataConsistency
            }
            Self::ClusterMapHistoryReferenceLimitExceeded { .. }
            | Self::ShardReadInProgress
            | Self::ShardMutationInProgress
            | Self::StorageRpcResourceExhausted { .. } => {
                StoreFailureDiagnosticCategory::ResourceExhausted
            }
            Self::ShardStore { source, .. } => source.failure_diagnostic_category(),
            Self::StorageRpc { failure, .. } => match failure.wire_code() {
                StorageRpcWireErrorCode::TransportTimeout
                | StorageRpcWireErrorCode::TransportClosed => {
                    StoreFailureDiagnosticCategory::RpcTransport
                }
                StorageRpcWireErrorCode::FrameDecode
                | StorageRpcWireErrorCode::PayloadDecode
                | StorageRpcWireErrorCode::UnsupportedOperation => {
                    StoreFailureDiagnosticCategory::RpcProtocol
                }
                StorageRpcWireErrorCode::ResourceExhausted => {
                    StoreFailureDiagnosticCategory::ResourceExhausted
                }
                StorageRpcWireErrorCode::ShardIntegrity
                | StorageRpcWireErrorCode::MetadataCommandIntegrity => {
                    StoreFailureDiagnosticCategory::Integrity
                }
                StorageRpcWireErrorCode::NotFound => StoreFailureDiagnosticCategory::NotFound,
                StorageRpcWireErrorCode::UnknownNode
                | StorageRpcWireErrorCode::UnknownPg
                | StorageRpcWireErrorCode::StaleShardLocation
                | StorageRpcWireErrorCode::InactivePgRoute
                | StorageRpcWireErrorCode::NonActingSetAccess
                | StorageRpcWireErrorCode::WrongClusterEpoch
                | StorageRpcWireErrorCode::MetadataTransferHistoricalRouteActive => {
                    StoreFailureDiagnosticCategory::Topology
                }
                StorageRpcWireErrorCode::MetadataCommandContention => {
                    StoreFailureDiagnosticCategory::MetadataContention
                }
                StorageRpcWireErrorCode::ReclaimClaimNotFound
                | StorageRpcWireErrorCode::ShardDeleteInProgress
                | StorageRpcWireErrorCode::BucketWriteDrainConflict
                | StorageRpcWireErrorCode::BucketWriteDrainNotFound
                | StorageRpcWireErrorCode::ReclaimClaimConflict
                | StorageRpcWireErrorCode::BucketWriteReservationConflict
                | StorageRpcWireErrorCode::BucketWriteReservationNotFound
                | StorageRpcWireErrorCode::MultipartConditionalRequestConflict => {
                    StoreFailureDiagnosticCategory::MetadataConsistency
                }
                StorageRpcWireErrorCode::MetadataCommandMutationUncertain => {
                    StoreFailureDiagnosticCategory::MetadataConsistency
                }
                StorageRpcWireErrorCode::Internal => {
                    StoreFailureDiagnosticCategory::InternalInvariant
                }
            },
            Self::PgSchemaInvalid { .. } | Self::MetadataDigestBootstrapInvalid { .. } => {
                StoreFailureDiagnosticCategory::Schema
            }
            Self::OperationDeadlineExceeded { .. } | Self::StorageRpcDeadlineExceeded { .. } => {
                StoreFailureDiagnosticCategory::MetadataContention
            }
            Self::Io { .. } => StoreFailureDiagnosticCategory::Io,
            Self::Db { .. } => StoreFailureDiagnosticCategory::Database,
            Self::InvalidKeyLength { .. }
            | Self::InvalidShardKeyHex
            | Self::ErasureCoding { .. } => StoreFailureDiagnosticCategory::Codec,
            Self::MultipartUploadIdIssuanceFailed => {
                StoreFailureDiagnosticCategory::InternalInvariant
            }
        }
    }

    /// Construct the semantic resource-exhaustion state without exposing a
    /// remote storage-node diagnostic.
    #[must_use]
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn storage_node_resource_exhausted(node_id: u32, operation: &'static str) -> Self {
        Self::StorageRpcResourceExhausted {
            node_id,
            operation,
            detail: StorageNodeFailureDetail::new("semantic resource exhaustion"),
        }
    }

    /// Classify a transient storage-node failure without exposing its wire code.
    ///
    /// Nested shard-store failures are unwrapped because callers make retry
    /// decisions for the logical operation, not for the internal adapter layer.
    #[must_use]
    pub(crate) fn storage_node_failure_class(&self) -> Option<StorageNodeFailureClass> {
        match self {
            Self::ShardStore { source, .. } => source.storage_node_failure_class(),
            // Preserve the metadata retry policy for node-side lock expiry.
            Self::StorageRpcDeadlineExceeded { .. } => {
                Some(StorageNodeFailureClass::MetadataCommandContention)
            }
            Self::StaleMetadataReadProof { .. } => {
                Some(StorageNodeFailureClass::ShardLocationStale)
            }
            Self::StorageRpc { failure, .. } => match failure.wire_code() {
                StorageRpcWireErrorCode::StaleShardLocation => {
                    Some(StorageNodeFailureClass::ShardLocationStale)
                }
                StorageRpcWireErrorCode::InactivePgRoute
                | StorageRpcWireErrorCode::NonActingSetAccess
                | StorageRpcWireErrorCode::WrongClusterEpoch => {
                    Some(StorageNodeFailureClass::PgRouteUnavailable)
                }
                StorageRpcWireErrorCode::MetadataCommandContention => {
                    Some(StorageNodeFailureClass::MetadataCommandContention)
                }
                StorageRpcWireErrorCode::MetadataTransferHistoricalRouteActive => {
                    Some(StorageNodeFailureClass::MetadataTransferHistoricalRouteActive)
                }
                StorageRpcWireErrorCode::TransportTimeout
                | StorageRpcWireErrorCode::TransportClosed => {
                    Some(StorageNodeFailureClass::TransportInterrupted)
                }
                StorageRpcWireErrorCode::FrameDecode
                | StorageRpcWireErrorCode::PayloadDecode
                | StorageRpcWireErrorCode::UnknownNode
                | StorageRpcWireErrorCode::UnknownPg
                | StorageRpcWireErrorCode::UnsupportedOperation
                | StorageRpcWireErrorCode::Internal
                | StorageRpcWireErrorCode::ResourceExhausted
                | StorageRpcWireErrorCode::ReclaimClaimNotFound
                | StorageRpcWireErrorCode::ShardDeleteInProgress
                | StorageRpcWireErrorCode::BucketWriteDrainConflict
                | StorageRpcWireErrorCode::BucketWriteDrainNotFound
                | StorageRpcWireErrorCode::ReclaimClaimConflict
                | StorageRpcWireErrorCode::NotFound
                | StorageRpcWireErrorCode::BucketWriteReservationConflict
                | StorageRpcWireErrorCode::BucketWriteReservationNotFound
                | StorageRpcWireErrorCode::ShardIntegrity
                | StorageRpcWireErrorCode::MetadataCommandIntegrity
                | StorageRpcWireErrorCode::MultipartConditionalRequestConflict
                | StorageRpcWireErrorCode::MetadataCommandMutationUncertain => None,
            },
            _ => None,
        }
    }

    /// Report whether a local or remote storage operation established that its
    /// requested payload was absent.
    ///
    /// Callers must still decide whether absence is meaningful for the logical
    /// operation. This method keeps that decision independent of the private RPC
    /// wire representation.
    #[must_use]
    pub fn is_payload_not_found(&self) -> bool {
        match self {
            Self::NotFound => true,
            Self::ShardStore { source, .. } => source.is_payload_not_found(),
            Self::StorageRpc { failure, .. } => {
                failure.wire_code() == StorageRpcWireErrorCode::NotFound
            }
            _ => false,
        }
    }

    /// Return a bounded diagnostic category suitable for metrics labels.
    #[must_use]
    pub(crate) fn diagnostic_kind(&self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::IntegrityError { .. } => "integrity_error",
            Self::ShardAckMismatch { .. } => "shard_ack_mismatch",
            Self::PayloadShardSetMismatch { .. } => "payload_shard_set_mismatch",
            Self::PlacedSegmentBackfillSourceUnavailable => {
                "placed_segment_backfill_source_unavailable"
            }
            Self::HistoricalPgRouteNotRetained { .. } => "historical_pg_route_not_retained",
            Self::ObjectPayloadReclaimFenceAuthorityMismatch => {
                "object_payload_reclaim_fence_authority_mismatch"
            }
            Self::PgDurableIdentityInvalid { .. } => "pg_durable_identity_invalid",
            Self::PgAllocationLifetimeUnavailable { .. } => "pg_allocation_lifetime_unavailable",
            Self::ClusterMapHistoryReferenceLimitExceeded { .. } => {
                "cluster_map_history_reference_limit_exceeded"
            }
            Self::PgNotFound { .. } => "pg_not_found",
            Self::InvalidPgTopology { .. } => "invalid_pg_topology",
            Self::ClusterPgNotFound { .. } => "cluster_pg_not_found",
            Self::ShardPgNotFound { .. } => "shard_pg_not_found",
            Self::PgNotActive { .. } => "pg_not_active",
            Self::ShardPgNotActive { .. } => "shard_pg_not_active",
            Self::ShardStore { source, .. } => source.diagnostic_kind(),
            Self::StorageRpc { .. } => "storage_node_failure",
            Self::ShardReadInProgress => "shard_read_in_progress",
            Self::ShardMutationInProgress => "shard_mutation_in_progress",
            Self::StorageRpcDeadlineExceeded { .. } => "storage_rpc_deadline_exceeded",
            Self::StorageRpcResourceExhausted { .. } => "storage_rpc_resource_exhausted",
            Self::StorageRpcShardDeleteInProgress { .. } => "storage_rpc_shard_delete_in_progress",
            Self::StalePayloadOperation { .. } => "stale_payload_operation",
            Self::StaleMetadataPrimaryBridge { .. } => "stale_metadata_primary_bridge",
            Self::StaleMetadataOperation { .. } => "stale_metadata_operation",
            Self::StaleMetadataRoute { .. } => "stale_metadata_route",
            Self::StaleMetadataReadProof { .. } => "stale_metadata_read_proof",
            Self::RouteMapExpired { .. } => "route_map_expired",
            Self::RouteAdmissionClusterMismatch { .. } => "route_admission_cluster_mismatch",
            Self::RouteCapabilitySubjectMismatch { .. } => "route_capability_subject_mismatch",
            Self::MultipartUploadIdIssuanceFailed => "multipart_upload_id_issuance_failed",
            Self::StaleMetadataCommand { .. } => "stale_metadata_command",
            Self::MetadataCommandWrongPg { .. } => "metadata_command_wrong_pg",
            Self::MetadataCommandFromNonPrimary { .. } => "metadata_command_from_non_primary",
            Self::MetadataCommandLogConflict { .. } => "metadata_command_log_conflict",
            Self::MetadataCommandTerminalEntryPending { .. } => {
                "metadata_command_terminal_entry_pending"
            }
            Self::MetadataCommandLogGap { .. } => "metadata_command_log_gap",
            Self::MetadataCommandPendingConflict { .. } => "metadata_command_pending_conflict",
            Self::StaleShardOperation { .. } => "stale_shard_operation",
            Self::StaleShardLocation { .. } => "stale_shard_location",
            Self::MetadataCommandContention { .. } => "metadata_command_contention",
            Self::MetadataCommandRetryWorkExhausted { .. } => {
                "metadata_command_retry_work_exhausted"
            }
            Self::MetadataCommandOutcomeUnconfirmed { .. } => {
                "metadata_command_outcome_unconfirmed"
            }
            Self::MetadataCommandIrrevocableConvergencePending { .. } => {
                "metadata_command_irrevocable_convergence_pending"
            }
            Self::MetadataCommandDependencyConvergencePending { .. } => {
                "metadata_command_dependency_convergence_pending"
            }
            Self::MetadataTransferEmpty { .. } => "metadata_transfer_empty",
            Self::MetadataCommandPendingOnNonPrimary { .. } => {
                "metadata_command_pending_on_non_primary"
            }
            Self::MetadataCommandLogChecksumMismatch { .. } => {
                "metadata_command_log_checksum_mismatch"
            }
            Self::MetadataCommandLogHashMismatch { .. } => "metadata_command_log_hash_mismatch",
            Self::MetadataCommandReplicaStateEncodingVersion { .. } => {
                "metadata_command_replica_state_encoding_version"
            }
            Self::MetadataCommandReplicaStateMissing { .. } => {
                "metadata_command_replica_state_missing"
            }
            Self::MetadataCommandReplicaStateDiverged { .. } => {
                "metadata_command_replica_state_diverged"
            }
            Self::MetadataStateDigestMismatch { .. } => "metadata_state_digest_mismatch",
            Self::MetadataTransferUnsupportedProof { .. } => "metadata_transfer_unsupported_proof",
            Self::MetadataCheckpointInvalid { .. } => "metadata_checkpoint_invalid",
            Self::NodeNotFound { .. } => "node_not_found",
            Self::NodeNotInActingSet { .. } => "node_not_in_acting_set",
            Self::ShardIndexMismatch { .. } => "shard_index_mismatch",
            Self::ShardScavengerObservationWrongPg { .. } => "shard_scavenger_observation_wrong_pg",
            Self::ShardScavengerObservationShardIndexMismatch { .. } => {
                "shard_scavenger_observation_shard_index_mismatch"
            }
            Self::ShardScavengerObservationInconsistentReason { .. } => {
                "shard_scavenger_observation_inconsistent_reason"
            }
            Self::InvalidKeyLength { .. } => "invalid_key_length",
            Self::InvalidShardKeyHex => "invalid_shard_key_hex",
            Self::ShardScavengerScanIncomplete { .. } => "shard_scavenger_scan_incomplete",
            Self::PgSchemaInvalid { .. } => "pg_schema_invalid",
            Self::MetadataDigestBootstrapInvalid { .. } => "metadata_digest_bootstrap_invalid",
            Self::OperationDeadlineExceeded { .. } => "operation_deadline_exceeded",
            Self::Io { context, .. }
                if matches!(
                    *context,
                    "connect storage-node RPC socket" | "connect storage-node RPC endpoint"
                ) =>
            {
                "storage_rpc_socket_connect"
            }
            Self::Io { .. } => "io",
            Self::Db { .. } => "db",
            Self::ErasureCoding { .. } => "erasure_coding",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ShardIoError {
    #[error(
        "shard operation for local node {node_id} PG {pg_id} has epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleOperationEpoch {
        node_id: u32,
        pg_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "shard location for local node {node_id} PG {pg_id} has epoch {location_epoch}, current cluster epoch is {current_epoch}"
    )]
    StaleLocation {
        node_id: u32,
        pg_id: u32,
        location_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "runtime route map for shard operation on local node {node_id} PG {pg_id} epoch {cluster_epoch} expired at {valid_until_ms}; current time is {now_ms}"
    )]
    RouteMapExpired {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        valid_until_ms: u64,
        now_ms: u64,
    },

    #[error("shard location references unknown local node {node_id} for PG {pg_id} in epoch {cluster_epoch}")]
    NodeNotFound {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("PG {pg_id} for local node {node_id} is not present in cluster epoch {cluster_epoch}")]
    PgNotFound {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("PG {pg_id} for local node {node_id} is {state} in cluster epoch {cluster_epoch}")]
    PgNotActive {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        state: PgState,
    },

    #[error(
        "local node {node_id} is not in the acting set for PG {pg_id} in cluster epoch {cluster_epoch}"
    )]
    NodeNotInActingSet {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error(
        "shard location for local node {node_id} PG {pg_id} epoch {cluster_epoch} has index {location_shard_index}, shard key has index {key_shard_index}"
    )]
    ShardIndexMismatch {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        location_shard_index: u8,
        key_shard_index: u8,
    },

    #[error("shard IO failed on local node {node_id} PG {pg_id} epoch {cluster_epoch}: {source}")]
    Store {
        node_id: u32,
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        #[source]
        source: StoreError,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum ClusterBuildError {
    #[error("cluster map must contain at least one local node")]
    EmptyCluster,

    #[error("failed to generate opaque storage-cluster runtime identity")]
    RuntimeIdentityGeneration,

    #[error("runtime route-map lease could not bind to the process clock: {message}")]
    RouteMapLeaseBinding { message: String },

    #[error("static route authority must have unbounded validity")]
    StaticRouteAuthorityBoundedValidity,

    #[error("embedded standalone route topology changed after durable identity preparation")]
    StandaloneEmbeddedRouteIdentityChanged,

    #[error("dynamic route authority requires a runtime-map publication capability")]
    DynamicRouteAuthorityRequiresRuntimeMapHandle,

    #[error("dynamic route authority for epoch {epoch} must have bounded validity")]
    DynamicRouteAuthorityUnboundedValidity { epoch: ClusterEpoch },

    #[error(
        "dynamic route authority epoch {authority} does not match local route-map epoch {local}"
    )]
    DynamicRouteAuthorityEpochMismatch {
        local: ClusterEpoch,
        authority: ClusterEpoch,
    },

    #[error(
        "dynamic route authority validity {authority:?} does not match local route-map validity {local:?}"
    )]
    DynamicRouteAuthorityValidityMismatch {
        local: RouteMapValidity,
        authority: RouteMapValidity,
    },

    #[error("dynamic route authority node set does not match the local route map")]
    DynamicRouteAuthorityNodeSetMismatch,

    #[error("dynamic route authority endpoint for node {id} does not match the local route map")]
    DynamicRouteAuthorityNodeEndpointMismatch { id: u32 },

    #[error("dynamic route authority current PG routes do not match the local route map")]
    DynamicRouteAuthorityPgRoutesMismatch,

    #[error("dynamic route authority historical PG routes do not match the local route map")]
    DynamicRouteAuthorityHistoricalPgRoutesMismatch,

    #[error("dynamic route authority historical epochs do not match the local route map")]
    DynamicRouteAuthorityHistoricalEpochsMismatch,

    #[error(
        "historical recovery runtime map node set {candidate:?} does not match current local node set {current:?}"
    )]
    HistoricalRecoveryNodeSetMismatch {
        current: Vec<u32>,
        candidate: Vec<u32>,
    },

    #[error("duplicate local node id {id}")]
    DuplicateNodeId { id: u32 },

    #[error("duplicate remote storage-node client node id {id}")]
    DuplicateRemoteStorageNodeClientNodeId { id: u32 },

    #[error("remote storage-node client node {id} is not present in the local cluster map")]
    RemoteStorageNodeClientNodeNotFound { id: u32 },

    #[error(
        "remote storage-node client node {id} endpoint does not match its authoritative runtime-map endpoint"
    )]
    RemoteStorageNodeClientEndpointAuthorityMismatch { id: u32 },

    #[error("runtime-map node {id} has no installed remote storage-node client")]
    RuntimeMapStorageNodeClientMissing { id: u32 },

    #[error("resolved storage RPC endpoints require authenticated client configuration")]
    ResolvedStorageRpcEndpointsRequireAuthentication,

    #[error("remote storage-node client socket path {path:?} must be absolute")]
    RemoteStorageNodeClientSocketPathNotAbsolute { path: PathBuf },

    #[error("remote storage-node client node {id} RPC admission limit must be > 0")]
    RemoteStorageNodeClientRpcAdmissionLimitZero { id: u32 },

    #[error("remote storage-node client node {id} RPC admission wait timeout must be > 0")]
    RemoteStorageNodeClientRpcAdmissionWaitTimeoutZero { id: u32 },

    #[error("remote storage-node client node {id} RPC control admission wait timeout must be > 0")]
    RemoteStorageNodeClientRpcControlAdmissionWaitTimeoutZero { id: u32 },

    #[error("duplicate remote shard client node id {id}")]
    DuplicateRemoteShardClientNodeId { id: u32 },

    #[error("remote shard client node {id} is not present in the local cluster map")]
    RemoteShardClientNodeNotFound { id: u32 },

    #[error("remote shard client socket path {path:?} must be absolute")]
    RemoteShardClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote metadata-command client node id {id}")]
    DuplicateRemoteMetadataCommandClientNodeId { id: u32 },

    #[error("remote metadata-command client node {id} is not present in the local cluster map")]
    RemoteMetadataCommandClientNodeNotFound { id: u32 },

    #[error("remote metadata-command client socket path {path:?} must be absolute")]
    RemoteMetadataCommandClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote bucket metadata client node id {id}")]
    DuplicateRemoteBucketMetadataClientNodeId { id: u32 },

    #[error("remote bucket metadata client node {id} is not present in the local cluster map")]
    RemoteBucketMetadataClientNodeNotFound { id: u32 },

    #[error("remote bucket metadata client socket path {path:?} must be absolute")]
    RemoteBucketMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error(
        "remote bucket metadata client node {id} socket path {bucket_metadata_socket_path:?} does not match remote bucket write reservation client socket path {bucket_write_reservation_socket_path:?}"
    )]
    RemoteBucketMetadataClientMismatchedBucketWriteReservationClient {
        id: u32,
        bucket_metadata_socket_path: PathBuf,
        bucket_write_reservation_socket_path: PathBuf,
    },

    #[error("duplicate remote bucket write reservation client node id {id}")]
    DuplicateRemoteBucketWriteReservationClientNodeId { id: u32 },

    #[error(
        "remote bucket write reservation client node {id} is not present in the local cluster map"
    )]
    RemoteBucketWriteReservationClientNodeNotFound { id: u32 },

    #[error("remote bucket write reservation client socket path {path:?} must be absolute")]
    RemoteBucketWriteReservationClientSocketPathNotAbsolute { path: PathBuf },

    #[error(
        "remote bucket write reservation client node {id} requires a matching remote bucket metadata client"
    )]
    RemoteBucketWriteReservationClientMissingBucketMetadataClient { id: u32 },

    #[error(
        "remote bucket write reservation client node {id} socket path {bucket_write_reservation_socket_path:?} does not match remote bucket metadata client socket path {bucket_metadata_socket_path:?}"
    )]
    RemoteBucketWriteReservationClientMismatchedBucketMetadataClient {
        id: u32,
        bucket_metadata_socket_path: PathBuf,
        bucket_write_reservation_socket_path: PathBuf,
    },

    #[error("duplicate remote object-generation metadata client node id {id}")]
    DuplicateRemoteObjectGenerationMetadataClientNodeId { id: u32 },

    #[error("remote object-generation metadata client node {id} is not present in the local cluster map")]
    RemoteObjectGenerationMetadataClientNodeNotFound { id: u32 },

    #[error("remote object-generation metadata client socket path {path:?} must be absolute")]
    RemoteObjectGenerationMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote object-version metadata client node id {id}")]
    DuplicateRemoteObjectVersionMetadataClientNodeId { id: u32 },

    #[error(
        "remote object-version metadata client node {id} is not present in the local cluster map"
    )]
    RemoteObjectVersionMetadataClientNodeNotFound { id: u32 },

    #[error("remote object-version metadata client socket path {path:?} must be absolute")]
    RemoteObjectVersionMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote direct PUT metadata client node id {id}")]
    DuplicateRemoteDirectPutMetadataClientNodeId { id: u32 },

    #[error("remote direct PUT metadata client node {id} is not present in the local cluster map")]
    RemoteDirectPutMetadataClientNodeNotFound { id: u32 },

    #[error("remote direct PUT metadata client socket path {path:?} must be absolute")]
    RemoteDirectPutMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote object-listing metadata client node id {id}")]
    DuplicateRemoteObjectListingMetadataClientNodeId { id: u32 },

    #[error(
        "remote object-listing metadata client node {id} is not present in the local cluster map"
    )]
    RemoteObjectListingMetadataClientNodeNotFound { id: u32 },

    #[error("remote object-listing metadata client socket path {path:?} must be absolute")]
    RemoteObjectListingMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote object-mutation metadata client node id {id}")]
    DuplicateRemoteObjectMutationMetadataClientNodeId { id: u32 },

    #[error(
        "remote object-mutation metadata client node {id} is not present in the local cluster map"
    )]
    RemoteObjectMutationMetadataClientNodeNotFound { id: u32 },

    #[error("remote object-mutation metadata client socket path {path:?} must be absolute")]
    RemoteObjectMutationMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("duplicate remote object-read metadata client node id {id}")]
    DuplicateRemoteObjectReadMetadataClientNodeId { id: u32 },

    #[error(
        "remote object-read metadata client node {id} is not present in the local cluster map"
    )]
    RemoteObjectReadMetadataClientNodeNotFound { id: u32 },

    #[error("remote object-read metadata client socket path {path:?} must be absolute")]
    RemoteObjectReadMetadataClientSocketPathNotAbsolute { path: PathBuf },

    #[error("metadata primary node {id} is not present in the local cluster map")]
    MetadataPrimaryNotFound { id: u32 },

    #[error("local cluster map must contain at least one PG")]
    EmptyPgSet,

    #[error("duplicate PG id {pg_id}")]
    DuplicatePgId { pg_id: u32 },

    #[error("duplicate route for PG {pg_id}")]
    DuplicatePgRoute { pg_id: u32 },

    #[error("route for PG {pg_id} is not present in the configured PG set")]
    RoutePgNotConfigured { pg_id: u32 },

    #[error("configured PG {pg_id} has no route")]
    MissingPgRoute { pg_id: u32 },

    #[error(
        "route for PG {pg_id} has cluster epoch {route_epoch}, expected current cluster epoch {cluster_epoch}"
    )]
    RouteClusterEpochMismatch {
        pg_id: u32,
        route_epoch: ClusterEpoch,
        cluster_epoch: ClusterEpoch,
    },

    #[error("route for PG {pg_id} primary node {primary_node_id} is not in its acting set")]
    RoutePrimaryNotInActingSet { pg_id: u32, primary_node_id: u32 },

    #[error("route for PG {pg_id} acting set references unknown local node {node_id}")]
    RouteActingSetNodeNotFound { pg_id: u32, node_id: u32 },

    #[error("invalid EC shape k={data_shards} m={parity_shards}: {reason}")]
    InvalidEcShape {
        data_shards: u8,
        parity_shards: u8,
        reason: String,
    },

    #[error(
        "local cluster with {node_count} active nodes cannot place EC shape k={data_shards} m={parity_shards}; at least {required_nodes} distinct nodes are required"
    )]
    UnplaceableEcShape {
        data_shards: u8,
        parity_shards: u8,
        required_nodes: usize,
        node_count: usize,
    },

    #[error("invalid local placement map: {reason}")]
    InvalidLocalPlacement { reason: String },

    #[error("shard index {shard_index} is outside EC shape k={data_shards} m={parity_shards}")]
    InvalidShardIndex {
        data_shards: u8,
        parity_shards: u8,
        shard_index: u8,
    },

    #[error(
        "payload placement for PG {pg_id} has cluster epoch {operation_epoch}, current cluster epoch is {current_epoch}"
    )]
    StalePayloadPlacement {
        pg_id: u32,
        operation_epoch: ClusterEpoch,
        current_epoch: ClusterEpoch,
    },

    #[error(
        "runtime route map for payload placement PG {pg_id} epoch {cluster_epoch} expired at {valid_until_ms}; current time is {now_ms}"
    )]
    RouteMapExpired {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        valid_until_ms: u64,
        now_ms: u64,
    },

    #[error("PG {pg_id} is not present in cluster epoch {cluster_epoch}")]
    PgNotFound {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
    },

    #[error("PG {pg_id} is {state} in cluster epoch {cluster_epoch}")]
    PgNotActive {
        pg_id: u32,
        cluster_epoch: ClusterEpoch,
        state: PgState,
    },

    #[error(
        "local node {duplicate_node_id} shares data directory {data_dir:?} with local node {first_node_id}"
    )]
    DuplicateDataDir {
        first_node_id: u32,
        duplicate_node_id: u32,
        data_dir: PathBuf,
    },

    #[error("failed to open local node {node_id}: {failure}")]
    OpenLocalNode { node_id: u32, failure: StoreFailure },
}

impl ClusterBuildError {
    pub(crate) fn open_local_node(node_id: u32, error: StoreError) -> Self {
        Self::OpenLocalNode {
            node_id,
            failure: error.into(),
        }
    }

    #[cfg(test)]
    pub(crate) fn open_local_node_store_error(&self) -> Option<(u32, &StoreError)> {
        match self {
            Self::OpenLocalNode { node_id, failure } => failure
                .retained_store_error()
                .map(|error| (*node_id, error)),
            _ => None,
        }
    }
}

/// Metadata-level errors (object records, bucket operations).
#[derive(Debug, thiserror::Error)]
pub(crate) enum MetadataError {
    #[error("bucket not found: {name}")]
    BucketNotFound { name: crate::types::BucketName },

    #[error("invalid bucket name: {reason}")]
    InvalidBucketName { reason: String },

    #[error("bucket already exists")]
    BucketAlreadyExists,

    #[error("bucket not empty")]
    BucketNotEmpty,

    #[error("bucket is not finalized for delete: state {state:?}")]
    BucketNotFinalizedForDelete { state: crate::types::BucketState },

    #[error("bucket write reservations are draining")]
    BucketWriteDraining,

    #[error("bucket write reservation conflict: {reservation_id}")]
    BucketWriteReservationConflict { reservation_id: String },

    #[error("bucket write reservation not found: {reservation_id}")]
    BucketWriteReservationNotFound { reservation_id: String },

    #[error("bucket write drain conflict: {drain_id}")]
    BucketWriteDrainConflict { drain_id: String },

    #[error("bucket write drain not found: {drain_id}")]
    BucketWriteDrainNotFound { drain_id: String },

    #[error("reclaim claim conflict: {claim_id}")]
    ReclaimClaimConflict { claim_id: String },

    #[error("reclaim claim not found: {claim_id}")]
    ReclaimClaimNotFound { claim_id: String },

    #[error("route effect fence rejected: {source}")]
    RouteEffectRejected {
        #[source]
        source: StoreError,
    },

    #[error("object not found")]
    ObjectNotFound,

    #[error("method not allowed on delete marker")]
    MethodNotAllowedOnDeleteMarker,

    #[error("invalid versioning transition from {from:?} to {to:?}")]
    InvalidVersioningTransition {
        from: crate::types::BucketVersioningState,
        to: crate::types::BucketVersioningState,
    },

    #[error("multipart upload not found: {upload_id}")]
    NoSuchUpload { upload_id: String },

    #[error("upload not in InProgress state (current: {state})")]
    #[cfg_attr(
        not(any(test, feature = "test-hooks")),
        expect(dead_code, reason = "direct upload-state mutation is test support")
    )]
    UploadNotInProgress { state: u8 },

    #[error("multipart part not found: upload={upload_id} part={part_number}")]
    PartNotFound { upload_id: String, part_number: u32 },

    #[error("stream session not found: {session_id}")]
    StreamSessionNotFound { session_id: String },

    #[error("stream session not in InProgress state (current: {state})")]
    StreamSessionNotInProgress { state: u8 },

    #[error("stream segment already exists at index {segment_index}")]
    StreamSegmentConflict { segment_index: u32 },

    #[error("object generation reservation not found: {reservation_id}")]
    ObjectGenerationReservationNotFound { reservation_id: String },

    #[error(
        "object generation reservation conflict: reservation {reservation_id} generation {generation_id}"
    )]
    ObjectGenerationReservationConflict {
        reservation_id: String,
        generation_id: u64,
    },

    #[error("object version reservation conflict: version {version_id}")]
    ObjectVersionReservationConflict { version_id: crate::types::VersionId },

    #[error(
        "stale bucket metadata command for {name} at execution generation {bucket_execution_generation}"
    )]
    StaleBucketMetadataCommand {
        name: crate::types::BucketName,
        bucket_execution_generation: u64,
    },

    #[error(
        "stale object write metadata command for {bucket}/{key} at write sequence {write_sequence}"
    )]
    StaleObjectWriteCommand {
        bucket: crate::types::BucketName,
        key: crate::types::ObjectKey,
        write_sequence: u64,
        generation_id: Option<u64>,
    },

    #[error("metadata invariant violation during {context}: {reason}")]
    InvariantViolation {
        context: &'static str,
        reason: String,
    },

    #[error("database error: {context}: {source}")]
    Db {
        context: &'static str,
        #[source]
        source: DatabaseError,
    },
}

impl MetadataError {
    /// Report whether this metadata failure represents command contention.
    ///
    /// This interpretation is storage-owned because the individual reservation,
    /// generation, and command variants are metadata implementation details.
    #[must_use]
    pub fn is_command_contention(&self) -> bool {
        match self {
            Self::BucketWriteReservationConflict { .. }
            | Self::BucketWriteReservationNotFound { .. }
            | Self::ObjectGenerationReservationConflict { .. }
            | Self::ObjectVersionReservationConflict { .. }
            | Self::StaleBucketMetadataCommand { .. }
            | Self::StaleObjectWriteCommand { .. } => true,
            Self::BucketNotFound { .. }
            | Self::InvalidBucketName { .. }
            | Self::BucketAlreadyExists
            | Self::BucketNotEmpty
            | Self::BucketNotFinalizedForDelete { .. }
            | Self::BucketWriteDraining
            | Self::BucketWriteDrainConflict { .. }
            | Self::BucketWriteDrainNotFound { .. }
            | Self::ReclaimClaimConflict { .. }
            | Self::ReclaimClaimNotFound { .. }
            | Self::RouteEffectRejected { .. }
            | Self::ObjectNotFound
            | Self::MethodNotAllowedOnDeleteMarker
            | Self::InvalidVersioningTransition { .. }
            | Self::NoSuchUpload { .. }
            | Self::UploadNotInProgress { .. }
            | Self::PartNotFound { .. }
            | Self::StreamSessionNotFound { .. }
            | Self::StreamSessionNotInProgress { .. }
            | Self::StreamSegmentConflict { .. }
            | Self::ObjectGenerationReservationNotFound { .. }
            | Self::InvariantViolation { .. }
            | Self::Db { .. } => false,
        }
    }
}

pub(crate) enum BucketSnapshotLoadError {
    Store(StoreError),
    Metadata(MetadataError),
}

/// Failure of a bucket subresource command. The tagging conflict is produced
/// only after storage compares two pending mutations for the same bucket.
pub(crate) enum BucketSubresourceActionFailure {
    Source(BucketSnapshotLoadError),
    ConflictingPendingTagging(crate::metadata_command::BucketTagConflictProof),
}

impl From<BucketSnapshotLoadError> for BucketSubresourceActionFailure {
    fn from(source: BucketSnapshotLoadError) -> Self {
        Self::Source(source)
    }
}

impl From<StoreError> for BucketSubresourceActionFailure {
    fn from(source: StoreError) -> Self {
        Self::Source(source.into())
    }
}

impl From<MetadataError> for BucketSubresourceActionFailure {
    fn from(source: MetadataError) -> Self {
        Self::Source(source.into())
    }
}

impl BucketSubresourceActionFailure {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn into_legacy_source_for_test(self) -> BucketSnapshotLoadError {
        match self {
            Self::Source(source) => source,
            Self::ConflictingPendingTagging(_) => StoreError::MetadataCommandContention {
                context: "conflicting pending bucket tagging mutation",
            }
            .into(),
        }
    }
}

impl BucketSnapshotLoadError {
    /// Return a bounded storage-owned label for operator diagnostics.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        match self {
            Self::Store(error) => OperationFailureDiagnosticCategory::from_store(error),
            Self::Metadata(error) => OperationFailureDiagnosticCategory::from_metadata(error),
        }
        .cause_label()
    }
}

impl From<StoreError> for BucketSnapshotLoadError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<MetadataError> for BucketSnapshotLoadError {
    fn from(error: MetadataError) -> Self {
        Self::Metadata(error)
    }
}

impl std::fmt::Debug for BucketSnapshotLoadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketSnapshotLoadError")
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for BucketSnapshotLoadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("bucket snapshot load failed")
    }
}

impl std::error::Error for BucketSnapshotLoadError {}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PgMetadataTransferError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Apply(#[from] BucketSnapshotLoadError),
    #[error("PG metadata transfer reconstruction failed: {message}")]
    Reconstruction { message: String },
    #[error("PG peering node {node_id:?} still has a pending metadata command")]
    PendingMetadataCommand { node_id: crate::NodeId },
    #[error(
        "PG peering node {node_id:?} lacks predecessor evidence for terminal pending command {log_index} on PG {pg_id}"
    )]
    TerminalPendingDispositionUnconfirmed {
        node_id: crate::NodeId,
        pg_id: crate::types::PgId,
        log_index: u64,
    },
    #[error("PG metadata transfer route changed during reconstruction: {message}")]
    RouteRefreshRequired { message: String },
}

impl PgMetadataTransferError {
    pub(crate) fn reconstruction(error: crate::peering::PgPeeringReconstructionError) -> Self {
        let error = match error {
            crate::peering::PgPeeringReconstructionError::PendingMetadataCommand { node_id } => {
                return Self::PendingMetadataCommand { node_id };
            }
            crate::peering::PgPeeringReconstructionError::TerminalPendingDispositionUnconfirmed {
                node_id,
                pg_id,
                log_index,
                ..
            } => {
                return Self::TerminalPendingDispositionUnconfirmed {
                    node_id,
                    pg_id,
                    log_index,
                };
            }
            error => error,
        };
        let route_refresh_required = matches!(
            error,
            crate::peering::PgPeeringReconstructionError::StaleReplicaEpoch { .. }
        );
        let message = error.to_string();
        if route_refresh_required {
            Self::RouteRefreshRequired { message }
        } else {
            Self::Reconstruction { message }
        }
    }

    /// Report whether retrying this transfer requires a fresh authoritative
    /// route. This policy is storage-owned because it depends on private local,
    /// RPC, reconstruction, and nested apply failure representations.
    #[must_use]
    pub(crate) fn requires_route_refresh_retry(&self) -> bool {
        match self {
            Self::Store(error) => store_error_requires_metadata_transfer_route_refresh(error),
            Self::Apply(BucketSnapshotLoadError::Store(error)) => {
                store_error_requires_metadata_transfer_route_refresh(error)
            }
            Self::Apply(BucketSnapshotLoadError::Metadata(_)) | Self::Reconstruction { .. } => {
                false
            }
            Self::PendingMetadataCommand { .. }
            | Self::TerminalPendingDispositionUnconfirmed { .. } => false,
            Self::RouteRefreshRequired { .. } => true,
        }
    }

    /// Report a safe transient import blocker that must be resolved by the
    /// normal metadata-command recovery path before import retries.
    #[must_use]
    pub(crate) fn is_transient_import_blocker(&self) -> bool {
        matches!(
            self,
            Self::PendingMetadataCommand { .. }
                | Self::TerminalPendingDispositionUnconfirmed { .. }
        )
    }
}

fn store_error_requires_metadata_transfer_route_refresh(error: &StoreError) -> bool {
    if error
        .storage_node_failure_class()
        .is_some_and(storage_node_failure_requires_metadata_transfer_route_refresh)
    {
        return true;
    }
    match error {
        StoreError::RouteMapExpired { .. }
        | StoreError::StaleMetadataOperation { .. }
        | StoreError::StaleMetadataRoute { .. }
        | StoreError::StaleMetadataReadProof { .. }
        | StoreError::StaleShardLocation { .. } => true,
        StoreError::ShardStore { source, .. } => {
            store_error_requires_metadata_transfer_route_refresh(source)
        }
        _ => false,
    }
}

fn storage_node_failure_requires_metadata_transfer_route_refresh(
    failure: StorageNodeFailureClass,
) -> bool {
    match failure {
        StorageNodeFailureClass::ShardLocationStale
        | StorageNodeFailureClass::MetadataCommandContention
        | StorageNodeFailureClass::MetadataTransferHistoricalRouteActive
        | StorageNodeFailureClass::TransportInterrupted => true,
        StorageNodeFailureClass::PgRouteUnavailable => false,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MetadataFailureDiagnosticCategory {
    BucketWriteDraining,
    BucketWriteReservationConflict,
    BucketWriteDrainConflict,
    ReclaimClaimConflict,
    ObjectGenerationReservationConflict,
    ObjectVersionReservationConflict,
    StaleBucketCommand,
    StaleObjectCommand,
    Database,
    Other,
}

impl MetadataFailureDiagnosticCategory {
    fn from_error(error: &MetadataError) -> Self {
        match error {
            MetadataError::BucketWriteDraining => Self::BucketWriteDraining,
            MetadataError::BucketWriteReservationConflict { .. } => {
                Self::BucketWriteReservationConflict
            }
            MetadataError::BucketWriteDrainConflict { .. } => Self::BucketWriteDrainConflict,
            MetadataError::ReclaimClaimConflict { .. } => Self::ReclaimClaimConflict,
            MetadataError::ObjectGenerationReservationConflict { .. } => {
                Self::ObjectGenerationReservationConflict
            }
            MetadataError::ObjectVersionReservationConflict { .. } => {
                Self::ObjectVersionReservationConflict
            }
            MetadataError::StaleBucketMetadataCommand { .. } => Self::StaleBucketCommand,
            MetadataError::StaleObjectWriteCommand { .. } => Self::StaleObjectCommand,
            MetadataError::Db { .. } => Self::Database,
            MetadataError::BucketNotFound { .. }
            | MetadataError::InvalidBucketName { .. }
            | MetadataError::BucketAlreadyExists
            | MetadataError::BucketNotEmpty
            | MetadataError::BucketNotFinalizedForDelete { .. }
            | MetadataError::BucketWriteReservationNotFound { .. }
            | MetadataError::BucketWriteDrainNotFound { .. }
            | MetadataError::ReclaimClaimNotFound { .. }
            | MetadataError::RouteEffectRejected { .. }
            | MetadataError::ObjectNotFound
            | MetadataError::MethodNotAllowedOnDeleteMarker
            | MetadataError::InvalidVersioningTransition { .. }
            | MetadataError::NoSuchUpload { .. }
            | MetadataError::UploadNotInProgress { .. }
            | MetadataError::PartNotFound { .. }
            | MetadataError::StreamSessionNotFound { .. }
            | MetadataError::StreamSessionNotInProgress { .. }
            | MetadataError::StreamSegmentConflict { .. }
            | MetadataError::ObjectGenerationReservationNotFound { .. }
            | MetadataError::InvariantViolation { .. } => Self::Other,
        }
    }

    const fn cause_label(self) -> &'static str {
        match self {
            Self::BucketWriteDraining => "bucket_write_draining",
            Self::BucketWriteReservationConflict => "bucket_write_reservation_conflict",
            Self::BucketWriteDrainConflict => "bucket_write_drain_conflict",
            Self::ReclaimClaimConflict => "reclaim_claim_conflict",
            Self::ObjectGenerationReservationConflict => "object_generation_reservation_conflict",
            Self::ObjectVersionReservationConflict => "object_version_reservation_conflict",
            Self::StaleBucketCommand => "stale_bucket_metadata_command",
            Self::StaleObjectCommand => "stale_object_write_command",
            Self::Database => "metadata_db_error",
            Self::Other => "metadata_failure",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OperationFailureDiagnosticCategory {
    Store(StoreFailureDiagnosticCategory),
    Metadata(MetadataFailureDiagnosticCategory),
    ConflictingPendingBucketTagging,
}

impl OperationFailureDiagnosticCategory {
    fn from_store(error: &StoreError) -> Self {
        Self::Store(error.failure_diagnostic_category())
    }

    fn from_metadata(error: &MetadataError) -> Self {
        Self::Metadata(MetadataFailureDiagnosticCategory::from_error(error))
    }

    const fn cause_label(self) -> &'static str {
        match self {
            Self::Store(category) => category.cause_label(),
            Self::Metadata(category) => category.cause_label(),
            Self::ConflictingPendingBucketTagging => "conflicting_pending_bucket_tagging",
        }
    }
}

pub(crate) enum BucketWriteDrainError {
    Store(StoreError),
    Metadata(MetadataError),
    BucketDeleteFinalizeBackpressure,
}

impl BucketWriteDrainError {
    /// Return a bounded storage-owned label for operator diagnostics.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        match self {
            Self::Store(error) => OperationFailureDiagnosticCategory::from_store(error),
            Self::Metadata(error) => OperationFailureDiagnosticCategory::from_metadata(error),
            Self::BucketDeleteFinalizeBackpressure => OperationFailureDiagnosticCategory::Store(
                StoreFailureDiagnosticCategory::ResourceExhausted,
            ),
        }
        .cause_label()
    }
}

impl From<StoreError> for BucketWriteDrainError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<MetadataError> for BucketWriteDrainError {
    fn from(error: MetadataError) -> Self {
        Self::Metadata(error)
    }
}

impl std::fmt::Debug for BucketWriteDrainError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketWriteDrainError")
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for BucketWriteDrainError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("bucket write drain failed")
    }
}

impl std::error::Error for BucketWriteDrainError {}

/// Logical response policy for a failed bucket-snapshot operation.
///
/// Metadata-command contention remains distinct because callers select either
/// `SlowDown` or `OperationAborted` according to the S3 operation. Physical
/// storage, database, routing, command-log, and RPC representations are not
/// exposed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BucketSnapshotLoadFailureKind {
    SlowDown,
    MetadataCommandContention,
    ConflictingPendingTagging,
    BucketNotEmpty,
    BucketNotFound {
        name: BucketName,
    },
    NoSuchUpload {
        upload_id: String,
    },
    InvalidVersioningTransition {
        from: crate::types::BucketVersioningState,
        to: crate::types::BucketVersioningState,
    },
    InternalError,
}

/// Opaque failure returned by public bucket-snapshot operations.
///
/// Callers may select an S3 response from [`Self::into_kind`] and emit the
/// bounded owner-provided diagnostic label. The concrete storage error is
/// classified and discarded before this value crosses the crate boundary.
pub struct BucketSnapshotLoadFailure {
    kind: BucketSnapshotLoadFailureKind,
    diagnostic_category: OperationFailureDiagnosticCategory,
    cause: StorageExecutionCause,
    publication: PutPublicationKnowledge,
}

impl BucketSnapshotLoadFailure {
    pub(crate) fn from_action_failure(error: BucketSubresourceActionFailure) -> Self {
        match error {
            BucketSubresourceActionFailure::Source(source) => source.into(),
            BucketSubresourceActionFailure::ConflictingPendingTagging(_) => Self {
                kind: BucketSnapshotLoadFailureKind::ConflictingPendingTagging,
                diagnostic_category:
                    OperationFailureDiagnosticCategory::ConflictingPendingBucketTagging,
                cause: StorageExecutionCause::Unclassified,
                publication: PutPublicationKnowledge::PublicationExcluded,
            },
        }
    }

    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub fn kind(&self) -> &BucketSnapshotLoadFailureKind {
        &self.kind
    }

    #[must_use]
    pub fn into_kind(self) -> BucketSnapshotLoadFailureKind {
        self.kind
    }

    /// Return a bounded storage-owned label for operator diagnostics.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn for_test(kind: BucketSnapshotLoadFailureKind) -> Self {
        Self {
            kind,
            cause: StorageExecutionCause::Unclassified,
            publication: PutPublicationKnowledge::Unspecified,
            diagnostic_category: OperationFailureDiagnosticCategory::Metadata(
                MetadataFailureDiagnosticCategory::Other,
            ),
        }
    }
}

impl From<BucketSnapshotLoadError> for BucketSnapshotLoadFailure {
    fn from(error: BucketSnapshotLoadError) -> Self {
        let (cause, publication) = match &error {
            BucketSnapshotLoadError::Store(source)
            | BucketSnapshotLoadError::Metadata(MetadataError::RouteEffectRejected { source }) => (
                semantic::store_cause(source),
                store_publication_knowledge(source),
            ),
            BucketSnapshotLoadError::Metadata(_) => (
                StorageExecutionCause::Unclassified,
                PutPublicationKnowledge::Unspecified,
            ),
        };
        let diagnostic_category = match &error {
            BucketSnapshotLoadError::Store(error) => {
                OperationFailureDiagnosticCategory::from_store(error)
            }
            BucketSnapshotLoadError::Metadata(error) => {
                OperationFailureDiagnosticCategory::from_metadata(error)
            }
        };
        let kind = match error {
            BucketSnapshotLoadError::Store(error) => match error.operation_failure_class() {
                StoreOperationFailureClass::ResourceExhausted
                | StoreOperationFailureClass::RetryableConvergence => {
                    BucketSnapshotLoadFailureKind::SlowDown
                }
                StoreOperationFailureClass::MetadataCommandContention => {
                    BucketSnapshotLoadFailureKind::MetadataCommandContention
                }
                StoreOperationFailureClass::Other => BucketSnapshotLoadFailureKind::InternalError,
            },
            BucketSnapshotLoadError::Metadata(error) if error.is_command_contention() => {
                BucketSnapshotLoadFailureKind::MetadataCommandContention
            }
            BucketSnapshotLoadError::Metadata(MetadataError::BucketNotEmpty) => {
                BucketSnapshotLoadFailureKind::BucketNotEmpty
            }
            BucketSnapshotLoadError::Metadata(MetadataError::BucketNotFound { name }) => {
                BucketSnapshotLoadFailureKind::BucketNotFound { name }
            }
            BucketSnapshotLoadError::Metadata(MetadataError::NoSuchUpload { upload_id }) => {
                BucketSnapshotLoadFailureKind::NoSuchUpload { upload_id }
            }
            BucketSnapshotLoadError::Metadata(MetadataError::InvalidVersioningTransition {
                from,
                to,
            }) => BucketSnapshotLoadFailureKind::InvalidVersioningTransition { from, to },
            BucketSnapshotLoadError::Metadata(_) => BucketSnapshotLoadFailureKind::InternalError,
        };
        Self {
            kind,
            diagnostic_category,
            cause,
            publication,
        }
    }
}

impl std::fmt::Debug for BucketSnapshotLoadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketSnapshotLoadFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_category.cause_label())
            .finish()
    }
}

impl std::fmt::Display for BucketSnapshotLoadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("bucket snapshot load failed")
    }
}

impl std::error::Error for BucketSnapshotLoadFailure {}

/// Logical response policy for a failed bucket-write drain operation.
///
/// This deliberately omits database, PG, route, command-log, RPC, and I/O
/// representations. Adding an internal [`BucketWriteDrainError`] case requires
/// an explicit decision in its conversion to [`BucketWriteDrainFailure`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BucketWriteDrainFailureKind {
    OperationAborted,
    SlowDown,
    BucketNotEmpty,
    BucketNotFound { name: BucketName },
    InternalError,
}

/// Opaque failure returned by public bucket-write drain operations.
///
/// Callers may select an S3 response from [`Self::into_kind`] and may emit the
/// bounded owner-provided diagnostic label. The underlying storage error is
/// classified and discarded before this value crosses the crate boundary.
pub struct BucketWriteDrainFailure {
    kind: BucketWriteDrainFailureKind,
    diagnostic_category: OperationFailureDiagnosticCategory,
}

impl BucketWriteDrainFailure {
    #[must_use]
    pub fn kind(&self) -> &BucketWriteDrainFailureKind {
        &self.kind
    }

    #[must_use]
    pub fn into_kind(self) -> BucketWriteDrainFailureKind {
        self.kind
    }

    /// Return a bounded storage-owned label for operator diagnostics.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn for_test(kind: BucketWriteDrainFailureKind) -> Self {
        Self {
            kind,
            diagnostic_category: OperationFailureDiagnosticCategory::Metadata(
                MetadataFailureDiagnosticCategory::Other,
            ),
        }
    }
}

impl From<BucketWriteDrainError> for BucketWriteDrainFailure {
    fn from(error: BucketWriteDrainError) -> Self {
        let diagnostic_category = match &error {
            BucketWriteDrainError::Store(error) => {
                OperationFailureDiagnosticCategory::from_store(error)
            }
            BucketWriteDrainError::Metadata(error) => {
                OperationFailureDiagnosticCategory::from_metadata(error)
            }
            BucketWriteDrainError::BucketDeleteFinalizeBackpressure => {
                OperationFailureDiagnosticCategory::Store(
                    StoreFailureDiagnosticCategory::ResourceExhausted,
                )
            }
        };
        let kind = match error {
            BucketWriteDrainError::Store(error) => match error.operation_failure_class() {
                StoreOperationFailureClass::MetadataCommandContention => {
                    BucketWriteDrainFailureKind::OperationAborted
                }
                StoreOperationFailureClass::ResourceExhausted
                | StoreOperationFailureClass::RetryableConvergence => {
                    BucketWriteDrainFailureKind::SlowDown
                }
                StoreOperationFailureClass::Other => BucketWriteDrainFailureKind::InternalError,
            },
            BucketWriteDrainError::Metadata(error) if error.is_command_contention() => {
                BucketWriteDrainFailureKind::OperationAborted
            }
            BucketWriteDrainError::Metadata(MetadataError::BucketNotEmpty) => {
                BucketWriteDrainFailureKind::BucketNotEmpty
            }
            BucketWriteDrainError::Metadata(MetadataError::BucketNotFound { name }) => {
                BucketWriteDrainFailureKind::BucketNotFound { name }
            }
            BucketWriteDrainError::Metadata(_) => BucketWriteDrainFailureKind::InternalError,
            BucketWriteDrainError::BucketDeleteFinalizeBackpressure => {
                BucketWriteDrainFailureKind::SlowDown
            }
        };
        Self {
            kind,
            diagnostic_category,
        }
    }
}

impl std::fmt::Debug for BucketWriteDrainFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketWriteDrainFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_category.cause_label())
            .finish()
    }
}

impl std::fmt::Display for BucketWriteDrainFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("bucket write drain failed")
    }
}

impl std::error::Error for BucketWriteDrainFailure {}

pub(crate) enum ObjectPgActionError {
    Store(StoreError),
    Metadata(MetadataError),
    InvalidRequest {
        reason: String,
    },
    StaleObjectReadSubject,
    StaleDirectPutCommitSnapshot,
    StaleStreamFinalizeSnapshot,
    SnapshotReinspectionConflict,
    /// A different PutObject for the exact subject was positively observed
    /// after this attempt evaluated its snapshot; our publication was excluded.
    ObservedPutMutationConflict {
        work_exhausted: bool,
    },
    StaleMultipartCompletionSnapshot,
    MultipartConditionalRequestConflict,
    MultipartPrepublicationBarrierExhausted,
    /// This request observed a command already handed to authorized recovery.
    /// Foreground drain loops may reobserve it within their existing work budget.
    MetadataCommandAwaitingAuthorizedRecovery,
    /// This request relinquished recovery after it could not safely continue.
    /// Foreground drain loops must not immediately reacquire the same work.
    MetadataCommandRecoveryTransferred,
}

impl ObjectPgActionError {
    #[must_use]
    pub(crate) fn publication_knowledge(&self) -> PutPublicationKnowledge {
        put_publication_knowledge(self)
    }

    #[must_use]
    pub(crate) fn is_operation_deadline_exhaustion(&self) -> bool {
        matches!(self, Self::Store(error) if error.is_operation_deadline_exhaustion())
    }

    /// Return a bounded storage-owned label for operator diagnostics.
    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        match self {
            Self::Store(error) => error.diagnostic_cause_label(),
            Self::Metadata(_) => "metadata_failure",
            Self::InvalidRequest { .. } => "invalid_request",
            Self::StaleObjectReadSubject => "stale_object_read_subject",
            Self::StaleDirectPutCommitSnapshot => "stale_direct_put_commit_snapshot",
            Self::StaleStreamFinalizeSnapshot => "stale_stream_finalize_snapshot",
            Self::SnapshotReinspectionConflict => "snapshot_reinspection_conflict",
            Self::ObservedPutMutationConflict { .. } => "observed_put_mutation_conflict",
            Self::StaleMultipartCompletionSnapshot => "stale_multipart_completion_snapshot",
            Self::MultipartConditionalRequestConflict => "multipart_conditional_request_conflict",
            Self::MultipartPrepublicationBarrierExhausted => {
                "multipart_prepublication_barrier_exhausted"
            }
            Self::MetadataCommandAwaitingAuthorizedRecovery => {
                "metadata_command_awaiting_authorized_recovery"
            }
            Self::MetadataCommandRecoveryTransferred => "metadata_command_recovery_transferred",
        }
    }

    /// Report whether the underlying object-PG operation encountered metadata
    /// command contention without exposing its storage representation.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn is_metadata_command_contention(&self) -> bool {
        match self {
            Self::Store(error) => {
                error.operation_failure_class()
                    == StoreOperationFailureClass::MetadataCommandContention
            }
            Self::Metadata(error) => error.is_command_contention(),
            Self::InvalidRequest { .. }
            | Self::StaleObjectReadSubject
            | Self::StaleDirectPutCommitSnapshot
            | Self::StaleStreamFinalizeSnapshot
            | Self::SnapshotReinspectionConflict
            | Self::ObservedPutMutationConflict { .. }
            | Self::StaleMultipartCompletionSnapshot
            | Self::MultipartConditionalRequestConflict
            | Self::MultipartPrepublicationBarrierExhausted
            | Self::MetadataCommandAwaitingAuthorizedRecovery
            | Self::MetadataCommandRecoveryTransferred => false,
        }
    }
}

impl From<StoreError> for ObjectPgActionError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<MetadataError> for ObjectPgActionError {
    fn from(error: MetadataError) -> Self {
        Self::Metadata(error)
    }
}

impl std::fmt::Debug for ObjectPgActionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObjectPgActionError")
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for ObjectPgActionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("object placement-group action failed")
    }
}

impl std::error::Error for ObjectPgActionError {}

/// Failure of one snapshot-sensitive object metadata action. Only the tagging
/// producer can establish the pending tag conflict; ordinary storage failures
/// retain their original cause and publication knowledge.
#[derive(Debug)]
pub(crate) enum ObjectMetadataActionFailure {
    Source(ObjectPgActionError),
    ConflictingPendingTagging(crate::metadata_command::ObjectTagConflictProof),
}

impl From<ObjectPgActionError> for ObjectMetadataActionFailure {
    fn from(source: ObjectPgActionError) -> Self {
        Self::Source(source)
    }
}

impl From<StoreError> for ObjectMetadataActionFailure {
    fn from(source: StoreError) -> Self {
        Self::Source(source.into())
    }
}

impl From<MetadataError> for ObjectMetadataActionFailure {
    fn from(source: MetadataError) -> Self {
        Self::Source(source.into())
    }
}

/// Exhaustive logical outcome of an object-read storage operation.
///
/// This deliberately omits PG, node, route, database, and command-log
/// representations. Callers must make an explicit protocol decision for every
/// outcome when this enum grows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectReadFailureKind {
    ObjectNotFound,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObjectOperationFailureDiagnosticCategory {
    Operation(OperationFailureDiagnosticCategory),
    ConflictingPendingTagging,
    InvalidRequest,
    StaleObjectReadSubject,
    StaleMultipartCompletionSnapshot,
    MultipartConditionalRequestConflict,
    SnapshotReinspectionConflict,
    ObservedPutMutationConflict,
    MultipartPrepublicationBarrierExhausted,
    MetadataCommandAwaitingAuthorizedRecovery,
    MetadataCommandRecoveryTransferred,
    UnexpectedObjectOperationOutcome,
}

impl ObjectOperationFailureDiagnosticCategory {
    const fn cause_label(self) -> &'static str {
        match self {
            Self::Operation(category) => category.cause_label(),
            Self::ConflictingPendingTagging => "conflicting_pending_object_tagging",
            Self::InvalidRequest => "invalid_request",
            Self::StaleObjectReadSubject => "stale_object_read_subject",
            Self::StaleMultipartCompletionSnapshot => "stale_multipart_completion_snapshot",
            Self::MultipartConditionalRequestConflict => "multipart_conditional_request_conflict",
            Self::SnapshotReinspectionConflict => "snapshot_reinspection_conflict",
            Self::ObservedPutMutationConflict => "observed_put_mutation_conflict",
            Self::MultipartPrepublicationBarrierExhausted => {
                "multipart_prepublication_barrier_exhausted"
            }
            Self::MetadataCommandAwaitingAuthorizedRecovery => {
                "metadata_command_awaiting_authorized_recovery"
            }
            Self::MetadataCommandRecoveryTransferred => "metadata_command_recovery_transferred",
            Self::UnexpectedObjectOperationOutcome => "unexpected_object_operation_outcome",
        }
    }
}

fn object_pg_action_diagnostic_category(
    error: &ObjectPgActionError,
) -> ObjectOperationFailureDiagnosticCategory {
    match error {
        ObjectPgActionError::Store(error) => ObjectOperationFailureDiagnosticCategory::Operation(
            OperationFailureDiagnosticCategory::from_store(error),
        ),
        ObjectPgActionError::Metadata(error) => {
            ObjectOperationFailureDiagnosticCategory::Operation(
                OperationFailureDiagnosticCategory::from_metadata(error),
            )
        }
        ObjectPgActionError::InvalidRequest { .. } => {
            ObjectOperationFailureDiagnosticCategory::InvalidRequest
        }
        ObjectPgActionError::StaleObjectReadSubject => {
            ObjectOperationFailureDiagnosticCategory::StaleObjectReadSubject
        }
        ObjectPgActionError::StaleMultipartCompletionSnapshot => {
            ObjectOperationFailureDiagnosticCategory::StaleMultipartCompletionSnapshot
        }
        ObjectPgActionError::MultipartConditionalRequestConflict => {
            ObjectOperationFailureDiagnosticCategory::MultipartConditionalRequestConflict
        }
        ObjectPgActionError::SnapshotReinspectionConflict => {
            ObjectOperationFailureDiagnosticCategory::SnapshotReinspectionConflict
        }
        ObjectPgActionError::ObservedPutMutationConflict { .. } => {
            ObjectOperationFailureDiagnosticCategory::ObservedPutMutationConflict
        }
        ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
            ObjectOperationFailureDiagnosticCategory::MultipartPrepublicationBarrierExhausted
        }
        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery => {
            ObjectOperationFailureDiagnosticCategory::MetadataCommandAwaitingAuthorizedRecovery
        }
        ObjectPgActionError::MetadataCommandRecoveryTransferred => {
            ObjectOperationFailureDiagnosticCategory::MetadataCommandRecoveryTransferred
        }
        ObjectPgActionError::StaleDirectPutCommitSnapshot
        | ObjectPgActionError::StaleStreamFinalizeSnapshot => {
            ObjectOperationFailureDiagnosticCategory::UnexpectedObjectOperationOutcome
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObjectOperationFailureKind {
    ObjectNotFound,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Original observation retained when an owning retry budget, not the
/// observation's broad category, establishes pressure. Formatting stays opaque.
pub struct MetadataRetryObservation {
    source: ObjectPgActionError,
}
impl MetadataRetryObservation {
    pub(crate) fn new(source: ObjectPgActionError) -> Self {
        Self { source }
    }
    fn diagnostic_cause_label(&self) -> &'static str {
        self.source.diagnostic_cause_label()
    }
}
impl std::fmt::Debug for MetadataRetryObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("MetadataRetryObservation")
            .field(&self.diagnostic_cause_label())
            .finish()
    }
}
impl std::fmt::Display for MetadataRetryObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage retry observation failed")
    }
}
impl std::error::Error for MetadataRetryObservation {}

fn classify_object_pg_action(
    error: ObjectPgActionError,
) -> (
    ObjectOperationFailureKind,
    ObjectOperationFailureDiagnosticCategory,
) {
    classify_object_pg_action_ref(&error)
}
fn classify_object_pg_action_ref(
    error: &ObjectPgActionError,
) -> (
    ObjectOperationFailureKind,
    ObjectOperationFailureDiagnosticCategory,
) {
    let diagnostic_category = object_pg_action_diagnostic_category(error);
    let kind = match error {
        ObjectPgActionError::Store(error) => match error.operation_failure_class() {
            StoreOperationFailureClass::ResourceExhausted => {
                ObjectOperationFailureKind::ResourceExhausted
            }
            StoreOperationFailureClass::MetadataCommandContention => {
                ObjectOperationFailureKind::MetadataCommandContention
            }
            StoreOperationFailureClass::RetryableConvergence => {
                ObjectOperationFailureKind::RetryableConvergence
            }
            StoreOperationFailureClass::Other => ObjectOperationFailureKind::InternalError,
        },
        ObjectPgActionError::Metadata(MetadataError::ObjectNotFound) => {
            ObjectOperationFailureKind::ObjectNotFound
        }
        ObjectPgActionError::Metadata(error) if error.is_command_contention() => {
            ObjectOperationFailureKind::MetadataCommandContention
        }
        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
        | ObjectPgActionError::MetadataCommandRecoveryTransferred => {
            ObjectOperationFailureKind::MetadataCommandContention
        }
        ObjectPgActionError::Metadata(_)
        | ObjectPgActionError::InvalidRequest { .. }
        | ObjectPgActionError::StaleObjectReadSubject
        | ObjectPgActionError::StaleDirectPutCommitSnapshot
        | ObjectPgActionError::StaleStreamFinalizeSnapshot
        | ObjectPgActionError::SnapshotReinspectionConflict
        | ObjectPgActionError::ObservedPutMutationConflict { .. }
        | ObjectPgActionError::StaleMultipartCompletionSnapshot
        | ObjectPgActionError::MultipartConditionalRequestConflict
        | ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
            ObjectOperationFailureKind::InternalError
        }
    };
    (kind, diagnostic_category)
}

/// Opaque failure returned by public object-read capabilities.
///
/// The semantic kind is sufficient for request translation. The diagnostic
/// category is retained and rendered only as a bounded storage-owned label;
/// public formatting and the error chain never expose the underlying storage
/// implementation error.
pub struct ObjectReadFailure {
    kind: ObjectReadFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
    cause: StorageExecutionCause,
    publication: PutPublicationKnowledge,
}

impl ObjectReadFailure {
    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub const fn kind(&self) -> ObjectReadFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let cause = semantic::object_cause(&error);
        let publication = put_publication_knowledge(&error);
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ObjectNotFound => ObjectReadFailureKind::ObjectNotFound,
            ObjectOperationFailureKind::ResourceExhausted => {
                ObjectReadFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                ObjectReadFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                ObjectReadFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::InternalError => ObjectReadFailureKind::InternalError,
        };
        Self {
            kind,
            diagnostic_category,
            cause,
            publication,
        }
    }

    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: ObjectReadFailureKind) -> Self {
        let diagnostic_category = match kind {
            ObjectReadFailureKind::ObjectNotFound => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::Metadata(
                        MetadataFailureDiagnosticCategory::Other,
                    ),
                )
            }
            ObjectReadFailureKind::ResourceExhausted => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::Store(
                        StoreFailureDiagnosticCategory::ResourceExhausted,
                    ),
                )
            }
            ObjectReadFailureKind::MetadataCommandContention => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::Metadata(
                        MetadataFailureDiagnosticCategory::ObjectGenerationReservationConflict,
                    ),
                )
            }
            ObjectReadFailureKind::RetryableConvergence => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::Store(
                        StoreFailureDiagnosticCategory::Topology,
                    ),
                )
            }
            ObjectReadFailureKind::InternalError => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::Store(
                        StoreFailureDiagnosticCategory::InternalInvariant,
                    ),
                )
            }
        };
        Self {
            kind,
            diagnostic_category,
            cause: StorageExecutionCause::Unclassified,
            publication: PutPublicationKnowledge::Unspecified,
        }
    }
}

impl std::fmt::Debug for ObjectReadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObjectReadFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for ObjectReadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("object read failed")
    }
}

impl std::error::Error for ObjectReadFailure {}

/// Exhaustive logical outcome of an admitted account-wide bucket listing.
///
/// The bucket-PG fan-out, route state, database errors, and RPC details remain
/// private to storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BucketListingFailureKind {
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by admitted bucket-listing capabilities.
pub struct BucketListingFailure {
    kind: BucketListingFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl BucketListingFailure {
    #[must_use]
    pub const fn kind(&self) -> BucketListingFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ResourceExhausted => {
                BucketListingFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                BucketListingFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                BucketListingFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::ObjectNotFound
            | ObjectOperationFailureKind::InternalError => BucketListingFailureKind::InternalError,
        };
        Self {
            kind,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: BucketListingFailureKind) -> Self {
        let listing_kind = match kind {
            BucketListingFailureKind::ResourceExhausted => {
                ObjectMetadataListingFailureKind::ResourceExhausted
            }
            BucketListingFailureKind::MetadataCommandContention => {
                ObjectMetadataListingFailureKind::MetadataCommandContention
            }
            BucketListingFailureKind::RetryableConvergence => {
                ObjectMetadataListingFailureKind::RetryableConvergence
            }
            BucketListingFailureKind::InternalError => {
                ObjectMetadataListingFailureKind::InternalError
            }
        };
        let failure = ObjectMetadataListingFailure::for_test(listing_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for BucketListingFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BucketListingFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for BucketListingFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("bucket listing failed")
    }
}

impl std::error::Error for BucketListingFailure {}

/// Exhaustive logical outcome of an admitted bucket-wide object-metadata scan.
///
/// Object, version, and multipart-upload listings share this failure contract.
/// The scan's PG fan-out, route state, database errors, and RPC details remain
/// private to storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectMetadataListingFailureKind {
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by admitted object-metadata listing capabilities.
pub struct ObjectMetadataListingFailure {
    kind: ObjectMetadataListingFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl ObjectMetadataListingFailure {
    #[must_use]
    pub const fn kind(&self) -> ObjectMetadataListingFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ResourceExhausted => {
                ObjectMetadataListingFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                ObjectMetadataListingFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                ObjectMetadataListingFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::ObjectNotFound
            | ObjectOperationFailureKind::InternalError => {
                ObjectMetadataListingFailureKind::InternalError
            }
        };
        Self {
            kind,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: ObjectMetadataListingFailureKind) -> Self {
        let read_kind = match kind {
            ObjectMetadataListingFailureKind::ResourceExhausted => {
                ObjectReadFailureKind::ResourceExhausted
            }
            ObjectMetadataListingFailureKind::MetadataCommandContention => {
                ObjectReadFailureKind::MetadataCommandContention
            }
            ObjectMetadataListingFailureKind::RetryableConvergence => {
                ObjectReadFailureKind::RetryableConvergence
            }
            ObjectMetadataListingFailureKind::InternalError => ObjectReadFailureKind::InternalError,
        };
        let failure = ObjectReadFailure::for_test(read_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for ObjectMetadataListingFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObjectMetadataListingFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for ObjectMetadataListingFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("object metadata listing failed")
    }
}

impl std::error::Error for ObjectMetadataListingFailure {}

/// Exhaustive logical outcome of lifecycle-maintenance coordination and scans.
///
/// Claim storage, bucket/object PG fan-out, routing, database, command-log, and
/// RPC representations remain private to storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleMaintenanceFailureKind {
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by lifecycle-maintenance capabilities.
pub struct LifecycleMaintenanceFailure {
    kind: LifecycleMaintenanceFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl LifecycleMaintenanceFailure {
    #[must_use]
    pub const fn kind(&self) -> LifecycleMaintenanceFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ResourceExhausted => {
                LifecycleMaintenanceFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                LifecycleMaintenanceFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                LifecycleMaintenanceFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::ObjectNotFound
            | ObjectOperationFailureKind::InternalError => {
                LifecycleMaintenanceFailureKind::InternalError
            }
        };
        Self {
            kind,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: LifecycleMaintenanceFailureKind) -> Self {
        let listing_kind = match kind {
            LifecycleMaintenanceFailureKind::ResourceExhausted => {
                ObjectMetadataListingFailureKind::ResourceExhausted
            }
            LifecycleMaintenanceFailureKind::MetadataCommandContention => {
                ObjectMetadataListingFailureKind::MetadataCommandContention
            }
            LifecycleMaintenanceFailureKind::RetryableConvergence => {
                ObjectMetadataListingFailureKind::RetryableConvergence
            }
            LifecycleMaintenanceFailureKind::InternalError => {
                ObjectMetadataListingFailureKind::InternalError
            }
        };
        let failure = ObjectMetadataListingFailure::for_test(listing_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for LifecycleMaintenanceFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LifecycleMaintenanceFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for LifecycleMaintenanceFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("lifecycle maintenance failed")
    }
}

impl std::error::Error for LifecycleMaintenanceFailure {}

/// Exhaustive logical outcome of lifecycle mutation publication and recovery.
///
/// The policy callback remains a separate nested result so its higher-layer
/// error is preserved unchanged. Command ownership, routing, database, and RPC
/// representations remain private to storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleMutationFailureKind {
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by lifecycle mutation capabilities.
pub struct LifecycleMutationFailure {
    kind: LifecycleMutationFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl LifecycleMutationFailure {
    #[must_use]
    pub const fn kind(&self) -> LifecycleMutationFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ResourceExhausted => {
                LifecycleMutationFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                LifecycleMutationFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                LifecycleMutationFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::ObjectNotFound
            | ObjectOperationFailureKind::InternalError => {
                LifecycleMutationFailureKind::InternalError
            }
        };
        Self {
            kind,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: LifecycleMutationFailureKind) -> Self {
        let maintenance_kind = match kind {
            LifecycleMutationFailureKind::ResourceExhausted => {
                LifecycleMaintenanceFailureKind::ResourceExhausted
            }
            LifecycleMutationFailureKind::MetadataCommandContention => {
                LifecycleMaintenanceFailureKind::MetadataCommandContention
            }
            LifecycleMutationFailureKind::RetryableConvergence => {
                LifecycleMaintenanceFailureKind::RetryableConvergence
            }
            LifecycleMutationFailureKind::InternalError => {
                LifecycleMaintenanceFailureKind::InternalError
            }
        };
        let failure = LifecycleMaintenanceFailure::for_test(maintenance_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for LifecycleMutationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LifecycleMutationFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for LifecycleMutationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("lifecycle mutation failed")
    }
}

impl std::error::Error for LifecycleMutationFailure {}

/// Exhaustive logical outcome of an object-metadata mutation.
///
/// This deliberately omits PG, node, route, database, command-log, and RPC
/// representations. Callers may select operation-specific S3 responses for
/// absence and contention, but cannot inspect the storage implementation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectMetadataMutationFailureKind {
    ObjectNotFound,
    ResourceExhausted,
    MetadataCommandContention,
    ConflictingPendingTagging,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by public object-metadata mutation capabilities.
///
/// The semantic kind is sufficient for request translation. The diagnostic
/// category is retained and rendered only as a bounded storage-owned label;
/// public formatting and the error chain never expose the underlying storage
/// implementation error.
pub struct ObjectMetadataMutationFailure {
    kind: ObjectMetadataMutationFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
    cause: StorageExecutionCause,
    publication: PutPublicationKnowledge,
}

impl ObjectMetadataMutationFailure {
    pub(crate) fn from_action_failure(error: ObjectMetadataActionFailure) -> Self {
        match error {
            ObjectMetadataActionFailure::Source(source) => Self::from_object_pg_action(source),
            ObjectMetadataActionFailure::ConflictingPendingTagging(_) => Self {
                kind: ObjectMetadataMutationFailureKind::ConflictingPendingTagging,
                diagnostic_category:
                    ObjectOperationFailureDiagnosticCategory::ConflictingPendingTagging,
                cause: StorageExecutionCause::Unclassified,
                publication: PutPublicationKnowledge::PublicationExcluded,
            },
        }
    }

    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub const fn kind(&self) -> ObjectMetadataMutationFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let cause = semantic::object_cause(&error);
        let publication = put_publication_knowledge(&error);
        let (operation_kind, diagnostic_category) = classify_object_pg_action(error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ObjectNotFound => {
                ObjectMetadataMutationFailureKind::ObjectNotFound
            }
            ObjectOperationFailureKind::ResourceExhausted => {
                ObjectMetadataMutationFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                ObjectMetadataMutationFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                ObjectMetadataMutationFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::InternalError => {
                ObjectMetadataMutationFailureKind::InternalError
            }
        };
        Self {
            kind,
            diagnostic_category,
            cause,
            publication,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: ObjectMetadataMutationFailureKind) -> Self {
        let read_kind = match kind {
            ObjectMetadataMutationFailureKind::ObjectNotFound => {
                ObjectReadFailureKind::ObjectNotFound
            }
            ObjectMetadataMutationFailureKind::ResourceExhausted => {
                ObjectReadFailureKind::ResourceExhausted
            }
            ObjectMetadataMutationFailureKind::MetadataCommandContention => {
                ObjectReadFailureKind::MetadataCommandContention
            }
            ObjectMetadataMutationFailureKind::ConflictingPendingTagging => {
                ObjectReadFailureKind::InternalError
            }
            ObjectMetadataMutationFailureKind::RetryableConvergence => {
                ObjectReadFailureKind::RetryableConvergence
            }
            ObjectMetadataMutationFailureKind::InternalError => {
                ObjectReadFailureKind::InternalError
            }
        };
        let read_failure = ObjectReadFailure::for_test(read_kind);
        Self {
            kind,
            diagnostic_category: read_failure.diagnostic_category,
            cause: StorageExecutionCause::Unclassified,
            publication: PutPublicationKnowledge::Unspecified,
        }
    }
}

impl std::fmt::Debug for ObjectMetadataMutationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObjectMetadataMutationFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for ObjectMetadataMutationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("object metadata mutation failed")
    }
}

impl std::error::Error for ObjectMetadataMutationFailure {}

/// Exhaustive logical outcome of an admitted direct PutObject operation.
///
/// Conditional-request and object-existence decisions are returned through
/// the commit callback, not through this storage failure. Physical placement,
/// reservation, command-log, route, database, and RPC details remain owned by
/// storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DirectPutFailureKind {
    SnapshotReinspectionConflict,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Publication knowledge established by the storage workflow, independently of
/// its diagnostic category or whether a request has conditional headers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PutPublicationKnowledge {
    /// No publication conclusion is carried by this failure. This does not
    /// authorize caller cleanup or prove that the request had no effects.
    Unspecified,
    /// The snapshot-conflict workflow excluded publication before returning.
    PublicationExcluded,
    /// Exact-command confirmation did not establish the mutation outcome.
    OutcomeUnconfirmed,
    /// Irrevocable publication/dependency work remains owned by recovery.
    RecoveryOwned,
}

fn store_publication_knowledge(error: &StoreError) -> PutPublicationKnowledge {
    match error {
        StoreError::ShardStore { source, .. } => store_publication_knowledge(source),
        StoreError::MetadataCommandOutcomeUnconfirmed { .. } => {
            PutPublicationKnowledge::OutcomeUnconfirmed
        }
        StoreError::MetadataCommandRetryWorkExhausted { publication, .. } => *publication,
        StoreError::StorageRpc { failure, .. }
            if failure.wire_code() == StorageRpcWireErrorCode::MetadataCommandMutationUncertain =>
        {
            PutPublicationKnowledge::OutcomeUnconfirmed
        }
        StoreError::MetadataCommandIrrevocableConvergencePending { .. }
        | StoreError::MetadataCommandDependencyConvergencePending { .. } => {
            PutPublicationKnowledge::RecoveryOwned
        }
        _ => PutPublicationKnowledge::Unspecified,
    }
}

fn put_publication_knowledge(error: &ObjectPgActionError) -> PutPublicationKnowledge {
    match error {
        ObjectPgActionError::SnapshotReinspectionConflict
        | ObjectPgActionError::ObservedPutMutationConflict { .. } => {
            PutPublicationKnowledge::PublicationExcluded
        }
        ObjectPgActionError::Store(error)
        | ObjectPgActionError::Metadata(MetadataError::RouteEffectRejected { source: error }) => {
            store_publication_knowledge(error)
        }
        _ => PutPublicationKnowledge::Unspecified,
    }
}

/// Opaque failure returned by admitted direct PutObject capabilities.
pub struct DirectPutFailure {
    _source: Option<Box<ObjectPgActionError>>,
    kind: DirectPutFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
    publication: PutPublicationKnowledge,
    cause: StorageExecutionCause,
}

impl DirectPutFailure {
    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub const fn kind(&self) -> DirectPutFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let cause = semantic::object_cause(&error);
        let publication = put_publication_knowledge(&error);
        if matches!(
            error,
            ObjectPgActionError::SnapshotReinspectionConflict
                | ObjectPgActionError::ObservedPutMutationConflict { .. }
        ) {
            return Self {
                kind: DirectPutFailureKind::SnapshotReinspectionConflict,
                publication,
                cause,
                diagnostic_category: object_pg_action_diagnostic_category(&error),
                _source: Some(Box::new(error)),
            };
        }
        let (operation_kind, diagnostic_category) = classify_object_pg_action_ref(&error);
        let kind = match operation_kind {
            ObjectOperationFailureKind::ResourceExhausted => {
                DirectPutFailureKind::ResourceExhausted
            }
            ObjectOperationFailureKind::MetadataCommandContention => {
                DirectPutFailureKind::MetadataCommandContention
            }
            ObjectOperationFailureKind::RetryableConvergence => {
                DirectPutFailureKind::RetryableConvergence
            }
            ObjectOperationFailureKind::ObjectNotFound
            | ObjectOperationFailureKind::InternalError => DirectPutFailureKind::InternalError,
        };
        Self {
            kind,
            diagnostic_category,
            publication,
            cause,
            _source: Some(Box::new(error)),
        }
    }

    #[must_use]
    pub fn diagnostic_cause_chain(&self) -> String {
        let mut chain = self.diagnostic_cause_label().to_string();
        if let Some(ObjectPgActionError::Store(
            error @ StoreError::MetadataCommandRetryWorkExhausted {
                observed_put_mutation,
                ..
            },
        )) = self._source.as_deref()
        {
            chain.push('>');
            chain.push_str(error.diagnostic_kind());
            if *observed_put_mutation {
                chain.push_str(">observed_put_mutation_conflict");
            }
        }
        if let Some(ObjectPgActionError::Store(StoreError::MetadataCommandRetryWorkExhausted {
            observation: Some(observation),
            ..
        })) = self._source.as_deref()
        {
            chain.push_str(">retry_observation>");
            chain.push_str(observation.diagnostic_cause_label());
        }
        chain
    }

    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: DirectPutFailureKind) -> Self {
        let operation_kind = match kind {
            DirectPutFailureKind::SnapshotReinspectionConflict => {
                return Self {
                    kind,
                    publication: PutPublicationKnowledge::PublicationExcluded,
                    cause: StorageExecutionCause::OptimisticInvalidation,
                    diagnostic_category:
                        ObjectOperationFailureDiagnosticCategory::SnapshotReinspectionConflict,
                    _source: None,
                };
            }
            DirectPutFailureKind::ResourceExhausted => {
                ObjectMetadataMutationFailureKind::ResourceExhausted
            }
            DirectPutFailureKind::MetadataCommandContention => {
                ObjectMetadataMutationFailureKind::MetadataCommandContention
            }
            DirectPutFailureKind::RetryableConvergence => {
                ObjectMetadataMutationFailureKind::RetryableConvergence
            }
            DirectPutFailureKind::InternalError => ObjectMetadataMutationFailureKind::InternalError,
        };
        let failure = ObjectMetadataMutationFailure::for_test(operation_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
            publication: PutPublicationKnowledge::Unspecified,
            cause: StorageExecutionCause::Unclassified,
            _source: None,
        }
    }
}

impl std::fmt::Debug for DirectPutFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DirectPutFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for DirectPutFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("direct PutObject failed")
    }
}

impl std::error::Error for DirectPutFailure {}

/// Exhaustive logical outcome of an admitted multipart-management operation.
///
/// This covers upload lookup, target validation, ListParts, and abort. Durable
/// records, PG routing, command-log state, and implementation errors remain
/// owned by storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MultipartManagementFailureKind {
    NoSuchUpload,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by admitted multipart-management capabilities.
pub struct MultipartManagementFailure {
    kind: MultipartManagementFailureKind,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl MultipartManagementFailure {
    #[must_use]
    pub const fn kind(&self) -> MultipartManagementFailureKind {
        self.kind
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let diagnostic_category = object_pg_action_diagnostic_category(&error);
        let kind = match &error {
            ObjectPgActionError::Store(error) => match error.operation_failure_class() {
                StoreOperationFailureClass::ResourceExhausted => {
                    MultipartManagementFailureKind::ResourceExhausted
                }
                StoreOperationFailureClass::MetadataCommandContention => {
                    MultipartManagementFailureKind::MetadataCommandContention
                }
                StoreOperationFailureClass::RetryableConvergence => {
                    MultipartManagementFailureKind::RetryableConvergence
                }
                StoreOperationFailureClass::Other => MultipartManagementFailureKind::InternalError,
            },
            ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { .. }) => {
                MultipartManagementFailureKind::NoSuchUpload
            }
            ObjectPgActionError::Metadata(error) if error.is_command_contention() => {
                MultipartManagementFailureKind::MetadataCommandContention
            }
            ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
            | ObjectPgActionError::MetadataCommandRecoveryTransferred => {
                MultipartManagementFailureKind::MetadataCommandContention
            }
            ObjectPgActionError::Metadata(_)
            | ObjectPgActionError::InvalidRequest { .. }
            | ObjectPgActionError::StaleObjectReadSubject
            | ObjectPgActionError::StaleDirectPutCommitSnapshot
            | ObjectPgActionError::StaleStreamFinalizeSnapshot
            | ObjectPgActionError::SnapshotReinspectionConflict
            | ObjectPgActionError::ObservedPutMutationConflict { .. }
            | ObjectPgActionError::StaleMultipartCompletionSnapshot
            | ObjectPgActionError::MultipartConditionalRequestConflict
            | ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
                MultipartManagementFailureKind::InternalError
            }
        };
        Self {
            kind,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn from_store(error: StoreError) -> Self {
        Self::from_object_pg_action(ObjectPgActionError::Store(error))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: MultipartManagementFailureKind) -> Self {
        let operation_kind = match kind {
            MultipartManagementFailureKind::NoSuchUpload
            | MultipartManagementFailureKind::InternalError => {
                ObjectMetadataMutationFailureKind::InternalError
            }
            MultipartManagementFailureKind::ResourceExhausted => {
                ObjectMetadataMutationFailureKind::ResourceExhausted
            }
            MultipartManagementFailureKind::MetadataCommandContention => {
                ObjectMetadataMutationFailureKind::MetadataCommandContention
            }
            MultipartManagementFailureKind::RetryableConvergence => {
                ObjectMetadataMutationFailureKind::RetryableConvergence
            }
        };
        let failure = ObjectMetadataMutationFailure::for_test(operation_kind);
        Self {
            kind,
            diagnostic_category: failure.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for MultipartManagementFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MultipartManagementFailure")
            .field("kind", &self.kind)
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for MultipartManagementFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("multipart management failed")
    }
}

impl std::error::Error for MultipartManagementFailure {}

/// Exhaustive logical outcome of an admitted multipart-completion operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MultipartCompletionFailureKind {
    NoSuchUpload,
    PartNotFound,
    StaleSnapshot,
    ConditionalRequestConflict,
    ResourceExhausted,
    MetadataCommandContention,
    PrepublicationBarrierExhausted,
    RetryableConvergence,
    InternalError,
}

enum MultipartCompletionFailureOutcome {
    NoSuchUpload,
    PartNotFound { part_number: u32 },
    StaleSnapshot,
    ConditionalRequestConflict,
    ResourceExhausted,
    MetadataCommandContention,
    PrepublicationBarrierExhausted,
    RetryableConvergence,
    InternalError,
}

/// Opaque failure returned by admitted multipart-completion capabilities.
pub struct MultipartCompletionFailure {
    outcome: MultipartCompletionFailureOutcome,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
}

impl MultipartCompletionFailure {
    #[must_use]
    pub const fn kind(&self) -> MultipartCompletionFailureKind {
        match self.outcome {
            MultipartCompletionFailureOutcome::NoSuchUpload => {
                MultipartCompletionFailureKind::NoSuchUpload
            }
            MultipartCompletionFailureOutcome::PartNotFound { .. } => {
                MultipartCompletionFailureKind::PartNotFound
            }
            MultipartCompletionFailureOutcome::StaleSnapshot => {
                MultipartCompletionFailureKind::StaleSnapshot
            }
            MultipartCompletionFailureOutcome::ConditionalRequestConflict => {
                MultipartCompletionFailureKind::ConditionalRequestConflict
            }
            MultipartCompletionFailureOutcome::ResourceExhausted => {
                MultipartCompletionFailureKind::ResourceExhausted
            }
            MultipartCompletionFailureOutcome::MetadataCommandContention => {
                MultipartCompletionFailureKind::MetadataCommandContention
            }
            MultipartCompletionFailureOutcome::PrepublicationBarrierExhausted => {
                MultipartCompletionFailureKind::PrepublicationBarrierExhausted
            }
            MultipartCompletionFailureOutcome::RetryableConvergence => {
                MultipartCompletionFailureKind::RetryableConvergence
            }
            MultipartCompletionFailureOutcome::InternalError => {
                MultipartCompletionFailureKind::InternalError
            }
        }
    }

    #[must_use]
    pub const fn part_number(&self) -> Option<u32> {
        match self.outcome {
            MultipartCompletionFailureOutcome::PartNotFound { part_number } => Some(part_number),
            _ => None,
        }
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let diagnostic_category = object_pg_action_diagnostic_category(&error);
        let outcome = match error {
            ObjectPgActionError::Store(error) => match error.operation_failure_class() {
                StoreOperationFailureClass::ResourceExhausted => {
                    MultipartCompletionFailureOutcome::ResourceExhausted
                }
                StoreOperationFailureClass::MetadataCommandContention => {
                    MultipartCompletionFailureOutcome::MetadataCommandContention
                }
                StoreOperationFailureClass::RetryableConvergence => {
                    MultipartCompletionFailureOutcome::RetryableConvergence
                }
                StoreOperationFailureClass::Other => {
                    MultipartCompletionFailureOutcome::InternalError
                }
            },
            ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { .. }) => {
                MultipartCompletionFailureOutcome::NoSuchUpload
            }
            ObjectPgActionError::Metadata(MetadataError::PartNotFound { part_number, .. }) => {
                MultipartCompletionFailureOutcome::PartNotFound { part_number }
            }
            ObjectPgActionError::Metadata(error) if error.is_command_contention() => {
                MultipartCompletionFailureOutcome::MetadataCommandContention
            }
            ObjectPgActionError::StaleMultipartCompletionSnapshot => {
                MultipartCompletionFailureOutcome::StaleSnapshot
            }
            ObjectPgActionError::MultipartConditionalRequestConflict => {
                MultipartCompletionFailureOutcome::ConditionalRequestConflict
            }
            ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
                MultipartCompletionFailureOutcome::PrepublicationBarrierExhausted
            }
            ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
            | ObjectPgActionError::MetadataCommandRecoveryTransferred => {
                MultipartCompletionFailureOutcome::MetadataCommandContention
            }
            ObjectPgActionError::Metadata(_)
            | ObjectPgActionError::InvalidRequest { .. }
            | ObjectPgActionError::StaleObjectReadSubject
            | ObjectPgActionError::StaleDirectPutCommitSnapshot
            | ObjectPgActionError::StaleStreamFinalizeSnapshot
            | ObjectPgActionError::SnapshotReinspectionConflict
            | ObjectPgActionError::ObservedPutMutationConflict { .. } => {
                MultipartCompletionFailureOutcome::InternalError
            }
        };
        Self {
            outcome,
            diagnostic_category,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn for_test(kind: MultipartCompletionFailureKind) -> Self {
        let outcome = match kind {
            MultipartCompletionFailureKind::NoSuchUpload => {
                MultipartCompletionFailureOutcome::NoSuchUpload
            }
            MultipartCompletionFailureKind::PartNotFound => {
                MultipartCompletionFailureOutcome::PartNotFound { part_number: 7 }
            }
            MultipartCompletionFailureKind::StaleSnapshot => {
                MultipartCompletionFailureOutcome::StaleSnapshot
            }
            MultipartCompletionFailureKind::ConditionalRequestConflict => {
                MultipartCompletionFailureOutcome::ConditionalRequestConflict
            }
            MultipartCompletionFailureKind::ResourceExhausted => {
                MultipartCompletionFailureOutcome::ResourceExhausted
            }
            MultipartCompletionFailureKind::MetadataCommandContention => {
                MultipartCompletionFailureOutcome::MetadataCommandContention
            }
            MultipartCompletionFailureKind::PrepublicationBarrierExhausted => {
                MultipartCompletionFailureOutcome::PrepublicationBarrierExhausted
            }
            MultipartCompletionFailureKind::RetryableConvergence => {
                MultipartCompletionFailureOutcome::RetryableConvergence
            }
            MultipartCompletionFailureKind::InternalError => {
                MultipartCompletionFailureOutcome::InternalError
            }
        };
        let management_kind = match kind {
            MultipartCompletionFailureKind::ResourceExhausted => {
                MultipartManagementFailureKind::ResourceExhausted
            }
            MultipartCompletionFailureKind::MetadataCommandContention => {
                MultipartManagementFailureKind::MetadataCommandContention
            }
            MultipartCompletionFailureKind::PrepublicationBarrierExhausted => {
                MultipartManagementFailureKind::RetryableConvergence
            }
            MultipartCompletionFailureKind::RetryableConvergence => {
                MultipartManagementFailureKind::RetryableConvergence
            }
            MultipartCompletionFailureKind::NoSuchUpload
            | MultipartCompletionFailureKind::PartNotFound
            | MultipartCompletionFailureKind::StaleSnapshot
            | MultipartCompletionFailureKind::ConditionalRequestConflict
            | MultipartCompletionFailureKind::InternalError => {
                MultipartManagementFailureKind::InternalError
            }
        };
        let management = MultipartManagementFailure::for_test(management_kind);
        Self {
            outcome,
            diagnostic_category: management.diagnostic_category,
        }
    }
}

impl std::fmt::Debug for MultipartCompletionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MultipartCompletionFailure")
            .field("kind", &self.kind())
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for MultipartCompletionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("multipart completion failed")
    }
}

impl std::error::Error for MultipartCompletionFailure {}

/// Exhaustive logical outcome of an admitted stream-upload operation.
///
/// Session state and the client-visible invalid-request reason are logical
/// protocol inputs. PG, route, node, database, command-log, and RPC details
/// remain owned by storage and are reduced to a bounded diagnostic label.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamUploadFailureKind {
    NoSuchUpload,
    SessionNotFound,
    SessionNotInProgress,
    SegmentConflict,
    SnapshotReinspectionConflict,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InvalidRequest,
    InternalError,
}

/// Opaque failure returned by public admitted stream-upload capabilities.
enum StreamUploadFailureOutcome {
    NoSuchUpload { upload_id: String },
    SessionNotFound,
    SessionNotInProgress,
    SegmentConflict,
    SnapshotReinspectionConflict,
    ResourceExhausted,
    MetadataCommandContention,
    RetryableConvergence,
    InvalidRequest { reason: String },
    InternalError,
}

pub struct StreamUploadFailure {
    outcome: StreamUploadFailureOutcome,
    diagnostic_category: ObjectOperationFailureDiagnosticCategory,
    publication: PutPublicationKnowledge,
    cause: StorageExecutionCause,
}

impl StreamUploadFailure {
    #[must_use]
    pub const fn execution_cause(&self) -> StorageExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> PutPublicationKnowledge {
        self.publication
    }

    #[must_use]
    pub const fn kind(&self) -> StreamUploadFailureKind {
        match &self.outcome {
            StreamUploadFailureOutcome::NoSuchUpload { .. } => {
                StreamUploadFailureKind::NoSuchUpload
            }
            StreamUploadFailureOutcome::SessionNotFound => StreamUploadFailureKind::SessionNotFound,
            StreamUploadFailureOutcome::SessionNotInProgress => {
                StreamUploadFailureKind::SessionNotInProgress
            }
            StreamUploadFailureOutcome::SegmentConflict => StreamUploadFailureKind::SegmentConflict,
            StreamUploadFailureOutcome::SnapshotReinspectionConflict => {
                StreamUploadFailureKind::SnapshotReinspectionConflict
            }
            StreamUploadFailureOutcome::ResourceExhausted => {
                StreamUploadFailureKind::ResourceExhausted
            }
            StreamUploadFailureOutcome::MetadataCommandContention => {
                StreamUploadFailureKind::MetadataCommandContention
            }
            StreamUploadFailureOutcome::RetryableConvergence => {
                StreamUploadFailureKind::RetryableConvergence
            }
            StreamUploadFailureOutcome::InvalidRequest { .. } => {
                StreamUploadFailureKind::InvalidRequest
            }
            StreamUploadFailureOutcome::InternalError => StreamUploadFailureKind::InternalError,
        }
    }

    #[must_use]
    pub const fn diagnostic_cause_label(&self) -> &'static str {
        self.diagnostic_category.cause_label()
    }

    #[must_use]
    pub fn no_such_upload_id(&self) -> Option<&str> {
        match &self.outcome {
            StreamUploadFailureOutcome::NoSuchUpload { upload_id } => Some(upload_id),
            _ => None,
        }
    }

    #[must_use]
    pub fn invalid_request_reason(&self) -> Option<&str> {
        match &self.outcome {
            StreamUploadFailureOutcome::InvalidRequest { reason } => Some(reason),
            _ => None,
        }
    }

    pub(crate) fn from_object_pg_action(error: ObjectPgActionError) -> Self {
        let cause = semantic::object_cause(&error);
        let publication = put_publication_knowledge(&error);
        let diagnostic_category = match &error {
            ObjectPgActionError::Store(error) => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::from_store(error),
                )
            }
            ObjectPgActionError::Metadata(error) => {
                ObjectOperationFailureDiagnosticCategory::Operation(
                    OperationFailureDiagnosticCategory::from_metadata(error),
                )
            }
            ObjectPgActionError::InvalidRequest { .. } => {
                ObjectOperationFailureDiagnosticCategory::InvalidRequest
            }
            ObjectPgActionError::StaleObjectReadSubject => {
                ObjectOperationFailureDiagnosticCategory::StaleObjectReadSubject
            }
            ObjectPgActionError::StaleDirectPutCommitSnapshot
            | ObjectPgActionError::StaleStreamFinalizeSnapshot
            | ObjectPgActionError::StaleMultipartCompletionSnapshot
            | ObjectPgActionError::MultipartConditionalRequestConflict
            | ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
                ObjectOperationFailureDiagnosticCategory::UnexpectedObjectOperationOutcome
            }
            ObjectPgActionError::SnapshotReinspectionConflict => {
                ObjectOperationFailureDiagnosticCategory::SnapshotReinspectionConflict
            }
            ObjectPgActionError::ObservedPutMutationConflict { .. } => {
                ObjectOperationFailureDiagnosticCategory::ObservedPutMutationConflict
            }
            ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery => {
                ObjectOperationFailureDiagnosticCategory::MetadataCommandAwaitingAuthorizedRecovery
            }
            ObjectPgActionError::MetadataCommandRecoveryTransferred => {
                ObjectOperationFailureDiagnosticCategory::MetadataCommandRecoveryTransferred
            }
        };
        let outcome = match error {
            ObjectPgActionError::Store(error) => match error.operation_failure_class() {
                StoreOperationFailureClass::ResourceExhausted => {
                    StreamUploadFailureOutcome::ResourceExhausted
                }
                StoreOperationFailureClass::MetadataCommandContention => {
                    StreamUploadFailureOutcome::MetadataCommandContention
                }
                StoreOperationFailureClass::RetryableConvergence => {
                    StreamUploadFailureOutcome::RetryableConvergence
                }
                StoreOperationFailureClass::Other => StreamUploadFailureOutcome::InternalError,
            },
            ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { upload_id }) => {
                StreamUploadFailureOutcome::NoSuchUpload { upload_id }
            }
            ObjectPgActionError::Metadata(MetadataError::StreamSessionNotFound { .. }) => {
                StreamUploadFailureOutcome::SessionNotFound
            }
            ObjectPgActionError::Metadata(MetadataError::StreamSessionNotInProgress { .. }) => {
                StreamUploadFailureOutcome::SessionNotInProgress
            }
            ObjectPgActionError::Metadata(MetadataError::StreamSegmentConflict { .. }) => {
                StreamUploadFailureOutcome::SegmentConflict
            }
            ObjectPgActionError::Metadata(error) if error.is_command_contention() => {
                StreamUploadFailureOutcome::MetadataCommandContention
            }
            ObjectPgActionError::InvalidRequest { reason } => {
                StreamUploadFailureOutcome::InvalidRequest { reason }
            }
            ObjectPgActionError::SnapshotReinspectionConflict
            | ObjectPgActionError::ObservedPutMutationConflict { .. } => {
                StreamUploadFailureOutcome::SnapshotReinspectionConflict
            }
            ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
            | ObjectPgActionError::MetadataCommandRecoveryTransferred => {
                StreamUploadFailureOutcome::MetadataCommandContention
            }
            ObjectPgActionError::Metadata(_)
            | ObjectPgActionError::StaleObjectReadSubject
            | ObjectPgActionError::StaleDirectPutCommitSnapshot
            | ObjectPgActionError::StaleStreamFinalizeSnapshot
            | ObjectPgActionError::StaleMultipartCompletionSnapshot
            | ObjectPgActionError::MultipartConditionalRequestConflict
            | ObjectPgActionError::MultipartPrepublicationBarrierExhausted => {
                StreamUploadFailureOutcome::InternalError
            }
        };
        Self {
            outcome,
            diagnostic_category,
            publication,
            cause,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn for_test(kind: StreamUploadFailureKind) -> Self {
        let error = match kind {
            StreamUploadFailureKind::NoSuchUpload => {
                ObjectPgActionError::Metadata(MetadataError::NoSuchUpload {
                    upload_id: "opaque-test-upload-id".to_string(),
                })
            }
            StreamUploadFailureKind::SessionNotFound => {
                ObjectPgActionError::Metadata(MetadataError::StreamSessionNotFound {
                    session_id: "private-test-session-id".to_string(),
                })
            }
            StreamUploadFailureKind::SessionNotInProgress => {
                ObjectPgActionError::Metadata(MetadataError::StreamSessionNotInProgress {
                    state: 7,
                })
            }
            StreamUploadFailureKind::SegmentConflict => {
                ObjectPgActionError::Metadata(MetadataError::StreamSegmentConflict {
                    segment_index: 11,
                })
            }
            StreamUploadFailureKind::SnapshotReinspectionConflict => {
                ObjectPgActionError::SnapshotReinspectionConflict
            }
            StreamUploadFailureKind::ResourceExhausted => ObjectPgActionError::Store(
                StoreError::storage_node_resource_exhausted(7, "private test operation"),
            ),
            StreamUploadFailureKind::MetadataCommandContention => {
                ObjectPgActionError::Store(StoreError::MetadataCommandContention {
                    context: "private test contention",
                })
            }
            StreamUploadFailureKind::RetryableConvergence => {
                ObjectPgActionError::Store(StoreError::RouteMapExpired {
                    cluster_epoch: ClusterEpoch::INITIAL,
                    valid_until_ms: 1,
                    now_ms: 2,
                })
            }
            StreamUploadFailureKind::InvalidRequest => ObjectPgActionError::InvalidRequest {
                reason: "opaque test invalid request".to_string(),
            },
            StreamUploadFailureKind::InternalError => ObjectPgActionError::Store(StoreError::Io {
                context: "private test stream operation",
                source: std::io::Error::other("private test stream source"),
            }),
        };
        Self::from_object_pg_action(error)
    }
}

impl std::fmt::Debug for StreamUploadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamUploadFailure")
            .field("kind", &self.kind())
            .field("cause_label", &self.diagnostic_cause_label())
            .finish()
    }
}

impl std::fmt::Display for StreamUploadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("stream upload failed")
    }
}

impl std::error::Error for StreamUploadFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote_failure(code: StorageRpcErrorCode) -> StoreError {
        StoreError::StorageRpc {
            node_id: 7,
            operation: "test operation",
            failure: code,
            detail: StorageNodeFailureDetail::new("wire diagnostic must not drive caller policy"),
        }
    }

    #[test]
    fn opaque_store_failure_preserves_mutation_outcome_independently_of_class() {
        let epoch = ClusterEpoch::new(1).unwrap();
        for (error, expected) in [
            (
                remote_failure(StorageRpcErrorCode::MetadataCommandMutationUncertain),
                PutPublicationKnowledge::OutcomeUnconfirmed,
            ),
            (
                StoreError::MetadataCommandOutcomeUnconfirmed {
                    pg_id: 1,
                    cluster_epoch: epoch,
                    log_index: 7,
                },
                PutPublicationKnowledge::OutcomeUnconfirmed,
            ),
            (
                StoreError::MetadataCommandIrrevocableConvergencePending {
                    pg_id: 1,
                    cluster_epoch: epoch,
                    log_index: 7,
                },
                PutPublicationKnowledge::RecoveryOwned,
            ),
            (
                StoreError::MetadataCommandDependencyConvergencePending {
                    pg_id: 1,
                    cluster_epoch: epoch,
                    log_index: 7,
                },
                PutPublicationKnowledge::RecoveryOwned,
            ),
            (
                StoreError::MetadataCommandContention {
                    context: "bounded retry-work exhaustion",
                },
                PutPublicationKnowledge::Unspecified,
            ),
        ] {
            let class = error.operation_failure_class();
            let label = error.failure_diagnostic_category().cause_label();
            let opaque = StoreFailure::from(error);
            assert_eq!(opaque.class(), class);
            assert_eq!(opaque.diagnostic_cause_label(), label);
            assert_eq!(opaque.publication_knowledge(), expected);
        }
    }

    #[test]
    fn storage_execution_evidence_is_not_inferred_from_retry_class() {
        use StorageExecutionCause as C;
        use StoragePressureCause as P;
        for (source, expected) in [
            (
                StoreError::MetadataCommandContention {
                    context: "not a semantic pressure proof",
                },
                C::Unclassified,
            ),
            (
                StoreError::MetadataCommandRetryWorkExhausted {
                    context: "owned budget exhausted",
                    publication: PutPublicationKnowledge::Unspecified,
                    observed_put_mutation: false,
                    observation: None,
                },
                C::Pressure(P::RetryWorkExhausted),
            ),
            (
                remote_failure(StorageRpcErrorCode::MetadataCommandContention),
                C::Unclassified,
            ),
            (
                remote_failure(StorageRpcErrorCode::TransportClosed),
                C::Unclassified,
            ),
            (
                remote_failure(StorageRpcErrorCode::TransportTimeout),
                C::Pressure(P::Deadline),
            ),
            (
                remote_failure(StorageRpcErrorCode::ResourceExhausted),
                C::Pressure(P::Capacity),
            ),
            (
                remote_failure(StorageRpcErrorCode::MetadataCommandMutationUncertain),
                C::Unclassified,
            ),
        ] {
            let opaque = StoreFailure::from(source);
            assert_eq!(opaque.execution_cause(), expected, "{opaque:?}");
        }
    }

    #[test]
    fn storage_rpc_codes_map_to_semantic_failure_classes_inside_storage() {
        assert_eq!(
            remote_failure(StorageRpcErrorCode::StaleShardLocation).storage_node_failure_class(),
            Some(StorageNodeFailureClass::ShardLocationStale)
        );
        for code in [
            StorageRpcErrorCode::InactivePgRoute,
            StorageRpcErrorCode::NonActingSetAccess,
            StorageRpcErrorCode::WrongClusterEpoch,
        ] {
            assert_eq!(
                remote_failure(code).storage_node_failure_class(),
                Some(StorageNodeFailureClass::PgRouteUnavailable)
            );
        }
        assert_eq!(
            remote_failure(StorageRpcErrorCode::MetadataCommandContention)
                .storage_node_failure_class(),
            Some(StorageNodeFailureClass::MetadataCommandContention)
        );
        assert_eq!(
            remote_failure(StorageRpcErrorCode::MetadataTransferHistoricalRouteActive)
                .storage_node_failure_class(),
            Some(StorageNodeFailureClass::MetadataTransferHistoricalRouteActive)
        );
        for code in [
            StorageRpcErrorCode::TransportTimeout,
            StorageRpcErrorCode::TransportClosed,
        ] {
            assert_eq!(
                remote_failure(code).storage_node_failure_class(),
                Some(StorageNodeFailureClass::TransportInterrupted)
            );
        }
        for code in [
            StorageRpcErrorCode::FrameDecode,
            StorageRpcErrorCode::PayloadDecode,
            StorageRpcErrorCode::UnknownNode,
            StorageRpcErrorCode::UnknownPg,
            StorageRpcErrorCode::UnsupportedOperation,
            StorageRpcErrorCode::Internal,
            StorageRpcErrorCode::ResourceExhausted,
            StorageRpcErrorCode::ReclaimClaimNotFound,
            StorageRpcErrorCode::ShardDeleteInProgress,
            StorageRpcErrorCode::BucketWriteDrainConflict,
            StorageRpcErrorCode::BucketWriteDrainNotFound,
            StorageRpcErrorCode::ReclaimClaimConflict,
            StorageRpcErrorCode::NotFound,
            StorageRpcErrorCode::BucketWriteReservationConflict,
            StorageRpcErrorCode::BucketWriteReservationNotFound,
            StorageRpcErrorCode::ShardIntegrity,
            StorageRpcErrorCode::MetadataCommandIntegrity,
            StorageRpcErrorCode::MultipartConditionalRequestConflict,
        ] {
            assert_eq!(remote_failure(code).storage_node_failure_class(), None);
        }
    }

    #[test]
    fn payload_absence_classification_unwraps_local_and_remote_storage_errors() {
        assert!(StoreError::NotFound.is_payload_not_found());
        assert!(remote_failure(StorageRpcErrorCode::NotFound).is_payload_not_found());
        assert!(!remote_failure(StorageRpcErrorCode::TransportTimeout).is_payload_not_found());

        let nested = StoreError::ShardStore {
            node_id: 7,
            pg_id: 11,
            cluster_epoch: ClusterEpoch::INITIAL,
            source: Box::new(remote_failure(StorageRpcErrorCode::NotFound)),
        };
        assert!(nested.is_payload_not_found());
    }

    #[test]
    fn semantic_failure_classification_unwraps_shard_store_context() {
        let failure = StoreError::ShardStore {
            node_id: 7,
            pg_id: 11,
            cluster_epoch: ClusterEpoch::INITIAL,
            source: Box::new(remote_failure(StorageRpcErrorCode::TransportClosed)),
        };

        assert_eq!(
            failure.storage_node_failure_class(),
            Some(StorageNodeFailureClass::TransportInterrupted)
        );
    }

    #[test]
    fn resource_exhaustion_rendering_is_pinned_inside_storage() {
        let failure = StoreError::storage_node_resource_exhausted(0, "repair read payload shard");

        assert_eq!(
            failure.to_string(),
            "storage-node repair read payload shard on node 0 exhausted resources: \
             storage-node diagnostic redacted"
        );
    }

    #[test]
    fn cluster_build_open_local_node_error_reduces_store_diagnostics() {
        const SECRET_CONTEXT: &str = "secret local-node open operation";
        const SECRET_SOURCE: &str = "secret local-node open source";
        let error = ClusterBuildError::open_local_node(
            7,
            StoreError::Io {
                context: SECRET_CONTEXT,
                source: std::io::Error::other(SECRET_SOURCE),
            },
        );

        assert_eq!(
            error.to_string(),
            "failed to open local node 7: storage operation failed"
        );
        let debug = format!("{error:?}");
        for secret in [SECRET_CONTEXT, SECRET_SOURCE] {
            assert!(!debug.contains(secret), "debug leaked {secret}: {debug}");
        }
        assert!(std::error::Error::source(&error).is_none());
        assert!(matches!(
            error.open_local_node_store_error(),
            Some((7, StoreError::Io { context: SECRET_CONTEXT, source }))
                if source.to_string() == SECRET_SOURCE
        ));
    }

    #[test]
    fn operation_failure_classification_is_storage_owned() {
        let epoch_two = ClusterEpoch::new(2).unwrap();

        for failure in [
            StoreError::ClusterMapHistoryReferenceLimitExceeded { count: 2, max: 1 },
            StoreError::storage_node_resource_exhausted(7, "resource test"),
            remote_failure(StorageRpcErrorCode::ResourceExhausted),
        ] {
            assert_eq!(
                failure.operation_failure_class(),
                StoreOperationFailureClass::ResourceExhausted
            );
        }

        for failure in [
            StoreError::MetadataCommandLogConflict {
                node_id: 1,
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 3,
            },
            StoreError::MetadataCommandLogGap {
                node_id: 1,
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 4,
                expected_log_index: 3,
            },
            StoreError::MetadataCommandPendingConflict {
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                existing_log_index: 3,
                candidate_log_index: 4,
            },
            StoreError::MetadataCommandContention { context: "test" },
            remote_failure(StorageRpcErrorCode::MetadataCommandContention),
        ] {
            assert_eq!(
                failure.operation_failure_class(),
                StoreOperationFailureClass::MetadataCommandContention
            );
        }

        for failure in [
            StoreError::StalePayloadOperation {
                pg_id: 2,
                operation_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleMetadataPrimaryBridge {
                metadata_node_id: 1,
                operation_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleMetadataOperation {
                pg_id: 2,
                operation_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleMetadataRoute {
                pg_id: 2,
                route_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleMetadataReadProof {
                node_id: 1,
                pg_id: 2,
            },
            StoreError::RouteMapExpired {
                cluster_epoch: ClusterEpoch::INITIAL,
                valid_until_ms: 1,
                now_ms: 2,
            },
            StoreError::RouteAdmissionClusterMismatch {
                admitted_epoch: ClusterEpoch::INITIAL,
                operation_epoch: epoch_two,
            },
            StoreError::StaleMetadataCommand {
                node_id: 1,
                pg_id: 2,
                command_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleShardOperation {
                node_id: 1,
                pg_id: 2,
                operation_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::StaleShardLocation {
                node_id: 1,
                pg_id: 2,
                location_epoch: ClusterEpoch::INITIAL,
                current_epoch: epoch_two,
            },
            StoreError::PgNotActive {
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Peering,
            },
            StoreError::ShardPgNotActive {
                node_id: 1,
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Peering,
            },
            StoreError::PgAllocationLifetimeUnavailable { pg_id: 2 },
            remote_failure(StorageRpcErrorCode::StaleShardLocation),
            remote_failure(StorageRpcErrorCode::InactivePgRoute),
            remote_failure(StorageRpcErrorCode::NonActingSetAccess),
            remote_failure(StorageRpcErrorCode::WrongClusterEpoch),
            remote_failure(StorageRpcErrorCode::TransportTimeout),
            remote_failure(StorageRpcErrorCode::TransportClosed),
        ] {
            assert_eq!(
                failure.operation_failure_class(),
                StoreOperationFailureClass::RetryableConvergence
            );
        }

        for code in [
            StorageRpcErrorCode::FrameDecode,
            StorageRpcErrorCode::PayloadDecode,
            StorageRpcErrorCode::UnknownNode,
            StorageRpcErrorCode::UnknownPg,
            StorageRpcErrorCode::UnsupportedOperation,
            StorageRpcErrorCode::Internal,
            StorageRpcErrorCode::ReclaimClaimNotFound,
            StorageRpcErrorCode::ShardDeleteInProgress,
            StorageRpcErrorCode::BucketWriteDrainConflict,
            StorageRpcErrorCode::BucketWriteDrainNotFound,
            StorageRpcErrorCode::ReclaimClaimConflict,
            StorageRpcErrorCode::NotFound,
            StorageRpcErrorCode::BucketWriteReservationConflict,
            StorageRpcErrorCode::BucketWriteReservationNotFound,
            StorageRpcErrorCode::ShardIntegrity,
            StorageRpcErrorCode::MetadataCommandIntegrity,
            StorageRpcErrorCode::MultipartConditionalRequestConflict,
            StorageRpcErrorCode::MetadataTransferHistoricalRouteActive,
        ] {
            assert_eq!(
                remote_failure(code).operation_failure_class(),
                StoreOperationFailureClass::Other,
                "unexpected request classification for {code:?}"
            );
        }
        assert_eq!(
            StoreError::MetadataCommandOutcomeUnconfirmed {
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 3,
            }
            .operation_failure_class(),
            StoreOperationFailureClass::Other,
            "an irrevocable but unconfirmed command must not become retryable contention"
        );
        assert_eq!(
            StoreError::MetadataCommandIrrevocableConvergencePending {
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 3,
            }
            .operation_failure_class(),
            StoreOperationFailureClass::Other,
            "an irrevocable command awaiting convergence must not become retryable contention"
        );
        assert_eq!(
            StoreError::MetadataCommandDependencyConvergencePending {
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 3,
            }
            .operation_failure_class(),
            StoreOperationFailureClass::Other,
            "a published dependency awaiting convergence must not become retryable contention"
        );

        for class in [
            StoreOperationFailureClass::ResourceExhausted,
            StoreOperationFailureClass::MetadataCommandContention,
            StoreOperationFailureClass::RetryableConvergence,
            StoreOperationFailureClass::Other,
        ] {
            let source = crate::test_support::store_error_for_operation_failure_class(class);
            let nested = StoreError::ShardStore {
                node_id: 1,
                pg_id: 2,
                cluster_epoch: ClusterEpoch::INITIAL,
                source: Box::new(source),
            };
            assert_eq!(nested.operation_failure_class(), class);
        }
    }

    #[test]
    fn store_failure_reports_bounded_category_without_raw_detail() {
        const SECRET: &str = "secret-storage-operation";
        let failure = StoreFailure::from(StoreError::Io {
            context: SECRET,
            source: std::io::Error::other("secret operating-system detail"),
        });

        assert_eq!(failure.class(), StoreOperationFailureClass::Other);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "storage operation failed");
        let debug = format!("{failure:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET));
        assert!(!debug.contains("operating-system"));
        assert!(std::error::Error::source(&failure).is_none());
    }

    #[test]
    fn store_failure_diagnostic_categories_distinguish_failure_domains() {
        let cases = [
            (
                StoreError::NotFound,
                StoreOperationFailureClass::Other,
                "store_not_found",
            ),
            (
                StoreError::IntegrityError {
                    expected: 1,
                    actual: 2,
                },
                StoreOperationFailureClass::Other,
                "store_integrity_failure",
            ),
            (
                StoreError::PgNotFound { pg_id: 7 },
                StoreOperationFailureClass::Other,
                "store_topology_failure",
            ),
            (
                StoreError::MetadataCommandLogConflict {
                    node_id: 1,
                    pg_id: 2,
                    cluster_epoch: ClusterEpoch::INITIAL,
                    log_index: 3,
                },
                StoreOperationFailureClass::MetadataCommandContention,
                "store_metadata_command_contention",
            ),
            (
                StoreError::PgSchemaInvalid {
                    reason: "secret schema detail".to_string(),
                },
                StoreOperationFailureClass::Other,
                "store_schema_failure",
            ),
            (
                StoreError::Db {
                    context: "secret database operation",
                    source: DatabaseError::new("secret database detail"),
                },
                StoreOperationFailureClass::Other,
                "store_database_failure",
            ),
            (
                remote_failure(StorageRpcErrorCode::TransportClosed),
                StoreOperationFailureClass::RetryableConvergence,
                "store_rpc_transport_failure",
            ),
            (
                remote_failure(StorageRpcErrorCode::FrameDecode),
                StoreOperationFailureClass::Other,
                "store_rpc_protocol_failure",
            ),
        ];

        for (error, expected_class, expected_label) in cases {
            let failure = StoreFailure::from(error);
            assert_eq!(failure.class(), expected_class);
            assert_eq!(failure.diagnostic_cause_label(), expected_label);
            let rendered = format!("{failure:?} {failure}");
            assert!(!rendered.contains("secret"));
            assert!(std::error::Error::source(&failure).is_none());
        }

        let nested = StoreFailure::from(StoreError::ShardStore {
            node_id: 1,
            pg_id: 2,
            cluster_epoch: ClusterEpoch::INITIAL,
            source: Box::new(StoreError::Db {
                context: "nested secret operation",
                source: DatabaseError::new("nested secret detail"),
            }),
        });
        assert_eq!(nested.diagnostic_cause_label(), "store_database_failure");
        assert!(!format!("{nested:?}").contains("secret"));
    }

    #[test]
    fn bucket_write_drain_error_debug_redacts_nested_diagnostic() {
        const SECRET_CONTEXT: &str = "secret bucket drain operation";
        const SECRET_SOURCE: &str = "secret bucket drain source";
        let error = BucketWriteDrainError::Store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(error.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(error.to_string(), "bucket write drain failed");
        let debug = format!("{error:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET_CONTEXT));
        assert!(!debug.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&error).is_none());
    }

    #[test]
    fn bucket_snapshot_errors_convert_to_exhaustive_logical_failures() {
        let failure = |error| BucketSnapshotLoadFailure::from(error).into_kind();

        for class in [
            StoreOperationFailureClass::ResourceExhausted,
            StoreOperationFailureClass::RetryableConvergence,
        ] {
            assert_eq!(
                failure(BucketSnapshotLoadError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                BucketSnapshotLoadFailureKind::SlowDown
            );
        }
        assert_eq!(
            failure(BucketSnapshotLoadError::Store(
                crate::test_support::store_error_for_operation_failure_class(
                    StoreOperationFailureClass::MetadataCommandContention,
                ),
            )),
            BucketSnapshotLoadFailureKind::MetadataCommandContention
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Store(StoreError::NotFound)),
            BucketSnapshotLoadFailureKind::InternalError
        );
        for code in [
            StorageRpcErrorCode::TransportTimeout,
            StorageRpcErrorCode::TransportClosed,
        ] {
            assert_eq!(
                failure(BucketSnapshotLoadError::Store(remote_failure(code))),
                BucketSnapshotLoadFailureKind::SlowDown,
                "stream-session transport interruption must remain retryable"
            );
        }
        assert_eq!(
            failure(BucketSnapshotLoadError::Store(remote_failure(
                StorageRpcErrorCode::PayloadDecode,
            ))),
            BucketSnapshotLoadFailureKind::InternalError,
            "authenticated response corruption must remain an internal failure"
        );

        let bucket = BucketName::try_from("logical-snapshot-bucket").unwrap();
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::StaleBucketMetadataCommand {
                    name: bucket.clone(),
                    bucket_execution_generation: 9,
                },
            )),
            BucketSnapshotLoadFailureKind::MetadataCommandContention
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::BucketNotEmpty
            )),
            BucketSnapshotLoadFailureKind::BucketNotEmpty
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::BucketNotFound {
                    name: bucket.clone(),
                },
            )),
            BucketSnapshotLoadFailureKind::BucketNotFound { name: bucket }
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::NoSuchUpload {
                    upload_id: "missing-upload".to_string(),
                },
            )),
            BucketSnapshotLoadFailureKind::NoSuchUpload {
                upload_id: "missing-upload".to_string(),
            }
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::InvalidVersioningTransition {
                    from: crate::BucketVersioningState::Suspended,
                    to: crate::BucketVersioningState::Disabled,
                },
            )),
            BucketSnapshotLoadFailureKind::InvalidVersioningTransition {
                from: crate::BucketVersioningState::Suspended,
                to: crate::BucketVersioningState::Disabled,
            }
        );
        assert_eq!(
            failure(BucketSnapshotLoadError::Metadata(
                MetadataError::ObjectNotFound
            )),
            BucketSnapshotLoadFailureKind::InternalError
        );
    }

    #[test]
    fn bucket_snapshot_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret bucket snapshot operation";
        const SECRET_SOURCE: &str = "secret bucket snapshot source";
        let failure =
            BucketSnapshotLoadFailure::from(BucketSnapshotLoadError::Store(StoreError::Io {
                context: SECRET_CONTEXT,
                source: std::io::Error::other(SECRET_SOURCE),
            }));

        assert_eq!(
            failure.kind(),
            &BucketSnapshotLoadFailureKind::InternalError
        );
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "bucket snapshot load failed");
        let debug = format!("{failure:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET_CONTEXT));
        assert!(!debug.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata =
            BucketSnapshotLoadFailure::from(BucketSnapshotLoadError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }));
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn object_read_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| ObjectReadFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                ObjectReadFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                ObjectReadFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                ObjectReadFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                ObjectReadFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
        }
        assert_eq!(
            convert(ObjectPgActionError::Metadata(MetadataError::ObjectNotFound)),
            ObjectReadFailureKind::ObjectNotFound
        );
        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                },
            )),
            ObjectReadFailureKind::MetadataCommandContention
        );
        assert_eq!(
            convert(ObjectPgActionError::InvalidRequest {
                reason: "not valid for an admitted read".to_string(),
            }),
            ObjectReadFailureKind::InternalError
        );
        assert_eq!(
            convert(ObjectPgActionError::StaleObjectReadSubject),
            ObjectReadFailureKind::InternalError
        );
    }

    #[test]
    fn object_read_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret object read operation";
        const SECRET_SOURCE: &str = "secret object read source";
        let failure =
            ObjectReadFailure::from_object_pg_action(ObjectPgActionError::Store(StoreError::Io {
                context: SECRET_CONTEXT,
                source: std::io::Error::other(SECRET_SOURCE),
            }));

        assert_eq!(failure.kind(), ObjectReadFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "object read failed");
        let debug = format!("{failure:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET_CONTEXT));
        assert!(!debug.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = ObjectReadFailure::from_object_pg_action(ObjectPgActionError::Metadata(
            MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            },
        ));
        assert_eq!(metadata.kind(), ObjectReadFailureKind::InternalError);
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn bucket_listing_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| BucketListingFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                BucketListingFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                BucketListingFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                BucketListingFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                BucketListingFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(BucketListingFailure::for_test(expected).kind(), expected);
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::BucketWriteReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                },
            )),
            BucketListingFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::ObjectNotFound),
            ObjectPgActionError::InvalidRequest {
                reason: "not valid for an admitted bucket listing".to_string(),
            },
            ObjectPgActionError::StaleObjectReadSubject,
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
            ObjectPgActionError::StaleStreamFinalizeSnapshot,
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
            ObjectPgActionError::MultipartPrepublicationBarrierExhausted,
        ] {
            assert_eq!(convert(error), BucketListingFailureKind::InternalError);
        }
    }

    #[test]
    fn bucket_listing_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret bucket listing operation";
        const SECRET_SOURCE: &str = "secret bucket listing source";
        let failure = BucketListingFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(failure.kind(), BucketListingFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "bucket listing failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = BucketListingFailure::from_object_pg_action(ObjectPgActionError::Metadata(
            MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            },
        ));
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn object_metadata_listing_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| ObjectMetadataListingFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                ObjectMetadataListingFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                ObjectMetadataListingFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                ObjectMetadataListingFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                ObjectMetadataListingFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(
                ObjectMetadataListingFailure::for_test(expected).kind(),
                expected
            );
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectVersionReservationConflict {
                    version_id: crate::VersionId::from_u64(7),
                },
            )),
            ObjectMetadataListingFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::ObjectNotFound),
            ObjectPgActionError::InvalidRequest {
                reason: "not valid for an admitted object listing".to_string(),
            },
            ObjectPgActionError::StaleObjectReadSubject,
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
            ObjectPgActionError::StaleStreamFinalizeSnapshot,
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
        ] {
            assert_eq!(
                convert(error),
                ObjectMetadataListingFailureKind::InternalError
            );
        }
    }

    #[test]
    fn object_metadata_listing_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret object listing operation";
        const SECRET_SOURCE: &str = "secret object listing source";
        let failure = ObjectMetadataListingFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(
            failure.kind(),
            ObjectMetadataListingFailureKind::InternalError
        );
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "object metadata listing failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = ObjectMetadataListingFailure::from_object_pg_action(
            ObjectPgActionError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }),
        );
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn lifecycle_maintenance_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| LifecycleMaintenanceFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                LifecycleMaintenanceFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                LifecycleMaintenanceFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                LifecycleMaintenanceFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                LifecycleMaintenanceFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(
                LifecycleMaintenanceFailure::for_test(expected).kind(),
                expected
            );
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                },
            )),
            LifecycleMaintenanceFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::ObjectNotFound),
            ObjectPgActionError::InvalidRequest {
                reason: "not valid for lifecycle maintenance".to_string(),
            },
            ObjectPgActionError::StaleObjectReadSubject,
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
            ObjectPgActionError::StaleStreamFinalizeSnapshot,
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
        ] {
            assert_eq!(
                convert(error),
                LifecycleMaintenanceFailureKind::InternalError
            );
        }
    }

    #[test]
    fn lifecycle_maintenance_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret lifecycle maintenance operation";
        const SECRET_SOURCE: &str = "secret lifecycle maintenance source";
        let failure = LifecycleMaintenanceFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(
            failure.kind(),
            LifecycleMaintenanceFailureKind::InternalError
        );
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "lifecycle maintenance failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = LifecycleMaintenanceFailure::from_object_pg_action(
            ObjectPgActionError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }),
        );
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn lifecycle_mutation_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| LifecycleMutationFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                LifecycleMutationFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                LifecycleMutationFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                LifecycleMutationFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                LifecycleMutationFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(
                LifecycleMutationFailure::for_test(expected).kind(),
                expected
            );
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                },
            )),
            LifecycleMutationFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::ObjectNotFound),
            ObjectPgActionError::InvalidRequest {
                reason: "not valid for lifecycle publication".to_string(),
            },
            ObjectPgActionError::StaleObjectReadSubject,
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
            ObjectPgActionError::StaleStreamFinalizeSnapshot,
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
        ] {
            assert_eq!(convert(error), LifecycleMutationFailureKind::InternalError);
        }
    }

    #[test]
    fn lifecycle_mutation_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret lifecycle mutation operation";
        const SECRET_SOURCE: &str = "secret lifecycle mutation source";
        let failure = LifecycleMutationFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(failure.kind(), LifecycleMutationFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "lifecycle mutation failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = LifecycleMutationFailure::from_object_pg_action(
            ObjectPgActionError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }),
        );
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn object_metadata_mutation_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| ObjectMetadataMutationFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                ObjectMetadataMutationFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                ObjectMetadataMutationFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                ObjectMetadataMutationFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                ObjectMetadataMutationFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(MetadataError::ObjectNotFound)),
            ObjectMetadataMutationFailureKind::ObjectNotFound
        );
        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectVersionReservationConflict {
                    version_id: crate::VersionId::from_u64(7),
                },
            )),
            ObjectMetadataMutationFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::InvalidRequest {
                reason: "not valid for an admitted metadata mutation".to_string(),
            },
            ObjectPgActionError::StaleObjectReadSubject,
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
            ObjectPgActionError::StaleStreamFinalizeSnapshot,
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
        ] {
            assert_eq!(
                convert(error),
                ObjectMetadataMutationFailureKind::InternalError
            );
        }
    }

    #[test]
    fn object_metadata_mutation_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret object mutation operation";
        const SECRET_SOURCE: &str = "secret object mutation source";
        let failure = ObjectMetadataMutationFailure::from_object_pg_action(
            ObjectPgActionError::Store(StoreError::Io {
                context: SECRET_CONTEXT,
                source: std::io::Error::other(SECRET_SOURCE),
            }),
        );

        assert_eq!(
            failure.kind(),
            ObjectMetadataMutationFailureKind::InternalError
        );
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "object metadata mutation failed");
        let debug = format!("{failure:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET_CONTEXT));
        assert!(!debug.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = ObjectMetadataMutationFailure::from_object_pg_action(
            ObjectPgActionError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }),
        );
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn direct_put_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| DirectPutFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                DirectPutFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                DirectPutFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                DirectPutFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                DirectPutFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(DirectPutFailure::for_test(expected).kind(), expected);
        }
        assert_eq!(
            convert(ObjectPgActionError::SnapshotReinspectionConflict),
            DirectPutFailureKind::SnapshotReinspectionConflict
        );
        assert_eq!(
            DirectPutFailure::for_test(DirectPutFailureKind::SnapshotReinspectionConflict).kind(),
            DirectPutFailureKind::SnapshotReinspectionConflict
        );

        assert_eq!(
            convert(ObjectPgActionError::Store(
                StoreError::MetadataCommandOutcomeUnconfirmed {
                    pg_id: 2,
                    cluster_epoch: ClusterEpoch::INITIAL,
                    log_index: 3,
                },
            )),
            DirectPutFailureKind::InternalError
        );
        assert_eq!(
            convert(ObjectPgActionError::Store(
                StoreError::MetadataCommandIrrevocableConvergencePending {
                    pg_id: 2,
                    cluster_epoch: ClusterEpoch::INITIAL,
                    log_index: 3,
                },
            )),
            DirectPutFailureKind::InternalError
        );
        assert_eq!(
            convert(ObjectPgActionError::Store(
                StoreError::MetadataCommandDependencyConvergencePending {
                    pg_id: 2,
                    cluster_epoch: ClusterEpoch::INITIAL,
                    log_index: 3,
                },
            )),
            DirectPutFailureKind::InternalError
        );

        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                },
            )),
            DirectPutFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::ObjectNotFound),
            ObjectPgActionError::InvalidRequest {
                reason: "crossed direct PutObject authority".to_string(),
            },
            ObjectPgActionError::StaleDirectPutCommitSnapshot,
        ] {
            assert_eq!(convert(error), DirectPutFailureKind::InternalError);
        }
    }

    #[test]
    fn direct_put_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret direct PutObject operation";
        const SECRET_SOURCE: &str = "secret direct PutObject source";
        let failure = DirectPutFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });

        assert_eq!(failure.kind(), DirectPutFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "direct PutObject failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());

        let metadata = DirectPutFailure::from_object_pg_action(ObjectPgActionError::Metadata(
            MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            },
        ));
        assert_eq!(metadata.diagnostic_cause_label(), "metadata_db_error");
        let rendered = format!("{metadata:?} {metadata}");
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&metadata).is_none());
    }

    #[test]
    fn multipart_management_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| MultipartManagementFailure::from_object_pg_action(error).kind();

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                MultipartManagementFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                MultipartManagementFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                MultipartManagementFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                MultipartManagementFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                expected
            );
            assert_eq!(
                MultipartManagementFailure::for_test(expected).kind(),
                expected
            );
        }

        assert_eq!(
            convert(ObjectPgActionError::Metadata(MetadataError::NoSuchUpload {
                upload_id: "opaque-upload".to_string(),
            })),
            MultipartManagementFailureKind::NoSuchUpload
        );
        assert_eq!(
            convert(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                },
            )),
            MultipartManagementFailureKind::MetadataCommandContention
        );
        for error in [
            ObjectPgActionError::Metadata(MetadataError::PartNotFound {
                upload_id: "opaque-upload".to_string(),
                part_number: 3,
            }),
            ObjectPgActionError::StaleMultipartCompletionSnapshot,
            ObjectPgActionError::MultipartConditionalRequestConflict,
            ObjectPgActionError::MultipartPrepublicationBarrierExhausted,
        ] {
            assert_eq!(
                convert(error),
                MultipartManagementFailureKind::InternalError
            );
        }
    }

    #[test]
    fn multipart_completion_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| MultipartCompletionFailure::from_object_pg_action(error);

        let no_such = convert(ObjectPgActionError::Metadata(MetadataError::NoSuchUpload {
            upload_id: "opaque-upload".to_string(),
        }));
        assert_eq!(no_such.kind(), MultipartCompletionFailureKind::NoSuchUpload);

        let missing_part = convert(ObjectPgActionError::Metadata(MetadataError::PartNotFound {
            upload_id: "opaque-upload".to_string(),
            part_number: 19,
        }));
        assert_eq!(
            missing_part.kind(),
            MultipartCompletionFailureKind::PartNotFound
        );
        assert_eq!(missing_part.part_number(), Some(19));

        for (error, expected) in [
            (
                ObjectPgActionError::StaleMultipartCompletionSnapshot,
                MultipartCompletionFailureKind::StaleSnapshot,
            ),
            (
                ObjectPgActionError::MultipartConditionalRequestConflict,
                MultipartCompletionFailureKind::ConditionalRequestConflict,
            ),
            (
                ObjectPgActionError::MultipartPrepublicationBarrierExhausted,
                MultipartCompletionFailureKind::PrepublicationBarrierExhausted,
            ),
            (
                ObjectPgActionError::Metadata(MetadataError::ObjectGenerationReservationConflict {
                    reservation_id: "opaque-reservation".to_string(),
                    generation_id: 7,
                }),
                MultipartCompletionFailureKind::MetadataCommandContention,
            ),
            (
                ObjectPgActionError::InvalidRequest {
                    reason: "crossed multipart capability".to_string(),
                },
                MultipartCompletionFailureKind::InternalError,
            ),
        ] {
            assert_eq!(convert(error).kind(), expected);
        }

        for (class, expected) in [
            (
                StoreOperationFailureClass::ResourceExhausted,
                MultipartCompletionFailureKind::ResourceExhausted,
            ),
            (
                StoreOperationFailureClass::MetadataCommandContention,
                MultipartCompletionFailureKind::MetadataCommandContention,
            ),
            (
                StoreOperationFailureClass::RetryableConvergence,
                MultipartCompletionFailureKind::RetryableConvergence,
            ),
            (
                StoreOperationFailureClass::Other,
                MultipartCompletionFailureKind::InternalError,
            ),
        ] {
            assert_eq!(
                convert(ObjectPgActionError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                ))
                .kind(),
                expected
            );
            assert_eq!(
                MultipartCompletionFailure::for_test(expected).kind(),
                expected
            );
        }
    }

    #[test]
    fn multipart_failures_discard_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret multipart operation";
        const SECRET_SOURCE: &str = "secret multipart source";
        let management = MultipartManagementFailure::from_store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });
        let completion = MultipartCompletionFailure::from_object_pg_action(
            ObjectPgActionError::Metadata(MetadataError::Db {
                context: SECRET_CONTEXT,
                source: DatabaseError::new(SECRET_SOURCE),
            }),
        );

        assert_eq!(management.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(completion.diagnostic_cause_label(), "metadata_db_error");
        for rendered in [
            format!("{management:?} {management}"),
            format!("{completion:?} {completion}"),
        ] {
            assert!(!rendered.contains(SECRET_CONTEXT));
            assert!(!rendered.contains(SECRET_SOURCE));
        }
        assert!(std::error::Error::source(&management).is_none());
        assert!(std::error::Error::source(&completion).is_none());
    }

    #[test]
    fn stream_upload_errors_convert_to_exhaustive_logical_failures() {
        let convert = |error| StreamUploadFailure::from_object_pg_action(error).kind();

        for kind in [
            StreamUploadFailureKind::NoSuchUpload,
            StreamUploadFailureKind::SessionNotFound,
            StreamUploadFailureKind::SessionNotInProgress,
            StreamUploadFailureKind::SegmentConflict,
            StreamUploadFailureKind::SnapshotReinspectionConflict,
            StreamUploadFailureKind::ResourceExhausted,
            StreamUploadFailureKind::MetadataCommandContention,
            StreamUploadFailureKind::RetryableConvergence,
            StreamUploadFailureKind::InvalidRequest,
            StreamUploadFailureKind::InternalError,
        ] {
            assert_eq!(StreamUploadFailure::for_test(kind).kind(), kind);
        }

        let no_such_upload = StreamUploadFailure::for_test(StreamUploadFailureKind::NoSuchUpload);
        assert_eq!(
            no_such_upload.no_such_upload_id(),
            Some("opaque-test-upload-id")
        );
        let invalid = StreamUploadFailure::for_test(StreamUploadFailureKind::InvalidRequest);
        assert_eq!(
            invalid.invalid_request_reason(),
            Some("opaque test invalid request")
        );
        assert_eq!(
            convert(ObjectPgActionError::StaleStreamFinalizeSnapshot),
            StreamUploadFailureKind::InternalError
        );
        assert_eq!(
            convert(ObjectPgActionError::SnapshotReinspectionConflict),
            StreamUploadFailureKind::SnapshotReinspectionConflict
        );
    }

    #[test]
    fn stream_upload_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret stream upload operation";
        const SECRET_SOURCE: &str = "secret stream upload source";
        let failure = StreamUploadFailure::from_object_pg_action(ObjectPgActionError::Store(
            StoreError::Io {
                context: SECRET_CONTEXT,
                source: std::io::Error::other(SECRET_SOURCE),
            },
        ));

        assert_eq!(failure.kind(), StreamUploadFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "stream upload failed");
        let rendered = format!("{failure:?} {failure}");
        assert!(rendered.contains("store_io_failure"));
        assert!(!rendered.contains(SECRET_CONTEXT));
        assert!(!rendered.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());
    }

    #[test]
    fn bucket_write_drain_errors_convert_to_exhaustive_logical_failures() {
        let failure = |error| BucketWriteDrainFailure::from(error).into_kind();

        assert_eq!(
            failure(BucketWriteDrainError::BucketDeleteFinalizeBackpressure),
            BucketWriteDrainFailureKind::SlowDown
        );

        for class in [
            StoreOperationFailureClass::ResourceExhausted,
            StoreOperationFailureClass::RetryableConvergence,
        ] {
            assert_eq!(
                failure(BucketWriteDrainError::Store(
                    crate::test_support::store_error_for_operation_failure_class(class),
                )),
                BucketWriteDrainFailureKind::SlowDown
            );
        }
        assert_eq!(
            failure(BucketWriteDrainError::Store(
                crate::test_support::store_error_for_operation_failure_class(
                    StoreOperationFailureClass::MetadataCommandContention,
                ),
            )),
            BucketWriteDrainFailureKind::OperationAborted
        );
        assert_eq!(
            failure(BucketWriteDrainError::Store(StoreError::NotFound)),
            BucketWriteDrainFailureKind::InternalError
        );

        let bucket = BucketName::try_from("logical-drain-bucket").unwrap();
        assert_eq!(
            failure(BucketWriteDrainError::Metadata(
                MetadataError::StaleBucketMetadataCommand {
                    name: bucket.clone(),
                    bucket_execution_generation: 9,
                },
            )),
            BucketWriteDrainFailureKind::OperationAborted
        );
        assert_eq!(
            failure(BucketWriteDrainError::Metadata(
                MetadataError::BucketNotEmpty
            )),
            BucketWriteDrainFailureKind::BucketNotEmpty
        );
        assert_eq!(
            failure(BucketWriteDrainError::Metadata(
                MetadataError::BucketNotFound {
                    name: bucket.clone(),
                },
            )),
            BucketWriteDrainFailureKind::BucketNotFound { name: bucket }
        );
        assert_eq!(
            failure(BucketWriteDrainError::Metadata(
                MetadataError::ObjectNotFound
            )),
            BucketWriteDrainFailureKind::InternalError
        );
    }

    #[test]
    fn bucket_write_drain_failure_retains_bounded_metadata_diagnostic_category() {
        let bucket = BucketName::try_from("diagnostic-drain-bucket").unwrap();
        let cases = [
            (
                BucketWriteDrainError::Metadata(MetadataError::Db {
                    context: "secret database operation",
                    source: DatabaseError::new("secret database detail"),
                }),
                "metadata_db_error",
            ),
            (
                BucketWriteDrainError::Metadata(MetadataError::StaleBucketMetadataCommand {
                    name: bucket,
                    bucket_execution_generation: 7,
                }),
                "stale_bucket_metadata_command",
            ),
            (
                BucketWriteDrainError::Metadata(MetadataError::ObjectVersionReservationConflict {
                    version_id: crate::VersionId::from_u64(9),
                }),
                "object_version_reservation_conflict",
            ),
        ];

        for (error, expected_label) in cases {
            let failure = BucketWriteDrainFailure::from(error);
            assert_eq!(failure.diagnostic_cause_label(), expected_label);
            let rendered = format!("{failure:?} {failure}");
            assert!(!rendered.contains("secret"));
            assert!(std::error::Error::source(&failure).is_none());
        }
    }

    #[test]
    fn bucket_write_drain_failure_discards_raw_diagnostic_detail() {
        const SECRET_CONTEXT: &str = "secret bucket drain operation";
        const SECRET_SOURCE: &str = "secret bucket drain source";
        let failure = BucketWriteDrainFailure::from(BucketWriteDrainError::Store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        }));

        assert_eq!(failure.kind(), &BucketWriteDrainFailureKind::InternalError);
        assert_eq!(failure.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(failure.to_string(), "bucket write drain failed");
        let debug = format!("{failure:?}");
        assert!(debug.contains("store_io_failure"));
        assert!(!debug.contains(SECRET_CONTEXT));
        assert!(!debug.contains(SECRET_SOURCE));
        assert!(std::error::Error::source(&failure).is_none());
    }

    #[test]
    fn exported_storage_wrapper_debug_redacts_nested_diagnostics() {
        const SECRET_CONTEXT: &str = "secret exported wrapper operation";
        const SECRET_SOURCE: &str = "secret exported wrapper source";
        let snapshot = BucketSnapshotLoadError::Store(StoreError::Io {
            context: SECRET_CONTEXT,
            source: std::io::Error::other(SECRET_SOURCE),
        });
        let object = ObjectPgActionError::InvalidRequest {
            reason: "secret invalid request detail".to_string(),
        };

        assert_eq!(snapshot.diagnostic_cause_label(), "store_io_failure");
        assert_eq!(snapshot.to_string(), "bucket snapshot load failed");
        assert_eq!(object.diagnostic_cause_label(), "invalid_request");
        assert_eq!(object.to_string(), "object placement-group action failed");
        for rendered in [format!("{snapshot:?}"), format!("{object:?}")] {
            assert!(!rendered.contains("secret"));
            assert!(!rendered.contains(SECRET_CONTEXT));
            assert!(!rendered.contains(SECRET_SOURCE));
        }
        assert!(std::error::Error::source(&snapshot).is_none());
        assert!(std::error::Error::source(&object).is_none());
    }

    #[test]
    fn metadata_contention_classification_is_storage_owned() {
        let bucket = crate::types::BucketName::try_from("bucket".to_string()).unwrap();
        let key = crate::types::ObjectKey::try_from("key".to_string()).unwrap();
        for failure in [
            MetadataError::BucketWriteReservationConflict {
                reservation_id: "reservation".to_string(),
            },
            MetadataError::BucketWriteReservationNotFound {
                reservation_id: "reservation".to_string(),
            },
            MetadataError::ObjectGenerationReservationConflict {
                reservation_id: "reservation".to_string(),
                generation_id: 1,
            },
            MetadataError::ObjectVersionReservationConflict {
                version_id: crate::types::VersionId::from_u64(1),
            },
            MetadataError::StaleBucketMetadataCommand {
                name: bucket.clone(),
                bucket_execution_generation: 1,
            },
            MetadataError::StaleObjectWriteCommand {
                bucket,
                key,
                write_sequence: 1,
                generation_id: Some(1),
            },
        ] {
            assert!(failure.is_command_contention());
            assert!(ObjectPgActionError::Metadata(failure).is_metadata_command_contention());
        }

        assert!(!MetadataError::ObjectNotFound.is_command_contention());
        assert!(!ObjectPgActionError::Store(StoreError::NotFound).is_metadata_command_contention());
        assert!(
            ObjectPgActionError::Store(StoreError::MetadataCommandContention { context: "test" })
                .is_metadata_command_contention()
        );
    }

    #[test]
    fn metadata_transfer_route_refresh_policy_is_storage_owned_and_exhaustive() {
        for code in [
            StorageRpcErrorCode::StaleShardLocation,
            StorageRpcErrorCode::MetadataCommandContention,
            StorageRpcErrorCode::MetadataTransferHistoricalRouteActive,
            StorageRpcErrorCode::TransportTimeout,
            StorageRpcErrorCode::TransportClosed,
        ] {
            assert!(
                PgMetadataTransferError::Store(remote_failure(code)).requires_route_refresh_retry(),
                "{code:?} should refresh the metadata-transfer route"
            );
        }
        for code in [
            StorageRpcErrorCode::InactivePgRoute,
            StorageRpcErrorCode::NonActingSetAccess,
            StorageRpcErrorCode::WrongClusterEpoch,
            StorageRpcErrorCode::Internal,
        ] {
            assert!(
                !PgMetadataTransferError::Store(remote_failure(code))
                    .requires_route_refresh_retry(),
                "{code:?} must not select route-refresh retry"
            );
        }

        for error in [
            StoreError::RouteMapExpired {
                cluster_epoch: ClusterEpoch::INITIAL,
                valid_until_ms: 1,
                now_ms: 2,
            },
            StoreError::StaleMetadataOperation {
                pg_id: 2,
                operation_epoch: ClusterEpoch::INITIAL,
                current_epoch: ClusterEpoch::new(2).unwrap(),
            },
            StoreError::StaleMetadataRoute {
                pg_id: 2,
                route_epoch: ClusterEpoch::INITIAL,
                current_epoch: ClusterEpoch::new(2).unwrap(),
            },
            StoreError::StaleShardLocation {
                node_id: 1,
                pg_id: 2,
                location_epoch: ClusterEpoch::INITIAL,
                current_epoch: ClusterEpoch::new(2).unwrap(),
            },
        ] {
            assert!(PgMetadataTransferError::Store(error).requires_route_refresh_retry());
        }

        let nested = StoreError::ShardStore {
            node_id: 1,
            pg_id: 2,
            cluster_epoch: ClusterEpoch::INITIAL,
            source: Box::new(StoreError::RouteMapExpired {
                cluster_epoch: ClusterEpoch::INITIAL,
                valid_until_ms: 1,
                now_ms: 2,
            }),
        };
        assert!(PgMetadataTransferError::Store(nested).requires_route_refresh_retry());

        let applied = PgMetadataTransferError::Apply(BucketSnapshotLoadError::Store(
            StoreError::RouteMapExpired {
                cluster_epoch: ClusterEpoch::INITIAL,
                valid_until_ms: 1,
                now_ms: 2,
            },
        ));
        assert!(applied.requires_route_refresh_retry());

        let stale_reconstruction = PgMetadataTransferError::reconstruction(
            crate::peering::PgPeeringReconstructionError::StaleReplicaEpoch {
                node_id: crate::NodeId::new(1),
                replica_epoch: ClusterEpoch::INITIAL,
                cluster_epoch: ClusterEpoch::new(2).unwrap(),
            },
        );
        assert!(matches!(
            stale_reconstruction,
            PgMetadataTransferError::RouteRefreshRequired { .. }
        ));
        assert!(stale_reconstruction.requires_route_refresh_retry());

        let pending_reconstruction = PgMetadataTransferError::reconstruction(
            crate::peering::PgPeeringReconstructionError::PendingMetadataCommand {
                node_id: crate::NodeId::new(1),
            },
        );
        assert!(matches!(
            pending_reconstruction,
            PgMetadataTransferError::PendingMetadataCommand { .. }
        ));
        assert!(!pending_reconstruction.requires_route_refresh_retry());
        assert!(pending_reconstruction.is_transient_import_blocker());

        let insufficient_evidence = PgMetadataTransferError::reconstruction(
            crate::peering::PgPeeringReconstructionError::TerminalPendingDispositionUnconfirmed {
                node_id: crate::NodeId::new(1),
                pg_id: crate::types::PgId::new(2),
                log_index: 3,
                floor_index: 3,
            },
        );
        assert!(matches!(
            insufficient_evidence,
            PgMetadataTransferError::TerminalPendingDispositionUnconfirmed { .. }
        ));
        assert!(!insufficient_evidence.requires_route_refresh_retry());
        assert!(insufficient_evidence.is_transient_import_blocker());

        let permanent_reconstruction = PgMetadataTransferError::reconstruction(
            crate::peering::PgPeeringReconstructionError::PrimaryMissing {
                primary: crate::NodeId::new(1),
            },
        );
        assert!(matches!(
            permanent_reconstruction,
            PgMetadataTransferError::Reconstruction { .. }
        ));
        assert!(!permanent_reconstruction.requires_route_refresh_retry());
        assert!(!permanent_reconstruction.is_transient_import_blocker());
    }

    #[test]
    fn storage_node_failure_formatting_and_diagnostics_are_redacted() {
        const SECRET: &str = "remote storage-node secret diagnostic";
        let failure = StoreError::StorageRpc {
            node_id: 7,
            operation: "test operation",
            failure: StorageRpcErrorCode::Internal,
            detail: StorageNodeFailureDetail::new(SECRET),
        };

        let display = failure.to_string();
        let debug = format!("{failure:?}");
        assert!(!display.contains(SECRET));
        assert!(!debug.contains(SECRET));
        assert!(!debug.contains("Internal"));
        assert_eq!(failure.diagnostic_kind(), "storage_node_failure");
        assert_eq!(
            remote_failure(StorageRpcErrorCode::TransportClosed).diagnostic_kind(),
            "storage_node_failure"
        );

        let exhausted = StoreError::StorageRpcResourceExhausted {
            node_id: 7,
            operation: "test operation",
            detail: StorageNodeFailureDetail::new(SECRET),
        };
        assert!(!exhausted.to_string().contains(SECRET));
        assert!(!format!("{exhausted:?}").contains(SECRET));
    }
}
