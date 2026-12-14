// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::{ObjectPgActionError, StorageRpcWireErrorCode, StoreError};

/// Positive, storage-owned evidence, separate from the historical retry class.
/// An opaque failure owns this value; supplying a value cannot forge a failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageExecutionCause {
    Pressure(StoragePressureCause),
    OptimisticInvalidation,
    ObservedObjectMutation { work_exhausted: bool },
    Unclassified,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoragePressureCause {
    Capacity,
    RouteUnavailable,
    Deadline,
    RetryWorkExhausted,
}

pub(super) fn store_cause(error: &StoreError) -> StorageExecutionCause {
    use StorageExecutionCause as C;
    use StoragePressureCause as P;
    match error {
        StoreError::ShardStore { source, .. } => store_cause(source),
        StoreError::ClusterMapHistoryReferenceLimitExceeded { .. }
        | StoreError::StorageRpcResourceExhausted { .. } => C::Pressure(P::Capacity),
        StoreError::OperationDeadlineExceeded { .. }
        | StoreError::StorageRpcDeadlineExceeded { .. } => C::Pressure(P::Deadline),
        StoreError::MetadataCommandRetryWorkExhausted {
            observed_put_mutation: true,
            ..
        } => C::ObservedObjectMutation {
            work_exhausted: true,
        },
        StoreError::MetadataCommandRetryWorkExhausted { .. } => C::Pressure(P::RetryWorkExhausted),
        StoreError::StalePayloadOperation { .. }
        | StoreError::StaleMetadataPrimaryBridge { .. }
        | StoreError::StaleMetadataOperation { .. }
        | StoreError::StaleMetadataRoute { .. }
        | StoreError::RouteMapExpired { .. }
        | StoreError::StaleShardOperation { .. }
        | StoreError::StaleShardLocation { .. }
        | StoreError::PgNotActive { .. }
        | StoreError::ShardPgNotActive { .. }
        | StoreError::PgAllocationLifetimeUnavailable { .. } => C::Pressure(P::RouteUnavailable),
        StoreError::StorageRpc { failure, .. } => match failure.wire_code() {
            StorageRpcWireErrorCode::ResourceExhausted => C::Pressure(P::Capacity),
            StorageRpcWireErrorCode::TransportTimeout => C::Pressure(P::Deadline),
            StorageRpcWireErrorCode::StaleShardLocation
            | StorageRpcWireErrorCode::InactivePgRoute
            | StorageRpcWireErrorCode::NonActingSetAccess
            | StorageRpcWireErrorCode::WrongClusterEpoch => C::Pressure(P::RouteUnavailable),
            // In particular neither broad remote contention, a closed transport,
            // nor mutation uncertainty is evidence of request pressure. The
            // publication knowledge is retained independently by the failure.
            _ => C::Unclassified,
        },
        StoreError::MetadataCommandLogConflict { .. }
        | StoreError::MetadataCommandLogGap { .. }
        | StoreError::MetadataCommandPendingConflict { .. }
        | StoreError::StaleMetadataReadProof { .. }
        | StoreError::StaleMetadataCommand { .. } => C::OptimisticInvalidation,
        _ => C::Unclassified,
    }
}

pub(super) fn object_cause(error: &ObjectPgActionError) -> StorageExecutionCause {
    match error {
        ObjectPgActionError::Store(source)
        | ObjectPgActionError::Metadata(super::MetadataError::RouteEffectRejected { source }) => {
            store_cause(source)
        }
        ObjectPgActionError::ObservedPutMutationConflict { work_exhausted } => {
            StorageExecutionCause::ObservedObjectMutation {
                work_exhausted: *work_exhausted,
            }
        }
        ObjectPgActionError::SnapshotReinspectionConflict
        | ObjectPgActionError::StaleDirectPutCommitSnapshot
        | ObjectPgActionError::StaleStreamFinalizeSnapshot => {
            StorageExecutionCause::OptimisticInvalidation
        }
        _ => StorageExecutionCause::Unclassified,
    }
}
