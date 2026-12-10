// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Test-only retained bucket release using its dedicated authenticated role.

use super::*;
use crate::node_runtime::pg_store::PgStore;
use crate::storage_rpc::complete_peering_finalizer_release as wire;
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "admit remote Peering finalizer release";

fn mismatch() -> StorageRpcErrorResponse {
    StorageRpcErrorResponse {
        code: StorageRpcErrorCode::StaleShardLocation,
        message:
            "Peering finalizer release requires its exact retained bucket and object selection"
                .into(),
    }
}

/// Only the receiver's admission can join request custody to the pinned
/// runtime map and locked bucket store. It cannot be manufactured by SQL callers.
pub(in crate::node_runtime) struct AdmittedPeeringFinalizerRelease<'a> {
    request: wire::Request,
    pg: &'a PgStore,
    _permit: &'a StorageNodeRouteAdmissionPermit,
    _current: std::sync::RwLockReadGuard<'a, StorageNodeRuntimeRouteState>,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}

impl AdmittedPeeringFinalizerRelease<'_> {
    pub(in crate::node_runtime) fn sql_subject(
        &self,
        pg: &PgStore,
    ) -> Result<(&BucketWriteReservationProof, Instant), StoreError> {
        if !std::ptr::eq(self.pg, pg) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        let (prepare, _, _, proof_epoch) = self.request.subject();
        require_live(
            self.fence,
            proof_epoch,
            self.deadline,
            prepare.applied.restart.route().deadline,
        )?;
        Ok((self.request.proof(), self.deadline))
    }

    fn release(self, topology: &crate::PgTopology) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        let response = self
            .request
            .encode_confirmation(topology)
            .map_err(|_| mismatch())?;
        self.pg
            .apply_admitted_peering_finalizer_release(&self)
            .map_err(|error| match error {
                MetadataError::RouteEffectRejected { source } => store_error_response(source),
                MetadataError::BucketWriteReservationConflict { .. } => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::BucketWriteReservationConflict,
                    message: "retained reservation differs from the authorized proof".into(),
                },
                _ => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::Internal,
                    message: "retained reservation release failed".into(),
                },
            })?;
        self.sql_subject(self.pg).map_err(store_error_response)?;
        Ok(response)
    }
}

fn require_live(
    fence: AdmittedRouteEffectFence,
    epoch: ClusterEpoch,
    deadline: Instant,
    portable: crate::storage_rpc::StorageRpcOperationDeadline,
) -> Result<(), StoreError> {
    if crate::clock::current_time_millis() >= portable.portable_wall_valid_until_ms {
        return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
    }
    fence.require_valid_for(epoch)?;
    crate::node_client::require_metadata_command_operation_deadline(deadline)
}

impl StorageNodeConnectionHandler {
    pub(super) fn staging_peering_finalizer_release(
        &self,
        session: &StorageNodeSession,
        permit: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        if !session.metadata_command_guards.is_empty() {
            return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: "Peering finalizer release requires a standalone session".into(),
            });
        }
        match self.with_remote_finalizer_release_admission(
            permit,
            payload,
            || {},
            |admission| admission.release(self.node.pg_topology()),
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    fn validate_finalizer_release_projection(
        &self,
        request: &wire::Request,
        current: &StorageNodeRuntimeRouteState,
    ) -> Result<(), StorageRpcErrorResponse> {
        let (prepare, target, _, proof_epoch) = request.subject();
        let handoff = prepare.applied;
        let route = handoff.restart.route();
        let report = handoff.restart.source();
        let projection = current
            .peering_selection_route
            .as_deref()
            .ok_or_else(mismatch)?;
        let object = self
            .config
            .pg_routes
            .iter()
            .find(|entry| entry.pg_id == route.pg.get())
            .ok_or_else(mismatch)?;
        if !Arc::ptr_eq(&self.config, &current.config)
            || self.route_map_lease != current.route_map_lease
            || self.config.cluster_epoch != route.epoch
            || target.node != self.config.node_id
            || current.process_incarnation != Some(target.process.get())
            || projection.process_incarnation(target.node) != Some(target.process.get())
            || projection.raft_term() != Some(handoff.term.get())
            || projection.process_incarnation(route.node) != Some(handoff.process.get())
            || projection.historical_primary(proof_epoch, target.pg) != Some(target.node)
            || projection.require_finalizer_release_cohort(object, report)
                != Some((handoff.authority, handoff.cohort))
        {
            return Err(mismatch());
        }
        Ok(())
    }

    /// Validate admission before waiting and again with the exact projection
    /// pinned after acquiring the bucket PG. Neither guard can escape.
    fn with_remote_finalizer_release_admission<T>(
        &self,
        permit: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
        before_bucket_lock: impl FnOnce(),
        action: impl FnOnce(AdmittedPeeringFinalizerRelease<'_>) -> Result<T, StorageRpcErrorResponse>,
    ) -> Result<T, StorageRpcErrorResponse> {
        if self.rpc_auth.is_none() {
            return Err(mismatch());
        }
        let request = wire::Request::decode(payload, self.node.pg_topology()).map_err(|error| {
            StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            }
        })?;
        let (prepare, target, bucket, proof_epoch) = request.subject();
        let route = prepare.applied.restart.route();
        let pg = self.validate_retained_bucket_write_route(
            permit,
            target.node,
            proof_epoch,
            target.pg,
            bucket,
            OPERATION,
        )?;
        let captured = {
            let current = self
                .runtime_route_source
                .try_read()
                .map_err(|_| mismatch())?;
            self.validate_finalizer_release_projection(&request, &current)?;
            current
                .peering_selection_route
                .clone()
                .ok_or_else(mismatch)?
        };
        let configured = self.bounded_historical_metadata_command_fence(proof_epoch, target.pg)?;
        let fence = configured
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(proof_epoch))
            .and_then(|fence| {
                let bound = fence
                    .deadline()
                    .ok_or(StoreError::OperationDeadlineExceeded { context: OPERATION })?;
                fence.constrain_forwarded_cutoff(
                    route.deadline.portable_wall_valid_until_ms,
                    bound.local_valid_until_monotonic_ms(),
                )
            })
            .map_err(store_error_response)?;
        let now = Instant::now();
        let local = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms();
        let deadline = now
            .checked_add(Duration::from_millis(
                local.saturating_sub(crate::clock::monotonic_time_millis()),
            ))
            .unwrap_or(now)
            .min(now + storage_node_rpc_io_timeout(self.rpc_auth.as_deref()));
        require_live(fence, proof_epoch, deadline, route.deadline).map_err(store_error_response)?;
        before_bucket_lock();
        let bucket_pg = self
            .node
            .get_pg_until(pg.get(), deadline)
            .map_err(store_error_response)?;
        let current = self
            .runtime_route_source
            .try_read()
            .map_err(|_| mismatch())?;
        if !current
            .peering_selection_route
            .as_ref()
            .is_some_and(|projection| Arc::ptr_eq(projection, &captured))
        {
            return Err(mismatch());
        }
        self.validate_finalizer_release_projection(&request, &current)?;
        require_live(fence, proof_epoch, deadline, route.deadline).map_err(store_error_response)?;
        action(AdmittedPeeringFinalizerRelease {
            request,
            pg: &bucket_pg,
            _permit: permit,
            _current: current,
            fence,
            deadline,
        })
    }
}

impl StorageNodeServer {
    /// Local fixture for admission only. No unsigned network route is exposed.
    pub(in crate::node_runtime) fn test_inspect_remote_finalizer_release_admission(
        &self,
        payload: &[u8],
        before_bucket_lock: impl FnOnce(),
    ) -> Result<(), StorageRpcErrorResponse> {
        let permit = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup);
        self.connection_handler()
            .with_remote_finalizer_release_admission(&permit, payload, before_bucket_lock, |_| {
                Ok(())
            })
    }

    /// Local fixture for the exact effect, with no authenticated RPC opcode.
    pub(in crate::node_runtime) fn test_apply_remote_finalizer_release(
        &self,
        payload: &[u8],
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        let permit = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup);
        let handler = self.connection_handler();
        handler.with_remote_finalizer_release_admission(
            &permit,
            payload,
            || {},
            |admission| admission.release(handler.node.pg_topology()),
        )
    }
}
