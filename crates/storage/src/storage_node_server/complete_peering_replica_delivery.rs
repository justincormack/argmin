// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One-shot peer progress receiver and test-only delivery. The storage process credential
//! identifies the primary; the wire fields are not a publication certificate.

use super::*;
use crate::node_runtime::pg_store::PgStore;
use crate::storage_rpc::{complete_peering_replica_delivery as wire, complete_settled_prefix};
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "admit authenticated Peering replica delivery";

#[cfg(test)]
thread_local! {
    static LOSE_COMMITTED_REPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn test_lose_committed_reply(response: &StorageRpcFrame) -> bool {
    if response.kind != StorageRpcMessageKind::StagingPeeringReplicaDelivery
        || !LOSE_COMMITTED_REPLY.with(|slot| slot.replace(false))
    {
        return false;
    }
    assert!(
        crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            .unwrap()
            .is_ok()
    );
    true
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_accept_one_peering_replica_with_lost_reply(
        &self,
    ) -> Result<(), StorageNodeServerError> {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                LOSE_COMMITTED_REPLY.with(|slot| slot.set(self.0));
            }
        }
        let _reset = Reset(LOSE_COMMITTED_REPLY.with(|slot| slot.replace(true)));
        self.accept_one()
    }
}

fn rejection(code: StorageRpcErrorCode, message: &str) -> StorageRpcErrorResponse {
    StorageRpcErrorResponse {
        code,
        message: message.into(),
    }
}

fn stale() -> StorageRpcErrorResponse {
    rejection(StorageRpcErrorCode::StaleShardLocation, OPERATION)
}

fn contention() -> StorageRpcErrorResponse {
    rejection(StorageRpcErrorCode::ResourceExhausted, OPERATION)
}

struct HeldPeeringReplicaSection<'a> {
    handler: &'a StorageNodeConnectionHandler,
    store: &'a PgStore,
    route: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    request: wire::Request<'a>,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

#[cfg(test)]
pub(in crate::node_runtime) struct ReceivedPeeringReplicaAuthority<'a>(
    HeldPeeringReplicaSection<'a>,
);
pub(in crate::node_runtime) struct ReceivedPeeringReplicaProbe<'a>(HeldPeeringReplicaSection<'a>);

type ReplicaStoreInputs<'a> = (
    wire::Request<'a>,
    &'a crate::PgTopology,
    Instant,
    AdmittedRouteEffectFence,
);

#[cfg(test)]
impl ReceivedPeeringReplicaAuthority<'_> {
    pub(in crate::node_runtime) fn require_store(
        &self,
        store: &PgStore,
    ) -> Result<ReplicaStoreInputs<'_>, StoreError> {
        self.0.require_store(store)
    }
}

impl ReceivedPeeringReplicaProbe<'_> {
    pub(in crate::node_runtime) fn require_store(
        &self,
        store: &PgStore,
    ) -> Result<ReplicaStoreInputs<'_>, StoreError> {
        self.0.require_store(store)
    }
}

impl HeldPeeringReplicaSection<'_> {
    fn require_store(&self, store: &PgStore) -> Result<ReplicaStoreInputs<'_>, StoreError> {
        let request = self.request;
        if !std::ptr::eq(store, self.store)
            || self.section.released
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.handler.metadata_command_locks.state,
            )
            || self.section.pg_id != request.route.pg
            || store.pg_id() != request.route.pg.get()
            || self
                .handler
                .validate_active_admission(self.route, OPERATION)
                .is_err()
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        self.fence.require_valid_for(request.route.epoch)?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok((
            request,
            self.handler.node.pg_topology(),
            self.deadline,
            self.fence,
        ))
    }
}

enum ReplicaRequest<'a> {
    #[cfg(test)]
    Delivery(wire::ReceivedRequest<'a>),
    Probe(wire::ReceivedProbe<'a>),
}

pub(super) fn handles(kind: StorageRpcMessageKind) -> bool {
    match kind {
        #[cfg(test)]
        StorageRpcMessageKind::StagingPeeringReplicaDelivery => true,
        StorageRpcMessageKind::StagingPeeringReplicaProgress => true,
        _ => false,
    }
}

impl StorageNodeConnectionHandler {
    pub(super) fn peering_replica_delivery_frame(
        &self,
        frame: &StorageRpcFrame,
        authenticated: Option<&StorageRpcResponseSigningContext>,
        borrowing_section: bool,
    ) -> Result<StorageRpcFrame, StorageNodeServerError> {
        let result = self.receive_peering_replica_delivery(
            frame.kind,
            &frame.payload,
            authenticated,
            borrowing_section,
        );
        let mut payload = match result {
            Ok(bytes) => Ok(encode_storage_rpc_success_response(&bytes)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
        .map_err(|error| StorageNodeServerError::ResponsePayload {
            message: error.to_string(),
        })?;
        set_storage_rpc_response_connection_reusable(&mut payload, false).map_err(|error| {
            StorageNodeServerError::ResponsePayload {
                message: error.to_string(),
            }
        })?;
        Ok(StorageRpcFrame {
            kind: frame.kind,
            request_id: frame.request_id,
            payload,
        })
    }

    fn receive_peering_replica_delivery(
        &self,
        kind: StorageRpcMessageKind,
        bytes: &[u8],
        authenticated: Option<&StorageRpcResponseSigningContext>,
        borrowing_section: bool,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        #[cfg(test)]
        if kind == StorageRpcMessageKind::StagingPeeringReplicaDelivery
            && !self.complete_log_operations
        {
            return Err(rejection(
                StorageRpcErrorCode::UnsupportedOperation,
                OPERATION,
            ));
        }
        let (primary, incarnation) = authenticated
            .and_then(StorageRpcResponseSigningContext::storage_node_incarnation)
            .ok_or_else(stale)?;
        if borrowing_section {
            return Err(stale());
        }
        let start = Instant::now();
        let request = match kind {
            #[cfg(test)]
            StorageRpcMessageKind::StagingPeeringReplicaDelivery => {
                wire::ReceivedRequest::decode(bytes).map(ReplicaRequest::Delivery)
            }
            StorageRpcMessageKind::StagingPeeringReplicaProgress => {
                wire::ReceivedProbe::decode(bytes).map(ReplicaRequest::Probe)
            }
            _ => return Err(stale()),
        }
        .map_err(|error| rejection(StorageRpcErrorCode::PayloadDecode, &error.to_string()))?;
        let subject = match &request {
            #[cfg(test)]
            ReplicaRequest::Delivery(request) => request.request(),
            ReplicaRequest::Probe(request) => request.request(),
        };
        let route = subject.route;
        let topology = self.node.pg_topology();
        let captured = self
            .runtime_route_source
            .try_read()
            .map_err(|_| contention())?
            .clone();
        let config = &captured.config;
        let installed = captured
            .peering_selection_route
            .as_ref()
            .ok_or_else(stale)?;
        #[cfg(test)]
        let candidate = self.complete_log_operations;
        #[cfg(not(test))]
        let candidate = false;
        if !candidate && installed.raft_term().is_none() {
            return Err(stale());
        }
        let configured = config
            .pg_routes
            .iter()
            .find(|entry| entry.pg_id == route.pg.get())
            .ok_or_else(stale)?;
        if primary != subject.source.reporting_node_id()
            || primary == route.node
            || installed.process_incarnation(primary) != Some(incarnation)
            || route.node != config.node_id
            || route.epoch != config.cluster_epoch
            || !topology.contains_pg(route.pg)
            || route.topology != complete_settled_prefix::topology_digest(topology)
            || !config.admits_peering_restart_member(route.pg, subject.source)
            || installed.require_cohort(configured, subject.source)
                != Some((subject.authority, subject.cohort))
        {
            return Err(stale());
        }
        let local = StorageNodeRouteFence::current(config, captured.route_map_lease);
        let fence = local
            .intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
                route.epoch,
                local.valid_until_ms.ok_or_else(stale)?,
                route.deadline.portable_wall_valid_until_ms,
            ))
            .map_err(store_error_response)?;
        fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        let now = Instant::now();
        let lease_deadline = fence
            .deadline()
            .ok_or_else(stale)?
            .local_valid_until_monotonic_ms();
        let deadline = route
            .deadline
            .local_deadline()
            .min(
                now.checked_add(Duration::from_millis(
                    lease_deadline.saturating_sub(crate::clock::monotonic_time_millis()),
                ))
                .unwrap_or(now),
            )
            .min(
                start
                    .checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                    .unwrap_or(start),
            );
        let admission = self
            .route_admission
            .try_acquire_active()
            .ok_or_else(contention)?;
        let section = self
            .metadata_command_locks
            .acquire_until(route.node, route.pg, None, deadline)?;
        let store = self
            .node
            .get_pg_until(route.pg.get(), deadline)
            .map_err(store_error_response)?;
        let current = self
            .runtime_route_source
            .try_read()
            .map_err(|_| contention())?;
        if !Arc::ptr_eq(&current.config, config)
            || current.route_map_lease != captured.route_map_lease
            || current.process_incarnation != captured.process_incarnation
            || current
                .peering_selection_route
                .as_ref()
                .is_none_or(|route| !Arc::ptr_eq(route, installed))
        {
            return Err(stale());
        }
        let held = HeldPeeringReplicaSection {
            handler: self,
            store: &store,
            route: &admission,
            section: &section,
            request: subject,
            deadline,
            fence,
        };
        let reply = match request {
            #[cfg(test)]
            ReplicaRequest::Delivery(request) => {
                let applied = store
                    .apply_received_peering_replica_delivery(&ReceivedPeeringReplicaAuthority(held))
                    .map_err(store_error_response)?;
                request.encode_confirmation(applied)
            }
            ReplicaRequest::Probe(request) => {
                let probe = ReceivedPeeringReplicaProbe(held);
                let progress = store
                    .inspect_received_peering_replica_progress(&probe)
                    .map_err(store_error_response)?;
                let reply = request.encode_progress(progress);
                probe.require_store(&store).map_err(store_error_response)?;
                reply
            }
        };
        drop(current);
        reply.map_err(|error| rejection(StorageRpcErrorCode::Internal, &error.to_string()))
    }
}
