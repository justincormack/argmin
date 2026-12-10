// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authenticated historical source inspection in a current Peering placement.
//! It does not attest that the sender has a control-plane nomination and
//! cannot substitute for a future receiver's mutation authority.

use super::*;
use crate::control_plane::PendingMetadataCommandRecovery;
use crate::node_runtime::pg_store::{CompleteSettledPrefixError, PgStore};
use crate::storage_rpc::complete_peering_abandonment as wire;
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "Peering UploadPart abandonment inspection";

pub(in crate::node_runtime) struct PeeringAbandonmentReadAuthority<'a> {
    request: &'a wire::Request<'a>,
    pg: &'a PgStore,
    topology: &'a crate::PgTopology,
    report: PendingMetadataCommandRecovery,
    _permit: &'a StorageNodeRouteAdmissionPermit,
    _section: &'a StorageNodeMetadataCommandGuard,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

impl PeeringAbandonmentReadAuthority<'_> {
    pub(in crate::node_runtime) fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        if !std::ptr::eq(self.pg, pg) || pg.pg_id() != self.request.source.route.pg.get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        self.fence
            .require_valid_for(self.request.source.route.epoch)?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn request(&self) -> &wire::Request<'_> {
        self.request
    }
    pub(in crate::node_runtime) fn topology(&self) -> &crate::PgTopology {
        self.topology
    }
    pub(in crate::node_runtime) fn report(&self) -> PendingMetadataCommandRecovery {
        self.report
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime) fn fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
}

impl StorageNodeConnectionHandler {
    pub(super) fn staging_peering_abandonment_inspect(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        match self.inspect_peering_abandonment(session, admission, payload) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    fn inspect_peering_abandonment(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<[u8; wire::REPLY_BYTES], StorageRpcErrorResponse> {
        #[cfg(any(test, feature = "test-hooks"))]
        let enabled = self.complete_log_operations;
        #[cfg(not(any(test, feature = "test-hooks")))]
        let enabled = false;
        if !enabled {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: "Peering abandonment inspection is not enabled".into(),
            });
        }
        self.validate_active_admission(admission, OPERATION)?;
        let request = wire::Request::decode(payload).map_err(|error| StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: error.to_string(),
        })?;
        let route = request.source.route;
        let old_epoch = request.prefix.cluster_epoch;
        let topology = self.node.pg_topology();
        let mismatch = || {
            StorageRpcErrorResponse {
            code: StorageRpcErrorCode::StaleShardLocation,
            message: "Peering abandonment inspection requires the exact report and unchanged current Peering cohort".into(),
        }
        };
        if route.epoch != self.config.cluster_epoch
            || route.topology
                != crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
        {
            return Err(mismatch());
        }
        self.validate_historical_active_pg_route_for_metadata_command_recovery(
            route.node, old_epoch, route.pg,
        )?;
        let old = self
            .config
            .historical_pg_routes
            .iter()
            .find(|pg| pg.pg_id == route.pg.get() && pg.cluster_epoch == old_epoch)
            .ok_or_else(mismatch)?;
        let current = self
            .config
            .pg_routes
            .iter()
            .find(|pg| pg.pg_id == route.pg.get() && pg.cluster_epoch == route.epoch)
            .ok_or_else(mismatch)?;
        if current.state != PgState::Peering
            || current.metadata_transfer_destination_epoch.is_some()
            || old.acting_set.len() != current.acting_set.len()
            || !old
                .acting_set
                .iter()
                .all(|node| current.acting_set.contains(node))
        {
            return Err(mismatch());
        }
        let (_, report) = self
            .config
            .pending_metadata_command_recoveries
            .iter()
            .find(|(pg, _)| *pg == route.pg)
            .ok_or_else(mismatch)?;
        let pending = report.pending();
        let configured = self.bounded_historical_metadata_command_fence(route.epoch, route.pg)?;
        let wire_cutoff = route.deadline.portable_wall_valid_until_ms;
        let fence = configured
            .intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
                route.epoch,
                wire_cutoff,
                wire_cutoff,
            ))
            .map_err(store_error_response)?;
        fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        let now = Instant::now();
        let cutoff = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms();
        let deadline = now
            .checked_add(Duration::from_millis(
                cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
            ))
            .unwrap_or(now)
            .min(
                now.checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                    .unwrap_or(now),
            );
        if report.reporting_node_id() != old.primary_node_id
            || pending.cluster_epoch() != old_epoch
            || pending.log_index() != request.source.source_index.get()
            || pending.command_checksum() != request.source.source_checksum
            || pending.command_sha256() != checksum::sha256::digest(request.source.source)
        {
            return Err(mismatch());
        }
        let section = self
            .metadata_command_pg_guard_until(session, route.pg, Some(deadline))?
            .ok_or_else(mismatch)?;
        let pg = self
            .node
            .get_pg_until(route.pg.get(), deadline)
            .map_err(store_error_response)?;
        let authority = PeeringAbandonmentReadAuthority {
            request: &request,
            pg: &pg,
            topology,
            report: *report,
            _permit: admission,
            _section: &section,
            deadline,
            fence,
        };
        pg.inspect_admitted_peering_abandonment_source(&authority)
            .map_err(|error| match error {
                CompleteSettledPrefixError::Store(error) => store_error_response(error),
                error => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::Internal,
                    message: error.to_string(),
                },
            })?;
        let response = wire::confirmation(payload);
        authority.require_store(&pg).map_err(store_error_response)?;
        Ok(response)
    }
}
