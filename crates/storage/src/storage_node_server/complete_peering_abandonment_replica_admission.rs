// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Same-process receiver candidate. The primary is authenticated through the
//! borrowed, signed-selection publication holder, not a wire claim.

use super::*;
use crate::metadata_command::MetadataCommandReplicaState;
use crate::node_runtime::pg_store::{PeeringReplicaDelivery, PgStore};
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "admit Peering abandonment replica delivery";

fn mismatch() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: OPERATION,
    }
}

pub(in crate::node_runtime) struct PeeringReplicaWriteAuthority<'a> {
    delivery: &'a PeeringReplicaDelivery<'a, 'a, 'a>,
    server: &'a StorageNodeServer,
    route: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    store: &'a PgStore,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

impl PeeringReplicaWriteAuthority<'_> {
    pub(in crate::node_runtime) fn require_delivery(
        &self,
        delivery: &PeeringReplicaDelivery<'_, '_, '_>,
    ) -> Result<(&PgStore, Instant, AdmittedRouteEffectFence), StoreError> {
        let subject = delivery.require_primary()?;
        if !std::ptr::eq(self.delivery, delivery)
            || self.store.pg_id() != subject.pg.get()
            || self.section.pg_id != subject.pg
            || self.section.released
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.server.metadata_command_locks.state,
            )
            || !Arc::ptr_eq(&self.route.gate.inner, &self.server.route_admission.inner)
            || self.route.class != StorageNodeRouteAdmissionClass::Active
        {
            return Err(mismatch());
        }
        self.fence.require_valid_for(subject.epoch)?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok((self.store, self.deadline, self.fence))
    }
}

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_receive_peering_replica_delivery(
        &self,
        delivery: &PeeringReplicaDelivery<'_, '_, '_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        let subject = delivery.require_primary()?;
        let contention = || StoreError::MetadataCommandContention { context: OPERATION };
        let captured = self
            .runtime_route_state
            .try_read()
            .map_err(|_| contention())?
            .clone();
        let config = &captured.config;
        let installed = captured
            .peering_selection_route
            .as_ref()
            .ok_or_else(mismatch)?;
        let configured = config
            .pg_routes
            .iter()
            .find(|route| route.pg_id == subject.pg.get())
            .ok_or_else(mismatch)?;
        if !self.complete_log_operations
            || config.node_id != delivery.recipient()
            || config.node_id == subject.report.reporting_node_id()
            || config.cluster_epoch != subject.epoch
            || self._node.pg_topology() != subject.topology
            || self.rpc_auth.as_ref().map(|auth| auth.cluster_id()) != Some(subject.cluster)
            || !config.admits_peering_restart_member(subject.pg, subject.report)
            || installed.require_cohort(configured, subject.report)
                != Some((subject.authority, subject.cohort))
        {
            return Err(mismatch());
        }

        let local = StorageNodeRouteFence::current(config, captured.route_map_lease);
        let cutoff = delivery.cutoff();
        let fence = local.intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
            subject.epoch,
            local.valid_until_ms.ok_or_else(mismatch)?,
            cutoff.portable_wall_valid_until_ms,
        ))?;
        fence.require_valid_for(subject.epoch)?;
        let now = Instant::now();
        let remaining_ms = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms()
            .saturating_sub(crate::clock::monotonic_time_millis());
        let deadline = cutoff.local_deadline().min(subject.sender_deadline).min(
            now.checked_add(Duration::from_millis(remaining_ms))
                .unwrap_or(now),
        );
        let route = self
            .route_admission
            .try_acquire_active()
            .ok_or_else(contention)?;
        let section = self
            .metadata_command_locks
            .acquire_until(config.node_id, subject.pg, None, deadline)
            .map_err(|_| contention())?;
        let store = self._node.get_pg_until(subject.pg.get(), deadline)?;
        let current = self
            .runtime_route_state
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
            return Err(mismatch());
        }
        let authority = PeeringReplicaWriteAuthority {
            delivery,
            server: self,
            route: &route,
            section: &section,
            store: &store,
            deadline,
            fence,
        };
        let result = delivery.apply_admitted_replica(&authority, hook);
        drop(current);
        result
    }
}
