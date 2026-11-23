// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One preparation and its replacement history per held section. Parking is
//! read-only; installation borrows this SAME owner without take/reinsert,
//! deadline rebinding or a standalone command owner.
use super::*;
use crate::node_runtime::pg_store::{
    AbandonedPartInstallationObservation, CompletePublicationError,
};

#[path = "complete_abandoned_part_installation.rs"]
mod installation;
#[cfg(test)]
pub(in crate::node_runtime::server) use installation::test_lose_reply;
pub(in crate::node_runtime) use installation::RemotePartInstallationAuthority;

pub(in crate::node_runtime::server) struct ParkedPartPreparation {
    request: Vec<u8>,
    response: Vec<u8>,
    route: complete_settled_prefix::Request,
    section: Arc<()>,
    query_deadline: Instant,
    query_fence: AdmittedRouteEffectFence,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
    installation: AbandonedPartInstallationObservation,
}

impl Prepared<'_> {
    /// Consumes the capture before any reply is sent. This is still read-only
    /// custody, so a rejected park has no unknown durable acceptance to retain.
    fn park(self) -> Result<(), StoreError> {
        self.binding.require_valid()?;
        let binding = &self.binding;
        let held = require_held(binding.handler, binding.session, binding.lock)?;
        let mut slot = held
            .abandoned_part_preparation
            .try_borrow_mut()
            .map_err(|_| invalid())?;
        if slot.is_some() {
            return Err(invalid());
        }
        *slot = Some(Box::new(ParkedPartPreparation {
            request: binding.query.request.bytes().to_vec(),
            response: self.response,
            route: binding.query.route,
            section: Arc::clone(&held.preparation_section_identity),
            // Copy the ORIGINAL captured clocks; never decode the saved bytes
            // to recreate Query or a new local attempt deadline.
            query_deadline: binding.query.deadline,
            query_fence: binding.query.fence,
            fence: binding.fence,
            deadline: binding.deadline,
            cutoff: binding.cutoff,
            installation: AbandonedPartInstallationObservation::NoAttemptObserved,
        }));
        Ok(())
    }
}

/// A private, exclusive loan of the existing connection-owned preparation.
/// Installation history stays in this owner even when the exclusive loan unwinds.
struct PartPreparationContinuation<'a> {
    _slot: std::cell::RefMut<'a, Option<Box<ParkedPartPreparation>>>,
    _handler: &'a StorageNodeConnectionHandler,
    _session: &'a StorageNodeSession,
    _admission: &'a StorageNodeRouteAdmissionPermit,
}

impl StorageNodeConnectionHandler {
    fn borrow_abandoned_part_preparation<'a>(
        &'a self,
        session: &'a StorageNodeSession,
        admission: &'a StorageNodeRouteAdmissionPermit,
        pg: PgId,
        request: &[u8],
        response: &[u8],
    ) -> Result<PartPreparationContinuation<'a>, StorageRpcErrorResponse> {
        self.validate_active_admission(admission, "abandoned part continuation")?;
        let held = session
            .metadata_command_guards
            .get(&pg)
            .ok_or_else(|| store_error_response(invalid()))?;
        let slot = held
            .abandoned_part_preparation
            .try_borrow_mut()
            .map_err(|_| store_error_response(invalid()))?;
        let retained = slot
            .as_ref()
            .ok_or_else(|| store_error_response(invalid()))?;
        let route = retained.route;
        self.validate_pg_route(route.node, route.epoch, route.pg)?;
        self.validate_primary_pg(route.pg, "abandoned part continuation")?;
        require_held(
            self,
            session,
            StorageNodeMetadataCommandLockBinding {
                pg_id: route.pg,
                cluster_epoch: route.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            },
        )
        .map_err(store_error_response)?;
        if pg != route.pg
            || route.topology != complete_settled_prefix::topology_digest(self.node.pg_topology())
            || !Arc::ptr_eq(&retained.section, &held.preparation_section_identity)
            || retained.request != request
            || retained.response != response
        {
            return Err(store_error_response(invalid()));
        }
        retained
            .query_fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        retained
            .fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        if Instant::now() >= retained.query_deadline
            || Instant::now() >= retained.deadline
            || crate::clock::current_time_millis() >= retained.cutoff.portable_wall_valid_until_ms
        {
            return Err(store_error_response(
                StoreError::OperationDeadlineExceeded {
                    context: "abandoned part retained preparation cutoff",
                },
            ));
        }
        Ok(PartPreparationContinuation {
            _slot: slot,
            _handler: self,
            _session: session,
            _admission: admission,
        })
    }
}

#[cfg(test)]
#[path = "complete_abandoned_part_parked_tests.rs"]
mod tests;
