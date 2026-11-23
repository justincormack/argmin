// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only receiver capture; the nested candidate dispatcher parks this exact
//! capture before replying. This module does not grant frontend sender custody.
//! The prepared response stays borrowed from its original admitted section.
use super::*;
use crate::metadata_command::MetadataCommandId;
use crate::node_runtime::pg_store::PgStore;
use crate::storage_rpc::StorageRpcOperationDeadline;
use crate::storage_rpc::{complete_abandoned_part_prepare as wire, complete_settled_prefix};
use crate::types::AdmittedRouteEffectFence;

#[path = "complete_abandoned_part_parked.rs"]
mod parked;
#[cfg(test)]
pub(in crate::node_runtime::server) use parked::test_lose_reply;
pub(super) use parked::ParkedPartPreparation;
pub(in crate::node_runtime) use parked::RemotePartInstallationAuthority;

#[cfg(test)]
#[path = "complete_abandoned_part_prepare_tests.rs"]
mod tests;

struct Query {
    route: complete_settled_prefix::Request,
    request: wire::EncodedRequest,
    id: MetadataCommandId,
    source_sha256: [u8; 32],
    source_checksum: u64,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

fn invalid() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: "remote abandoned part preparation subject/section",
    }
}

impl Query {
    fn decode(bytes: &[u8], topology: &crate::PgTopology) -> Result<Self, StorageRpcErrorResponse> {
        let bad = |e: crate::storage_rpc::StorageRpcPayloadError| StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: e.to_string(),
        };
        let input = wire::decode_request(bytes).map_err(bad)?;
        let route = input.route;
        let deadline = route.deadline.local_deadline();
        let cutoff = route.deadline.portable_wall_valid_until_ms;
        let fence = AdmittedRouteEffectFence::bind_portable(route.epoch, cutoff, cutoff);
        fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        let id = MetadataCommandId::new(route.epoch, route.pg, input.source_index);
        if route.topology != complete_settled_prefix::topology_digest(topology) {
            return Err(store_error_response(invalid()));
        }
        let source_sha256 = checksum::sha256::digest(input.source);
        let source_checksum = input.source_checksum;
        let query = Self {
            route,
            request: wire::encode_request(input).map_err(bad)?,
            id,
            source_sha256,
            source_checksum,
            deadline,
            fence,
        };
        query.require_valid().map_err(store_error_response)?;
        Ok(query)
    }

    fn require_valid(&self) -> Result<(), StoreError> {
        self.fence.require_valid_for(self.route.epoch)?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "abandoned part query cutoff",
            });
        }
        Ok(())
    }
}

struct Binding<'a> {
    handler: &'a StorageNodeConnectionHandler,
    session: &'a StorageNodeSession,
    _admission: &'a StorageNodeRouteAdmissionPermit,
    query: &'a Query,
    lock: StorageNodeMetadataCommandLockBinding,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

impl Binding<'_> {
    fn require_valid(&self) -> Result<(), StoreError> {
        require_held(self.handler, self.session, self.lock)?;
        self.query.require_valid()?;
        self.fence.require_valid_for(self.query.route.epoch)?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "abandoned part receiver cutoff",
            });
        }
        Ok(())
    }
}

fn require_held<'a>(
    handler: &StorageNodeConnectionHandler,
    session: &'a StorageNodeSession,
    lock: StorageNodeMetadataCommandLockBinding,
) -> Result<&'a StorageNodeSessionMetadataCommandGuard, StoreError> {
    let held = session
        .metadata_command_guards
        .get(&lock.pg_id)
        .ok_or_else(invalid)?;
    if !Arc::ptr_eq(&handler.node, &session.node)
        || held.binding != lock
        || held._guard.released
        || !Arc::ptr_eq(
            &held._guard.locks.state,
            &handler.metadata_command_locks.state,
        )
    {
        return Err(invalid());
    }
    Ok(held)
}

fn require_vacant(binding: &Binding<'_>) -> Result<(), StoreError> {
    let held = require_held(binding.handler, binding.session, binding.lock)?;
    let slot = held
        .abandoned_part_preparation
        .try_borrow()
        .map_err(|_| invalid())?;
    if slot.is_some() {
        return Err(invalid());
    }
    Ok(())
}

/// Only the private admitted owner can mint this exact-store/source permit.
pub(in crate::node_runtime) struct RemotePartPreparationAuthority<'a, 'held> {
    binding: &'a Binding<'held>,
    store: &'a PgStore,
}

impl RemotePartPreparationAuthority<'_, '_> {
    pub(in crate::node_runtime) fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        if !std::ptr::eq(pg, self.store) || pg.pg_id() != self.binding.query.route.pg.get() {
            return Err(invalid());
        }
        self.binding.require_valid()
    }
    pub(in crate::node_runtime) fn require_source(
        &self,
        pg: &PgStore,
        id: MetadataCommandId,
        sha256: [u8; 32],
        checksum: u64,
        topology: &crate::PgTopology,
    ) -> Result<(), StoreError> {
        self.require_store(pg)?;
        if id != self.binding.query.id
            || sha256 != self.binding.query.source_sha256
            || checksum != self.binding.query.source_checksum
            || topology != self.binding.handler.node.pg_topology()
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn request(&self) -> &wire::EncodedRequest {
        &self.binding.query.request
    }
    pub(in crate::node_runtime) fn node(&self) -> NodeId {
        self.binding.query.route.node
    }
    pub(in crate::node_runtime) fn topology(&self) -> &crate::PgTopology {
        self.binding.handler.node.pg_topology()
    }
    pub(in crate::node_runtime) fn cutoff(&self) -> StorageRpcOperationDeadline {
        self.binding.cutoff
    }
}

#[must_use = "preparation remains bound to the original admitted session"]
struct Prepared<'a> {
    binding: Binding<'a>,
    response: Vec<u8>,
}
impl Prepared<'_> {
    fn response(&self) -> Result<&[u8], StoreError> {
        self.binding.require_valid()?;
        require_vacant(&self.binding)?;
        Ok(&self.response)
    }
}

impl StorageNodeConnectionHandler {
    fn prepare_abandoned_part<'a>(
        &'a self,
        session: &'a StorageNodeSession,
        admission: &'a StorageNodeRouteAdmissionPermit,
        query: &'a Query,
        #[cfg(test)] mut hook: impl FnMut(&'static str),
    ) -> Result<Prepared<'a>, StorageRpcErrorResponse> {
        let started = Instant::now();
        let route_fence =
            StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        self.validate_active_admission(admission, "abandoned part preparation")?;
        let route = query.route;
        self.validate_pg_route(route.node, route.epoch, route.pg)?;
        self.validate_primary_pg(route.pg, "abandoned part preparation")?;
        if route.topology != complete_settled_prefix::topology_digest(self.node.pg_topology()) {
            return Err(store_error_response(invalid()));
        }
        let fence = route_fence
            .intersect_effect_fence(query.fence)
            .map_err(store_error_response)?;
        let mut deadline = query.deadline.min(
            started
                .checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                .unwrap_or(started),
        );
        if let Some(cutoff) = route_fence.local_valid_until_monotonic_ms {
            deadline = deadline.min(
                Instant::now()
                    .checked_add(Duration::from_millis(
                        cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
                    ))
                    .unwrap_or(started),
            );
        }
        let portable = fence
            .deadline()
            .expect("wire cutoff is bounded")
            .portable_wall_valid_until_ms();
        let cutoff = StorageRpcOperationDeadline {
            // Shorten the captured absolute authority for this host crossing.
            // The separate receiver I/O timeout stays local in Binding (and
            // must survive the later owning handoff). Reprojecting that short
            // attempt with a full skew allowance can expire a healthy reply.
            portable_wall_valid_until_ms: portable
                .min(route.deadline.portable_wall_valid_until_ms)
                .saturating_sub(crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS),
        };
        let binding = Binding {
            handler: self,
            session,
            _admission: admission,
            query,
            lock: StorageNodeMetadataCommandLockBinding {
                pg_id: route.pg,
                cluster_epoch: route.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            },
            fence,
            deadline,
            cutoff,
        };
        binding.require_valid().map_err(store_error_response)?;
        require_vacant(&binding).map_err(store_error_response)?;
        #[cfg(test)]
        hook("before store");
        let pg = self
            .node
            .get_pg_until(route.pg.get(), deadline)
            .map_err(store_error_response)?;
        let authority = RemotePartPreparationAuthority {
            binding: &binding,
            store: &pg,
        };
        let response = pg
            .prepare_remote_abandoned_part(
                &authority,
                #[cfg(test)]
                &mut hook,
            )
            .map_err(|e| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: e.to_string(),
            })?;
        let prepared = Prepared { binding, response };
        prepared.response().map_err(store_error_response)?;
        Ok(prepared)
    }
}
