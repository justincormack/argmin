// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Only the exclusive parked continuation can enter replacement. No independent
//! command pair or resettable observation can authorize the SQL boundary.
use super::*;

#[path = "complete_abandoned_part_dispatch.rs"]
mod dispatch;
#[cfg(test)]
pub(in crate::node_runtime::server) use dispatch::test_lose_reply;

pub(in crate::node_runtime) struct RemotePartInstallationAuthority<'a> {
    retained: &'a ParkedPartPreparation,
    handler: &'a StorageNodeConnectionHandler,
    session: &'a StorageNodeSession,
    admission: &'a StorageNodeRouteAdmissionPermit,
    store: &'a PgStore,
}

impl RemotePartInstallationAuthority<'_> {
    pub(in crate::node_runtime) fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        let retained = self.retained;
        let route = retained.route;
        if !std::ptr::eq(pg, self.store) || pg.pg_id() != route.pg.get() {
            return Err(invalid());
        }
        self.handler
            .validate_active_admission(self.admission, "abandoned part installation")
            .map_err(|_| invalid())?;
        self.handler
            .validate_pg_route(route.node, route.epoch, route.pg)
            .map_err(|_| invalid())?;
        self.handler
            .validate_primary_pg(route.pg, "abandoned part installation")
            .map_err(|_| invalid())?;
        let held = require_held(
            self.handler,
            self.session,
            StorageNodeMetadataCommandLockBinding {
                pg_id: route.pg,
                cluster_epoch: route.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            },
        )?;
        if !Arc::ptr_eq(&held.preparation_section_identity, &retained.section)
            || route.topology != complete_settled_prefix::topology_digest(self.topology())
        {
            return Err(invalid());
        }
        retained.query_fence.require_valid_for(route.epoch)?;
        retained.fence.require_valid_for(route.epoch)?;
        if Instant::now() >= retained.query_deadline
            || Instant::now() >= retained.deadline
            || crate::clock::current_time_millis() >= retained.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "abandoned part installation retained cutoff",
            });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn request(&self) -> &[u8] {
        &self.retained.request
    }
    pub(in crate::node_runtime) fn response(&self) -> &[u8] {
        &self.retained.response
    }
    pub(in crate::node_runtime) fn node(&self) -> NodeId {
        self.retained.route.node
    }
    pub(in crate::node_runtime) fn topology(&self) -> &crate::PgTopology {
        self.handler.node.pg_topology()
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
        let request = wire::decode_request(self.request()).map_err(|_| invalid())?;
        if id != MetadataCommandId::new(request.route.epoch, request.route.pg, request.source_index)
            || sha256 != checksum::sha256::digest(request.source)
            || checksum != request.source_checksum
            || topology != self.topology()
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl PartPreparationContinuation<'_> {
    fn install(
        &mut self,
        #[cfg(test)] mut hook: impl FnMut(&PgStore, &'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompletePublicationError> {
        let retained = self._slot.as_mut().ok_or_else(invalid)?;
        let pg = self
            ._handler
            .node
            .get_pg_until(retained.route.pg.get(), retained.deadline)?;
        let authority = RemotePartInstallationAuthority {
            retained,
            handler: self._handler,
            session: self._session,
            admission: self._admission,
            store: &pg,
        };
        authority.require_store(&pg)?;
        // Revalidate the retained admission even for a held loan. Confirmed
        // installation is historical fact: never redispatch or erase it when
        // later publication changes the slot or a later admission check fails.
        if retained.installation == AbandonedPartInstallationObservation::Installed {
            return Ok(());
        }
        // Mark uncertainty before SQL or a test hook can unwind. The authority
        // borrows immutable custody, so update history before borrowing it again.
        retained.installation = AbandonedPartInstallationObservation::Unconfirmed;
        let authority = RemotePartInstallationAuthority {
            retained,
            handler: self._handler,
            session: self._session,
            admission: self._admission,
            store: &pg,
        };
        pg.install_remote_abandoned_part(
            &authority,
            #[cfg(test)]
            |phase| hook(&pg, phase),
        )?;
        retained.installation = AbandonedPartInstallationObservation::Installed;
        Ok(())
    }
}

#[cfg(test)]
#[path = "complete_abandoned_part_installation_tests.rs"]
mod tests;
