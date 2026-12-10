// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Install only the owner already parked in the original admitted connection.
//! Keep it in place through rejection, uncertain commit and unwind.
use super::*;
use crate::storage_rpc::{
    complete_settled_prefix, complete_stream_introduction_install as install_wire,
};

#[cfg(test)]
thread_local! { static LOSE_COMMIT_CONFIRMATION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_stream_introduction_lose_commit_confirmation() {
        LOSE_COMMIT_CONFIRMATION.with(|s| s.set(true));
    }
}

pub(in crate::node_runtime) struct RemoteStreamIntroductionInstallationAuthority<'a> {
    handler: &'a StorageNodeConnectionHandler,
    session: &'a StorageNodeSession,
    admission: &'a StorageNodeRouteAdmissionPermit,
    store: &'a PgStore,
    section: &'a Arc<()>,
    ticket: install_wire::Request,
    fence: AdmittedRouteEffectFence,
}
impl RemoteStreamIntroductionInstallationAuthority<'_> {
    pub(in crate::node_runtime) fn require_store(
        &self,
        pg: &PgStore,
        route: complete_settled_prefix::Request,
        section: &Arc<()>,
        ticket: install_wire::Request,
    ) -> Result<(), StoreError> {
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "stream introduction original installation section/store",
        };
        self.handler
            .validate_active_admission(self.admission, "stream introduction installation")
            .map_err(|_| invalid())?;
        self.handler
            .validate_pg_route(route.node, route.epoch, route.pg)
            .map_err(|_| invalid())?;
        self.handler
            .validate_primary_pg(route.pg, "stream introduction installation")
            .map_err(|_| invalid())?;
        if self.ticket != ticket
            || !std::ptr::eq(pg, self.store)
            || pg.pg_id() != route.pg.get()
            || !Arc::ptr_eq(section, self.section)
            || self.ticket.node != route.node
            || self.ticket.pg != route.pg
            || self.ticket.epoch != route.epoch
            || route.topology != topology_digest(self.topology())
            || !holds_original_primary(
                self.handler,
                self.session,
                StorageNodeMetadataCommandLockBinding {
                    pg_id: route.pg,
                    cluster_epoch: route.epoch,
                    authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
                },
            )
        {
            return Err(invalid());
        }
        self.fence.require_valid_for(route.epoch)
    }
    pub(in crate::node_runtime) fn fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
    pub(in crate::node_runtime) fn topology(&self) -> &crate::PgTopology {
        self.handler.node.pg_topology()
    }
}
impl StorageNodeConnectionHandler {
    fn install_parked_stream_introduction(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        ticket: install_wire::Request,
    ) -> Result<(), StorageRpcErrorResponse> {
        let route_fence =
            StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        self.validate_active_admission(admission, "stream introduction installation")?;
        self.validate_pg_route(ticket.node, ticket.epoch, ticket.pg)?;
        self.validate_primary_pg(ticket.pg, "stream introduction installation")?;
        let invalid = || StorageRpcErrorResponse {
            code: StorageRpcErrorCode::MetadataCommandContention,
            message: "stream introduction original parked preparation required".into(),
        };
        let binding = StorageNodeMetadataCommandLockBinding {
            pg_id: ticket.pg,
            cluster_epoch: ticket.epoch,
            authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
        };
        if !holds_original_primary(self, session, binding) {
            return Err(invalid());
        }
        let held = session
            .metadata_command_guards
            .get(&ticket.pg)
            .ok_or_else(invalid)?;
        let mut slot = held
            .stream_introduction
            .try_borrow_mut()
            .map_err(|_| invalid())?;
        let parked = slot.as_mut().ok_or_else(invalid)?;
        if parked.ticket() != ticket {
            return Err(invalid());
        }
        parked.require_valid().map_err(store_error_response)?;
        let fence = route_fence
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(ticket.epoch))
            .map_err(store_error_response)?;
        let pg = self
            .node
            .get_pg_until(ticket.pg.get(), parked.deadline())
            .map_err(store_error_response)?;
        let authority = RemoteStreamIntroductionInstallationAuthority {
            handler: self,
            session,
            admission,
            store: &pg,
            section: &held.preparation_section_identity,
            ticket,
            fence,
        };
        // Borrow in place: neither an error nor panic can lose prior uncertainty.
        parked
            .install_in_store(&authority, &pg)
            .map_err(|error| match error {
                crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(error) => {
                    store_error_response(error)
                }
                error => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::MetadataCommandIntegrity,
                    message: error.to_string(),
                },
            })
    }
    pub(in crate::node_runtime::server) fn staging_stream_introduction_install_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            let ticket = install_wire::decode(bytes)?;
            let confirmation = install_wire::confirmation(ticket);
            let run = || self.install_parked_stream_introduction(session, admission, ticket);
            #[cfg(test)]
            let result = if LOSE_COMMIT_CONFIRMATION.with(|s| s.replace(false)) {
                PgStore::test_with_lost_complete_install_confirmation(run)
            } else {
                run()
            };
            #[cfg(not(test))]
            let result = run();
            return match result {
                Ok(()) => Ok(encode_storage_rpc_success_response(&confirmation)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream introduction installation is not activated".into(),
        })
    }
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_stream_introduction_installation_scope(
        &self,
        request: &wire::Request,
        action: impl FnOnce(
            &mut dyn FnMut() -> Result<(), StorageRpcErrorResponse>,
            &dyn Fn() -> crate::node_runtime::pg_store::StreamIntroductionInstallation,
            Instant,
        ),
    ) {
        let mut handler = self.connection_handler();
        let auth = handler.rpc_auth.as_ref().unwrap();
        let limits = auth.transport_limits();
        handler.rpc_auth = Some(Arc::new(
            (**auth).clone().with_transport_limits(
                crate::storage_rpc_auth::StorageRpcTransportLimits::new(
                    limits.max_frame_bytes(),
                    limits.max_connections(),
                    Duration::from_secs(1),
                )
                .unwrap(),
            ),
        ));
        let mut session =
            StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
        session
            .acquire_metadata_command_pg_lock(
                &handler.metadata_command_locks,
                handler.config.node_id,
                StorageNodeMetadataCommandLockBinding {
                    pg_id: request.route.pg,
                    cluster_epoch: request.route.epoch,
                    authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
                },
                None,
            )
            .unwrap();
        let active = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        handler
            .park_stream_introduction(&session, &active, request, |_| {})
            .unwrap();
        let (ticket, deadline) = {
            let slot = session.metadata_command_guards[&request.route.pg]
                .stream_introduction
                .borrow();
            let parked = slot.as_ref().unwrap();
            (parked.ticket(), parked.deadline())
        };
        for permit in [
            self.route_admission
                .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
            StorageNodeRouteAdmissionGate::default()
                .acquire(StorageNodeRouteAdmissionClass::Active),
        ] {
            assert!(handler
                .install_parked_stream_introduction(&session, &permit, ticket)
                .is_err());
        }
        let observation = || {
            session.metadata_command_guards[&request.route.pg]
                .stream_introduction
                .borrow()
                .as_ref()
                .unwrap()
                .installation()
        };
        assert_eq!(
            observation(),
            crate::node_runtime::pg_store::StreamIntroductionInstallation::NoAcceptanceObserved
        );
        action(
            &mut || handler.install_parked_stream_introduction(&session, &active, ticket),
            &observation,
            deadline,
        );
    }
}
