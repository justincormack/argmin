// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Snapshot, preparation and installation on the admitted primary section.
use super::*;
use crate::node_runtime::pg_store::{
    PgStore, RemoteStreamPutPreparationQuery, RemoteStreamPutSnapshotQuery,
    StagingWindowConfirmationError,
};

enum StreamPutReadQuery<'a> {
    Snapshot(Box<RemoteStreamPutSnapshotQuery<'a>>),
    Contender(Box<RemoteStreamPutSnapshotQuery<'a>>),
    Terminal(Box<RemoteStreamPutPreparationQuery<'a>>),
    Installation(Box<RemoteStreamPutPreparationQuery<'a>>, &'a [u8]),
    ParkedAbort(Box<RemoteStreamPutSnapshotQuery<'a>>, &'a [u8]),
}
impl StreamPutReadQuery<'_> {
    fn snapshot(&self) -> &RemoteStreamPutSnapshotQuery<'_> {
        match self {
            Self::Snapshot(q) | Self::Contender(q) | Self::ParkedAbort(q, _) => q,
            Self::Terminal(q) | Self::Installation(q, _) => q.snapshot_query(),
        }
    }
    fn capture_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPutSnapshotAuthority<'_, '_>,
    ) -> Result<Vec<u8>, StagingWindowConfirmationError> {
        match self {
            Self::Snapshot(q) => q.capture_response(pg, authority),
            Self::Contender(q) => q.capture_contender_response(pg, authority),
            Self::Terminal(q) => q.capture_response(pg, authority),
            Self::ParkedAbort(q, bytes) => {
                let install = || q.install_parked_put_abort(pg, authority, bytes);
                #[cfg(test)]
                let (command, checksum) = authority.test_with_install_expiry(install)?;
                #[cfg(not(test))]
                let (command, checksum) = install()?;
                let route = q.route();
                let response = crate::storage_rpc::complete_parked_put_abort::encode_response(
                    bytes,
                    crate::storage_rpc::complete_applied::BorrowedRequest {
                        node_id: route.node,
                        epoch: route.epoch,
                        pg_id: route.pg,
                        checksum,
                        command: &command,
                    },
                )
                .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))?;
                authority.require_parked_abort_installation(pg, q, bytes)?;
                Ok(response)
            }
            Self::Installation(q, bytes) => {
                #[cfg(test)]
                {
                    authority.test_with_install_expiry(|| q.install_response(pg, authority, bytes))
                }
                #[cfg(not(test))]
                {
                    q.install_response(pg, authority, bytes)
                }
            }
        }
    }
}

/// One last-prepared identity per held section, not durable custody or a cache.
/// Releasing the section discards it; installation must revalidate durable facts.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct StreamPutPreparationIdentity {
    preparation: [u8; 32],
    command: [u8; 32],
}

#[cfg(test)]
thread_local! {
    static EXPIRE_AFTER_CAPTURE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static LOSE_REPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static EXPIRE_AT_INSTALL: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn test_lose_reply(response: &StorageRpcFrame) -> bool {
    matches!(
        response.kind,
        StorageRpcMessageKind::StagingStreamPutSnapshot
            | StorageRpcMessageKind::StagingStreamPutPrepare
            | StorageRpcMessageKind::StagingStreamPutInstall
    ) && LOSE_REPLY.with(|slot| slot.replace(false))
}

pub(in crate::node_runtime) struct RemoteStreamPutSnapshotAuthority<'a, 'wire> {
    session: &'a StorageNodeSession,
    _admission: &'a StorageNodeRouteAdmissionPermit,
    store: &'a PgStore,
    query: &'a RemoteStreamPutSnapshotQuery<'wire>,
    fence: StorageNodeRouteFence,
    deadline: Instant,
    binding: StorageNodeMetadataCommandLockBinding,
    preparation: Option<[u8; 32]>,
    installation: Option<[u8; 32]>,
    parked_abort_installation: Option<[u8; 32]>,
}

impl RemoteStreamPutSnapshotAuthority<'_, '_> {
    pub(in crate::node_runtime) fn bind_parked_abort_command(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
        bytes: &[u8],
        command: [u8; 32],
    ) -> Result<(), StoreError> {
        self.require_parked_abort_installation(pg, query, bytes)?;
        let retained = &self
            .session
            .metadata_command_guards
            .get(&self.binding.pg_id)
            .expect("validated held section")
            .parked_put_abort;
        let identity = StreamPutPreparationIdentity {
            preparation: checksum::sha256::digest(bytes),
            command,
        };
        if retained.get().is_some_and(|prior| prior != identity) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "parked PUT abort retry changed request or exact command",
            });
        }
        // Set this before SQL installation, not only after confirmed success.
        // A post-commit error cannot open a path to replace the command.
        retained.set(Some(identity));
        Ok(())
    }

    pub(in crate::node_runtime) fn require_parked_abort_installation(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
        bytes: &[u8],
    ) -> Result<(Instant, crate::types::AdmittedRouteEffectFence), StoreError> {
        if self.parked_abort_installation != Some(checksum::sha256::digest(bytes)) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "parked PUT abort exact admitted installation request",
            });
        }
        self.bounds(pg, query)
    }

    pub(in crate::node_runtime) fn matches_prepared_command(
        &self,
        preparation: &[u8],
        command: [u8; 32],
    ) -> bool {
        self.session
            .metadata_command_guards
            .get(&self.binding.pg_id)
            .is_some_and(|held| {
                held.binding == self.binding
                    && held.stream_put_preparation.get()
                        == Some(StreamPutPreparationIdentity {
                            preparation: crate::storage_rpc::complete_stream_allocation::digest(
                                preparation,
                            ),
                            command,
                        })
            })
    }
    pub(in crate::node_runtime) fn require_installation(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
        bytes: &[u8],
    ) -> Result<(Instant, crate::types::AdmittedRouteEffectFence), StoreError> {
        self.require_capture(pg, query)?;
        if self.installation
            != Some(crate::storage_rpc::complete_stream_allocation::digest(
                bytes,
            ))
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream PUT installation admitted request",
            });
        }
        self.bounds(pg, query)
    }
    #[cfg(test)]
    fn test_with_install_expiry<T>(&self, action: impl FnOnce() -> T) -> T {
        let Some(server) = EXPIRE_AT_INSTALL.with(|s| s.replace(None)) else {
            return action();
        };
        let clock = std::rc::Rc::new(std::cell::RefCell::new(None));
        let retained = std::rc::Rc::clone(&clock);
        let wall = crate::clock::current_time_millis();
        let mono = crate::clock::monotonic_time_millis();
        let cutoff = self.query.route().deadline.portable_wall_valid_until_ms;
        let server_cutoff = self.fence.local_valid_until_monotonic_ms.unwrap();
        let query_fence = self.query.effect_fence();
        let route_fence = self.fence;
        let result = PgStore::test_with_before_pending_slot_effect_hook(
            move |in_transaction| {
                assert!(in_transaction);
                let (wall, mono) = if server {
                    assert!(server_cutoff < mono + cutoff.saturating_sub(wall));
                    (wall, server_cutoff)
                } else {
                    let expired = mono + cutoff.saturating_sub(wall) + 100;
                    assert!(expired < server_cutoff);
                    (cutoff + 100, expired)
                };
                *retained.borrow_mut() = Some(
                    crate::clock::test_time_and_monotonic_override_guard(wall, mono),
                );
                if server {
                    query_fence
                        .require_valid_for(query_fence.cluster_epoch())
                        .unwrap();
                } else {
                    route_fence.validate_store_at(wall, mono).unwrap();
                }
            },
            action,
        );
        assert!(
            clock.borrow().is_some(),
            "must reach final pre-SQL effect hook"
        );
        result
    }
    pub(in crate::node_runtime) fn retain_prepared_command(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
        preparation: &[u8],
        command: [u8; 32],
    ) -> Result<(), StoreError> {
        self.require_capture(pg, query)?;
        let preparation = crate::storage_rpc::complete_stream_allocation::digest(preparation);
        if self.preparation != Some(preparation) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream PUT terminal exact admitted preparation",
            });
        }
        self.session
            .metadata_command_guards
            .get(&self.binding.pg_id)
            .expect("validated held section")
            .stream_put_preparation
            .set(Some(StreamPutPreparationIdentity {
                preparation,
                command,
            }));
        Ok(())
    }
    pub(in crate::node_runtime) fn bounds(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
    ) -> Result<(Instant, crate::types::AdmittedRouteEffectFence), StoreError> {
        self.require_capture(pg, query)?;
        Ok((
            self.deadline,
            self.fence.intersect_effect_fence(query.effect_fence())?,
        ))
    }
    pub(in crate::node_runtime) fn require_capture(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
    ) -> Result<(), StoreError> {
        if !std::ptr::eq(pg, self.store)
            || !std::ptr::eq(query, self.query)
            || pg.pg_id() != query.route().pg.get()
            || !self
                .session
                .holds_metadata_command_pg_lock_with_binding(self.binding)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream PUT snapshot exact request/store/section",
            });
        }
        self.fence.validate_store_at(
            crate::clock::current_time_millis(),
            crate::clock::monotonic_time_millis(),
        )?;
        query.require_valid()?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream PUT snapshot captured route/work cutoff",
            });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn require_completed_capture(
        &self,
        pg: &PgStore,
        query: &RemoteStreamPutSnapshotQuery<'_>,
    ) -> Result<(), StoreError> {
        #[cfg(test)]
        let _clock = EXPIRE_AFTER_CAPTURE
            .with(|s| s.replace(None))
            .map(|server| {
                let wall = crate::clock::current_time_millis();
                let mono = crate::clock::monotonic_time_millis();
                let (wall, mono) = if server {
                    let cutoff = self
                        .fence
                        .local_valid_until_monotonic_ms
                        .expect("bounded server route");
                    assert!(
                        cutoff
                            < mono
                                + query
                                    .route()
                                    .deadline
                                    .portable_wall_valid_until_ms
                                    .saturating_sub(wall)
                    );
                    (wall, cutoff)
                } else {
                    let cutoff = query.route().deadline.portable_wall_valid_until_ms;
                    assert!(
                        mono + cutoff.saturating_sub(wall)
                            < self
                                .fence
                                .local_valid_until_monotonic_ms
                                .expect("bounded server route")
                    );
                    (cutoff, mono)
                };
                crate::clock::test_time_and_monotonic_override_guard(wall, mono)
            });
        self.require_capture(pg, query)?;
        pg.require_live_allocation_lifetime()
    }
}

impl StorageNodeConnectionHandler {
    pub(super) fn staging_stream_put_contender_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            return self.complete_stream_put_read_response(
                session,
                admission,
                bytes,
                StorageRpcMessageKind::StagingStreamPutContender,
            );
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream PUT contender capture is not activated".into(),
        })
    }
    pub(super) fn staging_stream_put_install_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            return self.complete_stream_put_read_response(
                session,
                admission,
                bytes,
                StorageRpcMessageKind::StagingStreamPutInstall,
            );
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream PUT terminal installation is not activated".into(),
        })
    }
    pub(super) fn staging_parked_put_abort_install_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            return self.complete_stream_put_read_response(
                session,
                admission,
                bytes,
                StorageRpcMessageKind::StagingParkedPutAbortInstall,
            );
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging parked PUT abort installation is not activated".into(),
        })
    }
    pub(super) fn staging_stream_put_prepare_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            return self.complete_stream_put_read_response(
                session,
                admission,
                bytes,
                StorageRpcMessageKind::StagingStreamPutPrepare,
            );
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream PUT terminal preparation is not activated".into(),
        })
    }
    pub(super) fn staging_stream_put_snapshot_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            return self.complete_stream_put_snapshot_response(session, admission, bytes);
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream PUT snapshot is not activated".into(),
        })
    }
    #[cfg_attr(not(test), allow(dead_code))] // Candidate receiver; live selection is gated.
    fn complete_stream_put_snapshot_response(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        self.complete_stream_put_read_response(
            session,
            admission,
            bytes,
            StorageRpcMessageKind::StagingStreamPutSnapshot,
        )
    }
    #[cfg_attr(not(test), allow(dead_code))]
    fn complete_stream_put_read_response(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
        kind: StorageRpcMessageKind,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let started = Instant::now();
        let fence = StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        let action = || -> Result<Vec<u8>, StorageRpcErrorResponse> {
            self.validate_active_admission(admission, "stream PUT snapshot")?;
            let request = match kind {
                StorageRpcMessageKind::StagingStreamPutContender => {
                    RemoteStreamPutSnapshotQuery::decode(bytes, self.node.pg_topology())
                        .map(|q| StreamPutReadQuery::Contender(Box::new(q)))
                }
                StorageRpcMessageKind::StagingStreamPutSnapshot => {
                    RemoteStreamPutSnapshotQuery::decode(bytes, self.node.pg_topology())
                        .map(|q| StreamPutReadQuery::Snapshot(Box::new(q)))
                }
                StorageRpcMessageKind::StagingParkedPutAbortInstall => {
                    RemoteStreamPutSnapshotQuery::decode(bytes, self.node.pg_topology())
                        .map(|q| StreamPutReadQuery::ParkedAbort(Box::new(q), bytes))
                }
                StorageRpcMessageKind::StagingStreamPutPrepare => {
                    RemoteStreamPutPreparationQuery::decode(bytes, self.node.pg_topology())
                        .map(|q| StreamPutReadQuery::Terminal(Box::new(q)))
                }
                StorageRpcMessageKind::StagingStreamPutInstall => {
                    crate::storage_rpc::complete_stream_put_install::decode_request(bytes).and_then(
                        |request| {
                            RemoteStreamPutPreparationQuery::decode(
                                request.preparation,
                                self.node.pg_topology(),
                            )
                            .map(|q| StreamPutReadQuery::Installation(Box::new(q), bytes))
                        },
                    )
                }
                _ => unreachable!("closed stream PUT receiver"),
            }
            .map_err(|e| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: e.to_string(),
            })?;
            let query = request.snapshot();
            let route = query.route();
            self.validate_pg_route(route.node, route.epoch, route.pg)?;
            self.validate_primary_pg(route.pg, "stream PUT snapshot")?;
            let binding = StorageNodeMetadataCommandLockBinding {
                pg_id: route.pg,
                cluster_epoch: route.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            };
            if !session.holds_metadata_command_pg_lock_with_binding(binding) {
                return Err(StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::MetadataCommandContention,
                    message: "stream PUT snapshot requires its held current-primary section".into(),
                });
            }
            let mut deadline = query.deadline().min(
                started
                    .checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                    .unwrap_or(started),
            );
            if let Some(cutoff) = fence.local_valid_until_monotonic_ms {
                deadline = deadline.min(
                    Instant::now()
                        .checked_add(Duration::from_millis(
                            cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
                        ))
                        .unwrap_or(started),
                );
            }
            let pg = self
                .node
                .get_pg_until(route.pg.get(), deadline)
                .map_err(store_error_response)?;
            let authority = RemoteStreamPutSnapshotAuthority {
                session,
                _admission: admission,
                store: &pg,
                query,
                fence,
                deadline,
                binding,
                preparation: matches!(request, StreamPutReadQuery::Terminal(_))
                    .then(|| crate::storage_rpc::complete_stream_allocation::digest(bytes)),
                installation: matches!(request, StreamPutReadQuery::Installation(_, _))
                    .then(|| crate::storage_rpc::complete_stream_allocation::digest(bytes)),
                parked_abort_installation: matches!(request, StreamPutReadQuery::ParkedAbort(_, _))
                    .then(|| checksum::sha256::digest(bytes)),
            };
            #[cfg(test)]
            let previous = session
                .metadata_command_guards
                .get(&binding.pg_id)
                .unwrap()
                .stream_put_preparation
                .get();
            let result = request.capture_response(&pg, &authority);
            #[cfg(test)]
            if matches!(request, StreamPutReadQuery::Terminal(_)) {
                let retained = session
                    .metadata_command_guards
                    .get(&binding.pg_id)
                    .unwrap()
                    .stream_put_preparation
                    .get();
                match &result {
                    Ok(reply) => {
                        let reply =
                            crate::storage_rpc::complete_applied::decode(&reply[38..]).unwrap();
                        assert!(retained == Some(StreamPutPreparationIdentity {
                            preparation: checksum::sha256::digest(bytes),
                            command: checksum::sha256::digest(reply.command),
                        }), "success must retain the exact receiver preparation on the held section");
                    }
                    Err(_) => assert!(
                        retained == previous,
                        "failed preparation must not replace a previously confirmed identity"
                    ),
                }
            }
            result.map_err(|e| match e {
                StagingWindowConfirmationError::Store(error) => store_error_response(error),
                StagingWindowConfirmationError::Prefix(error) => {
                    complete_settled_prefix::prefix_error(error)
                }
                error => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::MetadataCommandContention,
                    message: error.to_string(),
                },
            })
        };
        match action() {
            Ok(body) => Ok(encode_storage_rpc_success_response(&body)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_stream_put_contender_admission(&self, bytes: &[u8]) {
        self.test_stream_put_read_admission(
            bytes,
            StorageRpcMessageKind::StagingStreamPutContender,
        );
    }
    pub(in crate::node_runtime) fn test_expire_stream_put_at_install(server: bool) {
        EXPIRE_AT_INSTALL.with(|s| s.set(Some(server)));
    }
    pub(in crate::node_runtime) fn test_stream_put_install_admission(&self, bytes: &[u8]) {
        self.test_stream_put_read_admission(bytes, StorageRpcMessageKind::StagingStreamPutInstall);
    }
    pub(in crate::node_runtime) fn test_lose_stream_put_snapshot_reply() {
        LOSE_REPLY.with(|slot| slot.set(true));
    }
    pub(in crate::node_runtime) fn test_expire_stream_put_snapshot_after_capture(server: bool) {
        EXPIRE_AFTER_CAPTURE.with(|s| s.set(Some(server)));
    }
    pub(in crate::node_runtime) fn test_stream_put_snapshot_admission(&self, bytes: &[u8]) {
        self.test_stream_put_read_admission(bytes, StorageRpcMessageKind::StagingStreamPutSnapshot);
    }
    pub(in crate::node_runtime) fn test_stream_put_prepare_admission(&self, bytes: &[u8]) {
        self.test_stream_put_read_admission(bytes, StorageRpcMessageKind::StagingStreamPutPrepare);
    }
    fn test_stream_put_read_admission(&self, bytes: &[u8], kind: StorageRpcMessageKind) {
        let mut handler = self.connection_handler();
        let session =
            StorageNodeSession::new(Arc::clone(&self.read_handles), Arc::clone(&self._node));
        for (permit, code, text) in [
            (
                self.route_admission
                    .acquire(StorageNodeRouteAdmissionClass::Active),
                StorageRpcErrorCode::MetadataCommandContention,
                "held current-primary section",
            ),
            (
                self.route_admission
                    .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
                StorageRpcErrorCode::Internal,
                "requires active route admission",
            ),
            (
                StorageNodeRouteAdmissionGate::default()
                    .acquire(StorageNodeRouteAdmissionClass::Active),
                StorageRpcErrorCode::Internal,
                "different admission domain",
            ),
        ] {
            let reply = handler
                .complete_stream_put_read_response(&session, &permit, bytes, kind)
                .unwrap();
            let error = crate::storage_rpc::decode_storage_rpc_response_payload(&reply)
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, code);
            assert!(error.message.contains(text), "{error:?}");
        }
        handler.complete_log_operations = false;
        let permit = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        let reply = match kind {
            StorageRpcMessageKind::StagingStreamPutContender => {
                handler.staging_stream_put_contender_dispatch(&session, &permit, bytes)
            }
            StorageRpcMessageKind::StagingStreamPutSnapshot => {
                handler.staging_stream_put_snapshot_dispatch(&session, &permit, bytes)
            }
            StorageRpcMessageKind::StagingStreamPutPrepare => {
                handler.staging_stream_put_prepare_dispatch(&session, &permit, bytes)
            }
            StorageRpcMessageKind::StagingStreamPutInstall => {
                handler.staging_stream_put_install_dispatch(&session, &permit, bytes)
            }
            _ => unreachable!(),
        }
        .unwrap();
        assert_eq!(
            crate::storage_rpc::decode_storage_rpc_response_payload(&reply)
                .unwrap()
                .unwrap_err()
                .code,
            StorageRpcErrorCode::UnsupportedOperation
        );
    }
}
