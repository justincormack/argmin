// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only capture parked under one admitted primary-session guard before reply.
//! No independently supplied context, install callback or live selector exists.
use super::*;
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::{
    CompletePendingRequest, ParkedStreamIntroduction, PgStore, StreamIntroductionError,
};
use crate::storage_rpc::StorageRpcPayloadError;
use crate::storage_rpc::{
    complete_settled_prefix::topology_digest, complete_stream_introduction as wire,
    complete_stream_introduction_decision as decision_wire,
};
use crate::types::AdmittedRouteEffectFence;
#[path = "complete_stream_introduction_install.rs"]
mod installation;
pub(in crate::node_runtime) use installation::RemoteStreamIntroductionInstallationAuthority;

#[cfg(test)]
#[path = "complete_stream_introduction_tests.rs"]
mod tests;

#[cfg(test)]
thread_local! { static LOSE_REPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
#[cfg(test)]
pub(super) fn test_lose_reply(response: &StorageRpcFrame) -> bool {
    matches!(
        response.kind,
        StorageRpcMessageKind::StagingStreamIntroductionPrepare
            | StorageRpcMessageKind::StagingStreamIntroductionDecision
            | StorageRpcMessageKind::StagingStreamIntroductionInstall
    ) && LOSE_REPLY.with(|s| s.replace(false))
}
#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_lose_stream_introduction_reply() {
        LOSE_REPLY.with(|s| s.set(true));
    }
}

#[derive(Clone, Copy)]
pub(in crate::node_runtime) enum StreamIntroductionCaptureRequest<'a> {
    Exact(&'a wire::Request),
    Decision(&'a decision_wire::Request),
}
impl StreamIntroductionCaptureRequest<'_> {
    fn route(self) -> crate::storage_rpc::complete_settled_prefix::Request {
        match self {
            Self::Exact(request) => request.route,
            Self::Decision(request) => request.route,
        }
    }
}

pub(in crate::node_runtime) struct RemoteStreamIntroductionAuthority<'a> {
    handler: &'a StorageNodeConnectionHandler,
    session: &'a StorageNodeSession,
    _admission: &'a StorageNodeRouteAdmissionPermit,
    store: &'a PgStore,
    request: StreamIntroductionCaptureRequest<'a>,
    binding: StorageNodeMetadataCommandLockBinding,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}
impl RemoteStreamIntroductionAuthority<'_> {
    pub(in crate::node_runtime) fn require_capture(&self, pg: &PgStore) -> Result<(), StoreError> {
        if !std::ptr::eq(pg, self.store)
            || pg.pg_id() != self.request.route().pg.get()
            || !holds_original_primary(self.handler, self.session, self.binding)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream introduction original store/section",
            });
        }
        self.fence.require_valid_for(self.request.route().epoch)?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "remote stream introduction captured cutoff",
            });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn request(&self) -> StreamIntroductionCaptureRequest<'_> {
        self.request
    }
    pub(in crate::node_runtime) fn route(
        &self,
    ) -> crate::storage_rpc::complete_settled_prefix::Request {
        self.request.route()
    }
    pub(in crate::node_runtime) fn topology(&self) -> &crate::PgTopology {
        self.handler.node.pg_topology()
    }
    pub(in crate::node_runtime) fn placement(&self) -> PayloadPlacementInput<'_> {
        PayloadPlacementInput::from_server_config(&self.handler.config)
    }
    pub(in crate::node_runtime) fn fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime) fn section_identity(&self) -> Arc<()> {
        Arc::clone(
            &self.session.metadata_command_guards[&self.binding.pg_id].preparation_section_identity,
        )
    }
}
fn holds_original_primary(
    handler: &StorageNodeConnectionHandler,
    session: &StorageNodeSession,
    binding: StorageNodeMetadataCommandLockBinding,
) -> bool {
    Arc::ptr_eq(&handler.node, &session.node)
        && session
            .metadata_command_guards
            .get(&binding.pg_id)
            .is_some_and(|held| {
                held.binding == binding
                    && !held._guard.released
                    && Arc::ptr_eq(
                        &held._guard.locks.state,
                        &handler.metadata_command_locks.state,
                    )
            })
}
fn capture_error(error: StreamIntroductionError) -> StorageRpcErrorResponse {
    match error {
        StreamIntroductionError::Store(error) => store_error_response(error),
        error => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::MetadataCommandContention,
            message: error.to_string(),
        },
    }
}

enum PreparationRejection {
    Rpc(StorageRpcErrorResponse),
    MissingUpload,
}

impl From<StorageRpcErrorResponse> for PreparationRejection {
    fn from(error: StorageRpcErrorResponse) -> Self {
        Self::Rpc(error)
    }
}

impl StorageNodeConnectionHandler {
    pub(super) fn staging_stream_introduction_contender_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            let result = self.read_introduction_contender(session, admission, bytes);
            return match result {
                Ok(reply) => Ok(reply),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream introduction contender is not activated".into(),
        })
    }

    fn read_introduction_contender(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        use crate::storage_rpc::complete_settled_prefix as request_wire;
        let invalid = |error: StorageRpcPayloadError| StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: error.to_string(),
        };
        let started = Instant::now();
        let route_fence =
            StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        let request = request_wire::decode_request(bytes).map_err(invalid)?;
        self.validate_active_admission(admission, "stream introduction contender")?;
        self.validate_pg_route(request.node, request.epoch, request.pg)?;
        self.validate_primary_pg(request.pg, "stream introduction contender")?;
        if request.topology != topology_digest(self.node.pg_topology()) {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: "stream introduction contender topology".into(),
            });
        }
        if !holds_original_primary(
            self,
            session,
            StorageNodeMetadataCommandLockBinding {
                pg_id: request.pg,
                cluster_epoch: request.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            },
        ) {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: "stream introduction contender requires original held primary section"
                    .into(),
            });
        }
        let cutoff = request.deadline.portable_wall_valid_until_ms;
        let fence = route_fence
            .intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
                request.epoch,
                cutoff,
                cutoff,
            ))
            .map_err(store_error_response)?;
        let mut deadline = request.deadline.local_deadline().min(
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
        let require = || {
            fence.require_valid_for(request.epoch)?;
            if Instant::now() >= deadline {
                return Err(StoreError::OperationDeadlineExceeded {
                    context: "stream introduction contender read",
                });
            }
            Ok(())
        };
        require().map_err(store_error_response)?;
        let scope = CompletePendingRequest::new(request.pg, request.epoch, self.node.pg_topology())
            .map_err(invalid)?;
        let pg = self
            .node
            .get_pg_until(request.pg.get(), deadline)
            .map_err(store_error_response)?;
        require().map_err(store_error_response)?;
        let reply = super::complete_pending::complete_pending_response(
            scope.read_stream_introduction_response(&pg, request.node),
        )
        .map_err(invalid)?;
        require().map_err(store_error_response)?;
        Ok(reply)
    }

    fn park_stream_introduction(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        request: &wire::Request,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        self.park_stream_introduction_request(
            session,
            admission,
            StreamIntroductionCaptureRequest::Exact(request),
            #[cfg(test)]
            hook,
        )
    }
    fn park_stream_introduction_request(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        request: StreamIntroductionCaptureRequest<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        self.capture_and_park_stream_introduction(
            session,
            admission,
            request,
            #[cfg(test)]
            hook,
        )
        .map_err(|rejection| match rejection {
            PreparationRejection::MissingUpload => StorageRpcErrorResponse {
                code: StorageRpcErrorCode::NotFound,
                message: "requested multipart upload not in progress".into(),
            },
            PreparationRejection::Rpc(mut error) => {
                // Reserve NotFound on the decision RPC for the exact upload
                // observation, not missing PGs or other storage resources.
                if matches!(request, StreamIntroductionCaptureRequest::Decision(_))
                    && error.code == StorageRpcErrorCode::NotFound
                {
                    error.code = StorageRpcErrorCode::Internal;
                }
                error
            }
        })
    }

    fn capture_and_park_stream_introduction(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        request: StreamIntroductionCaptureRequest<'_>,
        #[cfg(test)] mut hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, PreparationRejection> {
        let started = Instant::now();
        let route_fence =
            StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        self.validate_active_admission(admission, "stream introduction capture")?;
        let route = request.route();
        self.validate_pg_route(route.node, route.epoch, route.pg)?;
        self.validate_primary_pg(route.pg, "stream introduction capture")?;
        if route.topology != topology_digest(self.node.pg_topology()) {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: "stream introduction topology".into(),
            }
            .into());
        }
        let binding = StorageNodeMetadataCommandLockBinding {
            pg_id: route.pg,
            cluster_epoch: route.epoch,
            authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
        };
        if !holds_original_primary(self, session, binding) {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: "stream introduction requires original held primary section".into(),
            }
            .into());
        }
        let held = session
            .metadata_command_guards
            .get(&route.pg)
            .expect("validated section");
        if held.stream_introduction.borrow().is_some() {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: "stream introduction preparation already claimed".into(),
            }
            .into());
        }
        let cutoff = route.deadline.portable_wall_valid_until_ms;
        let fence = route_fence
            .intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
                route.epoch,
                cutoff,
                cutoff,
            ))
            .map_err(store_error_response)?;
        fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        let mut deadline = route.deadline.local_deadline().min(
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
        #[cfg(test)]
        hook("before store");
        let (captured, response) = {
            let pg = self
                .node
                .get_pg_until(route.pg.get(), deadline)
                .map_err(store_error_response)?;
            let authority = RemoteStreamIntroductionAuthority {
                handler: self,
                session,
                _admission: admission,
                store: &pg,
                request,
                binding,
                fence,
                deadline,
            };
            ParkedStreamIntroduction::capture(
                &authority,
                &pg,
                #[cfg(test)]
                &mut hook,
            )
            .map_err(|error| {
                if let (
                    StreamIntroductionCaptureRequest::Decision(request),
                    StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload {
                        upload_id,
                    }),
                ) = (request, &error)
                {
                    if matches!(&request.logical.target, crate::StreamUploadTarget::UploadPart {
                        upload_id: requested, ..
                    } if requested.as_str() == upload_id)
                    {
                        return PreparationRejection::MissingUpload;
                    }
                }
                capture_error(error).into()
            })?
        };
        #[cfg(test)]
        hook("before parking");
        let captured = Box::new(captured);
        #[cfg(test)]
        hook("after response materialization");
        // Materialization can outlive receiver-local authority even when the
        // portable cutoff is still valid. Check after all allocations, beside
        // parking, so neither the owner nor a success escapes after expiry.
        captured.require_valid().map_err(store_error_response)?;
        // Same synchronous handler, same held guard: there is no reconnect,
        // second claim or detached preparation identity between capture and park.
        *held.stream_introduction.borrow_mut() = Some(captured);
        Ok(response)
    }
    pub(super) fn staging_stream_introduction_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            let action = || -> Result<Vec<u8>, StorageRpcErrorResponse> {
                let request = wire::decode_request(bytes).map_err(|e| StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: e.to_string(),
                })?;
                self.park_stream_introduction(
                    session,
                    admission,
                    &request,
                    #[cfg(test)]
                    |_| {},
                )
            };
            return match action() {
                Ok(bytes) => Ok(encode_storage_rpc_success_response(&bytes)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream introduction is not activated".into(),
        })
    }
    pub(super) fn staging_stream_introduction_decision_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            let action = || -> Result<Vec<u8>, StorageRpcErrorResponse> {
                let request =
                    decision_wire::decode_request(bytes).map_err(|e| StorageRpcErrorResponse {
                        code: StorageRpcErrorCode::PayloadDecode,
                        message: e.to_string(),
                    })?;
                self.park_stream_introduction_request(
                    session,
                    admission,
                    StreamIntroductionCaptureRequest::Decision(&request),
                    #[cfg(test)]
                    |_| {},
                )
            };
            return match action() {
                Ok(bytes) => Ok(encode_storage_rpc_success_response(&bytes)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging stream introduction decision is not activated".into(),
        })
    }
}
