// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete-command retained reads, selected only by owner-local installed
//! tests until coordinated activation. Authentication, frame admission, route
//! validation and metadata-command serialization are shared with live dispatch.

use super::*;
use crate::node_runtime::pg_store::{
    CompleteLogHashRangeRequest, CompleteLogRangeRequest, CompleteLogReadError,
};
use crate::storage_rpc::complete_held_log as held_wire;

impl StorageNodeConnectionHandler {
    #[cfg(any(test, feature = "test-hooks"))] // Same selection as the complete window protocols.
    pub(super) fn complete_window_log_response(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        reader: held_wire::Reader,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let request = match held_wire::decode_request_for(reader, payload) {
            Ok(request) => request,
            Err(error) => {
                return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                })
            }
        };
        match self.read_complete_window_log(session, admission, reader, request) {
            Ok(response) => Ok(response),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    fn require_held_log_primary(
        &self,
        session: &StorageNodeSession,
        request: crate::storage_rpc::complete_settled_prefix::Request,
    ) -> Result<(), StorageRpcErrorResponse> {
        self.validate_primary_pg(request.pg, "held primary retained log inspection")?;
        let binding = StorageNodeMetadataCommandLockBinding {
            pg_id: request.pg,
            cluster_epoch: request.epoch,
            authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
        };
        if !session.holds_metadata_command_pg_lock_with_binding(binding) {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message:
                    "retained log inspection requires its already-held current-primary section"
                        .into(),
            });
        }
        let serialization = &session
            .metadata_command_guards
            .get(&request.pg)
            .expect("validated held section")
            ._guard;
        if serialization.released
            || serialization.pg_id != request.pg
            || !Arc::ptr_eq(
                &serialization.locks.state,
                &self.metadata_command_locks.state,
            )
        {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::Internal,
                message: "retained log inspection serialization belongs to another PG/domain"
                    .into(),
            });
        }
        Ok(())
    }

    /// Neither reader can switch roles, shrink the range or renew the deadline.
    /// The primary borrows its existing section; the witness takes its own.
    #[allow(dead_code)] // Only the candidate test selector dispatches it today.
    fn read_complete_window_log(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        reader: held_wire::Reader,
        wire_request: held_wire::Request,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        const OPERATION: &str = "window retained log inspection";
        let request = wire_request.route;
        self.validate_active_admission(admission, OPERATION)?;
        self.validate_pg_route(request.node, request.epoch, request.pg)?;
        if request.topology
            != crate::storage_rpc::complete_settled_prefix::topology_digest(self.node.pg_topology())
        {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: "window retained log topology mismatch".into(),
            });
        }
        match reader {
            held_wire::Reader::Primary => self.require_held_log_primary(session, request)?,
            held_wire::Reader::Witness => {
                self.require_designated_publication_witness(request.pg)?;
                if session.has_metadata_command_pg_locks() {
                    return Err(StorageRpcErrorResponse {
                        code: StorageRpcErrorCode::MetadataCommandContention,
                        message: "retained log witness requires an independent session".into(),
                    });
                }
            }
        }
        let fence = StorageNodeRouteFence::current(&self.config, self.current_route_map_lease());
        let started = Instant::now();
        let mut deadline = request.deadline.local_deadline().min(
            started
                .checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                .unwrap_or(started),
        );
        if let Some(cutoff) = fence.local_valid_until_monotonic_ms {
            deadline = deadline.min(
                started
                    .checked_add(Duration::from_millis(
                        cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
                    ))
                    .unwrap_or(started),
            );
        }
        let require = || -> Result<(), StorageRpcErrorResponse> {
            fence.validate_rpc_at(
                crate::clock::current_time_millis(),
                crate::clock::monotonic_time_millis(),
            )?;
            if Instant::now() >= deadline {
                return Err(store_error_response(
                    StoreError::OperationDeadlineExceeded { context: OPERATION },
                ));
            }
            Ok(())
        };
        require()?;
        let scope = CompleteLogRangeRequest::new(
            request.pg,
            request.epoch,
            wire_request.first,
            wire_request.last,
            self.node.pg_topology(),
        )
        .map_err(|error| StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: error.to_string(),
        })?;
        let _witness_guard = match reader {
            held_wire::Reader::Primary => None,
            held_wire::Reader::Witness => {
                self.metadata_command_pg_guard_until(session, request.pg, Some(deadline))?
            }
        };
        require()?;
        let pg = self
            .node
            .get_pg_until(request.pg.get(), deadline)
            .map_err(store_error_response)?;
        require()?;
        let page = scope
            .read_response_until(&pg, request.node.as_u32(), deadline)
            .map_err(|error| match error {
                CompleteLogReadError::Store(error) => store_error_response(error),
                error @ CompleteLogReadError::Snapshot(_) => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::Internal,
                    message: error.to_string(),
                },
                error @ CompleteLogReadError::Response(_) => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                },
                error @ CompleteLogReadError::ValidationBudgetExceeded { .. } => {
                    StorageRpcErrorResponse {
                        code: StorageRpcErrorCode::RetainedLogValidationBudgetExceeded,
                        message: error.to_string(),
                    }
                }
            })?;
        drop(pg);
        require()?;
        let response = encode_storage_rpc_success_response(&held_wire::encode_response_for(
            reader,
            wire_request,
            &page,
        ));
        require()?;
        Ok(response)
    }

    pub(super) fn complete_metadata_command_log_hash_range_response(
        &self,
        session: &StorageNodeSession,
        request: StorageRpcMetadataCommandLogHashRangeRequest,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        if let Err(error) = self.validate_pg_route_for_metadata_log_read(
            request.node_id,
            request.cluster_epoch,
            request.pg_id,
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _pg_guard = metadata_command_pg_guard_or_return!(self, session, request.pg_id);
        let scope = CompleteLogHashRangeRequest::new(
            request.pg_id,
            request.cluster_epoch,
            request.first_log_index,
            request.last_log_index,
            self.node.pg_topology(),
        )?;
        let result = self
            .node
            .get_pg(request.pg_id.get())
            .map_err(CompleteLogReadError::Store)
            .and_then(|pg| scope.read_response(&pg, self.config.node_id.as_u32()));
        complete_log_response(
            StorageRpcMessageKind::MetadataCommandRetainedLogHashes,
            &request,
            result,
        )
    }

    pub(super) fn complete_metadata_command_log_entry_range_response(
        &self,
        session: &StorageNodeSession,
        request: StorageRpcMetadataCommandLogHashRangeRequest,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        if let Err(error) = self.validate_pg_route_for_metadata_log_read(
            request.node_id,
            request.cluster_epoch,
            request.pg_id,
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _pg_guard = metadata_command_pg_guard_or_return!(self, session, request.pg_id);
        let scope = CompleteLogRangeRequest::new(
            request.pg_id,
            request.cluster_epoch,
            request.first_log_index,
            request.last_log_index,
            self.node.pg_topology(),
        )?;
        let result = self
            .node
            .get_pg(request.pg_id.get())
            .map_err(CompleteLogReadError::Store)
            .and_then(|pg| scope.read_response(&pg, self.config.node_id.as_u32()));
        complete_log_response(
            StorageRpcMessageKind::MetadataCommandRetainedLogEntries,
            &request,
            result,
        )
    }
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_held_primary_log_admission(
        &self,
        request: crate::storage_rpc::complete_settled_prefix::Request,
        index: MetadataCommandLogIndex,
    ) -> Vec<u8> {
        let handler = self.connection_handler();
        let active = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        let mut session =
            StorageNodeSession::new(Arc::clone(&self.read_handles), Arc::clone(&self._node));
        let read =
            |session: &StorageNodeSession, permit: &StorageNodeRouteAdmissionPermit, route| {
                handler.read_complete_window_log(
                    session,
                    permit,
                    held_wire::Reader::Primary,
                    held_wire::Request {
                        route,
                        first: index,
                        last: index,
                    },
                )
            };
        assert_eq!(
            read(&session, &active, request).unwrap_err().code,
            StorageRpcErrorCode::MetadataCommandContention
        );
        let mut binding = StorageNodeMetadataCommandLockBinding {
            pg_id: request.pg,
            cluster_epoch: request.epoch,
            authority: StorageNodeMetadataCommandLockAuthority::HistoricalRecoveryPrimary,
        };
        session
            .acquire_metadata_command_pg_lock(
                &self.metadata_command_locks,
                request.node,
                binding,
                None,
            )
            .unwrap();
        assert_eq!(
            read(&session, &active, request).unwrap_err().code,
            StorageRpcErrorCode::MetadataCommandContention
        );
        session.release_metadata_command_pg_lock(request.pg);
        binding.authority = StorageNodeMetadataCommandLockAuthority::CurrentPrimary;
        session
            .acquire_metadata_command_pg_lock(
                &self.metadata_command_locks,
                request.node,
                binding,
                None,
            )
            .unwrap();
        let other =
            StorageNodeSession::new(Arc::clone(&self.read_handles), Arc::clone(&self._node));
        assert_eq!(
            read(&other, &active, request).unwrap_err().code,
            StorageRpcErrorCode::MetadataCommandContention
        );
        let mut foreign =
            StorageNodeSession::new(Arc::clone(&self.read_handles), Arc::clone(&self._node));
        foreign
            .acquire_metadata_command_pg_lock(
                &StorageNodeMetadataCommandLocks::default(),
                request.node,
                binding,
                None,
            )
            .unwrap();
        let failure = read(&foreign, &active, request).unwrap_err();
        assert_eq!(failure.code, StorageRpcErrorCode::Internal);
        assert!(failure.message.contains("another PG/domain"), "{failure:?}");
        for (permit, message) in [
            (
                self.route_admission
                    .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
                "requires active route admission",
            ),
            (
                StorageNodeRouteAdmissionGate::default()
                    .acquire(StorageNodeRouteAdmissionClass::Active),
                "different admission domain",
            ),
        ] {
            let failure = read(&session, &permit, request).unwrap_err();
            assert_eq!(failure.code, StorageRpcErrorCode::Internal);
            assert!(failure.message.contains(message), "{failure:?}");
        }
        let mut crossed = request;
        crossed.topology[0] ^= 1;
        assert_eq!(
            read(&session, &active, crossed).unwrap_err().code,
            StorageRpcErrorCode::PayloadDecode
        );
        let mut expired = request;
        expired.deadline.portable_wall_valid_until_ms = crate::clock::current_time_millis();
        assert_eq!(
            read(&session, &active, expired).unwrap_err().code,
            StorageRpcErrorCode::TransportTimeout
        );
        let page = read(&session, &active, request).unwrap();
        assert!(session.holds_metadata_command_pg_lock_with_binding(binding));
        let body = crate::storage_rpc::decode_storage_rpc_response_payload(&page)
            .unwrap()
            .unwrap();
        held_wire::decode_response(
            held_wire::Request {
                route: request,
                first: index,
                last: index,
            },
            &body,
        )
        .unwrap()
        .to_vec()
    }
}

fn complete_log_response(
    kind: StorageRpcMessageKind,
    request: &StorageRpcMetadataCommandLogHashRangeRequest,
    result: Result<Vec<u8>, CompleteLogReadError>,
) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
    let error = match result {
        Ok(payload) => return Ok(encode_storage_rpc_success_response(&payload)),
        Err(CompleteLogReadError::Store(error)) => store_error_response(error),
        Err(error @ CompleteLogReadError::Snapshot(_)) => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::Internal,
            message: error.to_string(),
        },
        Err(error @ CompleteLogReadError::Response(_)) => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: error.to_string(),
        },
        Err(CompleteLogReadError::ValidationBudgetExceeded { next_log_index, .. }) => {
            // A typed outcome, not a page: retry the known safe prefix from the
            // SAME start. Do not make the client guess by repeated halving.
            return crate::storage_rpc::complete_log_budget::encode_response(
                kind,
                request,
                next_log_index,
            );
        }
    };
    encode_storage_rpc_error_response(&error)
}
