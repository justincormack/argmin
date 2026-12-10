// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete pending inspection shares authentication, captured-route validation
//! and metadata-command serialization with the installed current handler.

use super::*;
use crate::node_runtime::pg_store::{
    CompleteAbandonedQuery, CompleteAcceptanceKind, CompleteAcceptanceQuery, CompleteAppliedQuery,
    CompletePendingInspectionError, CompletePendingRequest,
};

impl StorageNodeConnectionHandler {
    pub(super) fn staging_reported_part_abort_inspect(
        &self,
        session: &StorageNodeSession,
        _admission: &StorageNodeRouteAdmissionPermit,
        _payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            return match self.read_reported_part_abort(session, _admission, _payload) {
                Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = session;
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: "reported UploadPart abort inspection is not enabled".into(),
        })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn read_reported_part_abort(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<[u8; 38], StorageRpcErrorResponse> {
        use crate::storage_rpc::complete_pending as wire;
        const OPERATION: &str = "reported UploadPart abort inspection";
        self.validate_active_admission(admission, OPERATION)?;
        let malformed =
            |error: crate::storage_rpc::StorageRpcPayloadError| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            };
        let request = wire::ReportedPartAbortRequest::decode(payload).map_err(malformed)?;
        let route = request.route;
        let topology = self.node.pg_topology();
        if route.topology != crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
        {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: "reported UploadPart abort inspection topology mismatch".into(),
            });
        }
        let fence = if route.epoch < self.config.cluster_epoch {
            self.validate_metadata_command_recovery_primary_lock(
                route.node,
                route.epoch,
                route.pg,
            )?;
            if !self
                .config
                .pending_metadata_command_recoveries
                .iter()
                .any(|(pg, recovery)| {
                    *pg == route.pg
                        && recovery.reporting_node_id() == route.node
                        && recovery.pending().cluster_epoch() == route.epoch
                        && recovery.pending().command_sha256() == request.command_sha256
                })
            {
                return Err(StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::StaleShardLocation,
                    message: "reported UploadPart abort differs from historical authorization"
                        .into(),
                });
            }
            self.bounded_historical_metadata_command_fence(route.epoch, route.pg)?
        } else {
            self.validate_pg_route(route.node, route.epoch, route.pg)?;
            self.validate_primary_pg(route.pg, OPERATION)?;
            StorageNodeRouteFence::current(&self.config, self.current_route_map_lease())
        };
        let now = Instant::now();
        let mut deadline = route.deadline.local_deadline().min(
            now.checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                .unwrap_or(now),
        );
        if let Some(cutoff) = fence.local_valid_until_monotonic_ms {
            deadline = deadline.min(
                now.checked_add(Duration::from_millis(
                    cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
                ))
                .unwrap_or(now),
            );
        }
        let require = || {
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
        let _guard = self.metadata_command_pg_guard_until(session, route.pg, Some(deadline))?;
        let pg = self
            .node
            .get_pg_until(route.pg.get(), deadline)
            .map_err(store_error_response)?;
        require()?;
        let scope =
            CompletePendingRequest::new(route.pg, route.epoch, topology).map_err(malformed)?;
        scope
            .require_reported_part_abort(&pg, route.node.as_u32(), request.command_sha256)
            .map_err(|error| match error {
                CompletePendingInspectionError::Store(error) => store_error_response(error),
                error => StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::Internal,
                    message: error.to_string(),
                },
            })?;
        let response = wire::reported_part_abort_confirmation(payload);
        require()?;
        Ok(response)
    }

    pub(super) fn metadata_command_acceptance_dispatch(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
        kind: CompleteAcceptanceKind,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            return self.complete_metadata_command_acceptance_response(session, payload, kind);
        }
        match decode_metadata_command_request(payload, &MetadataCommandDecodeAuthority::new()) {
            Ok(request) => match kind {
                CompleteAcceptanceKind::Apply => {
                    self.metadata_command_acceptance_response(session, request)
                }
                CompleteAcceptanceKind::Abandon => {
                    self.metadata_command_abandon_acceptance_response(session, request)
                }
            },
            Err(error) => encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            }),
        }
    }

    pub(super) fn complete_metadata_command_acceptance_response(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
        kind: CompleteAcceptanceKind,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let query = match CompleteAcceptanceQuery::decode(payload, self.node.pg_topology(), kind) {
            Ok(query) => query,
            Err(error) => {
                return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                })
            }
        };
        let id = query.id();
        if let Err(error) = self.validate_pg_route_for_metadata_command_recovery(
            query.node_id(),
            id.cluster_epoch(),
            id.pg_id(),
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _guard = metadata_command_pg_guard_or_return!(self, session, id.pg_id());
        let result = self
            .node
            .get_pg(id.pg_id().get())
            .map_err(CompletePendingInspectionError::Store)
            .and_then(|pg| query.read_response(&pg));
        complete_pending_response(result)
    }

    pub(super) fn metadata_command_abandoned_dispatch(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            return self.complete_metadata_command_abandoned_response(session, payload);
        }
        match decode_metadata_command_request(payload, &MetadataCommandDecodeAuthority::new()) {
            Ok(request) => self.metadata_command_abandoned_response(session, request),
            Err(error) => encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            }),
        }
    }

    pub(super) fn complete_metadata_command_abandoned_response(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let query = match CompleteAbandonedQuery::decode(payload, self.node.pg_topology()) {
            Ok(query) => query,
            Err(error) => {
                return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                })
            }
        };
        let id = query.id();
        if let Err(error) = self.validate_pg_route_for_metadata_command_recovery(
            query.node_id(),
            id.cluster_epoch(),
            id.pg_id(),
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _guard = metadata_command_pg_guard_or_return!(self, session, id.pg_id());
        let result = self
            .node
            .get_pg(id.pg_id().get())
            .map_err(CompletePendingInspectionError::Store)
            .and_then(|pg| query.read_response(&pg));
        complete_pending_response(result)
    }

    pub(super) fn metadata_command_applied_hashes_dispatch(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        #[cfg(any(test, feature = "test-hooks"))]
        if self.complete_log_operations {
            return self.complete_metadata_command_applied_response(session, payload);
        }
        match decode_metadata_command_request(payload, &MetadataCommandDecodeAuthority::new()) {
            Ok(request) => self.metadata_command_applied_hashes_response(session, request),
            Err(error) => encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            }),
        }
    }

    pub(super) fn complete_metadata_command_applied_response(
        &self,
        session: &StorageNodeSession,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let query = match CompleteAppliedQuery::decode(payload, self.node.pg_topology()) {
            Ok(query) => query,
            Err(error) => {
                return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                })
            }
        };
        let id = query.id();
        if let Err(error) = self.validate_pg_route_for_metadata_command_recovery(
            query.node_id(),
            id.cluster_epoch(),
            id.pg_id(),
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _guard = metadata_command_pg_guard_or_return!(self, session, id.pg_id());
        let result = self
            .node
            .get_pg(id.pg_id().get())
            .map_err(CompletePendingInspectionError::Store)
            .and_then(|pg| query.read_response(&pg));
        complete_pending_response(result)
    }

    pub(super) fn complete_metadata_command_pending_response(
        &self,
        session: &StorageNodeSession,
        request: StorageRpcMetadataCommandStateRequest,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        if let Err(error) = self.validate_pg_route_for_metadata_log_read(
            request.node_id,
            request.cluster_epoch,
            request.pg_id,
        ) {
            return encode_storage_rpc_error_response(&error);
        }
        let _guard = metadata_command_pg_guard_or_return!(self, session, request.pg_id);
        let scope = CompletePendingRequest::new(
            request.pg_id,
            request.cluster_epoch,
            self.node.pg_topology(),
        )?;
        let result = self
            .node
            .get_pg(request.pg_id.get())
            .map_err(CompletePendingInspectionError::Store)
            .and_then(|pg| scope.read_response(&pg, self.config.node_id.as_u32()));
        complete_pending_response(result)
    }
}

pub(super) fn complete_pending_response(
    result: Result<Vec<u8>, CompletePendingInspectionError>,
) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
    let error = match result {
        Ok(payload) => return Ok(encode_storage_rpc_success_response(&payload)),
        Err(CompletePendingInspectionError::Store(error)) => store_error_response(error),
        Err(error @ CompletePendingInspectionError::Snapshot(_)) => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::Internal,
            message: error.to_string(),
        },
        Err(error @ CompletePendingInspectionError::Response(_)) => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::PayloadDecode,
            message: error.to_string(),
        },
    };
    encode_storage_rpc_error_response(&error)
}
