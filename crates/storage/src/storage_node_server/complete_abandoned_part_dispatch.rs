// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate authenticated endpoints; normal production selection rejects both.
//! Preparation parks before replying. Replacement can only borrow that same
//! section's owner; a client cannot recreate it from the descriptive exchange.
use super::*;
use crate::storage_rpc::StorageRpcPayloadError;

#[cfg(test)]
thread_local! {
    static LOSE_REPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INSTALL_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(in crate::node_runtime::server) fn test_lose_reply(frame: &StorageRpcFrame) -> bool {
    matches!(
        frame.kind,
        StorageRpcMessageKind::StagingAbandonedPartPrepare
            | StorageRpcMessageKind::StagingAbandonedPartInstall
    ) && LOSE_REPLY.with(|slot| slot.replace(false))
}
#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_lose_abandoned_part_reply() {
        LOSE_REPLY.with(|slot| slot.set(true));
    }
    pub(in crate::node_runtime) fn test_abandoned_part_install_fault(phase: &'static str) {
        INSTALL_FAULT.with(|slot| slot.set(Some(phase)));
    }
}

impl StorageNodeConnectionHandler {
    pub(in crate::node_runtime::server) fn staging_abandoned_part_prepare_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            let run = || -> Result<Vec<u8>, StorageRpcErrorResponse> {
                self.validate_active_admission(admission, "abandoned part preparation")?;
                let query = Query::decode(bytes, self.node.pg_topology())?;
                let prepared = self.prepare_abandoned_part(session, admission, &query, |_| {})?;
                let response = prepared.response().map_err(store_error_response)?.to_vec();
                prepared.park().map_err(store_error_response)?;
                Ok(response)
            };
            return match run() {
                Ok(body) => Ok(encode_storage_rpc_success_response(&body)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging abandoned part preparation is not activated".into(),
        })
    }
    pub(in crate::node_runtime::server) fn staging_abandoned_part_install_dispatch(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        bytes: &[u8],
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        #[cfg(test)]
        if self.complete_log_operations {
            let run = || -> Result<Vec<u8>, StorageRpcErrorResponse> {
                use crate::storage_rpc::complete_abandoned_part_install as install;
                self.validate_active_admission(admission, "abandoned part installation")?;
                let malformed = |error: StorageRpcPayloadError| StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::PayloadDecode,
                    message: error.to_string(),
                };
                let request = install::decode_request(bytes).map_err(malformed)?;
                let pg = wire::decode_request(request.preparation)
                    .map_err(malformed)?
                    .route
                    .pg;
                let confirmation = install::confirmation(bytes).map_err(malformed)?;
                let mut owner = self.borrow_abandoned_part_preparation(
                    session,
                    admission,
                    pg,
                    request.preparation,
                    request.response,
                )?;
                let fault = INSTALL_FAULT.with(|slot| slot.replace(None));
                owner
                    .install(|_, phase| {
                        if fault == Some(phase) {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "injected abandoned part receiver installation failure",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .map_err(|error| match error.into_store_error() {
                        Ok(error) => store_error_response(error),
                        Err(error) => StorageRpcErrorResponse {
                            code: StorageRpcErrorCode::MetadataCommandContention,
                            message: error.to_string(),
                        },
                    })?;
                Ok(confirmation)
            };
            return match run() {
                Ok(body) => Ok(encode_storage_rpc_success_response(&body)),
                Err(error) => encode_storage_rpc_error_response(&error),
            };
        }
        let _ = (session, admission, bytes);
        encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::UnsupportedOperation,
            message: "staging abandoned part installation is not activated".into(),
        })
    }
}
