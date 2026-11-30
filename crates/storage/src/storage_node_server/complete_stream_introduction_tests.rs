// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Actual receiver owner admission and one-shot parking, without sockets.
use super::*;
use crate::storage_rpc::decode_storage_rpc_response_payload;

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_stream_introduction_parking(
        &self,
        request: &wire::Request,
        decision: bool,
    ) {
        let mut handler = self.connection_handler();
        let mut session =
            StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
        let active = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        if decision {
            let selected = handler.complete_log_operations;
            let contender =
                crate::storage_rpc::complete_settled_prefix::encode_request(request.route);
            handler.complete_log_operations = false;
            let response = handler
                .staging_stream_introduction_contender_dispatch(&session, &active, &contender)
                .unwrap();
            assert_eq!(
                decode_storage_rpc_response_payload(&response)
                    .unwrap()
                    .unwrap_err()
                    .code,
                StorageRpcErrorCode::UnsupportedOperation
            );
            let input = decision_wire::encode_request(&decision_input(request)).unwrap();
            let response = handler
                .staging_stream_introduction_decision_dispatch(&session, &active, input.bytes())
                .unwrap();
            assert_eq!(
                decode_storage_rpc_response_payload(&response)
                    .unwrap()
                    .unwrap_err()
                    .code,
                StorageRpcErrorCode::UnsupportedOperation
            );
            handler.complete_log_operations = selected;
            let error = handler
                .read_introduction_contender(&session, &active, &contender)
                .unwrap_err();
            assert_eq!(error.code, StorageRpcErrorCode::MetadataCommandContention);
            assert!(error
                .message
                .contains("requires original held primary section"));
        }
        assert!(handler
            .test_park_stream_introduction(decision, &session, &active, request, |_| panic!(
                "unheld capture"
            ))
            .is_err());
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
        for permit in [
            self.route_admission
                .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
            StorageNodeRouteAdmissionGate::default()
                .acquire(StorageNodeRouteAdmissionClass::Active),
        ] {
            if decision {
                let contender =
                    crate::storage_rpc::complete_settled_prefix::encode_request(request.route);
                assert!(handler
                    .read_introduction_contender(&session, &permit, &contender)
                    .is_err());
            }
            assert!(handler
                .test_park_stream_introduction(decision, &session, &permit, request, |_| panic!(
                    "crossed permit capture"
                ))
                .is_err());
        }
        for field in ["node", "epoch", "topology", "expired"] {
            let mut crossed = request.clone();
            match field {
                "node" => crossed.route.node = NodeId::new(99),
                "epoch" => {
                    crossed.route.epoch = ClusterEpoch::new(request.route.epoch.get() + 1).unwrap()
                }
                "topology" => crossed.route.topology[0] ^= 1,
                "expired" => crossed.route.deadline.portable_wall_valid_until_ms = 1,
                _ => unreachable!(),
            }
            if decision {
                let contender =
                    crate::storage_rpc::complete_settled_prefix::encode_request(crossed.route);
                assert!(
                    handler
                        .read_introduction_contender(&session, &active, &contender)
                        .is_err(),
                    "{field}"
                );
            }
            assert!(
                handler
                    .test_park_stream_introduction(
                        decision,
                        &session,
                        &active,
                        &crossed,
                        |_| panic!("invalid capture")
                    )
                    .is_err(),
                "{field}"
            );
        }
        let encoded = wire::encode_request(request).unwrap();
        let response = handler
            .test_park_stream_introduction(decision, &session, &active, request, |_| {})
            .unwrap();
        let response = if decision {
            let input = decision_wire::encode_request(&decision_input(request)).unwrap();
            input
                .decode_response(&response)
                .unwrap()
                .preparation_response
                .to_vec()
        } else {
            response
        };
        let decoded = encoded.decode_response(&response).unwrap();
        let slot = session.metadata_command_guards[&request.route.pg]
            .stream_introduction
            .borrow();
        let parked = slot.as_ref().expect("reply without parked owner");
        assert_eq!(parked.response(), response);
        assert_eq!(parked.id().pg_id(), request.route.pg);
        assert!(
            decoded.cutoff.portable_wall_valid_until_ms
                < request.route.deadline.portable_wall_valid_until_ms
        );
        assert!(handler
            .test_park_stream_introduction(decision, &session, &active, request, |_| panic!(
                "second preparation"
            ))
            .is_err());
        drop(slot);
        session.release_metadata_command_pg_lock(request.route.pg);
        assert!(!session.holds_metadata_command_pg_lock(request.route.pg));
    }

    pub(in crate::node_runtime) fn test_stream_introduction_parking_expiry(
        &self,
        request: &wire::Request,
        decision: bool,
    ) {
        for (point, server_first) in [
            "before store",
            "before capture",
            "after window capture",
            "after snapshot",
            "before parking",
            "after response materialization",
        ]
        .into_iter()
        .flat_map(|point| [(point, false), (point, true)])
        {
            let wall = crate::clock::current_time_millis();
            let mut clock = None;
            let mut handler = self.connection_handler();
            if server_first {
                Arc::make_mut(&mut handler.config).route_map_validity = RouteMapValidity::Until(
                    crate::RouteMapValidUntilMs::new(wall + 5_000).unwrap(),
                );
                handler.route_map_lease =
                    bind_storage_node_route_map_lease(handler.config.route_map_validity).unwrap();
            }
            let mut session = StorageNodeSession::new(
                Arc::clone(&handler.read_handles),
                Arc::clone(&handler.node),
            );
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
            let mut reached = false;
            assert!(handler
                .test_park_stream_introduction(decision, &session, &active, request, |at| {
                    if at == point {
                        reached = true;
                        clock = Some(if server_first {
                            // Client authority remains valid; only the receiver's
                            // captured monotonic route fence expires.
                            assert!(wall < request.route.deadline.portable_wall_valid_until_ms);
                            crate::clock::test_time_and_monotonic_override_guard(
                                wall,
                                handler
                                    .route_map_lease
                                    .unwrap()
                                    .local_valid_until_monotonic_ms(),
                            )
                        } else {
                            crate::clock::test_time_and_monotonic_override_guard(
                                request.route.deadline.portable_wall_valid_until_ms,
                                crate::clock::monotonic_time_millis(),
                            )
                        });
                    }
                })
                .is_err());
            assert!(reached, "{point}");
            assert!(
                session.metadata_command_guards[&request.route.pg]
                    .stream_introduction
                    .borrow()
                    .is_none(),
                "{point}: parked after expiry"
            );
        }
    }
}

fn decision_input(request: &wire::Request) -> decision_wire::Request {
    decision_wire::Request {
        route: request.route,
        logical: request.logical.clone(),
        cleanup_after: request.cleanup_after,
        proof: request.proof.clone(),
    }
}

impl StorageNodeConnectionHandler {
    fn test_park_stream_introduction(
        &self,
        decision: bool,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        request: &wire::Request,
        hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        if decision {
            self.park_stream_introduction_request(
                session,
                admission,
                StreamIntroductionCaptureRequest::Decision(&decision_input(request)),
                hook,
            )
        } else {
            self.park_stream_introduction(session, admission, request, hook)
        }
    }
}
