// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real receiver admission/storage capture, not socket or replacement coverage.
use super::*;
type Command<'a> = (MetadataCommandId, u64, &'a [u8]);

fn held(
    handler: &StorageNodeConnectionHandler,
    route: complete_settled_prefix::Request,
) -> StorageNodeSession {
    let mut session =
        StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
    session
        .acquire_metadata_command_pg_lock(
            &handler.metadata_command_locks,
            route.node,
            StorageNodeMetadataCommandLockBinding {
                pg_id: route.pg,
                cluster_epoch: route.epoch,
                authority: StorageNodeMetadataCommandLockAuthority::CurrentPrimary,
            },
            None,
        )
        .unwrap();
    session
}

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_abandoned_part_receiver(
        &self,
        (source_id, source_crc, source): Command<'_>,
        (cleanup_id, cleanup_crc, cleanup): Command<'_>,
        (crossed_id, crossed_crc, crossed): Command<'_>,
        case: &str,
    ) {
        let handler = self.connection_handler();
        let route = complete_settled_prefix::Request {
            node: handler.config.node_id,
            epoch: source_id.cluster_epoch(),
            pg: source_id.pg_id(),
            topology: complete_settled_prefix::topology_digest(handler.node.pg_topology()),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: crate::clock::current_time_millis() + 60_000,
            },
        };
        let input = wire::encode_request(wire::Request {
            route,
            source_index: source_id.log_index(),
            source_checksum: source_crc,
            source,
        })
        .unwrap();
        let query = Query::decode(input.bytes(), handler.node.pg_topology()).unwrap();
        let session = held(&handler, route);
        let active = self
            .route_admission
            .acquire(StorageNodeRouteAdmissionClass::Active);
        let prepare = || handler.prepare_abandoned_part(&session, &active, &query, |_| {});
        match case {
            "parked-reconnect" | "parked-expiry" => {
                handler.test_abandoned_part_parking(session, &active, query, case);
            }
            "healthy" => {
                let prepared = prepare().unwrap();
                let response = input.decode_response(prepared.response().unwrap()).unwrap();
                assert_eq!(
                    response.prefix.applied_log_index,
                    source_id.log_index().get()
                );
                assert_eq!(response.command.command, cleanup);
                assert_eq!(response.command.checksum, cleanup_crc);
                assert_eq!(
                    cleanup_id.log_index().get(),
                    response.prefix.applied_log_index + 1
                );
                assert!(
                    response.cutoff.portable_wall_valid_until_ms
                        < route.deadline.portable_wall_valid_until_ms
                );
                // The scope cannot lend its response after its captured cutoff.
                let _clock = crate::clock::test_time_and_monotonic_override_guard(
                    route.deadline.portable_wall_valid_until_ms,
                    crate::clock::monotonic_time_millis() + 60_000,
                );
                assert!(prepared.response().is_err());
            }
            "admission" => {
                for permit in [
                    self.route_admission
                        .acquire(StorageNodeRouteAdmissionClass::RetainedCleanup),
                    StorageNodeRouteAdmissionGate::default()
                        .acquire(StorageNodeRouteAdmissionClass::Active),
                ] {
                    assert!(handler
                        .prepare_abandoned_part(&session, &permit, &query, |_| panic!(
                            "crossed permit reached store"
                        ))
                        .is_err());
                }
                let empty = StorageNodeSession::new(
                    Arc::clone(&handler.read_handles),
                    Arc::clone(&handler.node),
                );
                assert!(handler
                    .prepare_abandoned_part(&empty, &active, &query, |_| panic!(
                        "unheld section reached store"
                    ))
                    .is_err());
                let mut other = handler.clone();
                other.metadata_command_locks = StorageNodeMetadataCommandLocks::default();
                let crossed_session = held(&other, route);
                assert!(handler
                    .prepare_abandoned_part(&crossed_session, &active, &query, |_| panic!(
                        "foreign lock reached store"
                    ))
                    .is_err());
                for peering in [false, true] {
                    let mut other = handler.clone();
                    let configured = Arc::make_mut(&mut other.config)
                        .pg_routes
                        .iter_mut()
                        .find(|pg| pg.pg_id == route.pg.get())
                        .unwrap();
                    if peering {
                        configured.state = PgState::Peering;
                    } else {
                        configured.primary_node_id = NodeId::new(0);
                    }
                    assert!(other
                        .prepare_abandoned_part(&session, &active, &query, |_| panic!(
                            "nonprimary reached store"
                        ))
                        .is_err());
                }
                assert!(prepare().is_ok());
            }
            "crossed" => {
                for field in 0..6 {
                    let mut changed = route;
                    let mut index = source_id.log_index();
                    let mut crc = source_crc;
                    match field {
                        0 => changed.node = NodeId::new(0),
                        1 => changed.epoch = ClusterEpoch::new(route.epoch.get() + 1).unwrap(),
                        2 => changed.pg = PgId::new(route.pg.get() + 1),
                        3 => changed.topology[0] ^= 1,
                        4 => {
                            index = crate::metadata_command::MetadataCommandLogIndex::new(
                                index.get() + 1,
                            )
                            .unwrap()
                        }
                        5 => crc ^= 1,
                        _ => unreachable!(),
                    }
                    let bytes = wire::encode_request(wire::Request {
                        route: changed,
                        source_index: index,
                        source_checksum: crc,
                        source,
                    })
                    .unwrap();
                    if let Ok(changed) = Query::decode(bytes.bytes(), handler.node.pg_topology()) {
                        assert!(
                            handler
                                .prepare_abandoned_part(&session, &active, &changed, |_| {})
                                .is_err(),
                            "crossed field {field}"
                        );
                    }
                }
                let input = wire::encode_request(wire::Request {
                    route,
                    source_index: crossed_id.log_index(),
                    source_checksum: crossed_crc,
                    source: crossed,
                })
                .unwrap();
                let query = Query::decode(input.bytes(), handler.node.pg_topology()).unwrap();
                let error = handler
                    .prepare_abandoned_part(&session, &active, &query, |_| {})
                    .err()
                    .unwrap();
                assert!(error.message.contains("subject/section"), "{error:?}");
                assert!(prepare().is_ok());
            }
            "expiry" => {
                drop(session);
                for server_first in [false, true] {
                    for point in ["before store", "after capture"] {
                        let mut handler = handler.clone();
                        let wall = crate::clock::current_time_millis();
                        if server_first {
                            Arc::make_mut(&mut handler.config).route_map_validity =
                                RouteMapValidity::Until(
                                    crate::RouteMapValidUntilMs::new(wall + 5_000).unwrap(),
                                );
                            handler.route_map_lease = bind_storage_node_route_map_lease(
                                handler.config.route_map_validity,
                            )
                            .unwrap();
                        }
                        let query =
                            Query::decode(input.bytes(), handler.node.pg_topology()).unwrap();
                        let session = held(&handler, route);
                        let mut clock = None;
                        let result =
                            handler.prepare_abandoned_part(&session, &active, &query, |at| {
                                if at == point {
                                    clock =
                                        Some(crate::clock::test_time_and_monotonic_override_guard(
                                            if server_first {
                                                wall
                                            } else {
                                                route.deadline.portable_wall_valid_until_ms
                                            },
                                            if server_first {
                                                handler
                                                    .route_map_lease
                                                    .unwrap()
                                                    .local_valid_until_monotonic_ms()
                                            } else {
                                                crate::clock::monotonic_time_millis() + 60_000
                                            },
                                        ));
                                    if server_first {
                                        query.require_valid().unwrap();
                                    }
                                }
                            });
                        assert!(clock.is_some());
                        let error = result.err().expect("expired capture returned response");
                        assert!(
                            error.message.contains("expired")
                                || error.message.contains("deadline")
                                || error.message.contains("cutoff"),
                            "{error:?}"
                        );
                        drop(clock);
                    }
                }
            }
            "later-tip" | "tip-hash" => {
                let error = prepare().err().expect("invalid prefix tip accepted");
                assert!(
                    error
                        .message
                        .contains("conflicts with already-applied log index"),
                    "{error:?}"
                );
            }
            _ => {
                assert!(prepare().is_err(), "damaged {case} accepted");
            }
        }
    }
}
