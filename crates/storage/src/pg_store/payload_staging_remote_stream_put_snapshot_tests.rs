// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real authenticated Unix/TLS read-only receivers, not publication or payload
//! readback evidence. Both introduction and append windows use durable sessions.
use super::*;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{
    self as rpc, complete_stream_put_snapshot as wire, StorageRpcErrorCode as Code,
    StorageRpcMessageKind as Kind,
};

#[path = "payload_staging_remote_stream_put_preparation_tests.rs"]
mod terminal;

#[test]
fn staging_remote_stream_put_contender_receiver_requires_admitted_exact_waiting_subject() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let server = &f.remote(NodeId::new(4)).unwrap().server;
            server.test_stream_put_contender_admission(original.bytes());
            let before = (f.observe(), f.shadows());
            let reply = session
                .test_stream_put_contender_request(original.bytes().to_vec())
                .unwrap()
                .unwrap();
            assert_eq!(
                rpc::complete_stream_put_contender::decode_response(original.bytes(), &reply)
                    .unwrap(),
                [0, 0]
            );
            for field in ["generation", "session", "key", "bucket", "encryption"] {
                let mut request = wire::decode_request(original.bytes()).unwrap();
                match field {
                    "generation" => {
                        request.generation =
                            crate::GenerationId::new(request.generation.get() + 1).unwrap()
                    }
                    "session" => {
                        request.session.session_id = crate::tests::stream_session_id("foreign")
                    }
                    "key" => {
                        request.session.key = (0..1000)
                            .map(|i| crate::tests::object_key(format!("foreign-{i}")))
                            .find(|key| {
                                key != &request.session.key
                                    && topology().object_pg_for(&request.session.bucket, key)
                                        == request.window.route.pg.get()
                            })
                            .unwrap()
                    }
                    "bucket" => {
                        request.session.bucket = (0..1000)
                            .map(|i| crate::tests::bucket_name(format!("foreign-{i}")))
                            .find(|bucket| {
                                bucket != &request.session.bucket
                                    && topology().object_pg_for(bucket, &request.session.key)
                                        == request.window.route.pg.get()
                            })
                            .unwrap()
                    }
                    "encryption" => {
                        request.session.encryption =
                            crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                                99,
                                [9; crate::SSE_S3_WRAP_NONCE_LEN],
                                [8; crate::SSE_S3_WRAPPED_DEK_LEN],
                                [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                            ))
                    }
                    _ => unreachable!(),
                }
                let request = wire::encode_request(&request).unwrap();
                session
                    .test_stream_put_contender_request(request.bytes().to_vec())
                    .unwrap()
                    .expect_err(field);
                assert_eq!((f.observe(), f.shadows()), before);
            }
        });
    }
}

#[test]
fn staging_remote_stream_put_contender_receiver_rechecks_both_cutoffs_after_capture() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, request| {
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamPutContender {
                        StorageNodeServer::test_expire_stream_put_snapshot_after_capture(
                            server_first,
                        );
                    }
                }));
                let before = (f.observe(), f.shadows());
                session
                    .test_stream_put_contender_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_put_contender_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_eq!(
                    error.code,
                    if server_first {
                        Code::StaleShardLocation
                    } else {
                        Code::TransportTimeout
                    },
                    "{error:?}"
                );
                server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                assert_eq!((f.observe(), f.shadows()), before);
            });
        }
    }
}

fn with_request(
    tls: bool,
    appended: bool,
    server_first: bool,
    action: impl FnOnce(&Mixed, &UnixStorageNodeMetadataCommandSession, &wire::EncodedRequest),
) {
    let (_dir, f, proof) = allocation_remote::setup(tls, StagingTarget::StreamPut, appended);
    f.remote(NodeId::new(4))
        .unwrap()
        .server
        .test_receiver_route_validity(
            crate::clock::current_time_millis() + if server_first { 10_000 } else { 300_000 },
        );
    run_terminal(
        &f,
        proof.as_ref(),
        "installed",
        |f, primary, mut terminal| {
            primary.retire(&mut terminal);
            let confirmed = primary
                .confirm(terminal, deadline(), |_| {})
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let Primary::Remote(_, session) = primary else {
                unreachable!()
            };
            let (owner, _, expected) = allocation_remote::inputs(f, StagingTarget::StreamPut);
            let crate::ExpectedStreamAppendState::PutObject {
                session: captured,
                generation_id,
            } = expected
            else {
                unreachable!()
            };
            assert_eq!(generation_id, owner.subject.payload_generation);
            let prefix = f
                .node(NodeId::new(4))
                .get_pg(f.context.id().pg_id().get())
                .unwrap()
                .metadata_command_replica_state()
                .unwrap();
            let field = f.context.encode_field().unwrap();
            let request = wire::encode_request(&wire::Request {
                window: rpc::complete_window_primary::Request {
                    route: rpc::complete_settled_prefix::Request {
                        node: NodeId::new(4),
                        pg: f.context.id().pg_id(),
                        epoch: f.context.id().cluster_epoch(),
                        topology: rpc::complete_settled_prefix::topology_digest(&topology()),
                        deadline: rpc::StorageRpcOperationDeadline::from_instant(deadline()),
                    },
                    descriptor: &field[7..],
                },
                prefix,
                session: captured,
                generation: generation_id,
            })
            .unwrap();
            action(f, session, &request);
            drop(confirmed);
        },
    );
}

#[test]
fn staging_remote_stream_put_snapshot_reads_exact_empty_and_appended_sessions_unix_tls() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_request(tls, appended, false, |f, session, request| {
                let node = f.node(NodeId::new(4));
                let input = wire::decode_request(request.bytes()).unwrap();
                let expected = {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let read = pg.command_build_snapshot().unwrap();
                    let snapshot = crate::node_runtime::client_facade::load_stream_put_finalize_snapshot_from_pg(
                    &pg, &input.session.bucket, &input.session.key, &input.session.session_id).unwrap();
                    read.finish().unwrap();
                    snapshot
                };
                assert_eq!(expected.staging_segments.len(), usize::from(appended));
                let before = f.observe();
                let shadows = f.shadows();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .test_stream_put_snapshot_admission(request.bytes());
                for _ in 0..2 {
                    let response = session
                        .test_stream_put_snapshot_request(request.bytes().to_vec())
                        .unwrap()
                        .unwrap();
                    assert_eq!(request.decode_response(&response).unwrap(), expected);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                    assert!(node
                        .get_pg(input.window.route.pg.get())
                        .unwrap()
                        .conn
                        .is_autocommit());
                }
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_snapshot_rejects_crossed_requests_without_mutation() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let before = f.observe();
            for case in [
                "node",
                "epoch",
                "pg",
                "topology",
                "descriptor",
                "prefix",
                "session",
                "key",
                "bucket",
                "generation",
                "cursor",
                "encryption",
                "cleanup",
                "expiry",
            ] {
                let mut request = wire::decode_request(original.bytes()).unwrap();
                let mut descriptor = request.window.descriptor.to_vec();
                match case {
                    "node" => request.window.route.node = NodeId::new(0),
                    "epoch" => {
                        request.window.route.epoch = ClusterEpoch::new(99).unwrap();
                        request.prefix.cluster_epoch = request.window.route.epoch;
                    }
                    "pg" => request.window.route.pg = PgId::new(0),
                    "topology" => request.window.route.topology[0] ^= 1,
                    "descriptor" => {
                        descriptor[10] = 99;
                        request.window.descriptor = &descriptor;
                    }
                    "prefix" => request.prefix.applied_log_index += 1,
                    "session" => {
                        request.session.session_id =
                            crate::tests::stream_session_id("other-session")
                    }
                    "key" => {
                        request.session.key = (0..1000)
                            .map(|i| crate::tests::object_key(format!("snapshot-other-{i}")))
                            .find(|key| {
                                key != &request.session.key
                                    && topology().object_pg_for(&request.session.bucket, key)
                                        == request.window.route.pg.get()
                            })
                            .unwrap()
                    }
                    "bucket" => {
                        request.session.bucket = (0..1000)
                            .map(|i| crate::tests::bucket_name(format!("snapshot-other-{i}")))
                            .find(|bucket| {
                                bucket != &request.session.bucket
                                    && topology().object_pg_for(bucket, &request.session.key)
                                        == request.window.route.pg.get()
                            })
                            .unwrap()
                    }
                    "generation" => {
                        request.generation =
                            crate::GenerationId::new(request.generation.get() + 1).unwrap()
                    }
                    "cursor" => {
                        request.session.next_segment_vid =
                            crate::GenerationId::new(request.session.next_segment_vid.get() + 1)
                                .unwrap()
                    }
                    "encryption" => {
                        request.session.encryption =
                            crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                                99,
                                [9; crate::SSE_S3_WRAP_NONCE_LEN],
                                [8; crate::SSE_S3_WRAPPED_DEK_LEN],
                                [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                            ))
                    }
                    "cleanup" => {
                        request.session.cleanup_after =
                            Some(request.session.cleanup_after.unwrap_or(0) + 1)
                    }
                    "expiry" => request.window.route.deadline.portable_wall_valid_until_ms = 1,
                    _ => unreachable!(),
                }
                let crossed = wire::encode_request(&request).unwrap();
                assert_ne!(crossed.bytes(), original.bytes(), "{case}");
                let error = session
                    .test_stream_put_snapshot_request(crossed.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_ne!(error.code, Code::UnsupportedOperation, "{case}: {error:?}");
                assert_eq!(f.observe(), before, "{case}");
            }
            session
                .test_stream_put_snapshot_request(original.bytes().to_vec())
                .unwrap()
                .unwrap();
        });
    }
}

#[test]
fn staging_remote_stream_put_snapshot_rechecks_durable_window_and_session() {
    for tls in [false, true] {
        for case in ["reservation", "window", "cursor", "issuer"] {
            with_request(tls, false, false, |f, session, request| {
                session
                    .test_stream_put_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let node = f.node(NodeId::new(4));
                {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    match case {
                        "reservation" => {
                            pg.conn
                                .execute_batch("DELETE FROM object_generation_reservations")
                                .unwrap();
                        }
                        "window" => {
                            pg.conn.execute_batch("UPDATE payload_staging_windows SET logical_bound = logical_bound - 1").unwrap();
                        }
                        "cursor" => {
                            pg.conn.execute_batch("UPDATE stream_uploads SET next_segment_vid = next_segment_vid + 1").unwrap();
                        }
                        "issuer" => {
                            pg.begin_allocation_lifetime_replacement()
                                .unwrap()
                                .complete()
                                .unwrap();
                            pg.recover_complete_command_state(
                                PgStoreRecoveryContext::for_node(NodeId::new(4)),
                                &topology(),
                            )
                            .unwrap();
                        }
                        _ => unreachable!(),
                    }
                }
                let before = f.observe();
                session
                    .test_stream_put_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_eq!(f.observe(), before);
                assert!(node
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .conn
                    .is_autocommit());
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_snapshot_pg_wait_is_bounded_by_request_cutoff() {
    for tls in [false, true] {
        with_request(tls, false, false, |f, session, original| {
            let before = f.observe();
            let node = f.node(NodeId::new(4));
            let held = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let mut request = wire::decode_request(original.bytes()).unwrap();
            request.window.route.deadline = rpc::StorageRpcOperationDeadline::from_instant(
                Instant::now() + Duration::from_millis(250),
            );
            let request = wire::encode_request(&request).unwrap();
            let started = Instant::now();
            let error = session
                .test_stream_put_snapshot_request(request.bytes().to_vec())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Code::TransportTimeout, "{error:?}");
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(held.conn.is_autocommit());
            drop(held);
            assert_eq!(f.observe(), before);
            // A failed read-only attempt neither poisons nor replaces the section.
            session
                .test_stream_put_snapshot_request(original.bytes().to_vec())
                .unwrap()
                .unwrap();
        });
    }
}

#[test]
fn staging_remote_stream_put_snapshot_rechecks_client_and_server_cutoffs_after_capture() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, request| {
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamPutSnapshot {
                        StorageNodeServer::test_expire_stream_put_snapshot_after_capture(
                            server_first,
                        );
                    }
                }));
                let before = f.observe();
                session
                    .test_stream_put_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_put_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_eq!(
                    error.code,
                    if server_first {
                        Code::StaleShardLocation
                    } else {
                        Code::TransportTimeout
                    },
                    "{error:?}"
                );
                assert_eq!(f.observe(), before);
                assert!(f
                    .node(NodeId::new(4))
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .conn
                    .is_autocommit());
            });
        }
    }
}
#[test]
fn staging_parked_put_abort_receiver_rejects_changed_request_on_same_section() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let wire_call = |bytes: &[u8]| {
                session
                    .test_parked_put_abort_install_request(bytes.to_vec())
                    .unwrap()
            };
            let installed = wire_call(original.bytes()).unwrap();
            let state = (f.observe(), f.shadows());
            let mut changed = wire::decode_request(original.bytes()).unwrap();
            changed.window.route.deadline.portable_wall_valid_until_ms -= 1;
            let changed = wire::encode_request(&changed).unwrap();
            let crossed = wire_call(changed.bytes()).unwrap_err();
            assert!(
                crossed
                    .message
                    .contains("parked PUT abort retry changed request or exact command"),
                "{crossed:?}"
            );
            assert_eq!((f.observe(), f.shadows()), state);
            assert_eq!(wire_call(original.bytes()).unwrap(), installed);
            assert_eq!((f.observe(), f.shadows()), state);
        });
    }
}
