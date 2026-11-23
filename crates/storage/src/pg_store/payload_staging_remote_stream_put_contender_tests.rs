// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Capture only: no contender publication or terminal effects in this slice.
use super::*;

#[test]
fn staging_remote_stream_put_contender_captures_exact_slot_without_refresh_or_effects() {
    for tls in [false, true] {
        for appended in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                for pending in [None, Some(false), Some(true)] {
                    with_window(
                        tls,
                        appended,
                        origin,
                        |f, client, session, window, expected| {
                            let snapshot = window
                                .prepare_stream_put_remote(client, session, &expected)
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            let original = snapshot.test_reinspection_evidence();
                            let node = f.node(NodeId::new(4));
                            let command = {
                                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                                let command = complete_node_startup::next(
                                    &pg,
                                    f.context.id().cluster_epoch(),
                                );
                                if let Some(started) = pending {
                                    let encoded = command.encode_command().unwrap();
                                    let copy = ContextualCommand::decode_command(
                                        encoded.bytes(),
                                        encoded.checksum_crc64(),
                                        &topology(),
                                    )
                                    .unwrap();
                                    complete_pending::install(&mut copy.into_submission(), &pg)
                                        .unwrap();
                                    if started {
                                        pg.conn.execute_batch("UPDATE metadata_command_pending_slot SET publication_started = 1").unwrap();
                                    }
                                }
                                command
                            };
                            let before = (f.observe(), f.shadows());
                            let captured = snapshot
                                .into_reinspection()
                                .inspect_contender_remote(client, session)
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(
                                captured.test_capture(),
                                (
                                    pending.map(|_| command.id()),
                                    pending.unwrap_or(false),
                                    pending.map(|_| command
                                        .encode_command()
                                        .unwrap()
                                        .bytes()
                                        .to_vec())
                                )
                            );
                            assert_eq!(captured.test_reinspection_evidence(), original);
                            drop(captured);
                            assert_eq!((f.observe(), f.shadows()), before);
                        },
                    );
                }
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_rejects_changed_owner_session_generation_and_indexes() {
    for tls in [false, true] {
        for fault in ["session", "generation", "owner", "index", "scope"] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = snapshot.test_reinspection_evidence();
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                        let command =
                            complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                        complete_node_startup::install(&pg, &command);
                        pg.conn
                            .execute_batch(match fault {
                                "session" => {
                                    "UPDATE stream_uploads SET created_at = created_at + 1"
                                }
                                "generation" => "DELETE FROM object_generation_reservations",
                                "owner" => "DELETE FROM payload_staging_owners",
                                "index" => {
                                    "DELETE FROM metadata_command_pending_route_dependencies"
                                }
                                "scope" => {
                                    "UPDATE metadata_command_pending_slot SET scope_bucket = NULL"
                                }
                                _ => unreachable!(),
                            })
                            .unwrap();
                    }
                    let before = (f.observe(), f.shadows());
                    let failure = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .err()
                        .expect("invalid durable custody");
                    assert_eq!(failure.test_reinspection_evidence(), original);
                    let failure = failure
                        .retry_contender_remote(client, session)
                        .err()
                        .expect("same corruption");
                    assert_eq!(failure.test_reinspection_evidence(), original);
                    drop(failure);
                    assert_eq!((f.observe(), f.shadows()), before);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_rejects_crossed_reply_and_retries_original_custody() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, window, expected| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = snapshot.test_reinspection_evidence();
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                let seen = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&seen);
                server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPutContender {
                        count.fetch_add(1, Ordering::SeqCst);
                        let mut bytes = rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        bytes[6] ^= 1;
                        frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                }));
                let before = (f.observe(), f.shadows());
                let failure = snapshot
                    .into_reinspection()
                    .inspect_contender_remote(client, session)
                    .err()
                    .expect("request digest mismatch");
                assert_eq!(seen.load(Ordering::SeqCst), 1);
                assert!(
                    failure.error().to_string().contains("request binding"),
                    "{}",
                    failure.error()
                );
                assert_eq!(failure.test_reinspection_evidence(), original);
                server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                let captured = failure
                    .retry_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(captured.test_capture(), (None, false, None));
                assert_eq!(captured.test_reinspection_evidence(), original);
                drop(captured);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_contender_rejects_foreign_expired_and_reconnected_sessions() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "installed",
            |f, client, session, window, expected| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = snapshot.test_reinspection_evidence();
                let before = (f.observe(), f.shadows());
                let other = &f.remote(NodeId::new(0)).unwrap().client;
                let failure = snapshot
                    .into_reinspection()
                    .inspect_contender_remote(other, session)
                    .err()
                    .expect("foreign primary");
                let failure = crate::clock::with_time_override(original.3, || {
                    failure.retry_contender_remote(client, session)
                })
                .err()
                .expect("immutable cutoff");
                assert_eq!(failure.test_reinspection_evidence(), original);
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                let failure = failure
                    .retry_contender_remote(client, &replacement)
                    .err()
                    .expect("reconnected section");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("original remote primary session"),
                    "{}",
                    failure.error()
                );
                assert_eq!(failure.test_reinspection_evidence(), original);
                drop(failure);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}
