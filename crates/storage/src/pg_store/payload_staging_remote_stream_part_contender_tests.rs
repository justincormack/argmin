// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Capture only: no remote publication, release or retirement authority.
use super::*;

#[path = "payload_staging_remote_stream_part_contender_drain_tests.rs"]
mod drain;

fn capture_matrix(tls: bool) {
    for appended in [false, true] {
        for history in ["installed", "inspected", "uncertain"] {
            for pending in [None, Some(false), Some(true)] {
                with_submission!(
                    tls,
                    appended,
                    history,
                    false,
                    |f, client, session, submission| {
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let node = f.node(NodeId::new(4));
                        let prefix = node
                            .get_pg(original.id().pg_id().get())
                            .unwrap()
                            .metadata_command_replica_state()
                            .unwrap();
                        let winner = {
                            let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                            complete_node_startup::next(&pg, original.id().cluster_epoch())
                        };
                        // Advance the durable prefix after snapshot preparation.
                        // Capture must not refresh the waiting authority to it.
                        for member in 0..5 {
                            apply(
                                &f.node(NodeId::new(member))
                                    .get_pg(original.id().pg_id().get())
                                    .unwrap(),
                                &winner,
                            );
                        }
                        let next = {
                            let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                            let next =
                                complete_node_startup::next(&pg, original.id().cluster_epoch());
                            if let Some(started) = pending {
                                complete_node_startup::install(&pg, &next);
                                pg.conn.execute("UPDATE metadata_command_pending_slot SET publication_started = ?1", [started]).unwrap();
                            }
                            next
                        };
                        let before = (f.observe(), f.shadows());
                        let captured = submission
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(
                            captured.test_capture(),
                            (
                                pending.map(|_| next.id()),
                                pending.unwrap_or(false),
                                pending.map(|_| next.encode_command().unwrap().bytes().to_vec())
                            )
                        );
                        assert_eq!(captured.test_prefix(), prefix);
                        assert_eq!(
                            captured.test_binding_state(),
                            (
                                bounds.0,
                                bounds.1,
                                part::payload(&original).bucket_write_reservation.clone()
                            )
                        );
                        drop(captured);
                        assert_eq!((f.observe(), f.shadows()), before);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_unix_captures_exact_slot_without_refresh() {
    capture_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_tls_captures_exact_slot_without_refresh() {
    capture_matrix(true);
}

#[test]
fn staging_remote_stream_part_contender_rejects_changed_authority_and_damaged_indexes() {
    for tls in [false, true] {
        for fault in [
            "session",
            "upload",
            "generation",
            "owner",
            "routes",
            "staging",
            "scope",
        ] {
            with_submission!(
                tls,
                true,
                "installed",
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                        let next = complete_node_startup::next(&pg, original.id().cluster_epoch());
                        complete_node_startup::install(&pg, &next);
                        pg.conn
                            .execute_batch(match fault {
                                "session" => {
                                    "UPDATE stream_uploads SET created_at = created_at + 1"
                                }
                                "upload" => {
                                    "UPDATE multipart_uploads SET initiated_at = initiated_at + 1"
                                }
                                "generation" => "DELETE FROM object_generation_reservations",
                                "owner" => "DELETE FROM payload_staging_owners",
                                "routes" => {
                                    "DELETE FROM metadata_command_pending_route_dependencies"
                                }
                                "staging" => {
                                    "DELETE FROM metadata_command_pending_staging_protection"
                                }
                                "scope" => {
                                    "UPDATE metadata_command_pending_slot SET scope_bucket = NULL"
                                }
                                _ => unreachable!(),
                            })
                            .unwrap();
                    }
                    let before = (f.observe(), f.shadows());
                    let failure = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .err()
                        .expect("invalid durable custody");
                    let failure = failure
                        .retry_contender_remote(client, session)
                        .err()
                        .expect("same corruption");
                    assert_eq!(
                        failure.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    drop(failure);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_bad_reply_preserves_custody_for_exact_retry() {
    for tls in [false, true] {
        for fault in ["digest", "body", "truncated"] {
            with_submission!(
                tls,
                true,
                "uncertain",
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let server = &f.remote(NodeId::new(4)).unwrap().server;
                    let calls = Arc::new(AtomicUsize::new(0));
                    let count = Arc::clone(&calls);
                    server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingStreamPartContender {
                            count.fetch_add(1, Ordering::SeqCst);
                            let mut bytes =
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .unwrap();
                            match fault {
                                "digest" => bytes[6] ^= 1,
                                "body" => bytes[38] = 7,
                                "truncated" => {
                                    bytes.pop();
                                }
                                _ => unreachable!(),
                            }
                            frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                    let before = (f.observe(), f.shadows());
                    let failure = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .err()
                        .expect("malformed authenticated reply");
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    if fault == "digest" {
                        assert!(
                            failure.error().to_string().contains("request binding"),
                            "{}",
                            failure.error()
                        );
                    }
                    server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                    let captured = failure
                        .retry_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(captured.test_capture(), (None, false, None));
                    assert_eq!(
                        captured.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    drop(captured);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_foreign_expired_and_reconnected_sessions_fail_before_send()
{
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "installed",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let bounds = submission.test_binding_state();
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamPartContender {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                }));
                let before = (f.observe(), f.shadows());
                let foreign = &f.remote(NodeId::new(0)).unwrap().client;
                let failure = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(foreign, session)
                    .err()
                    .expect("crossed client");
                let failure = crate::clock::with_time_override(u64::MAX, || {
                    failure.retry_contender_remote(client, session)
                })
                .err()
                .expect("expiry");
                assert!(
                    failure.error().to_string().contains("deadline")
                        || failure.error().to_string().contains("expired"),
                    "{}",
                    failure.error()
                );
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(original.id().pg_id(), deadline())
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
                assert_eq!(
                    failure.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&original).bucket_write_reservation.clone()
                    )
                );
                drop(failure);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!((f.observe(), f.shadows()), before);
            }
        );
    }
}
