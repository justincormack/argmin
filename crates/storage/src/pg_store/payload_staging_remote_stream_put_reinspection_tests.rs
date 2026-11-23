// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only prefix and snapshot refresh on the original installed session.
//! Contender publication/draining is not selected by these metadata fixtures.
use super::super::super::stream_put_terminal::{evidence, input};
use super::*;

#[test]
fn staging_remote_stream_put_reinspection_refreshes_prefix_without_renewing_window() {
    for tls in [false, true] {
        for appended in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                with_window(
                    tls,
                    appended,
                    origin,
                    |f, client, session, window, expected| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let original = snapshot.test_reinspection_evidence();
                        let original_snapshot = snapshot.test_snapshot().clone();
                        let binding = snapshot.test_binding_state();
                        let subject = crate::ObjectEncryptionSubject::standard_object(
                            original_snapshot.session.bucket_incarnation_generation,
                            &original_snapshot.session.bucket,
                            &original_snapshot.session.key,
                            original_snapshot.generation_id,
                            &original_snapshot.session.encryption,
                        );
                        assert_eq!(snapshot.encryption_subject(), &subject);
                        let winner = {
                            let node = f.node(NodeId::new(4));
                            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                            complete_node_startup::next(&pg, f.context.id().cluster_epoch())
                        };
                        for n in 0..5 {
                            apply(
                                &f.node(NodeId::new(n))
                                    .get_pg(winner.id().pg_id().get())
                                    .unwrap(),
                                &winner,
                            );
                        }
                        let before = (f.observe(), f.shadows());
                        let fresh = snapshot
                            .into_reinspection()
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let refreshed = fresh.test_reinspection_evidence();
                        assert_ne!(refreshed.0, original.0);
                        assert_eq!(refreshed.0.applied_log_index, winner.id().log_index().get());
                        assert_eq!(
                            (&refreshed.1, refreshed.2, refreshed.3),
                            (&original.1, original.2, original.3)
                        );
                        assert_eq!(fresh.test_binding_state(), binding);
                        assert_eq!(fresh.test_snapshot(), &original_snapshot);
                        assert_eq!(fresh.encryption_subject(), &subject);
                        let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                        let input = input(fresh.test_snapshot(), &committed);
                        let prepared = fresh
                            .prepare_terminal_remote(client, session, &input, &committed)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(
                            prepared.id().log_index().get(),
                            winner.id().log_index().get() + 1
                        );
                        assert_eq!(prepared.test_binding_state(), binding);
                        drop(prepared);
                        assert_eq!((f.observe(), f.shadows()), before);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_reinspection_rejects_pending_changed_session_and_generation() {
    for tls in [false, true] {
        for fault in ["pending", "session", "generation"] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = snapshot.test_reinspection_evidence();
                    let binding = snapshot.test_binding_state();
                    for n in 0..5 {
                        let node = f.node(NodeId::new(n));
                        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                        if fault == "pending" {
                            if n == 4 {
                                complete_node_startup::install(
                                    &pg,
                                    &complete_node_startup::next(
                                        &pg,
                                        f.context.id().cluster_epoch(),
                                    ),
                                );
                            }
                        } else {
                            if fault == "session" {
                                pg.conn
                                    .execute_batch(
                                        "UPDATE stream_uploads SET created_at = created_at + 1",
                                    )
                                    .unwrap();
                            } else {
                                pg.conn
                                    .execute_batch("DELETE FROM object_generation_reservations")
                                    .unwrap();
                            }
                            complete_application::anchor(&pg, f.context.id());
                            pg.recover_complete_command_state(
                                crate::node_runtime::pg_store::PgStoreRecoveryContext::for_node(
                                    NodeId::new(n),
                                ),
                                &topology(),
                            )
                            .unwrap();
                        }
                    }
                    let before = (f.observe(), f.shadows());
                    let failure = snapshot
                        .into_reinspection()
                        .reinspect_remote(client, session)
                        .err()
                        .expect("durable authority mismatch");
                    assert_eq!(failure.test_binding_state(), binding);
                    let retained = failure.test_reinspection_evidence();
                    assert_eq!(
                        (&retained.1, retained.2, retained.3),
                        (&original.1, original.2, original.3)
                    );
                    assert_eq!((f.observe(), f.shadows()), before);
                    let failure = failure
                        .retry_remote(client, session)
                        .err()
                        .expect("same durable mismatch");
                    assert_eq!(failure.test_binding_state(), binding);
                    drop(failure);
                    assert_eq!((f.observe(), f.shadows()), before);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_reinspection_keeps_custody_on_bad_snapshot_reply() {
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
                let binding = snapshot.test_binding_state();
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                let seen = Arc::new(AtomicUsize::new(0));
                let calls = Arc::clone(&seen);
                server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPutSnapshot {
                        calls.fetch_add(1, Ordering::SeqCst);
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
                    .reinspect_remote(client, session)
                    .err()
                    .expect("crossed response digest");
                assert_eq!(
                    seen.load(Ordering::SeqCst),
                    1,
                    "fresh logical snapshot must be loaded after confirmation"
                );
                assert_eq!(failure.test_binding_state(), binding);
                assert_eq!(failure.test_reinspection_evidence(), original);
                assert_eq!((f.observe(), f.shadows()), before);
                server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                let fresh = failure
                    .retry_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.test_reinspection_evidence(), original);
                drop(fresh);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_reinspection_rejects_foreign_expired_and_reconnected_sessions() {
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
                    .reinspect_remote(other, session)
                    .err()
                    .expect("foreign primary");
                assert_eq!(failure.test_reinspection_evidence(), original);
                let failure = crate::clock::with_time_override(original.3, || {
                    failure.retry_remote(client, session)
                })
                .err()
                .expect("original cutoff");
                assert_eq!(failure.test_reinspection_evidence(), original);
                session.test_close_primary_section();
                let failure = failure
                    .retry_remote(client, session)
                    .err()
                    .expect("closed session");
                let replacement = client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                let failure = failure
                    .retry_remote(client, &replacement)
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
