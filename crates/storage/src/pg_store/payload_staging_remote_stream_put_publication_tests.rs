// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installed Unix/TLS publication/application. These are metadata-only custody
//! fixtures; they do not assert physical ciphertext readback.
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
};

const PUBLISH: Kind = Kind::MetadataCommandPublicationStart;
const APPLY: Kind = Kind::MetadataCommandApplyAndRecord;

macro_rules! with_publication {
    ($tls:expr, $appended:expr, $history:expr, |$f:ident, $client:ident, $session:ident, $p:ident, $owner:ident, $command:ident| $body:block) => {
        with_publication!(@endpoints [(4, $tls), (0, !$tls), (1, $tls), (2, !$tls), (3, $tls)], $appended, $history,
            |$f, $client, $session, $p, $owner, $command| $body);
    };
    (@endpoints $endpoints:expr, $appended:expr, $history:expr, |$f:ident, $client:ident, $session:ident, $p:ident, $owner:ident, $command:ident| $body:block) => {
        let (_dir, fixture, proof) = allocation_remote::setup_with_endpoints(
            StagingTarget::StreamPut,
            $appended,
            $endpoints,
        );
        run_terminal(
            &fixture,
            proof.as_ref(),
            $history,
            |$f, primary, mut terminal| {
                primary.retire(&mut terminal);
                let window = primary
                    .confirm(terminal, deadline(), |_| {})
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let Primary::Remote($client, $session) = primary else {
                    unreachable!()
                };
                let ($owner, _, expected) = allocation_remote::inputs($f, StagingTarget::StreamPut);
                let snapshot = window
                    .prepare_stream_put_remote($client, $session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let committed = evidence(snapshot.test_snapshot(), snapshot.encryption_subject());
                let input = input(snapshot.test_snapshot(), &committed);
                let prepared = snapshot
                    .prepare_terminal_remote($client, $session, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let $command = prepared.test_command();
                let mut submission = prepared.into_submission();
                submission.install_remote($client, $session).unwrap();
                let mut $p = submission
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                $body
            },
        );
    };
}

#[path = "payload_staging_mixed_stream_put_application_tests.rs"]
mod mixed;

#[path = "payload_staging_remote_stream_put_terminal_release_tests.rs"]
mod terminal_release_tests;

#[path = "payload_staging_remote_stream_put_finish_tests.rs"]
mod finish_tests;

fn marker(f: &Mixed) -> bool {
    f.node(NodeId::new(4))
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .conn
        .query_row(
            "SELECT publication_started FROM metadata_command_pending_slot",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn staging_remote_stream_put_publication_orders_members_and_preserves_exact_custody() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                with_publication!(
                    tls,
                    appended,
                    history,
                    |f, client, session, p, owner, command| {
                        let binding = p.test_binding_state();
                        let cutoff = p.test_cutoff();
                        let before = f.observe();
                        let shadows = f.shadows();
                        assert!(!marker(f));
                        assert!(p
                            .apply_remote(
                                client,
                                session,
                                &f.remote(NodeId::new(0)).unwrap().client
                            )
                            .is_err());
                        assert_eq!(p.application(NodeId::new(0)), Applied::NoAttemptObserved);
                        assert_eq!(f.observe(), before);
                        p.publish_remote(client, session).unwrap();
                        assert!(marker(f));
                        assert_eq!(p.publication(), Published::MarkerConfirmed);
                        // Publication trial apply must leave the original owner intact.
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(p.id().pg_id().get()).unwrap();
                            let tx = pg.command_build_snapshot().unwrap();
                            assert_eq!(append::load(&pg, &owner), owner);
                            tx.finish().unwrap();
                        }
                        let marked = f.observe();
                        for early in [4, 2] {
                            assert!(p
                                .apply_remote(
                                    client,
                                    session,
                                    &f.remote(NodeId::new(early)).unwrap().client
                                )
                                .is_err());
                            assert_eq!(
                                p.application(NodeId::new(early)),
                                Applied::NoAttemptObserved
                            );
                        }
                        assert_eq!(f.observe(), marked);
                        for member in [0, 4, 2, 3, 1] {
                            let before = f.observe();
                            let peer = f.remote(NodeId::new(member)).unwrap();
                            let state = p.apply_remote(client, session, &peer.client).unwrap();
                            assert_eq!(state.applied_log_index, p.id().log_index().get());
                            assert_eq!(p.application(peer.node), Applied::Applied);
                            {
                                let node = f.node(peer.node);
                                let pg = node.get_pg(p.id().pg_id().get()).unwrap();
                                object::assert_object(&pg, &command);
                                let tx = pg.command_build_snapshot().unwrap();
                                assert_eq!(
                                    append::load(&pg, &owner),
                                    object::expected(&owner, &command)
                                );
                                tx.finish().unwrap();
                            }
                            let applied = f.observe();
                            for other in 0..5 {
                                if other != member as usize {
                                    assert_eq!(applied[other], before[other]);
                                }
                            }
                            p.apply_remote(client, session, &peer.client).unwrap();
                            assert_eq!(f.observe(), applied, "exact replay does not mutate");
                        }
                        assert_eq!(p.test_binding_state(), binding);
                        assert_eq!(p.test_cutoff(), cutoff);
                        assert_eq!(f.shadows(), shadows);
                        let before = f.observe();
                        let failure = p
                            .into_terminal()
                            .err()
                            .expect("remote session cannot be discarded into embedded terminal");
                        assert!(failure
                            .error()
                            .to_string()
                            .contains("original remote section"));
                        let p = failure.into_publication();
                        assert_eq!(p.test_binding_state(), binding);
                        for n in 0..5 {
                            assert_eq!(p.application(NodeId::new(n)), Applied::Applied);
                        }
                        drop(p);
                        assert_eq!(f.observe(), before, "no Drop cleanup or proof release");
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_publication_rejects_crossed_expired_and_reconnected_sections() {
    for tls in [false, true] {
        with_publication!(
            tls,
            true,
            "uncertain",
            |f, client, session, p, _owner, _command| {
                let calls = Arc::new(AtomicUsize::new(0));
                for n in 0..5 {
                    let count = Arc::clone(&calls);
                    f.remote(NodeId::new(n))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, _| {
                            if kind == PUBLISH || kind == APPLY {
                                count.fetch_add(1, Ordering::SeqCst);
                            }
                        }));
                }
                let before = f.observe();
                let binding = p.test_binding_state();
                let witness = &f.remote(NodeId::new(0)).unwrap().client;
                assert!(p.publish_remote(witness, session).is_err());
                assert!(p.apply_remote(witness, session, witness).is_err());
                crate::clock::with_time_override(p.test_cutoff().1, || {
                    assert!(p.publish_remote(client, session).is_err());
                    assert!(p.apply_remote(client, session, witness).is_err());
                });
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(f.observe(), before);
                p.publish_remote(client, session).unwrap();
                let marked = f.observe();
                let duplicate =
                    UnixStorageNodeClient::with_endpoint_rpc_admission_settings_and_auth(
                        NodeId::new(0),
                        f.context.id().cluster_epoch(),
                        witness.test_execution_endpoint().clone(),
                        crate::node_client::LocalUnixStorageNodeClientAdmissionSettings::DEFAULT,
                        None,
                    );
                assert!(p.apply_remote(client, session, &duplicate).is_err());
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(p.id().pg_id(), deadline())
                    .unwrap();
                for error in [
                    p.publish_remote(client, &replacement).unwrap_err(),
                    p.apply_remote(client, &replacement, witness).unwrap_err(),
                ] {
                    assert!(error.to_string().contains("original"), "{error}");
                }
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(p.publication(), Published::MarkerConfirmed);
                assert_eq!(p.application(NodeId::new(0)), Applied::NoAttemptObserved);
                assert_eq!(p.test_binding_state(), binding);
                drop(p);
                assert_eq!(f.observe(), marked);
            }
        );
    }
}

#[test]
fn staging_remote_stream_put_publication_ambiguous_confirmations_keep_exact_retry() {
    for tls in [false, true] {
        for kind in [PUBLISH, APPLY] {
            for fault in ["digest", "empty", "remote-error"] {
                with_publication!(
                    tls,
                    true,
                    "uncertain",
                    |f, client, session, p, _owner, _command| {
                        if kind == APPLY {
                            p.publish_remote(client, session).unwrap();
                        }
                        let node = if kind == APPLY { 0 } else { 4 };
                        let peer = f.remote(NodeId::new(node)).unwrap();
                        let binding = p.test_binding_state();
                        let cutoff = p.test_cutoff();
                        let reply = Arc::new(std::sync::Mutex::new(None));
                        let saved = Arc::clone(&reply);
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |actual, frame| {
                                if actual != kind {
                                    return;
                                }
                                let mut body =
                                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                                        .unwrap()
                                        .unwrap();
                                *saved.lock().unwrap() = Some(body.clone());
                                match fault {
                                    "digest" => {
                                        if kind == APPLY {
                                            let mut confirmation =
                                                rpc::complete_application::decode_confirmation(
                                                    &body,
                                                )
                                                .unwrap();
                                            confirmation.command_sha256[0] ^= 1;
                                            body = rpc::complete_application::encode_confirmation(
                                                confirmation,
                                            );
                                        } else {
                                            let last = body.len() - 1;
                                            body[last] ^= 1;
                                        }
                                    }
                                    "empty" => body.clear(),
                                    "remote-error" => {}
                                    _ => unreachable!(),
                                }
                                frame.payload = if fault == "remote-error" {
                                    rpc::encode_storage_rpc_error_response(
                                        &rpc::StorageRpcErrorResponse {
                                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                            message: "injected post-commit failure".into(),
                                        },
                                    )
                                    .unwrap()
                                } else {
                                    rpc::encode_storage_rpc_success_response(&body)
                                };
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }));
                        macro_rules! attempt {
                            () => {
                                if kind == PUBLISH {
                                    p.publish_remote(client, session)
                                } else {
                                    p.apply_remote(client, session, &peer.client).map(|_| ())
                                }
                            };
                        }
                        assert!(attempt!().is_err(), "{kind:?} / {fault}");
                        if kind == PUBLISH {
                            assert_eq!(p.publication(), Published::Unconfirmed);
                        } else {
                            assert_eq!(p.application(peer.node), Applied::Unconfirmed);
                            assert!(
                                p.apply_remote(client, session, client).is_err(),
                                "unconfirmed witness cannot authorize primary"
                            );
                        }
                        let applied = f.observe();
                        let expected = reply.lock().unwrap().take().unwrap();
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |actual, frame| {
                                if actual == kind {
                                    assert_eq!(
                                        rpc::decode_storage_rpc_response_payload(&frame.payload)
                                            .unwrap()
                                            .unwrap(),
                                        expected
                                    );
                                }
                            }));
                        attempt!().unwrap();
                        if kind == PUBLISH {
                            assert_eq!(p.publication(), Published::MarkerConfirmed);
                        } else {
                            assert_eq!(p.application(peer.node), Applied::Applied);
                        }
                        let retried = f.observe();
                        for (a, b) in retried.iter().zip(&applied) {
                            assert_eq!(a.0, b.0);
                        }
                        if kind == APPLY {
                            assert_eq!(retried, applied);
                        }
                        // A later malformed confirmation must not erase prior success.
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |actual, frame| {
                                if actual == kind {
                                    frame.payload = rpc::encode_storage_rpc_success_response(&[]);
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            }));
                        assert!(attempt!().is_err());
                        if kind == PUBLISH {
                            assert_eq!(p.publication(), Published::MarkerConfirmed);
                        } else {
                            assert_eq!(p.application(peer.node), Applied::Applied);
                        }
                        assert_eq!(p.test_binding_state(), binding);
                        assert_eq!(p.test_cutoff(), cutoff);
                        let before = f.observe();
                        drop(p);
                        assert_eq!(f.observe(), before);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_publication_holds_primary_through_replica_confirmation() {
    for tls in [false, true] {
        with_publication!(
            tls,
            true,
            "installed",
            |f, client, session, p, _owner, _command| {
                p.publish_remote(client, session).unwrap();
                let peer = f.remote(NodeId::new(0)).unwrap();
                let (ready_tx, ready_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let release_rx = std::sync::Mutex::new(release_rx);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == APPLY {
                            ready_tx.send(()).unwrap();
                            release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap();
                        }
                    }));
                std::thread::scope(|scope| {
                    let id = p.id();
                    let worker = scope.spawn(move || {
                        ready_rx
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .unwrap();
                        let error = session
                            .borrow_complete_primary(
                                client,
                                id.pg_id(),
                                id.cluster_epoch(),
                                Instant::now() + std::time::Duration::from_millis(30),
                            )
                            .err();
                        release_tx.send(()).unwrap();
                        assert!(error
                            .expect("primary held through confirmation")
                            .to_string()
                            .contains("borrow complete primary session"));
                    });
                    p.apply_remote(client, session, &peer.client).unwrap();
                    worker.join().unwrap();
                });
                assert_eq!(p.application(peer.node), Applied::Applied);
            }
        );
    }
}

#[test]
fn staging_remote_stream_put_publication_not_sent_and_unwind_preserve_history() {
    for tls in [false, true] {
        for application in [false, true] {
            with_publication!(
                tls,
                true,
                "uncertain",
                |f, client, session, p, _owner, _command| {
                    if application {
                        p.publish_remote(client, session).unwrap();
                        p.apply_remote(client, session, &f.remote(NodeId::new(0)).unwrap().client)
                            .unwrap();
                    }
                    let binding = p.test_binding_state();
                    let before = f.observe();
                    macro_rules! inject {
                        ($panic:expr) => {
                            if application {
                                session.test_append_apply_before_dispatch($panic);
                            } else {
                                session.test_append_publish_before_dispatch($panic);
                            }
                        };
                    }
                    macro_rules! attempt {
                        () => {
                            if application {
                                p.apply_remote(client, session, client).map(|_| ())
                            } else {
                                p.publish_remote(client, session)
                            }
                        };
                    }
                    inject!(false);
                    assert!(attempt!().unwrap_err().to_string().contains("not sent"));
                    if application {
                        assert_eq!(p.application(NodeId::new(4)), Applied::NoAttemptObserved);
                    } else {
                        assert_eq!(p.publication(), Published::NoAttemptObserved);
                    }
                    inject!(true);
                    assert!(
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| attempt!()))
                            .is_err()
                    );
                    inject!(false);
                    assert!(attempt!().is_err());
                    if application {
                        assert_eq!(p.application(NodeId::new(4)), Applied::Unconfirmed);
                    } else {
                        assert_eq!(p.publication(), Published::Unconfirmed);
                    }
                    assert_eq!(f.observe(), before);
                    attempt!().unwrap();
                    if application {
                        assert_eq!(p.application(NodeId::new(4)), Applied::Applied);
                    } else {
                        assert_eq!(p.publication(), Published::MarkerConfirmed);
                    }
                    assert_eq!(p.test_binding_state(), binding);
                    let after = f.observe();
                    drop(p);
                    assert_eq!(f.observe(), after);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_publication_lost_reply_retains_partial_application() {
    for tls in [false, true] {
        // Marker, witness, primary and later-member failures. Non-primary
        // transports may reconnect; the primary section may never be replaced.
        for (kind, lost_node, lost) in [
            (PUBLISH, 4, true),
            (APPLY, 0, true),
            (APPLY, 4, true),
            (APPLY, 2, true),
            (APPLY, 4, false),
        ] {
            with_publication!(
                tls,
                true,
                "installed",
                |f, client, session, p, _owner, _command| {
                    if kind == APPLY {
                        p.publish_remote(client, session).unwrap();
                        for n in [0, 4, 2] {
                            if n == lost_node {
                                break;
                            }
                            p.apply_remote(
                                client,
                                session,
                                &f.remote(NodeId::new(n)).unwrap().client,
                            )
                            .unwrap();
                        }
                    }
                    let binding = p.test_binding_state();
                    let peer = f.remote(NodeId::new(lost_node)).unwrap();
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |actual, frame| {
                            if actual != kind {
                                return;
                            }
                            if lost {
                                if kind == PUBLISH {
                                    StorageNodeServer::test_lose_publication_reply();
                                } else {
                                    StorageNodeServer::test_lose_application_reply();
                                }
                            } else {
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    false,
                                )
                                .unwrap();
                            }
                        }));
                    let result = if kind == PUBLISH {
                        p.publish_remote(client, session)
                    } else {
                        p.apply_remote(client, session, &peer.client).map(|_| ())
                    };
                    assert_eq!(result.is_err(), lost);
                    assert!(marker(f));
                    if kind == PUBLISH {
                        assert_eq!(p.publication(), Published::Unconfirmed);
                    } else {
                        assert_eq!(
                            p.application(peer.node),
                            if lost {
                                Applied::Unconfirmed
                            } else {
                                Applied::Applied
                            }
                        );
                        let state = f
                            .node(peer.node)
                            .get_pg(p.id().pg_id().get())
                            .unwrap()
                            .metadata_command_replica_state()
                            .unwrap();
                        assert_eq!(
                            state.applied_log_index,
                            p.id().log_index().get(),
                            "reply lost after committed apply"
                        );
                    }
                    let after = f.observe();
                    if lost_node == 4 {
                        assert!(p.publish_remote(client, session).is_err());
                        session.test_close_primary_section();
                        let replacement = client
                            .open_metadata_command_critical_section_until(
                                p.id().pg_id(),
                                deadline(),
                            )
                            .unwrap();
                        assert!(p
                            .publish_remote(client, &replacement)
                            .unwrap_err()
                            .to_string()
                            .contains("original"));
                        assert!(p.apply_remote(client, &replacement, &peer.client).is_err());
                        assert_eq!(f.observe(), after);
                    } else {
                        peer.server
                            .set_response_frame_test_hook(Arc::new(|_, _| {}));
                        p.apply_remote(client, session, &peer.client).unwrap();
                        assert_eq!(p.application(peer.node), Applied::Applied);
                        assert_eq!(
                            f.observe(),
                            after,
                            "retry only confirms exact committed state"
                        );
                    }
                    assert_eq!(p.test_binding_state(), binding);
                    let before = f.observe();
                    drop(p);
                    assert_eq!(f.observe(), before);
                }
            );
        }
    }
}
