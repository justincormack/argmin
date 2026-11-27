// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Owning installed Unix/TLS sender. Metadata-only custody evidence, not payload
//! cryptography or the later publication/retirement protocol.
use super::*;
use crate::node_runtime::pg_store::StreamPartTerminalInstallationObservation as Observed;

macro_rules! with_submission {
    ($tls:expr, $appended:expr, $history:expr, $retain:expr, |$f:ident, $client:ident, $session:ident, $submission:ident| $body:block) => {
        with_scope_expected(
            $tls,
            $appended,
            $history,
            $retain,
            |$f, $client, $session, prepared| {
                #[allow(unused_mut)] // Inspection-only cases consume without installing.
                let mut $submission = prepared
                    .prepare($client, $session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                $body
            },
        );
    };
}

#[path = "payload_staging_remote_stream_part_contender_tests.rs"]
mod contender;
#[path = "payload_staging_remote_stream_part_reinspection_tests.rs"]
mod reinspection;

#[test]
fn staging_remote_stream_part_install_sender_scope_release_tracks_dispatch_and_unwind() {
    for tls in [false, true] {
        for unwind in [false, true] {
            with_submission!(
                tls,
                true,
                "uncertain",
                unwind,
                |f, client, session, submission| {
                    let before = (f.observe(), f.shadows());
                    session.test_stream_part_install_before_dispatch(unwind);
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        submission.install_remote(client, session)
                    }));
                    if unwind {
                        assert!(result.is_err());
                        assert_eq!(submission.installation(), Observed::Unconfirmed);
                    } else {
                        assert!(result.unwrap().is_err());
                        assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                    }
                    drop(submission);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_install_sender_confirms_once_and_retains_all_origins() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                with_submission!(
                    tls,
                    appended,
                    history,
                    true,
                    |f, client, session, submission| {
                        let calls = Arc::new(AtomicUsize::new(0));
                        let count = Arc::clone(&calls);
                        f.remote(NodeId::new(4))
                            .unwrap()
                            .server
                            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                                if kind == Kind::StagingStreamPartInstall {
                                    count.fetch_add(1, Ordering::SeqCst);
                                }
                            }));
                        let binding = submission.test_binding_state();
                        let before = f.observe();
                        let shadows = f.shadows();
                        assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                        submission.install_remote(client, session).unwrap();
                        assert_eq!(submission.installation(), Observed::Installed);
                        assert_eq!(submission.test_binding_state(), binding);
                        let installed = f.observe();
                        assert_ne!(installed[4], before[4]);
                        assert_eq!(installed[..4], before[..4]);
                        assert_eq!(f.shadows(), shadows);
                        f.node(NodeId::new(4))
                            .get_pg(f.context.id().pg_id().get())
                            .unwrap()
                            .conn
                            .execute_batch(
                                "DELETE FROM metadata_command_pending_staging_protection",
                            )
                            .unwrap();
                        let damaged = f.observe();
                        submission.install_remote(client, session).unwrap();
                        assert_eq!(
                            calls.load(Ordering::SeqCst),
                            1,
                            "confirmed retries do not redispatch"
                        );
                        assert!(submission
                            .install_remote(&f.remote(NodeId::new(0)).unwrap().client, session)
                            .is_err());
                        crate::clock::with_time_override(
                            crate::clock::current_time_millis() + 1_000_000,
                            || {
                                assert!(submission.install_remote(client, session).is_err());
                            },
                        );
                        assert_eq!(submission.installation(), Observed::Installed);
                        assert_eq!(f.observe(), damaged);
                        let id = submission.id();
                        let publication = submission
                            .into_publication()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(publication.id(), id);
                        drop(publication);
                        assert_eq!(f.observe(), damaged);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_install_sender_rejects_foreign_reopened_and_expired_without_dispatch()
{
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "uncertain",
            false,
            |f, client, session, submission| {
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPartInstall {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                let before = f.observe();
                let binding = submission.test_binding_state();
                assert!(submission
                    .install_remote(&f.remote(NodeId::new(0)).unwrap().client, session)
                    .is_err());
                crate::clock::with_time_override(
                    crate::clock::current_time_millis() + 1_000_000,
                    || {
                        assert!(submission.install_remote(client, session).is_err());
                    },
                );
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                let error = submission.install_remote(client, &replacement).unwrap_err();
                assert!(error.to_string().contains("original"), "{error}");
                assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                assert_eq!(submission.test_binding_state(), binding);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                drop(submission);
                assert_eq!(f.observe(), before);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_install_sender_uncertain_reply_retains_exact_request_and_history() {
    for tls in [false, true] {
        for fault in ["digest", "empty", "purpose", "remote-error"] {
            with_submission!(
                tls,
                true,
                "uncertain",
                true,
                |f, client, session, submission| {
                    let primary = f.remote(NodeId::new(4)).unwrap();
                    let reply = Arc::new(std::sync::Mutex::new(None));
                    let captured = Arc::clone(&reply);
                    primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != Kind::StagingStreamPartInstall {
                            return;
                        }
                        let mut body = rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        *captured.lock().unwrap() = Some(body.clone());
                        match fault {
                            "digest" => body[6] ^= 1,
                            "empty" => body.clear(),
                            "purpose" => body[0] ^= 1,
                            "remote-error" => {}
                            _ => unreachable!(),
                        }
                        frame.payload = if fault == "remote-error" {
                            rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                message: "injected after committed stream UploadPart installation".into(),
                            })
                            .unwrap()
                        } else {
                            rpc::encode_storage_rpc_success_response(&body)
                        };
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }));
                    let binding = submission.test_binding_state();
                    assert!(submission.install_remote(client, session).is_err());
                    assert_eq!(submission.installation(), Observed::Unconfirmed);
                    let installed = f.observe();
                    let failure = submission
                        .into_publication()
                        .err()
                        .expect("uncertain cannot publish");
                    submission = failure.into_terminal();
                    session.test_stream_part_install_before_dispatch(false);
                    assert!(submission.install_remote(client, session).is_err());
                    assert_eq!(submission.installation(), Observed::Unconfirmed);
                    let expected = reply.lock().unwrap().take().unwrap();
                    primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPartInstall {
                        assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), expected,
                            "confirmation binds identical complete request including original cutoff");
                    }
                }));
                    submission.install_remote(client, session).unwrap();
                    assert_eq!(submission.installation(), Observed::Installed);
                    assert_eq!(submission.test_binding_state(), binding);
                    assert_eq!(f.observe(), installed);
                    drop(submission);
                    assert_eq!(f.observe(), installed);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_install_sender_lost_or_closed_success_never_reconnects() {
    for tls in [false, true] {
        for lost in [false, true] {
            with_submission!(
                tls,
                true,
                "installed",
                true,
                |f, client, session, submission| {
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::StagingStreamPartInstall {
                                if lost {
                                    StorageNodeServer::test_lose_stream_part_snapshot_reply();
                                } else {
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        false,
                                    )
                                    .unwrap();
                                }
                            }
                        }));
                    let binding = submission.test_binding_state();
                    let result = submission.install_remote(client, session);
                    let expected = if lost {
                        Observed::Unconfirmed
                    } else {
                        Observed::Installed
                    };
                    assert_eq!(result.is_err(), lost);
                    assert_eq!(submission.installation(), expected);
                    let after = f.observe();
                    assert!(f
                        .node(NodeId::new(4))
                        .get_pg(f.context.id().pg_id().get())
                        .unwrap()
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .is_some());
                    assert!(submission.install_remote(client, session).is_err());
                    session.test_close_primary_section();
                    let replacement = client
                        .open_metadata_command_critical_section_until(
                            f.context.id().pg_id(),
                            deadline(),
                        )
                        .unwrap();
                    assert!(submission.install_remote(client, &replacement).is_err());
                    assert_eq!(submission.installation(), expected);
                    assert_eq!(submission.test_binding_state(), binding);
                    drop(submission);
                    assert_eq!(f.observe(), after);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_install_sender_commit_rejection_is_uncertain_until_exact_confirmation(
) {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "uncertain",
            true,
            |f, client, session, submission| {
                let rejections = Arc::new(AtomicUsize::new(0));
                let observed = Arc::clone(&rejections);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingStreamPartInstall {
                            if let Err(error) =
                                rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap()
                            {
                                assert!(
                                    error.message.contains("FOREIGN KEY constraint failed"),
                                    "{error:?}"
                                );
                                observed.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }));
                let node = f.node(NodeId::new(4));
                node.get_pg(f.context.id().pg_id().get()).unwrap().conn.execute_batch(
                "CREATE TEMP TABLE fail_commit (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES fail_commit(id) DEFERRABLE INITIALLY DEFERRED); \
                 CREATE TEMP TRIGGER fail_commit_after_index AFTER INSERT ON metadata_command_pending_staging_protection \
                 BEGIN INSERT INTO fail_commit VALUES (1, 2); END;",
            ).unwrap();
                let before = f.observe();
                let binding = submission.test_binding_state();
                let error = submission.install_remote(client, session).unwrap_err();
                assert!(
                    matches!(
                        error,
                        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                            crate::StoreError::StorageRpc {
                                failure: rpc::StorageRpcErrorCode::Internal,
                                ..
                            }
                        )
                    ),
                    "{error}"
                );
                assert_eq!(rejections.load(Ordering::SeqCst), 1);
                assert_eq!(
                    submission.installation(),
                    Observed::Unconfirmed,
                    "a generic authenticated rejection cannot prove nonacceptance"
                );
                let after = f.observe();
                assert_eq!(after[..4], before[..4]);
                assert_eq!(after[4].0, before[4].0);
                assert!(
                    after[4].1 > before[4].1,
                    "must reach writes before commit rejection"
                );
                assert_eq!(submission.test_binding_state(), binding);
                let failure = submission
                    .into_publication()
                    .err()
                    .expect("uncertain cannot publish");
                submission = failure.into_terminal();
                node.get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .conn
                    .execute_batch("DROP TRIGGER fail_commit_after_index; DROP TABLE fail_commit;")
                    .unwrap();
                submission.install_remote(client, session).unwrap();
                assert_eq!(submission.installation(), Observed::Installed);
                assert_eq!(submission.test_binding_state(), binding);
                let installed = f.observe();
                drop(submission);
                assert_eq!(f.observe(), installed);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_install_sender_not_sent_and_unwind_preserve_prior_history() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "uncertain",
            true,
            |f, client, session, submission| {
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPartInstall {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                let before = f.observe();
                let binding = submission.test_binding_state();
                session.test_stream_part_install_before_dispatch(false);
                assert!(submission.install_remote(client, session).is_err());
                assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                session.test_stream_part_install_before_dispatch(true);
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || submission.install_remote(client, session)
                ))
                .is_err());
                assert_eq!(submission.installation(), Observed::Unconfirmed);
                session.test_stream_part_install_before_dispatch(false);
                assert!(submission.install_remote(client, session).is_err());
                assert_eq!(submission.installation(), Observed::Unconfirmed);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(f.observe(), before);
                assert_eq!(submission.test_binding_state(), binding);
                submission.install_remote(client, session).unwrap();
                assert_eq!(submission.installation(), Observed::Installed);
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                let installed = f.observe();
                drop(submission);
                assert_eq!(f.observe(), installed);
            }
        );
    }
}
