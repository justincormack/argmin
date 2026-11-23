// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only sender canaries: exact preparation/custody, not payload crypto.
use super::super::super::stream_put_terminal::{evidence, input};
use super::*;

#[path = "payload_staging_remote_stream_put_install_sender_tests.rs"]
mod installation;

#[test]
fn staging_remote_stream_put_terminal_sender_preserves_custody_and_derives_exact_command() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                for versioning in [
                    crate::BucketVersioningState::Disabled,
                    crate::BucketVersioningState::Suspended,
                    crate::BucketVersioningState::Enabled,
                ] {
                    with_window(
                        tls,
                        appended,
                        history,
                        |f, client, session, window, expected| {
                            let bounds = window.test_stream_put_binding_state();
                            let before = f.observe();
                            let shadows = f.shadows();
                            let prepared = window
                                .prepare_stream_put_remote(client, session, &expected)
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            let snapshot = prepared.test_snapshot().clone();
                            let committed = evidence(&snapshot, prepared.encryption_subject());
                            let mut commit = input(&snapshot, &committed);
                            commit.versioning = versioning;
                            if versioning == crate::BucketVersioningState::Enabled {
                                commit.version_id = crate::VersionId::from_u64(100);
                            }
                            let start = crate::clock::current_time_millis();
                            let terminal = prepared
                                .prepare_terminal_remote(client, session, &commit, &committed)
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(terminal.test_binding_state(), bounds);
                            assert_eq!(
                                terminal.id().log_index().get(),
                                f.context.id().log_index().get() + 1
                            );
                            let command = terminal.test_command();
                            let context =
                                application::ordinary_context(&command, &topology()).unwrap();
                            context.assert_remote_stream_put_terminal_for_test(
                                &snapshot,
                                &commit,
                                start..=crate::clock::current_time_millis(),
                            );
                            drop(terminal);
                            assert_eq!(f.observe(), before);
                            assert_eq!(f.shadows(), shadows);
                        },
                    );
                }
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_terminal_sender_rejects_inputs_before_transport() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, window, expected| {
                let mut prepared = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = prepared.test_binding_state();
                let before = f.observe();
                let snapshot = prepared.test_snapshot().clone();
                let committed = evidence(&snapshot, prepared.encryption_subject());
                let commit = input(&snapshot, &committed);
                let calls = Arc::new(AtomicUsize::new(0));
                let received = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPutPrepare {
                            received.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                for field in [
                    "bucket",
                    "key",
                    "generation",
                    "incarnation",
                    "encryption",
                    "client",
                    "expired",
                ] {
                    let mut crossed = snapshot.clone();
                    match field {
                        "bucket" => crossed.session.bucket = crate::tests::bucket_name("foreign"),
                        "key" => crossed.session.key = crate::tests::object_key("foreign"),
                        "generation" => {
                            crossed.generation_id =
                                crate::GenerationId::new(snapshot.generation_id.get() + 1).unwrap()
                        }
                        "incarnation" => crossed.session.bucket_incarnation_generation += 1,
                        "encryption" => {
                            crossed.session.encryption =
                                crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                                    99,
                                    [9; 12],
                                    [8; 48],
                                    [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                                ))
                        }
                        _ => {}
                    }
                    let subject = crate::ObjectEncryptionSubject::standard_object(
                        crossed.session.bucket_incarnation_generation,
                        &crossed.session.bucket,
                        &crossed.session.key,
                        crossed.generation_id,
                        &crossed.session.encryption,
                    );
                    let crossed_evidence = evidence(&crossed, &subject);
                    let crossed_commit = input(&crossed, &crossed_evidence);
                    let failure = if field == "expired" {
                        crate::clock::with_time_override(
                            crate::clock::current_time_millis() + 1_000_000,
                            || {
                                prepared
                                    .prepare_terminal_remote(client, session, &commit, &committed)
                                    .err()
                                    .unwrap()
                            },
                        )
                    } else {
                        let selected = if field == "client" {
                            &f.remote(NodeId::new(0)).unwrap().client
                        } else {
                            client
                        };
                        let failure = prepared
                            .prepare_terminal_remote(
                                selected,
                                session,
                                &crossed_commit,
                                &crossed_evidence,
                            )
                            .err()
                            .unwrap();
                        if field != "client" {
                            assert!(
                                failure
                                    .error()
                                    .to_string()
                                    .contains("committed encryption subject"),
                                "{}",
                                failure.error()
                            );
                        }
                        failure
                    };
                    prepared = failure.into_snapshot();
                    assert_eq!(prepared.test_binding_state(), bounds);
                    assert_eq!(calls.load(Ordering::SeqCst), 0, "{field}");
                    assert_eq!(f.observe(), before);
                }
                let terminal = prepared
                    .prepare_terminal_remote(client, session, &commit, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                drop(terminal);
                assert_eq!(f.observe(), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_terminal_sender_rejects_reopened_original_client() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, window, expected| {
                let prepared = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = prepared.test_binding_state();
                let before = f.observe();
                let committed = evidence(prepared.test_snapshot(), prepared.encryption_subject());
                let commit = input(prepared.test_snapshot(), &committed);
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(prepared.id().pg_id(), deadline())
                    .unwrap();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(|kind, _| {
                        assert_ne!(kind, Kind::StagingStreamPutPrepare)
                    }));
                let failure = prepared
                    .prepare_terminal_remote(client, &replacement, &commit, &committed)
                    .err()
                    .unwrap();
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("original remote primary session"),
                    "{}",
                    failure.error()
                );
                assert_eq!(failure.into_snapshot().test_binding_state(), bounds);
                assert_eq!(f.observe(), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_terminal_sender_crossed_success_closes_parked_session() {
    for tls in [false, true] {
        for field in [
            "correlation",
            "index",
            "future-index",
            "generation",
            "key",
            "owner",
            "etag",
            "encryption",
            "segment",
            "witness",
            "reservation",
            "sequence",
            "truncated",
        ] {
            with_window(
                tls,
                true,
                "uncertain",
                |f, client, session, window, expected| {
                    let prepared = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let bounds = prepared.test_binding_state();
                    let before = f.observe();
                    let shadows = f.shadows();
                    let committed =
                        evidence(prepared.test_snapshot(), prepared.encryption_subject());
                    let commit = input(prepared.test_snapshot(), &committed);
                    let calls = Arc::new(AtomicUsize::new(0));
                    let received = Arc::clone(&calls);
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::StagingStreamPutPrepare {
                                return;
                            }
                            received.fetch_add(1, Ordering::SeqCst);
                            let mut bytes =
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .unwrap();
                            if field == "correlation" {
                                bytes[6] ^= 1;
                            } else if field == "truncated" {
                                bytes.pop();
                            } else {
                                let original = rpc::complete_applied::decode(&bytes[38..]).unwrap();
                                let context = ContextualCommand::decode_command(
                                    original.command,
                                    original.checksum,
                                    &topology(),
                                )
                                .unwrap()
                                .test_cross_direct_terminal_reply(field);
                                let encoded = context.encode_command().unwrap();
                                let nested = rpc::complete_applied::encode(
                                    rpc::complete_applied::BorrowedRequest {
                                        node_id: original.node_id,
                                        epoch: original.epoch,
                                        pg_id: original.pg_id,
                                        checksum: encoded.checksum_crc64(),
                                        command: encoded.bytes(),
                                    },
                                )
                                .unwrap();
                                bytes.truncate(38);
                                bytes.extend_from_slice(&nested);
                            }
                            frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                        }));
                    let failure = prepared
                        .prepare_terminal_remote(client, session, &commit, &committed)
                        .err()
                        .expect(field);
                    let prepared = failure.into_snapshot();
                    assert_eq!(prepared.test_binding_state(), bounds);
                    let failure = prepared
                        .prepare_terminal_remote(client, session, &commit, &committed)
                        .err()
                        .expect("invalid successful reply must close section");
                    assert_eq!(failure.into_snapshot().test_binding_state(), bounds);
                    assert_eq!(calls.load(Ordering::SeqCst), 1, "{field}");
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_terminal_sender_lost_reply_retains_snapshot_without_retry() {
    for tls in [false, true] {
        for lost in [false, true] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let prepared = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let bounds = prepared.test_binding_state();
                    let before = f.observe();
                    let committed =
                        evidence(prepared.test_snapshot(), prepared.encryption_subject());
                    let commit = input(prepared.test_snapshot(), &committed);
                    let calls = Arc::new(AtomicUsize::new(0));
                    let received = Arc::clone(&calls);
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::StagingStreamPutPrepare {
                                return;
                            }
                            received.fetch_add(1, Ordering::SeqCst);
                            if lost {
                                StorageNodeServer::test_lose_stream_put_snapshot_reply();
                            } else {
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    false,
                                )
                                .unwrap();
                            }
                        }));
                    let failure = prepared
                        .prepare_terminal_remote(client, session, &commit, &committed)
                        .err()
                        .unwrap();
                    let prepared = failure.into_snapshot();
                    assert_eq!(prepared.test_binding_state(), bounds);
                    let failure = prepared
                        .prepare_terminal_remote(client, session, &commit, &committed)
                        .err()
                        .unwrap();
                    assert_eq!(failure.into_snapshot().test_binding_state(), bounds);
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert_eq!(f.observe(), before);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_terminal_sender_rejection_retry_keeps_request_and_cutoff() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, window, expected| {
                let prepared = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = prepared.test_binding_state();
                let before = f.observe();
                let committed = evidence(prepared.test_snapshot(), prepared.encryption_subject());
                let commit = input(prepared.test_snapshot(), &committed);
                let calls = Arc::new(AtomicUsize::new(0));
                let received = Arc::clone(&calls);
                let digest = std::sync::Mutex::new(None::<Vec<u8>>);
                f.remote(NodeId::new(4)).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind != Kind::StagingStreamPutPrepare { return; }
                let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                let mut previous = digest.lock().unwrap();
                if let Some(previous) = previous.as_ref() {
                    assert_eq!(previous, &bytes[6..38], "retry must preserve the entire preparation request, including cutoff");
                } else { *previous = Some(bytes[6..38].to_vec()); }
                if received.fetch_add(1, Ordering::SeqCst) == 0 {
                    frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                        code: rpc::StorageRpcErrorCode::ResourceExhausted,
                        message: "injected preparation rejection".into(),
                    }).unwrap();
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                }
            }));
                let failure = prepared
                    .prepare_terminal_remote(client, session, &commit, &committed)
                    .err()
                    .unwrap();
                let prepared = failure.into_snapshot();
                assert_eq!(prepared.test_binding_state(), bounds);
                assert_eq!(f.observe(), before);
                let terminal = prepared
                    .prepare_terminal_remote(client, session, &commit, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(terminal.test_binding_state(), bounds);
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                drop(terminal);
                assert_eq!(f.observe(), before);
            },
        );
    }
}
