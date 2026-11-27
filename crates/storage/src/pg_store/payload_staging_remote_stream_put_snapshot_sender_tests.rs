// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Owning sender over installed authenticated Unix/TLS. Metadata-only snapshot
//! evidence: physical payload/publication coverage belongs to terminal integration.
use super::*;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{self as rpc, StorageRpcMessageKind as Kind};
use crate::types::ExpectedStreamAppendState;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "payload_staging_remote_stream_put_terminal_sender_tests.rs"]
mod terminal;

#[path = "payload_staging_remote_stream_put_reinspection_tests.rs"]
mod reinspection;

#[path = "payload_staging_remote_stream_put_contender_tests.rs"]
mod contender;

#[path = "payload_staging_remote_stream_put_contender_drain_tests.rs"]
pub(super) mod contender_drain;

fn with_window(
    tls: bool,
    appended: bool,
    history: &str,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        ConfirmedStagingWindow<'_>,
        ExpectedStreamAppendState,
    ),
) {
    let (_dir, f, proof) = allocation_remote::setup(tls, StagingTarget::StreamPut, appended);
    run_terminal(&f, proof.as_ref(), history, |f, primary, mut terminal| {
        primary.retire(&mut terminal);
        let confirmed = primary
            .confirm(terminal, deadline(), |_| {})
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let Primary::Remote(client, session) = primary else {
            unreachable!()
        };
        let (_, _, expected) = allocation_remote::inputs(f, StagingTarget::StreamPut);
        action(f, client, session, confirmed, expected);
    });
}

#[test]
fn staging_remote_stream_put_sender_preserves_origins_windows_and_read_only_custody() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                with_window(
                    tls,
                    appended,
                    history,
                    |f, client, session, window, expected| {
                        let original = window.test_stream_put_binding_state();
                        let id = window.id();
                        let before = f.observe();
                        let shadows = f.shadows();
                        let prepared = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(prepared.id(), id);
                        assert_eq!(prepared.test_binding_state(), original);
                        assert_eq!(
                            prepared.test_snapshot().staging_segments.len(),
                            usize::from(appended)
                        );
                        let ExpectedStreamAppendState::PutObject {
                            session: captured,
                            generation_id,
                        } = expected
                        else {
                            unreachable!()
                        };
                        assert_eq!(prepared.test_snapshot().session, captured);
                        assert_eq!(prepared.test_snapshot().generation_id, generation_id);
                        assert!(prepared.existing_etag().is_none());
                        let subject = crate::ObjectEncryptionSubject::standard_object(
                            captured.bucket_incarnation_generation,
                            &captured.bucket,
                            &captured.key,
                            generation_id,
                            &captured.encryption,
                        );
                        assert_eq!(prepared.encryption_subject(), &subject);
                        drop(prepared);
                        assert_eq!(f.observe(), before);
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_sender_bad_replies_keep_exact_retry_and_original_deadline() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, mut window, expected| {
                let original = window.test_stream_put_binding_state();
                let before = f.observe();
                let shadows = f.shadows();
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                let digest = Arc::new(std::sync::Mutex::new(None::<Vec<u8>>));
                for field in [
                    "correlation",
                    "generation",
                    "session",
                    "key",
                    "encryption",
                    "segment",
                ] {
                    let digest = Arc::clone(&digest);
                    server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != Kind::StagingStreamPutSnapshot {
                            return;
                        }
                        let reusable =
                            rpc::decode_storage_rpc_response_payload_with_connection_disposition(
                                &frame.payload,
                            )
                            .unwrap()
                            .connection_reusable;
                        let mut bytes = rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        let mut old = digest.lock().unwrap();
                        if let Some(old) = old.as_ref() {
                            assert_eq!(old, &bytes[6..38], "retry must not renew its cutoff");
                        } else {
                            *old = Some(bytes[6..38].to_vec());
                        }
                        if field == "correlation" {
                            bytes[6] ^= 1;
                        } else if field == "segment" {
                            // Bypass the validating production encoder only in this
                            // malicious-peer fixture. One session ID in the session
                            // row and one in its sole segment are the exact targets.
                            let response =
                                rpc::decode_stream_put_finalize_snapshot_response(&bytes[42..])
                                    .unwrap();
                            let id = response.snapshot.session.session_id.as_str().as_bytes();
                            let offsets: Vec<_> = bytes[42..]
                                .windows(id.len())
                                .enumerate()
                                .filter_map(|(i, value)| (value == id).then_some(i))
                                .collect();
                            assert_eq!(offsets.len(), 2);
                            let offset = 42 + offsets[1];
                            bytes[offset] = if bytes[offset] == b'0' { b'1' } else { b'0' };
                        } else {
                            let mut response =
                                rpc::decode_stream_put_finalize_snapshot_response(&bytes[42..])
                                    .unwrap();
                            let snapshot = &mut response.snapshot;
                            match field {
                                "generation" => {
                                    snapshot.generation_id =
                                        crate::GenerationId::new(snapshot.generation_id.get() + 1)
                                            .unwrap()
                                }
                                "session" => {
                                    snapshot.session.session_id =
                                        crate::tests::stream_session_id("foreign");
                                    for segment in &mut snapshot.staging_segments {
                                        segment.session_id = snapshot.session.session_id.clone();
                                    }
                                }
                                "key" => snapshot.session.key = crate::tests::object_key("foreign"),
                                "encryption" => {
                                    snapshot.session.encryption = crate::ObjectEncryption::SseS3(
                                        crate::SseS3ObjectState::new(
                                            99,
                                            [9; crate::SSE_S3_WRAP_NONCE_LEN],
                                            [8; crate::SSE_S3_WRAPPED_DEK_LEN],
                                            [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                                        ),
                                    )
                                }
                                _ => unreachable!(),
                            }
                            let nested =
                                rpc::encode_stream_put_finalize_snapshot_response(&response)
                                    .unwrap();
                            bytes.truncate(38);
                            bytes.extend_from_slice(&(nested.len() as u32).to_le_bytes());
                            bytes.extend_from_slice(&nested);
                        }
                        frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                        rpc::set_storage_rpc_response_connection_reusable(
                            &mut frame.payload,
                            reusable,
                        )
                        .unwrap();
                    }));
                    let failure = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .err()
                        .expect("crossed reply");
                    assert!(
                        matches!(
                            failure.error(),
                            crate::node_runtime::pg_store::StagingWindowConfirmationError::Window(
                                _
                            )
                        ),
                        "{}",
                        failure.error()
                    );
                    window = failure.into_window();
                    assert_eq!(window.test_stream_put_binding_state(), original);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                }
                server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                let prepared = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(prepared.test_binding_state(), original);
                drop(prepared);
                assert_eq!(f.observe(), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_sender_crossed_inputs_and_expiry_fail_before_transport() {
    for tls in [false, true] {
        with_window(
            tls,
            false,
            "installed",
            |f, client, session, mut window, expected| {
                let original = window.test_stream_put_binding_state();
                let before = f.observe();
                let calls = Arc::new(AtomicUsize::new(0));
                let received = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPutSnapshot {
                            received.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                for field in [
                    "session",
                    "bucket",
                    "key",
                    "generation",
                    "incarnation",
                    "cursor",
                    "target",
                    "state",
                    "client",
                    "expired",
                ] {
                    let mut crossed = expected.clone();
                    let ExpectedStreamAppendState::PutObject {
                        session: captured,
                        generation_id,
                    } = &mut crossed
                    else {
                        unreachable!()
                    };
                    match field {
                        "session" => {
                            captured.session_id = crate::tests::stream_session_id("foreign")
                        }
                        "bucket" => captured.bucket = crate::tests::bucket_name("foreign"),
                        "key" => captured.key = crate::tests::object_key("foreign"),
                        "generation" => {
                            *generation_id =
                                crate::GenerationId::new(generation_id.get() + 1).unwrap()
                        }
                        "incarnation" => captured.bucket_incarnation_generation += 1,
                        "cursor" => {
                            captured.next_segment_vid =
                                crate::GenerationId::new(captured.next_segment_vid.get() + 1)
                                    .unwrap()
                        }
                        "target" => {
                            captured.target = crate::StreamUploadTarget::UploadPart {
                                upload_id: crate::tests::multipart_upload_id("other"),
                                part_number: 1,
                            }
                        }
                        "state" => captured.state = crate::StreamUploadState::Completing,
                        "client" | "expired" => {}
                        _ => unreachable!(),
                    }
                    let failure = if field == "expired" {
                        crate::clock::with_time_override(
                            crate::clock::current_time_millis() + 1_000_000,
                            || {
                                window
                                    .prepare_stream_put_remote(client, session, &crossed)
                                    .err()
                                    .unwrap()
                            },
                        )
                    } else {
                        let client = if field == "client" {
                            &f.remote(NodeId::new(0)).unwrap().client
                        } else {
                            client
                        };
                        window
                            .prepare_stream_put_remote(client, session, &crossed)
                            .err()
                            .unwrap()
                    };
                    window = failure.into_window();
                    assert_eq!(window.test_stream_put_binding_state(), original);
                    assert_eq!(calls.load(Ordering::SeqCst), 0, "{field}");
                    assert_eq!(f.observe(), before);
                }
                let prepared = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                drop(prepared);
                assert_eq!(f.observe(), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_sender_rejects_same_client_reopened_section() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_window(
                tls,
                appended,
                "uncertain",
                |f, client, session, window, expected| {
                    let original = window.test_stream_put_binding_state();
                    let before = f.observe();
                    let shadows = f.shadows();
                    session.test_close_primary_section();
                    let replacement = client
                        .open_metadata_command_critical_section_until(
                            window.id().pg_id(),
                            deadline(),
                        )
                        .unwrap();
                    drop(
                        replacement
                            .borrow_complete_primary(
                                client,
                                window.id().pg_id(),
                                window.id().cluster_epoch(),
                                deadline(),
                            )
                            .unwrap(),
                    );
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(|kind, _| {
                            assert_ne!(
                                kind,
                                Kind::StagingStreamPutSnapshot,
                                "reopened section reached snapshot transport"
                            )
                        }));
                    let failure = window
                        .prepare_stream_put_remote(client, &replacement, &expected)
                        .err()
                        .expect("reopened section");
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .contains("original remote primary session"),
                        "{}",
                        failure.error()
                    );
                    let window = failure.into_window();
                    assert_eq!(window.test_stream_put_binding_state(), original);
                    drop(window);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_sender_lost_or_closed_reply_preserves_custody() {
    for tls in [false, true] {
        for lost in [false, true] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let original = window.test_stream_put_binding_state();
                    let before = f.observe();
                    let shadows = f.shadows();
                    let calls = Arc::new(AtomicUsize::new(0));
                    let received = Arc::clone(&calls);
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::StagingStreamPutSnapshot {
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
                    let failure = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .err()
                        .expect("unconfirmed read");
                    let window = failure.into_window();
                    assert_eq!(window.test_stream_put_binding_state(), original);
                    let failure = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .err()
                        .expect("closed transport cannot retry");
                    let window = failure.into_window();
                    assert_eq!(window.test_stream_put_binding_state(), original);
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    drop(window);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}
