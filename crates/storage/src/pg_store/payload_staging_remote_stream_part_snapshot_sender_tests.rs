// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Owning sender over installed authenticated Unix/TLS. Metadata-only snapshot
//! evidence: physical payload/publication coverage belongs to terminal integration.
use super::*;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{self as rpc, StorageRpcMessageKind as Kind};
use crate::types::ExpectedStreamAppendState;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "payload_staging_remote_stream_part_terminal_sender_tests.rs"]
mod terminal;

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
    let (_dir, f, proof) = allocation_remote::setup(tls, multipart_target(), appended);
    run_terminal(&f, proof.as_ref(), history, |f, primary, mut terminal| {
        primary.retire(&mut terminal);
        let confirmed = primary
            .confirm(terminal, deadline(), |_| {})
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let Primary::Remote(client, session) = primary else {
            unreachable!()
        };
        let (_, _, expected) = allocation_remote::inputs(f, multipart_target());
        action(f, client, session, confirmed, expected);
    });
}

#[test]
fn staging_remote_stream_part_sender_preserves_origins_windows_and_logical_facts() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                with_window(
                    tls,
                    appended,
                    history,
                    |f, client, session, window, expected| {
                        let original = window.test_stream_part_binding_state();
                        let id = window.id();
                        let before = (f.observe(), f.shadows());
                        let prepared = window
                            .prepare_stream_part_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(prepared.id(), id);
                        assert_eq!(prepared.test_binding_state(), original);
                        let snapshot = prepared.test_snapshot();
                        let ExpectedStreamAppendState::UploadPart {
                            session: captured,
                            upload,
                            part_generation_id,
                        } = expected
                        else {
                            unreachable!()
                        };
                        assert_eq!(snapshot.auth_snapshot.session, captured);
                        assert_eq!(snapshot.auth_snapshot.upload, *upload);
                        assert_eq!(snapshot.part_generation_id, part_generation_id);
                        assert_eq!(
                            snapshot.auth_snapshot.staging_segments.len(),
                            usize::from(appended)
                        );
                        assert!(snapshot.existing_part.is_none());
                        let segments = &snapshot.auth_snapshot.staging_segments;
                        assert_eq!(
                            prepared.logical().staged_size,
                            segments.iter().map(|s| s.size).sum::<u64>()
                        );
                        assert_eq!(
                            prepared.logical().staged_payload_crc64,
                            segments
                                .iter()
                                .fold(checksum::crc64::checksum(&[]), |crc, s| {
                                    checksum::crc64::combine(crc, s.payload_crc64, s.size)
                                })
                        );
                        assert_eq!(prepared.logical().upload_checksum, upload.checksum);
                        assert_eq!(
                            prepared.logical().managed_encryption,
                            upload.encryption.managed_encryption_algorithm()
                        );
                        drop(prepared);
                        assert_eq!((f.observe(), f.shadows()), before);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_sender_crossed_inputs_and_expiry_fail_before_transport() {
    for tls in [false, true] {
        with_window(
            tls,
            false,
            "uncertain",
            |f, client, session, mut window, expected| {
                let original = window.test_stream_part_binding_state();
                let before = (f.observe(), f.shadows());
                let calls = Arc::new(AtomicUsize::new(0));
                let received = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPartSnapshot {
                            received.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                for field in [
                    "session",
                    "bucket",
                    "key",
                    "part-generation",
                    "upload-generation",
                    "upload-id",
                    "part-number",
                    "incarnation",
                    "cursor",
                    "target",
                    "state",
                    "upload-state",
                    "encryption",
                    "client",
                    "expired",
                ] {
                    let mut crossed = expected.clone();
                    let ExpectedStreamAppendState::UploadPart {
                        session: s,
                        upload,
                        part_generation_id,
                    } = &mut crossed
                    else {
                        unreachable!()
                    };
                    match field {
                        "session" => s.session_id = crate::tests::stream_session_id("foreign"),
                        "bucket" => {
                            s.bucket = crate::tests::bucket_name("foreign");
                            upload.bucket = s.bucket.clone();
                        }
                        "key" => {
                            s.key = crate::tests::object_key("foreign");
                            upload.key = s.key.clone();
                        }
                        "part-generation" => {
                            *part_generation_id =
                                crate::GenerationId::new(part_generation_id.get() + 1).unwrap()
                        }
                        "upload-generation" => {
                            upload.object_generation_id =
                                crate::GenerationId::new(upload.object_generation_id.get() + 1)
                                    .unwrap()
                        }
                        "upload-id" => {
                            upload.upload_id = crate::tests::multipart_upload_id("foreign");
                            let crate::StreamUploadTarget::UploadPart { upload_id, .. } =
                                &mut s.target
                            else {
                                unreachable!()
                            };
                            *upload_id = upload.upload_id.clone();
                        }
                        "part-number" => {
                            let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                                &mut s.target
                            else {
                                unreachable!()
                            };
                            *part_number += 1;
                        }
                        "incarnation" => s.bucket_incarnation_generation += 1,
                        "cursor" => {
                            s.next_segment_vid =
                                crate::GenerationId::new(s.next_segment_vid.get() + 1).unwrap()
                        }
                        "target" => s.target = crate::StreamUploadTarget::PutObject,
                        "state" => s.state = crate::StreamUploadState::Completing,
                        "upload-state" => upload.state = crate::UploadState::Aborting,
                        "encryption" => {
                            s.encryption =
                                crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                                    99,
                                    [9; crate::SSE_S3_WRAP_NONCE_LEN],
                                    [8; crate::SSE_S3_WRAPPED_DEK_LEN],
                                    [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                                ))
                        }
                        "client" | "expired" => {}
                        _ => unreachable!(),
                    }
                    let failure = if field == "expired" {
                        crate::clock::with_time_override(
                            crate::clock::current_time_millis() + 1_000_000,
                            || {
                                window
                                    .prepare_stream_part_remote(client, session, &crossed)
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
                        window
                            .prepare_stream_part_remote(selected, session, &crossed)
                            .err()
                            .unwrap()
                    };
                    window = failure.into_window();
                    assert_eq!(window.test_stream_part_binding_state(), original, "{field}");
                    assert_eq!(calls.load(Ordering::SeqCst), 0, "{field}");
                    assert_eq!((f.observe(), f.shadows()), before, "{field}");
                }
                let prepared = window
                    .prepare_stream_part_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                drop(prepared);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}

// Retain a canonical nested snapshot but deliberately break correspondence to
// the original request, not merely frame syntax or the transport checksum.
#[test]
fn staging_remote_stream_part_sender_bad_replies_keep_exact_retry_and_cutoff() {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "uncertain",
            |f, client, session, mut window, expected| {
                let original = window.test_stream_part_binding_state();
                let before = (f.observe(), f.shadows());
                let digest = Arc::new(std::sync::Mutex::new(None::<Vec<u8>>));
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                for field in [
                    "correlation",
                    "generation",
                    "session",
                    "key",
                    "encryption",
                    "upload-generation",
                    "owner",
                    "segment",
                ] {
                    let digest = Arc::clone(&digest);
                    server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != Kind::StagingStreamPartSnapshot {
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
                            assert_eq!(
                                old,
                                &bytes[6..38],
                                "retry must retain exact request/cutoff"
                            );
                        } else {
                            *old = Some(bytes[6..38].to_vec());
                        }
                        if field == "correlation" {
                            bytes[6] ^= 1;
                        } else {
                            let mut nested = vec![1]; // Existing snapshot codec's Loaded tag.
                            nested.extend_from_slice(&bytes[42..]);
                            let mut response =
                                rpc::decode_stream_part_finalize_snapshot_response(&nested)
                                    .unwrap();
                            let rpc::StorageRpcStreamPartFinalizeSnapshotOutcome::Loaded(snapshot) =
                                &mut response.outcome
                            else {
                                unreachable!()
                            };
                            let auth = &mut snapshot.auth_snapshot;
                            if field == "segment" {
                                let id = auth.session.session_id.as_str().as_bytes();
                                let offsets: Vec<_> = bytes[42..]
                                    .windows(id.len())
                                    .enumerate()
                                    .filter_map(|(i, v)| (v == id).then_some(i))
                                    .collect();
                                assert_eq!(offsets.len(), 2);
                                let offset = 42 + offsets[1];
                                bytes[offset] = if bytes[offset] == b'0' { b'1' } else { b'0' };
                            } else {
                                match field {
                                    "generation" => {
                                        snapshot.part_generation_id = crate::GenerationId::new(
                                            snapshot.part_generation_id.get() + 1,
                                        )
                                        .unwrap()
                                    }
                                    "session" => {
                                        auth.session.session_id =
                                            crate::tests::stream_session_id("foreign");
                                        for segment in &mut auth.staging_segments {
                                            segment.session_id = auth.session.session_id.clone();
                                        }
                                    }
                                    "key" => {
                                        auth.session.key = crate::tests::object_key("foreign");
                                        auth.upload.key = auth.session.key.clone();
                                    }
                                    "encryption" => {
                                        auth.session.encryption = crate::ObjectEncryption::SseS3(
                                            crate::SseS3ObjectState::new(
                                                99,
                                                [9; crate::SSE_S3_WRAP_NONCE_LEN],
                                                [8; crate::SSE_S3_WRAPPED_DEK_LEN],
                                                [7; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                                            ),
                                        );
                                        auth.upload.encryption = auth.session.encryption.clone();
                                    }
                                    "upload-generation" => {
                                        auth.upload.object_generation_id = crate::GenerationId::new(
                                            auth.upload.object_generation_id.get() + 1,
                                        )
                                        .unwrap()
                                    }
                                    "owner" => {
                                        auth.upload.owner =
                                            crate::OwnerIdentity::from_principal("foreign")
                                    }
                                    _ => unreachable!(),
                                }
                                let nested =
                                    rpc::encode_stream_part_finalize_snapshot_response(&response)
                                        .unwrap();
                                assert_eq!(nested[0], 1);
                                bytes.truncate(38);
                                bytes.extend_from_slice(&((nested.len() - 1) as u32).to_le_bytes());
                                bytes.extend_from_slice(&nested[1..]);
                            }
                        }
                        frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                        rpc::set_storage_rpc_response_connection_reusable(
                            &mut frame.payload,
                            reusable,
                        )
                        .unwrap();
                    }));
                    let failure = window
                        .prepare_stream_part_remote(client, session, &expected)
                        .err()
                        .expect("crossed response");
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
                    assert_eq!(window.test_stream_part_binding_state(), original);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
                server.set_response_frame_test_hook(Arc::new(|_, _| {}));
                let prepared = window
                    .prepare_stream_part_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(prepared.test_binding_state(), original);
                drop(prepared);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}
#[test]
fn staging_remote_stream_part_sender_rejects_same_client_reopened_section() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_window(
                tls,
                appended,
                "uncertain",
                |f, client, session, window, expected| {
                    let original = window.test_stream_part_binding_state();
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
                                Kind::StagingStreamPartSnapshot,
                                "reopened section reached snapshot transport"
                            )
                        }));
                    let failure = window
                        .prepare_stream_part_remote(client, &replacement, &expected)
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
                    assert_eq!(window.test_stream_part_binding_state(), original);
                    drop(window);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_sender_lost_or_closed_reply_preserves_custody() {
    for tls in [false, true] {
        for lost in [false, true] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let original = window.test_stream_part_binding_state();
                    let before = f.observe();
                    let shadows = f.shadows();
                    let calls = Arc::new(AtomicUsize::new(0));
                    let received = Arc::clone(&calls);
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::StagingStreamPartSnapshot {
                                return;
                            }
                            received.fetch_add(1, Ordering::SeqCst);
                            if lost {
                                StorageNodeServer::test_lose_stream_part_snapshot_reply();
                            } else {
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    false,
                                )
                                .unwrap();
                            }
                        }));
                    let failure = window
                        .prepare_stream_part_remote(client, session, &expected)
                        .err()
                        .expect("unconfirmed read");
                    let window = failure.into_window();
                    assert_eq!(window.test_stream_part_binding_state(), original);
                    let failure = window
                        .prepare_stream_part_remote(client, session, &expected)
                        .err()
                        .expect("closed transport cannot retry");
                    let window = failure.into_window();
                    assert_eq!(window.test_stream_part_binding_state(), original);
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    drop(window);
                    assert_eq!(f.observe(), before);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}
