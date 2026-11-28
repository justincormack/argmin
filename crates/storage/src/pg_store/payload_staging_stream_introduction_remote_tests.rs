// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real authenticated preparation for both stream targets over Unix and TLS.
//! Preparation is read-only; none of these tests claims installation coverage.
use super::*;
use crate::storage_rpc::{
    self as rpc, complete_stream_introduction as wire, StorageRpcMessageKind as Kind,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
const KIND: Kind = Kind::StagingStreamIntroductionPrepare;
#[path = "payload_staging_stream_introduction_remote_install_tests.rs"]
mod installation;
#[path = "payload_staging_stream_introduction_remote_publication_tests.rs"]
mod publication;
#[path = "payload_staging_stream_introduction_request_remote_tests.rs"]
mod request_custody;

#[test]
fn staging_stream_introduction_remote_frozen_complete_composites() {
    let _clock = crate::clock::test_time_override_guard(1_000);
    let mut corpus = String::new();
    let mut decision_corpus = String::new();
    for (label, target) in [
        ("stream", StagingTarget::StreamPut),
        ("part", multipart_target()),
    ] {
        let owner = super::super::fixture(target.clone());
        let envelope = introduction::command(&owner);
        let MetadataCommandPayload::CreateStreamUpload(command) = envelope.payload() else {
            unreachable!()
        };
        let precondition = match &target {
            StagingTarget::StreamPut => rpc::StorageRpcCreateStreamUploadPrecondition::PutObject {
                expected_current: None,
            },
            StagingTarget::UploadPart {
                upload_generation, ..
            } => {
                let i = inputs(target.clone());
                let mut upload = i.upload.unwrap();
                upload.bucket = owner.subject.bucket.clone();
                upload.key = owner.subject.key.clone();
                upload.object_generation_id = *upload_generation;
                rpc::StorageRpcCreateStreamUploadPrecondition::UploadPart {
                    expected_upload: upload,
                }
            }
            _ => unreachable!(),
        };
        let logical = wire::Request {
            route: rpc::complete_settled_prefix::Request {
                node: owner.subject.issuer.node_id,
                epoch: envelope.id().cluster_epoch(),
                pg: envelope.id().pg_id(),
                topology: rpc::complete_settled_prefix::topology_digest(&topology()),
                deadline: rpc::StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: 10_000,
                },
            },
            logical: crate::CreateStreamUploadReq {
                session_id: command.session.session_id.clone(),
                bucket: command.session.bucket.clone(),
                key: command.session.key.clone(),
                target: command.session.target.clone(),
                encryption: command.session.encryption.clone(),
            },
            cleanup_after: command.cleanup_after,
            precondition,
            proof: command.bucket_write_reservation.clone(),
        };
        let input = wire::encode_request(&logical).unwrap();
        let line = include_str!("testdata/staging_context_carrier_v14_context_v1.hex")
            .lines()
            .find(|line| line.starts_with(&format!("{label} ")))
            .unwrap();
        let fields: Vec<_> = line.split_whitespace().collect();
        let checksum = u64::from_str_radix(fields[1], 16).unwrap();
        let bytes = crate::tests::frozen_hex_fixture(fields[3]);
        let context = ContextualCommand::decode_command(&bytes, checksum, &topology()).unwrap();
        context
            .require_remote_stream_introduction(&logical, 8_000)
            .unwrap();
        let reply = wire::encode_response(
            &input,
            rpc::complete_applied::BorrowedRequest {
                node_id: logical.route.node,
                pg_id: logical.route.pg,
                epoch: logical.route.epoch,
                checksum,
                command: &bytes,
            },
            rpc::StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 8_000,
            },
        )
        .unwrap();
        {
            use rpc::complete_stream_introduction_decision as decision;
            let snapshot = match &logical.precondition {
                rpc::StorageRpcCreateStreamUploadPrecondition::PutObject { expected_current } => {
                    decision::Snapshot::PutObject(expected_current.clone())
                }
                rpc::StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } => {
                    decision::Snapshot::UploadPart(expected_upload.clone())
                }
                _ => panic!("unchecked frozen decision"),
            };
            let request = decision::encode_request(&decision::Request {
                route: logical.route,
                logical: logical.logical.clone(),
                cleanup_after: logical.cleanup_after,
                proof: logical.proof.clone(),
            })
            .unwrap();
            let response = decision::encode_response(&request, &snapshot, &reply).unwrap();
            for (direction, payload) in [
                ("request", request.bytes().to_vec()),
                ("reply", rpc::encode_storage_rpc_success_response(&response)),
            ] {
                let frame = rpc::encode_storage_rpc_frame(
                    17,
                    Kind::StagingStreamIntroductionDecision,
                    &payload,
                )
                .unwrap();
                let decoded =
                    rpc::read_storage_rpc_frame_from(&mut std::io::Cursor::new(&frame)).unwrap();
                assert_eq!(decoded.kind, Kind::StagingStreamIntroductionDecision);
                assert_eq!(decoded.payload, payload);
                use std::fmt::Write;
                writeln!(
                    decision_corpus,
                    "{label}-{direction} {}",
                    frame.iter().map(|b| format!("{b:02x}")).collect::<String>()
                )
                .unwrap();
            }
        }
        for (direction, payload) in [
            ("request", input.bytes().to_vec()),
            ("reply", rpc::encode_storage_rpc_success_response(&reply)),
        ] {
            let frame = rpc::encode_storage_rpc_frame(17, KIND, &payload).unwrap();
            let decoded =
                rpc::read_storage_rpc_frame_from(&mut std::io::Cursor::new(&frame)).unwrap();
            assert_eq!(decoded.kind, KIND);
            assert_eq!(decoded.request_id, 17);
            assert_eq!(decoded.payload, payload);
            use std::fmt::Write;
            writeln!(
                corpus,
                "{label}-{direction} {}",
                frame.iter().map(|b| format!("{b:02x}")).collect::<String>()
            )
            .unwrap();
        }
    }
    let frozen = include_str!(
        "../storage_rpc/testdata/stream_introduction_rpc_v37_payload_v1_command_v14_context_v1.hex"
    )
    .lines()
    .filter(|line| !line.starts_with('#') && !line.is_empty())
    .collect::<Vec<_>>()
    .join("\n");
    assert_eq!(corpus.trim_end(), frozen);
    assert_eq!(decision_corpus, include_str!("../storage_rpc/testdata/stream_introduction_decision_rpc_v37_payload_v1_command_v14_context_v1.hex"));
}

struct RemoteInputs {
    f: fanout_mixed::Mixed,
    request: crate::CreateStreamUploadReq,
    upload: Option<crate::MultipartUploadRecord>,
    proof: BucketWriteReservationProof,
    _dir: test_util::TempDir,
}
fn fixture(target: StagingTarget, tls: bool) -> RemoteInputs {
    fixture_with_remotes(target, [(4, tls)])
}
fn fixture_with_remotes<const N: usize>(
    target: StagingTarget,
    endpoints: [(u32, bool); N],
) -> RemoteInputs {
    let Inputs {
        f:
            Setup {
                _dir,
                map,
                handle,
                context,
            },
        request,
        upload,
        proof,
    } = inputs(target);
    RemoteInputs {
        f: fanout_mixed::Mixed::from_settled_fixture(map, handle, context, endpoints),
        request,
        upload,
        proof,
        _dir,
    }
}
impl RemoteInputs {
    fn precondition(&self) -> rpc::StorageRpcCreateStreamUploadPrecondition {
        match &self.upload {
            Some(upload) => rpc::StorageRpcCreateStreamUploadPrecondition::UploadPart {
                expected_upload: upload.clone(),
            },
            None => rpc::StorageRpcCreateStreamUploadPrecondition::PutObject {
                expected_current: None,
            },
        }
    }
    fn wire_request(&self) -> wire::Request {
        wire::Request {
            route: rpc::complete_settled_prefix::Request {
                node: NodeId::new(4),
                pg: self.f.context.id().pg_id(),
                epoch: self.f.context.id().cluster_epoch(),
                topology: rpc::complete_settled_prefix::topology_digest(&topology()),
                deadline: rpc::StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: crate::clock::current_time_millis() + 60_000,
                },
            },
            logical: self.request.clone(),
            precondition: self.precondition(),
            cleanup_after: Some(50_000),
            proof: self.proof.clone(),
        }
    }
}

#[test]
fn staging_stream_introduction_remote_parking_requires_exact_admission_and_survives_no_effects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = fixture(target, false);
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let before = i.f.observe();
        for decision in [false, true] {
            primary
                .server
                .test_stream_introduction_parking(&i.wire_request(), decision);
            assert_eq!(i.f.observe(), before);
            primary
                .server
                .test_stream_introduction_parking_expiry(&i.wire_request(), decision);
            assert_eq!(i.f.observe(), before);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_unix_tls_parks_once_and_retains_exact_session() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture(target.clone(), tls);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&calls);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == KIND {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            let _running = primary.run();
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            let shadows = i.f.shadows();
            let prepared = route
                .prepare_stream_introduction_remote(
                    &primary.client,
                    &session,
                    (&i.request, i.precondition(), Some(50_000)),
                    &i.proof,
                    deadline(),
                )
                .unwrap();
            assert_eq!(prepared.id(), i.f.context.id());
            prepared.require_valid().unwrap();
            let (request, response) = prepared.test_bytes();
            let logical = wire::decode_request(request).unwrap();
            let request = wire::encode_request(&logical).unwrap();
            let decoded = request.decode_response(response).unwrap();
            let context = ContextualCommand::decode_command(
                decoded.command.command,
                decoded.command.checksum,
                &topology(),
            )
            .unwrap();
            context
                .require_remote_stream_introduction(
                    &logical,
                    decoded.cutoff.portable_wall_valid_until_ms,
                )
                .unwrap();
            assert_eq!(
                prepared.test_bounds().1,
                decoded.cutoff.portable_wall_valid_until_ms
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let error = route
                .prepare_stream_introduction_remote(
                    &primary.client,
                    &session,
                    (&i.request, i.precondition(), Some(50_000)),
                    &i.proof,
                    deadline(),
                )
                .err()
                .expect("second preparation");
            assert!(
                matches!(&error, StagingWindowConfirmationError::Store(StoreError::StorageRpc { detail, .. })
                    if detail.as_str().contains("preparation already claimed")),
                "{error:?}"
            );
            prepared.require_valid().unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(i.f.observe(), before);
            session.test_close_primary_section();
            let replacement = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            assert!(prepared.require_valid().is_err());
            drop(prepared);
            drop(replacement);
            drop(session);
            assert_eq!(i.f.observe(), before);
            assert_eq!(i.f.shadows(), shadows);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_lost_reply_closes_session_without_retry_or_installation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture(target.clone(), tls);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&calls);
            primary.server.set_response_frame_test_hook(Arc::new(move |kind, _| { if kind == KIND { count.fetch_add(1, Ordering::SeqCst); crate::node_runtime::server::StorageNodeServer::test_lose_stream_introduction_reply(); } }));
            let _running = primary.run();
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            for _ in 0..2 {
                assert!(route
                    .prepare_stream_introduction_remote(
                        &primary.client,
                        &session,
                        (&i.request, i.precondition(), None),
                        &i.proof,
                        deadline()
                    )
                    .is_err());
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(i.f.observe(), before);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_rejects_crossed_proof_and_expiry_before_transport() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = fixture(target, false);
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                if kind == KIND {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let _running = primary.run();
        let admission = i.f.handle.admit_current_route().unwrap();
        let route = admission
            .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
            .unwrap();
        let session = primary
            .client
            .open_complete_fanout_primary(&route, deadline())
            .unwrap();
        let before = i.f.observe();
        for field in ["operation", "key", "bucket", "expiry"] {
            let mut proof = i.proof.clone();
            let mut bound = deadline();
            match field {
                "operation" => proof.operation_kind = "put-object-direct-commit".into(),
                "key" => proof.target_context = Some("crossed".into()),
                "bucket" => proof.bucket = crate::tests::bucket_name("crossed-bucket"),
                "expiry" => bound = std::time::Instant::now(),
                _ => unreachable!(),
            }
            assert!(
                route
                    .prepare_stream_introduction_remote(
                        &primary.client,
                        &session,
                        (&i.request, i.precondition(), Some(50_000)),
                        &proof,
                        bound
                    )
                    .is_err(),
                "{field}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0, "{field} reached receiver");
            assert_eq!(i.f.observe(), before);
        }
        // Definitively unsent validation failures must not poison a usable section.
        let prepared = route
            .prepare_stream_introduction_remote(
                &primary.client,
                &session,
                (&i.request, i.precondition(), Some(50_000)),
                &i.proof,
                deadline(),
            )
            .unwrap();
        prepared.require_valid().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(i.f.observe(), before);
    }
}

#[test]
fn staging_stream_introduction_remote_bad_success_invalidates_original_session() {
    for tls in [false, true] {
        for field in ["digest", "cutoff", "checksum", "expired", "proof"] {
            let i = fixture(multipart_target(), tls);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&calls);
            let token = i.proof.owner_token.as_bytes().to_vec();
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind != KIND {
                        return;
                    }
                    count.fetch_add(1, Ordering::SeqCst);
                    let mut body = rpc::decode_storage_rpc_response_payload(&frame.payload)
                        .unwrap()
                        .unwrap();
                    match field {
                        "digest" => body[6] ^= 1,
                        "cutoff" => body[70..78].copy_from_slice(&u64::MAX.to_le_bytes()),
                        "expired" => body[70..78].copy_from_slice(&1u64.to_le_bytes()),
                        "checksum" => body[94] ^= 1,
                        "proof" => {
                            let command = rpc::complete_applied::decode(&body[78..]).unwrap();
                            let mut bytes = command.command.to_vec();
                            // Both the command and descriptor carry the same proof.
                            let positions: Vec<_> = bytes
                                .windows(token.len())
                                .enumerate()
                                .filter_map(|(at, b)| (b == token).then_some(at))
                                .collect();
                            assert!(!positions.is_empty());
                            for at in positions {
                                bytes[at] ^= 1;
                            }
                            let checksum = checksum::crc64::checksum(&bytes);
                            ContextualCommand::decode_command(&bytes, checksum, &topology())
                                .unwrap();
                            let encoded = rpc::complete_applied::encode(
                                rpc::complete_applied::BorrowedRequest {
                                    command: &bytes,
                                    checksum,
                                    ..command
                                },
                            )
                            .unwrap();
                            body[38..70]
                                .copy_from_slice(&rpc::complete_stream_allocation::digest(&bytes));
                            body.truncate(78);
                            body.extend_from_slice(&encoded);
                        }
                        _ => unreachable!(),
                    }
                    frame.payload = rpc::encode_storage_rpc_success_response(&body);
                }));
            let _running = primary.run();
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            let error = route
                .prepare_stream_introduction_remote(
                    &primary.client,
                    &session,
                    (&i.request, i.precondition(), None),
                    &i.proof,
                    deadline(),
                )
                .err()
                .expect("bad response");
            if field == "proof" {
                assert!(
                    error.to_string().contains("reply differs from request"),
                    "{error}"
                );
            }
            // No explicit session Drop before reuse: validation itself closes it.
            assert!(route
                .prepare_stream_introduction_remote(
                    &primary.client,
                    &session,
                    (&i.request, i.precondition(), None),
                    &i.proof,
                    deadline()
                )
                .is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(i.f.observe(), before);
        }
    }
}
