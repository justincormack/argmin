// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real authenticated Unix/TLS read-only receivers, not publication or payload
//! readback evidence. Both introduction and append windows use durable sessions.
use super::*;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{
    self as rpc, complete_stream_part_snapshot as wire, StorageRpcErrorCode as Code,
    StorageRpcMessageKind as Kind,
};

#[path = "payload_staging_remote_stream_part_preparation_tests.rs"]
mod terminal;

#[test]
fn staging_remote_stream_part_contender_receiver_rechecks_both_cutoffs_after_capture() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, request| {
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamPartContender {
                        StorageNodeServer::test_expire_stream_part_snapshot_after_capture(
                            server_first,
                        );
                    }
                }));
                let before = (f.observe(), f.shadows());
                session
                    .test_stream_part_contender_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_part_contender_request(request.bytes().to_vec())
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
    let (_dir, f, proof) = allocation_remote::setup(tls, multipart_target(), appended);
    with_fixture_request(&f, proof.as_ref(), server_first, action);
}

fn with_fixture_request(
    f: &Mixed,
    proof: Option<&BucketWriteReservationProof>,
    server_first: bool,
    action: impl FnOnce(&Mixed, &UnixStorageNodeMetadataCommandSession, &wire::EncodedRequest),
) {
    f.remote(NodeId::new(4))
        .unwrap()
        .server
        .test_receiver_route_validity(
            crate::clock::current_time_millis() + if server_first { 10_000 } else { 300_000 },
        );
    run_terminal(f, proof, "installed", |f, primary, mut terminal| {
        primary.retire(&mut terminal);
        let confirmed = primary
            .confirm(terminal, deadline(), |_| {})
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let Primary::Remote(_, session) = primary else {
            unreachable!()
        };
        let (owner, _, expected) = allocation_remote::inputs(f, multipart_target());
        let crate::ExpectedStreamAppendState::UploadPart {
            session: captured,
            part_generation_id: generation_id,
            upload,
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
            part_generation: generation_id,
            upload: *upload,
        })
        .unwrap();
        action(f, session, &request);
        drop(confirmed);
    });
}

#[test]
fn staging_remote_stream_part_snapshot_selects_exact_replacement_and_can_validate_cold_prefix() {
    use crate::node_runtime::traits::PgMetadataStore;
    for tls in [false, true] {
        let (setup, old, prior, manifest) =
            super::super::stream_part_terminal::replacement_setup_for(false);
        // Same upload/PG, different part. Placement cannot hide a missing part predicate.
        for member in 0..5 {
            let node = setup.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node.get_pg(setup.context.id().pg_id().get()).unwrap();
            let mut other = prior.clone();
            other.part_number += 1;
            other.generation += 1;
            let mut segment = manifest.clone();
            segment.part_number += 1;
            pg.upsert_multipart_part_segments(&other, &[segment])
                .unwrap();
            complete_application::anchor(&pg, setup.context.id());
            pg.recover_complete_command_state(
                PgStoreRecoveryContext::for_node(NodeId::new(member)),
                &topology(),
            )
            .unwrap();
        }
        let (_dir, f, proof) =
            allocation_remote::from_setup(setup, multipart_target(), true, [(4, tls), (0, !tls)]);
        with_fixture_request(&f, proof.as_ref(), false, |f, session, request| {
            let node = f.node(NodeId::new(4));
            node.get_pg(f.context.id().pg_id().get())
                .unwrap()
                .complete_prefix_validation
                .invalidate();
            let before = (f.observe(), f.shadows());
            let response = session
                .test_stream_part_snapshot_request(request.bytes().to_vec())
                .unwrap()
                .unwrap();
            let snapshot = request.decode_response(&response).unwrap();
            assert_eq!(snapshot.existing_part.as_ref(), Some(&prior));
            assert_eq!(
                snapshot.auth_snapshot.existing_part_generation,
                Some(prior.generation)
            );
            assert_eq!(snapshot.displaced_segments, vec![manifest]);
            assert_eq!(snapshot.auth_snapshot.staging_segments.len(), 1);
            assert!(snapshot.part_generation_id.get() > old.subject.payload_generation.get());
            assert_eq!((f.observe(), f.shadows()), before);
        });
    }
}

#[test]
fn staging_remote_stream_part_snapshot_reads_exact_empty_and_appended_sessions_unix_tls() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_request(tls, appended, false, |f, session, request| {
                let node = f.node(NodeId::new(4));
                let input = wire::decode_request(request.bytes()).unwrap();
                let expected = {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let read = pg.command_build_snapshot().unwrap();
                    let crate::StreamUploadTarget::UploadPart {
                        upload_id,
                        part_number,
                    } = &input.session.target
                    else {
                        unreachable!()
                    };
                    let snapshot = crate::node_runtime::client_facade::load_stream_part_finalize_snapshot_from_pg(
                    &pg, &input.session.bucket, &input.session.key, upload_id, &input.session.session_id, *part_number).unwrap();
                    read.finish().unwrap();
                    snapshot
                };
                assert_eq!(
                    expected.auth_snapshot.staging_segments.len(),
                    usize::from(appended)
                );
                let before = f.observe();
                let shadows = f.shadows();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .test_stream_part_snapshot_admission(request.bytes());
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .test_stream_part_contender_admission(request.bytes());
                for _ in 0..2 {
                    let response = session
                        .test_stream_part_snapshot_request(request.bytes().to_vec())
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
fn staging_remote_stream_part_snapshot_rejects_crossed_requests_without_mutation() {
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
                "prefix-hash",
                "prefix-digest",
                "session",
                "key",
                "bucket",
                "generation",
                "cursor",
                "encryption",
                "cleanup",
                "expiry",
                "incarnation",
                "upload-id",
                "part-number",
                "upload-generation",
                "upload-owner",
                "upload-metadata",
            ] {
                let mut request = wire::decode_request(original.bytes()).unwrap();
                let mut descriptor = request.window.descriptor.to_vec();
                match case {
                    "node" => request.window.route.node = NodeId::new(0),
                    "epoch" => {
                        request.window.route.epoch = ClusterEpoch::new(99).unwrap();
                        request.prefix.cluster_epoch = request.window.route.epoch;
                    }
                    "pg" => request.window.route.pg = PgId::new(request.window.route.pg.get() + 1),
                    "topology" => request.window.route.topology[0] ^= 1,
                    "descriptor" => {
                        descriptor[10] = 99;
                        request.window.descriptor = &descriptor;
                    }
                    "prefix" => request.prefix.applied_log_index += 1,
                    "prefix-hash" => {
                        request.prefix.applied_log_hash =
                            crate::control_plane::MetadataCommandLogHash::for_test(17)
                    }
                    "prefix-digest" => {
                        request.prefix.state_digest =
                            crate::control_plane::CanonicalStateDigest::for_test(19)
                    }
                    "incarnation" => request.session.bucket_incarnation_generation += 1,
                    "upload-id" => {
                        request.upload.upload_id =
                            crate::tests::multipart_upload_id("crossed-upload");
                        let crate::StreamUploadTarget::UploadPart { upload_id, .. } =
                            &mut request.session.target
                        else {
                            unreachable!()
                        };
                        *upload_id = request.upload.upload_id.clone();
                    }
                    "part-number" => {
                        let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                            &mut request.session.target
                        else {
                            unreachable!()
                        };
                        *part_number += 1;
                    }
                    "upload-generation" => {
                        request.upload.object_generation_id =
                            crate::GenerationId::new(request.upload.object_generation_id.get() + 1)
                                .unwrap()
                    }
                    "upload-owner" => {
                        request.upload.owner = crate::OwnerIdentity::from_principal("crossed-owner")
                    }
                    "upload-metadata" => {
                        request.upload.metadata_blob =
                            crate::SerializedMetadataBlob::new(vec![1, 2, 3])
                    }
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
                        request.part_generation =
                            crate::GenerationId::new(request.part_generation.get() + 1).unwrap()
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
                // Keep duplicated comparison records coherent so the admitted
                // receiver, not just framing, must reject the crossed subject.
                request.upload.bucket = request.session.bucket.clone();
                request.upload.key = request.session.key.clone();
                request.upload.encryption = request.session.encryption.clone();
                let crossed = wire::encode_request(&request).unwrap();
                assert_ne!(crossed.bytes(), original.bytes(), "{case}");
                let error = session
                    .test_stream_part_snapshot_request(crossed.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_ne!(error.code, Code::UnsupportedOperation, "{case}: {error:?}");
                assert_eq!(f.observe(), before, "{case}");
            }
            session
                .test_stream_part_snapshot_request(original.bytes().to_vec())
                .unwrap()
                .unwrap();
        });
    }
}

#[test]
fn staging_remote_stream_part_snapshot_rechecks_durable_window_and_session() {
    for tls in [false, true] {
        for case in [
            "reservation",
            "window",
            "cursor",
            "issuer",
            "upload",
            "pending",
        ] {
            with_request(tls, false, false, |f, session, request| {
                session
                    .test_stream_part_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let node = f.node(NodeId::new(4));
                {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    match case {
                        "upload" => {
                            pg.conn
                                .execute_batch("UPDATE multipart_uploads SET state = 2")
                                .unwrap();
                        }
                        "pending" => {
                            let next =
                                complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                            complete_pending::install(&mut next.into_submission(), &pg).unwrap();
                        }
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
                    .test_stream_part_snapshot_request(request.bytes().to_vec())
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
fn staging_remote_stream_part_snapshot_pg_wait_is_bounded_by_request_cutoff() {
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
                .test_stream_part_snapshot_request(request.bytes().to_vec())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Code::TransportTimeout, "{error:?}");
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(held.conn.is_autocommit());
            drop(held);
            assert_eq!(f.observe(), before);
            // A failed read-only attempt neither poisons nor replaces the section.
            session
                .test_stream_part_snapshot_request(original.bytes().to_vec())
                .unwrap()
                .unwrap();
        });
    }
}

#[test]
fn staging_remote_stream_part_snapshot_rechecks_client_and_server_cutoffs_after_capture() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, request| {
                let server = &f.remote(NodeId::new(4)).unwrap().server;
                server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamPartSnapshot {
                        StorageNodeServer::test_expire_stream_part_snapshot_after_capture(
                            server_first,
                        );
                    }
                }));
                let before = f.observe();
                session
                    .test_stream_part_snapshot_request(request.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_part_snapshot_request(request.bytes().to_vec())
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
