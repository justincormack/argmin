// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authenticated read-only receiver tests, not physical payload or live-publisher evidence.

use super::*;
use crate::storage_rpc::complete_stream_part_prepare as prepare;

#[path = "payload_staging_remote_stream_part_install_receiver_tests.rs"]
mod installation;

#[test]
fn staging_remote_stream_part_prepare_receiver_reloads_durable_facts() {
    for tls in [false, true] {
        for case in [
            "reservation",
            "window",
            "cursor",
            "cleanup",
            "segment",
            "issuer",
            "upload",
            "pending",
        ] {
            with_request(tls, true, false, |f, session, original| {
                let (value, _) = request(f, session, original);
                let encoded = prepare::encode_request(&value).unwrap();
                session
                    .test_stream_part_prepare_request(encoded.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let node = f.node(NodeId::new(4));
                {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    match case {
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
                        "cleanup" => {
                            pg.conn.execute_batch("UPDATE stream_uploads SET cleanup_after = COALESCE(cleanup_after, 0) + 1").unwrap();
                        }
                        "segment" => {
                            pg.conn.execute_batch("UPDATE stream_upload_segments SET payload_crc64 = payload_crc64 + 1").unwrap();
                        }
                        "upload" => {
                            pg.conn
                                .execute_batch("UPDATE multipart_uploads SET state = 2")
                                .unwrap();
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
                        "pending" => {
                            let next =
                                complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                            complete_pending::install(&mut next.into_submission(), &pg).unwrap();
                        }
                        _ => unreachable!(),
                    }
                }
                let before = (f.observe(), f.shadows());
                let error = session
                    .test_stream_part_prepare_request(encoded.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_ne!(error.code, Code::UnsupportedOperation, "{case}: {error:?}");
                assert_eq!((f.observe(), f.shadows()), before, "{case}");
                require_finished(f);
            });
        }
    }
}

fn request<'a>(
    f: &Mixed,
    session: &UnixStorageNodeMetadataCommandSession,
    original: &'a wire::EncodedRequest,
) -> (prepare::Request<'a>, crate::StreamUploadPartStorageSnapshot) {
    let reply = session
        .test_stream_part_snapshot_request(original.bytes().to_vec())
        .unwrap()
        .unwrap();
    let snapshot = original.decode_response(&reply).unwrap();
    let (owner, _, _) = allocation_remote::inputs(f, multipart_target());
    let input = prepare::Request {
        snapshot_request: original.bytes(),
        snapshot_sha256: prepare::snapshot_digest(&snapshot).unwrap(),
        total_size: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .map(|s| s.size)
            .sum(),
        payload_crc64: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .fold(0, |crc, s| {
                checksum::crc64::combine(crc, s.payload_crc64, s.size)
            }),
        checksum: None,
        proof: proof(
            &owner.subject,
            UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
        ),
    };
    (input, snapshot)
}

fn require_finished(f: &Mixed) {
    assert!(f
        .node(NodeId::new(4))
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .conn
        .is_autocommit());
}

fn assert_command(
    f: &Mixed,
    context: &ContextualCommand,
    snapshot: &crate::StreamUploadPartStorageSnapshot,
    request: &prepare::Request<'_>,
    times: std::ops::RangeInclusive<u64>,
) {
    assert_eq!(context.id().pg_id(), f.context.id().pg_id());
    assert_eq!(context.id().cluster_epoch(), f.context.id().cluster_epoch());
    assert_eq!(
        context.id().log_index().get(),
        f.context.id().log_index().get() + 1
    );
    let command = context.test_remote_stream_part_terminal();
    let auth = &snapshot.auth_snapshot;
    assert_eq!(command.bucket, auth.session.bucket);
    assert_eq!(command.key, auth.session.key);
    assert_eq!(command.session_id, auth.session.session_id);
    assert_eq!(
        command.upload, auth.upload,
        "retain provisional MPU encryption exactly"
    );
    assert_eq!(command.bucket_write_reservation, request.proof);
    assert_eq!(command.existing_part, snapshot.existing_part);
    assert_eq!(command.displaced_segments, snapshot.displaced_segments);
    assert_eq!(command.part.upload_id, auth.upload.upload_id);
    let crate::StreamUploadTarget::UploadPart { part_number, .. } = auth.session.target else {
        unreachable!()
    };
    assert_eq!(command.part.part_number, part_number);
    assert_eq!(
        command.part.generation,
        snapshot
            .existing_part
            .as_ref()
            .map_or(0, |p| p.generation + 1)
    );
    assert_eq!(command.part.part_vid, snapshot.part_generation_id);
    assert_eq!(command.part.size, request.total_size);
    assert_eq!(command.part.payload_crc64, request.payload_crc64);
    assert_eq!(command.part.etag, request.payload_crc64.to_be_bytes());
    assert_eq!(command.part.etag_kind, crate::EtagKind::Crc64);
    assert_eq!(command.part.checksum, request.checksum);
    assert!(times.contains(&command.part.last_modified));
    assert_eq!(
        command.part.placement_cluster_epoch,
        auth.staging_segments
            .first()
            .map_or(context.id().cluster_epoch(), |s| s.placement_cluster_epoch)
    );
    let (owner, _, _) = allocation_remote::inputs(f, multipart_target());
    assert_eq!(
        (command.part.ec_k, command.part.ec_m),
        (
            owner.windows[0].geometry.ec.k,
            owner.windows[0].geometry.ec.m
        )
    );
    assert_eq!(command.segments.len(), auth.staging_segments.len());
    for (actual, source) in command.segments.iter().zip(&auth.staging_segments) {
        assert_eq!(actual.bucket, command.bucket);
        assert_eq!(actual.key, command.key);
        assert_eq!(actual.upload_id, command.upload.upload_id);
        assert_eq!(actual.part_number, part_number);
        assert_eq!(
            actual.version_id,
            crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64()
        );
        assert_eq!(actual.segment_index, source.segment_index);
        assert_eq!(actual.segment_vid, source.segment_vid);
        assert_eq!(actual.segment_okh, source.segment_okh);
        assert_eq!(actual.size, source.size);
        assert_eq!(actual.segment_crc64, source.segment_crc64);
        assert_eq!(
            actual.placement_cluster_epoch,
            source.placement_cluster_epoch
        );
        assert_eq!(actual.data_pg_id, source.data_pg_id);
        assert_eq!((actual.ec_k, actual.ec_m), (source.ec_k, source.ec_m));
        assert_eq!(actual.shard_integrity, source.shard_integrity);
    }
}

fn exercise(
    f: &Mixed,
    session: &UnixStorageNodeMetadataCommandSession,
    original: &wire::EncodedRequest,
) {
    let (mut request, snapshot) = request(f, session, original);
    for checksum in [None, Some(crate::ChecksumBytes::new([8; 8]).unwrap())] {
        request.checksum = checksum;
        let encoded = prepare::encode_request(&request).unwrap();
        f.remote(NodeId::new(4))
            .unwrap()
            .server
            .test_stream_part_prepare_admission(encoded.bytes());
        let before = (f.observe(), f.shadows());
        f.node(NodeId::new(4))
            .get_pg(f.context.id().pg_id().get())
            .unwrap()
            .complete_prefix_validation
            .invalidate();
        for _ in 0..2 {
            let start = crate::clock::current_time_millis();
            let reply = session
                .test_stream_part_prepare_request(encoded.bytes().to_vec())
                .unwrap()
                .unwrap();
            let end = crate::clock::current_time_millis();
            let reply = encoded.decode_response(&reply).unwrap();
            let context =
                ContextualCommand::decode_command(reply.command, reply.checksum, &topology())
                    .unwrap();
            assert_command(f, &context, &snapshot, &request, start..=end);
            assert_eq!((f.observe(), f.shadows()), before);
            require_finished(f);
        }
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_derives_empty_and_appended_terminals() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_request(tls, appended, false, exercise);
        }
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_preserves_exact_displaced_part() {
    for tls in [false, true] {
        let (setup, _, prior, manifest) =
            super::super::super::stream_part_terminal::replacement_setup_for(false);
        let (_dir, f, proof) =
            allocation_remote::from_setup(setup, multipart_target(), true, [(4, tls), (0, !tls)]);
        with_fixture_request(&f, proof.as_ref(), false, |f, session, original| {
            let (_, snapshot) = request(f, session, original);
            assert_eq!(snapshot.existing_part, Some(prior));
            assert_eq!(snapshot.displaced_segments, vec![manifest]);
            exercise(f, session, original);
        });
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_rejects_crossed_snapshot_and_inputs() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let (value, _) = request(f, session, original);
            let good = prepare::encode_request(&value).unwrap();
            session
                .test_stream_part_prepare_request(good.bytes().to_vec())
                .unwrap()
                .unwrap();
            let before = f.observe();
            for case in [
                "snapshot",
                "crc",
                "size",
                "prefix",
                "session",
                "generation",
                "cleanup",
                "cursor",
                "topology",
                "node",
                "pg",
            ] {
                let mut value = prepare::decode_request(good.bytes()).unwrap();
                let mut nested = wire::decode_request(value.snapshot_request).unwrap();
                match case {
                    "snapshot" => value.snapshot_sha256[0] ^= 1,
                    "crc" => value.payload_crc64 ^= 1,
                    "size" => value.total_size += 1,
                    "prefix" => nested.prefix.applied_log_index += 1,
                    "session" => {
                        nested.session.session_id = crate::tests::stream_session_id("crossed")
                    }
                    "generation" => {
                        nested.part_generation =
                            GenerationId::new(nested.part_generation.get() + 1).unwrap()
                    }
                    "cleanup" => {
                        nested.session.cleanup_after =
                            Some(nested.session.cleanup_after.unwrap_or(0) + 1)
                    }
                    "cursor" => {
                        nested.session.next_segment_vid =
                            GenerationId::new(nested.session.next_segment_vid.get() + 1).unwrap()
                    }
                    "topology" => nested.window.route.topology[0] ^= 1,
                    "node" => nested.window.route.node = NodeId::new(0),
                    "pg" => nested.window.route.pg = PgId::new(nested.window.route.pg.get() + 1),
                    _ => unreachable!(),
                }
                let nested = wire::encode_request(&nested).unwrap();
                value.snapshot_request = nested.bytes();
                let crossed = prepare::encode_request(&value).unwrap();
                assert_ne!(crossed.bytes(), good.bytes(), "{case}");
                let error = session
                    .test_stream_part_prepare_request(crossed.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_ne!(error.code, Code::UnsupportedOperation, "{case}: {error:?}");
                if case == "snapshot" {
                    assert!(
                        error.message.contains("terminal snapshot changed"),
                        "{error:?}"
                    );
                }
                if case == "crc" {
                    assert!(error.message.contains("plaintext CRC64"), "{error:?}");
                }
                assert_eq!(f.observe(), before, "{case}");
                require_finished(f);
            }
            session
                .test_stream_part_prepare_request(good.bytes().to_vec())
                .unwrap()
                .unwrap();
            assert_eq!(f.observe(), before);
        });
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_rechecks_client_and_server_cutoffs() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, original| {
                let (value, _) = request(f, session, original);
                let encoded = prepare::encode_request(&value).unwrap();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPartPrepare {
                            StorageNodeServer::test_expire_stream_part_snapshot_after_capture(
                                server_first,
                            );
                        }
                    }));
                let before = f.observe();
                session
                    .test_stream_part_prepare_request(encoded.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_part_prepare_request(encoded.bytes().to_vec())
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
                require_finished(f);
            });
        }
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_waits_only_until_original_cutoff() {
    for tls in [false, true] {
        with_request(tls, false, false, |f, session, original| {
            let (mut value, _) = request(f, session, original);
            let mut nested = wire::decode_request(original.bytes()).unwrap();
            nested.window.route.deadline = rpc::StorageRpcOperationDeadline::from_instant(
                Instant::now() + Duration::from_millis(250),
            );
            let nested = wire::encode_request(&nested).unwrap();
            value.snapshot_request = nested.bytes();
            let encoded = prepare::encode_request(&value).unwrap();
            let before = f.observe();
            let node = f.node(NodeId::new(4));
            let held = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let started = Instant::now();
            let error = session
                .test_stream_part_prepare_request(encoded.bytes().to_vec())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Code::TransportTimeout, "{error:?}");
            assert!(started.elapsed() < Duration::from_secs(5));
            assert!(held.conn.is_autocommit());
            drop(held);
            assert_eq!(f.observe(), before);
        });
    }
}

#[test]
fn staging_remote_stream_part_prepare_receiver_lost_reply_does_not_mutate_durable_state() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let (value, _) = request(f, session, original);
            let encoded = prepare::encode_request(&value).unwrap();
            let before = f.observe();
            let shadows = f.shadows();
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let received = Arc::clone(&calls);
            f.remote(NodeId::new(4))
                .unwrap()
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPartPrepare {
                        rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        received.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        StorageNodeServer::test_lose_stream_part_snapshot_reply();
                    }
                }));
            session
                .test_stream_part_prepare_request(encoded.bytes().to_vec())
                .unwrap_err();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(f.observe(), before);
            assert_eq!(f.shadows(), shadows);
            require_finished(f);
        });
    }
}
