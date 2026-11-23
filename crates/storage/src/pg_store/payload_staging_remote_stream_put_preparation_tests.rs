// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installed authenticated receiver tests. Metadata-only encryption and manifests
//! do not claim physical readback or sender-owned committed-encryption evidence.
use super::*;
use crate::storage_rpc::complete_stream_put_prepare as prepare;

#[path = "payload_staging_remote_stream_put_install_receiver_tests.rs"]
mod installation;

fn request<'a>(
    session: &UnixStorageNodeMetadataCommandSession,
    original: &'a wire::EncodedRequest,
) -> (
    prepare::Request<'a>,
    crate::StreamPutFinalizeStorageSnapshot,
) {
    let response = session
        .test_stream_put_snapshot_request(original.bytes().to_vec())
        .unwrap()
        .unwrap();
    let snapshot = original.decode_response(&response).unwrap();
    let subject = crate::ObjectEncryptionSubject::standard_object(
        snapshot.session.bucket_incarnation_generation,
        &snapshot.session.bucket,
        &snapshot.session.key,
        snapshot.generation_id,
        &snapshot.session.encryption,
    );
    let commit = crate::StreamPutCommitInput {
        versioning: crate::BucketVersioningState::Disabled,
        version_id: crate::VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("stream-owner"),
        acl_grants: Default::default(),
        public_read: true,
        etag_crc64: snapshot
            .staging_segments
            .iter()
            .fold(checksum::crc64::checksum(&[]), |c, s| {
                checksum::crc64::combine(c, s.payload_crc64, s.size)
            }),
        tags: None,
        metadata_blob: Default::default(),
        system_metadata_blob: Default::default(),
        object_lock: Default::default(),
        encryption: snapshot
            .session
            .encryption
            .bind_committed_object_ciphertexts(
                &subject,
                [0x31; 12],
                [0xb3; 48],
                [0; 12],
                Vec::new(),
            )
            .unwrap(),
    };
    (
        prepare::Request {
            snapshot_request: original.bytes(),
            snapshot_sha256: prepare::snapshot_digest(&snapshot).unwrap(),
            commit,
        },
        snapshot,
    )
}

fn require_finished(f: &Mixed) {
    assert!(f
        .node(NodeId::new(4))
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .conn
        .is_autocommit());
}

#[test]
fn staging_remote_stream_put_prepare_receiver_derives_empty_and_appended_terminals_unix_tls() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_request(tls, appended, false, |f, session, original| {
                let (mut request, snapshot) = request(session, original);
                for versioning in [
                    crate::BucketVersioningState::Disabled,
                    crate::BucketVersioningState::Suspended,
                    crate::BucketVersioningState::Enabled,
                ] {
                    request.commit.versioning = versioning;
                    request.commit.version_id =
                        if versioning == crate::BucketVersioningState::Enabled {
                            crate::VersionId::from_u64(9)
                        } else {
                            crate::VersionId::Null
                        };
                    let encoded = prepare::encode_request(&request).unwrap();
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .test_stream_put_prepare_admission(encoded.bytes());
                    let before = f.observe();
                    let shadows = f.shadows();
                    for _ in 0..2 {
                        let start = crate::clock::current_time_millis();
                        let response = session
                            .test_stream_put_prepare_request(encoded.bytes().to_vec())
                            .unwrap()
                            .unwrap();
                        let end = crate::clock::current_time_millis();
                        let response = encoded.decode_response(&response).unwrap();
                        let context = ContextualCommand::decode_command(
                            response.command,
                            response.checksum,
                            &topology(),
                        )
                        .unwrap();
                        assert_eq!(context.id().pg_id(), f.context.id().pg_id());
                        assert_eq!(context.id().cluster_epoch(), f.context.id().cluster_epoch());
                        assert_eq!(
                            context.id().log_index().get(),
                            f.context.id().log_index().get() + 1
                        );
                        context.assert_remote_stream_put_terminal_for_test(
                            &snapshot,
                            &request.commit,
                            start..=end,
                        );
                        assert_eq!(f.observe(), before);
                        assert_eq!(f.shadows(), shadows);
                        require_finished(f);
                    }
                }
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_prepare_receiver_rejects_crossed_snapshot_and_inputs() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let (value, _) = request(session, original);
            let good = prepare::encode_request(&value).unwrap();
            session
                .test_stream_put_prepare_request(good.bytes().to_vec())
                .unwrap()
                .unwrap();
            let before = f.observe();
            for case in [
                "snapshot",
                "crc",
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
                    "crc" => value.commit.etag_crc64 ^= 1,
                    "prefix" => nested.prefix.applied_log_index += 1,
                    "session" => {
                        nested.session.session_id = crate::tests::stream_session_id("crossed")
                    }
                    "generation" => {
                        nested.generation = GenerationId::new(nested.generation.get() + 1).unwrap()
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
                    "pg" => nested.window.route.pg = PgId::new(0),
                    _ => unreachable!(),
                }
                let nested = wire::encode_request(&nested).unwrap();
                value.snapshot_request = nested.bytes();
                let crossed = prepare::encode_request(&value).unwrap();
                assert_ne!(crossed.bytes(), good.bytes(), "{case}");
                let error = session
                    .test_stream_put_prepare_request(crossed.bytes().to_vec())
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
                .test_stream_put_prepare_request(good.bytes().to_vec())
                .unwrap()
                .unwrap();
            assert_eq!(f.observe(), before);
        });
    }
}

#[test]
fn staging_remote_stream_put_prepare_receiver_reloads_durable_facts_before_construction() {
    for tls in [false, true] {
        for case in [
            "reservation",
            "window",
            "cursor",
            "cleanup",
            "segment",
            "issuer",
        ] {
            with_request(tls, true, false, |f, session, original| {
                let (value, _) = request(session, original);
                let encoded = prepare::encode_request(&value).unwrap();
                session
                    .test_stream_put_prepare_request(encoded.bytes().to_vec())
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
                            pg.conn
                                .execute_batch(
                                    "UPDATE stream_uploads SET cleanup_after = cleanup_after + 1",
                                )
                                .unwrap();
                        }
                        "segment" => {
                            pg.conn.execute_batch("UPDATE stream_upload_segments SET payload_crc64 = payload_crc64 + 1").unwrap();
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
                let error = session
                    .test_stream_put_prepare_request(encoded.bytes().to_vec())
                    .unwrap()
                    .unwrap_err();
                assert_ne!(error.code, Code::UnsupportedOperation, "{case}: {error:?}");
                if case == "segment" {
                    // Raw mutation invalidates the settled canonical state, so
                    // cold-prefix validation must reject before digest capture.
                    assert_eq!(error.code, Code::MetadataCommandIntegrity);
                    assert!(
                        error.message.contains("metadata state digest mismatch"),
                        "{error:?}"
                    );
                }
                assert_eq!(f.observe(), before, "{case}");
                require_finished(f);
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_prepare_receiver_rechecks_client_and_server_cutoffs() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, false, server_first, |f, session, original| {
                let (value, _) = request(session, original);
                let encoded = prepare::encode_request(&value).unwrap();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPutPrepare {
                            StorageNodeServer::test_expire_stream_put_snapshot_after_capture(
                                server_first,
                            );
                        }
                    }));
                let before = f.observe();
                session
                    .test_stream_put_prepare_request(encoded.bytes().to_vec())
                    .unwrap()
                    .unwrap();
                let error = session
                    .test_stream_put_prepare_request(encoded.bytes().to_vec())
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
fn staging_remote_stream_put_prepare_receiver_waits_only_until_original_cutoff() {
    for tls in [false, true] {
        with_request(tls, false, false, |f, session, original| {
            let (mut value, _) = request(session, original);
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
                .test_stream_put_prepare_request(encoded.bytes().to_vec())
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
fn staging_remote_stream_put_prepare_receiver_lost_reply_does_not_mutate_durable_state() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let (value, _) = request(session, original);
            let encoded = prepare::encode_request(&value).unwrap();
            let before = f.observe();
            let shadows = f.shadows();
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let received = Arc::clone(&calls);
            f.remote(NodeId::new(4))
                .unwrap()
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPutPrepare {
                        rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        received.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        StorageNodeServer::test_lose_stream_put_snapshot_reply();
                    }
                }));
            session
                .test_stream_put_prepare_request(encoded.bytes().to_vec())
                .unwrap_err();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(f.observe(), before);
            assert_eq!(f.shadows(), shadows);
            require_finished(f);
        });
    }
}
