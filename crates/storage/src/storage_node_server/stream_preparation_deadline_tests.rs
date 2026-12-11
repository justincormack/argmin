// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn epoch_change_waits_for_active_stream_preparation_before_retiring_issuer() {
    assert_epoch_change_during_active_stream_preparation(false);
}

#[test]
fn checkpoint_handoff_waits_for_active_stream_preparation() {
    assert_epoch_change_during_active_stream_preparation(true);
}

fn assert_epoch_change_during_active_stream_preparation(install_checkpoint: bool) {
    for part in [false, true] {
        let _clock = crate::clock::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let mut config = test_config(&tmp);
        config.default_ec_shape = EcShape { k: 1, m: 0 };
        config.route_map_validity = RouteMapValidity::until_ms(30_000).unwrap();
        private_socket_dir(config.socket_path.parent().unwrap());
        let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
        let node = server.test_storage_node();
        let fixture = CreationFixture::new(&node, part);
        fixture.seed_session(&node, &config);
        let original = node
            .get_pg(0)
            .unwrap()
            .test_allocation_lifetime_identity()
            .unwrap();
        let checkpoint = install_checkpoint.then(|| {
            node.get_pg(0)
                .unwrap()
                .metadata_command_checkpoint(config.node_id.as_u32(), config.cluster_epoch)
                .unwrap()
        });
        let expected = {
            let pg = node.get_pg(0).unwrap();
            let session = pg.get_stream_upload(&fixture.request.session_id).unwrap();
            let generation = pg
                .get_object_generation_reservation(
                    &fixture.request.bucket,
                    &fixture.request.key,
                    &fixture.request.session_id,
                )
                .unwrap();
            if part {
                crate::ExpectedStreamAppendState::UploadPart {
                    session,
                    upload: Box::new(fixture.upload.clone()),
                    part_generation_id: generation,
                }
            } else {
                crate::ExpectedStreamAppendState::PutObject {
                    session,
                    generation_id: generation,
                }
            }
        };
        let request = StorageRpcStreamSegmentAppendPrepareRequest {
            object: crate::storage_rpc::StorageRpcObjectRequest {
                node_id: config.node_id,
                cluster_epoch: config.cluster_epoch,
                pg_id: PgId::new(0),
                bucket: fixture.request.bucket.clone(),
                key: fixture.request.key.clone(),
            },
            request: PrepareStreamUploadSegmentAppendReq {
                session_id: fixture.request.session_id.clone(),
                segment_index: 0,
                size: 1,
                segment_crc64: 0,
                payload_crc64: 0,
            },
            expected_append_state: Some(expected),
            effect_deadline: Some(StorageRpcAdmittedRouteEffectDeadline {
                authority_valid_until_ms: 20_000,
                portable_wall_valid_until_ms: 19_000,
            }),
        };
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
        let serving = Arc::clone(&server);
        let server_thread = thread::spawn(move || {
            let _clock = crate::clock::test_time_override_guard(1_000);
            PgStore::test_with_before_stream_segment_allocation_effect_hook(
                move |in_write_transaction| {
                    assert!(in_write_transaction);
                    entered_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                },
                || serving.accept_one().unwrap(),
            );
        });
        let client = UnixStorageNodeClient::new(
            config.node_id,
            config.cluster_epoch,
            config.socket_path.clone(),
        );
        let client_thread = thread::spawn(move || {
            let _clock = crate::clock::test_time_override_guard(1_000);
            client.rpc_request(
                StorageRpcMessageKind::ObjectStreamSegmentAppendPrepare,
                crate::storage_rpc::encode_stream_segment_append_prepare_request(&request),
            )
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let mut next = config.clone();
        next.historical_pg_routes.push(next.pg_routes[0].clone());
        next.cluster_epoch = ClusterEpoch::new(2).unwrap();
        next.pg_routes[0].cluster_epoch = next.cluster_epoch;
        next.pg_routes[0].state = PgState::Peering;
        let installing = Arc::clone(&server);
        let installer = thread::spawn(move || {
            let _clock = crate::clock::test_time_override_guard(1_000);
            installing.install_control_plane_runtime_config(next)
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if server.route_admission.inner.state.lock().unwrap().transition
                == StorageNodeRouteTransitionState::Draining
            {
                break;
            }
            assert!(Instant::now() < deadline, "route change never began draining");
            thread::yield_now();
        }
        assert!(!installer.is_finished());
        let checkpoint_thread = checkpoint.map(|checkpoint| {
            let receiving = Arc::clone(&server);
            let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
            let join = thread::spawn(move || {
                started_tx.send(()).unwrap();
                receiving
                    .test_storage_node()
                    .get_pg(0)
                    .unwrap()
                    .install_metadata_transfer_checkpoint_base(
                        config.node_id.as_u32(),
                        ClusterEpoch::new(2).unwrap(),
                        &checkpoint,
                    )
            });
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(!join.is_finished());
            join
        });
        resume_tx.send(()).unwrap();
        client_thread.join().unwrap().unwrap();
        server_thread.join().unwrap();
        installer.join().unwrap().unwrap();
        if let Some(join) = checkpoint_thread {
            join.join().unwrap().unwrap();
        }

        let pg = node.get_pg(0).unwrap();
        assert_eq!(
            pg.get_stream_upload(&fixture.request.session_id)
                .unwrap()
                .next_segment_vid
                .get(),
            if install_checkpoint { 1 } else { 2 }
        );
        let preparation = pg.load_stream_segment_preparation(&fixture.request.session_id).unwrap();
        if install_checkpoint {
            assert!(preparation.is_none());
        } else {
            assert_eq!(preparation.unwrap().segment_vid, GenerationId::MIN);
        }
        assert_ne!(pg.test_allocation_lifetime_identity(), Some(original));
    }
}

#[test]
fn embedded_stream_preparation_rechecks_captured_deadline_inside_sql_write_transaction() {
    preparation_deadline_matrix(false);
}

#[test]
fn unix_stream_preparation_rechecks_captured_deadline_inside_sql_write_transaction() {
    preparation_deadline_matrix(true);
}

fn preparation_deadline_matrix(run_remote: bool) {
    for (remote, server_first) in [(false, false), (true, false), (true, true)]
        .into_iter()
        .filter(|(remote, _)| *remote == run_remote)
    {
        for part in [false, true] {
            let time = crate::clock::test_time_override_guard(1_000);
            let tmp = test_util::tempdir();
            let mut config = test_config(&tmp);
            config.default_ec_shape = EcShape { k: 1, m: 0 };
            config.route_map_validity =
                RouteMapValidity::until_ms(if server_first { 5_000 } else { 10_000 }).unwrap();
            private_socket_dir(config.socket_path.parent().unwrap());
            let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
            let node = server.test_storage_node();
            let fixture = CreationFixture::new(&node, part);
            fixture.seed_session(&node, &config);
            let expected = {
                let pg = node.get_pg(0).unwrap();
                let session = pg.get_stream_upload(&fixture.request.session_id).unwrap();
                let generation = pg
                    .get_object_generation_reservation(
                        &fixture.request.bucket,
                        &fixture.request.key,
                        &fixture.request.session_id,
                    )
                    .unwrap();
                if part {
                    crate::ExpectedStreamAppendState::UploadPart {
                        session,
                        upload: Box::new(fixture.upload.clone()),
                        part_generation_id: generation,
                    }
                } else {
                    crate::ExpectedStreamAppendState::PutObject {
                        session,
                        generation_id: generation,
                    }
                }
            };
            let observe = || {
                let pg = node.get_pg(0).unwrap();
                (
                    pg.metadata_command_checkpoint(config.node_id.as_u32(), config.cluster_epoch)
                        .unwrap(),
                    pg.pending_metadata_command_envelope(
                        config.node_id.as_u32(),
                        config.cluster_epoch,
                    )
                    .unwrap(),
                    pg.list_all_stream_uploads().unwrap(),
                    pg.list_stream_segments(&fixture.request.session_id)
                        .unwrap(),
                    pg.test_stream_segment_preparation_cutoff(&fixture.request.session_id),
                )
            };
            let before = observe();
            let fence = AdmittedRouteEffectFence::bounded(
                config.cluster_epoch,
                if server_first { 10_000 } else { 5_000 },
                if server_first { 9_000 } else { 4_000 },
            );
            let request = PrepareStreamUploadSegmentAppendReq {
                session_id: fixture.request.session_id.clone(),
                segment_index: 0,
                size: 1,
                segment_crc64: 0,
                payload_crc64: 0,
            };
            let mut renewed = config.clone();
            renewed.route_map_validity = RouteMapValidity::until_ms(20_000).unwrap();
            let hook_ran = Arc::new(AtomicBool::new(false));
            let serving = if remote {
                let server = Arc::clone(&server);
                let hook_server = Arc::clone(&server);
                let renewed = renewed.clone();
                let ran = Arc::clone(&hook_ran);
                Some(thread::spawn(move || {
                    let time = crate::clock::test_time_override_guard(1_000);
                    if server_first {
                        server.accept_one().unwrap();
                    }
                    // The scoped Unix client loads the target session before
                    // sending each preparation request. Do not spend the
                    // one-shot allocation hook on that preliminary frame.
                    server.accept_one().unwrap();
                    let control = time.control();
                    PgStore::test_with_before_stream_segment_allocation_effect_hook(
                        move |in_write_transaction| {
                            assert!(
                                in_write_transaction,
                                "SQLite write admission must precede the final check"
                            );
                            // Validity-only renewal does not acquire the PG lock or
                            // extend the request/receiving frame's captured fence.
                            hook_server
                                .install_control_plane_runtime_config(renewed)
                                .unwrap();
                            control.set(4_500);
                            ran.store(true, Ordering::SeqCst);
                        },
                        || server.accept_one().unwrap(),
                    );
                    server.accept_one().unwrap();
                    server.accept_one().unwrap();
                }))
            } else {
                None
            };
            let unix = UnixStorageNodeClient::new(
                config.node_id,
                config.cluster_epoch,
                config.socket_path.clone(),
            );
            if server_first {
                let error = unix
                    .rpc_request(
                        StorageRpcMessageKind::ObjectStreamSegmentAppendPrepare,
                        crate::storage_rpc::encode_stream_segment_append_prepare_request(
                            &StorageRpcStreamSegmentAppendPrepareRequest {
                                object: crate::storage_rpc::StorageRpcObjectRequest {
                                    node_id: config.node_id,
                                    cluster_epoch: config.cluster_epoch,
                                    pg_id: PgId::new(0),
                                    bucket: fixture.request.bucket.clone(),
                                    key: fixture.request.key.clone(),
                                },
                                request: request.clone(),
                                expected_append_state: Some(expected.clone()),
                                effect_deadline: None,
                            },
                        ),
                    )
                    .unwrap_err();
                assert!(
                    matches!(&error, StoreError::StorageRpc {
                        failure: StorageRpcErrorCode::PayloadDecode, detail, ..
                    } if detail.as_str().contains("requires a delegated effect deadline")),
                    "{error:?}"
                );
                assert_eq!(observe(), before, "missing deadline consumed the VID");
            }
            let local = LocalStorageNodeClient::new(config.node_id, Arc::clone(&node));
            let client: &dyn ObjectMutationMetadataNodeClient = if remote { &unix } else { &local };
            let route = client
                .open_stream_upload_session_metadata_route(
                    config.cluster_epoch,
                    ObjectMetadataPgId::new_for_test(PgId::new(0)),
                    &fixture.request.bucket,
                    &fixture.request.key,
                    &fixture.request.session_id,
                )
                .unwrap();
            let prepare = |fence| {
                route.prepare_segment_append_with_expected_append_state(
                    &request,
                    Some(&expected),
                    fence,
                    PayloadPlacementInput::from_server_config(&config),
                )
            };
            let error = if remote {
                prepare(fence).expect_err(&format!("remote part={part} server_first={server_first}"))
            } else {
                let control = time.control();
                let ran = Arc::clone(&hook_ran);
                let hook_server = Arc::clone(&server);
                PgStore::test_with_before_stream_segment_allocation_effect_hook(
                    move |in_write_transaction| {
                        assert!(
                            in_write_transaction,
                            "SQLite write admission must precede the final check"
                        );
                        hook_server
                            .install_control_plane_runtime_config(renewed)
                            .unwrap();
                        control.set(4_500);
                        ran.store(true, Ordering::SeqCst);
                    },
                    || prepare(fence),
                )
                .unwrap_err()
            };
            assert!(
                hook_ran.load(Ordering::SeqCst),
                "preparation must reach the transactional effect check"
            );
            assert!(
                if remote {
                    matches!(&error, ObjectPgActionError::Store(StoreError::StorageRpc {
                        failure: StorageRpcErrorCode::StaleShardLocation, ..
                    }))
                } else {
                    matches!(&error, ObjectPgActionError::Store(StoreError::RouteMapExpired {
                        valid_until_ms: 5_000, now_ms: 4_500, ..
                    }))
                },
                "remote={remote} part={part} server_first={server_first}: {error:?}"
            );
            assert_eq!(
                observe(),
                before,
                "expired preparation changed durable state"
            );
            // The remote issuer may allocate only under its shorter local
            // route, while the caller sends the original grant to data nodes.
            let publication_fence = AdmittedRouteEffectFence::bounded(
                config.cluster_epoch,
                30_000,
                29_000,
            );
            let (_, segment) = prepare(publication_fence).unwrap();
            assert_eq!(segment.segment_vid, GenerationId::MIN);
            if let Some(serving) = serving {
                serving.join().unwrap();
            }
            let pg = node.get_pg(0).unwrap();
            assert_eq!(
                pg.get_stream_upload(&fixture.request.session_id)
                    .unwrap()
                    .next_segment_vid
                    .get(),
                2
            );
            assert_eq!(
                pg.test_stream_segment_preparation_cutoff(&fixture.request.session_id),
                Some(30_000),
                "the local allocation route cannot shorten durable publication evidence"
            );
        }
    }
}
