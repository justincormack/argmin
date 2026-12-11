// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn multipart_generation_subject_matches_only_its_completed_version() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let (bucket, key, _object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Enabled);

    let (mut first_request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "firstgeneration");
    first_request.versioning = crate::BucketVersioningState::Enabled;
    let first_subject = crate::test_support::capture_multipart_upload_generation_subject(
        &cluster,
        &bucket,
        &key,
        &first_request.upload_id,
    )
    .unwrap();
    let first_outcome = cluster
        .complete_multipart_upload_commit_serialized(first_request)
        .unwrap();

    let (mut second_request, _) = seed_streamed_multipart_completion_with_existing(
        &cluster,
        &bucket,
        &key,
        "secondgeneration",
        true,
    );
    second_request.versioning = crate::BucketVersioningState::Enabled;
    let second_subject = crate::test_support::capture_multipart_upload_generation_subject(
        &cluster,
        &bucket,
        &key,
        &second_request.upload_id,
    )
    .unwrap();
    let second_outcome = cluster
        .complete_multipart_upload_commit_serialized(second_request)
        .unwrap();

    assert_ne!(first_outcome.version_id, second_outcome.version_id);
    assert!(
        crate::test_support::completed_object_uses_multipart_upload_generation(
            &cluster,
            &first_subject,
            first_outcome.version_id,
        )
        .unwrap()
    );
    assert!(
        !crate::test_support::completed_object_uses_multipart_upload_generation(
            &cluster,
            &first_subject,
            second_outcome.version_id,
        )
        .unwrap()
    );
    assert!(
        crate::test_support::completed_object_uses_multipart_upload_generation(
            &cluster,
            &second_subject,
            second_outcome.version_id,
        )
        .unwrap()
    );
    assert!(
        !crate::test_support::completed_object_uses_multipart_upload_generation(
            &cluster,
            &second_subject,
            first_outcome.version_id,
        )
        .unwrap()
    );
}

#[test]
fn multipart_completion_rejects_provisional_encryption_before_object_command_allocation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap());
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (valid_request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "provisionalterminal");
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &valid_request.upload_id)
        .unwrap();
    let mut provisional_request = valid_request.clone();
    provisional_request.encryption = upload.encryption;
    let next_log_index_before = map.test_next_metadata_command_log_index(PgId::new(object_pg));

    let error = cluster
        .complete_multipart_upload_commit_serialized(provisional_request)
        .expect_err("provisional upload encryption must not authorize terminal publication");
    assert!(matches!(
        error,
        crate::ObjectPgActionError::InvalidRequest { ref reason }
            if reason == "multipart completion encryption does not match the durable upload subject"
    ));
    assert_eq!(
        map.test_next_metadata_command_log_index(PgId::new(object_pg)),
        next_log_index_before,
        "rejected encryption must not allocate an object metadata command"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    cluster
        .load_in_progress_multipart_upload(&bucket, &key, &valid_request.upload_id)
        .expect("rejected encryption must preserve the multipart upload");

    cluster
        .complete_multipart_upload_commit_serialized(valid_request)
        .expect("the rejected attempt must release its auxiliary reservation");
}

#[test]
fn multipart_terminal_apply_rejects_provisional_and_crossed_committed_encryption() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "applybinding");
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &request.upload_id)
        .unwrap();
    let crossed_encryption = match request.encryption.clone() {
        crate::ObjectEncryption::SseS3(state) => crate::ObjectEncryption::SseS3(
            state.with_encryption_instance_id([0xE7; crate::OBJECT_ENCRYPTION_INSTANCE_RANDOM_LEN]),
        ),
        crate::ObjectEncryption::SseCustomer(_) => {
            unreachable!("test helper must build managed encryption")
        }
    };
    let pg_id = PgId::new(object_pg);
    let (valid_command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_100);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(object_pg).unwrap();
    let applied_log_before = pg
        .metadata_command_replica_state()
        .unwrap()
        .applied_log_index;

    for (case, encryption, expected_context) in [
        (
            "provisional managed encryption",
            upload.encryption.clone(),
            "commit multipart object command terminal encryption binding",
        ),
        (
            "crossed committed encryption",
            crossed_encryption,
            "commit multipart object command durable encryption binding",
        ),
    ] {
        let mut payload = valid_command.payload().clone();
        let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
            unreachable!("test helper must build a multipart completion command");
        };
        commit.object.encryption = encryption;
        let malformed = MetadataCommandEnvelope::new(valid_command.id(), payload);
        let error = pg
            .apply_metadata_command_and_record(primary.node_id().as_u32(), &malformed)
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::BucketSnapshotLoadError::Metadata(
                    crate::MetadataError::InvariantViolation { context, .. }
                ) if context == expected_context
            ),
            "{case} failed at the wrong boundary: {error:?}"
        );
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
        assert_eq!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &request.upload_id)
                .unwrap()
                .encryption,
            upload.encryption,
            "{case} changed the durable upload"
        );
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            applied_log_before,
            "{case} advanced the command log"
        );
    }
    drop(pg);

    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(1), &valid_command)
        .expect("the exact object-subject-bound command must still apply");
    let outcome = crate::CompleteMultipartCommitOutcome {
        version_id: crate::VersionId::Null,
        stale_payload_generation_id: None,
        live_tags: request.tags.clone(),
        live_size: request.size,
        live_last_modified: 42_100,
    };
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
}

#[test]
fn multipart_completion_route_rejects_crossed_same_pg_request_before_mutation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let crossed_key = key_for_object_pg(
        map.nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
        &bucket,
        object_pg,
        "crossed-completion-route-",
    );
    assert_ne!(crossed_key, key);

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(map).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "crossedcomplete");
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let crossed_route = admission
        .active_multipart_object_route(&bucket, &crossed_key)
        .unwrap();
    let error = crossed_route
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::MultipartCompletionFailureKind::InternalError
    );
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
    assert_eq!(
        cluster
            .load_in_progress_multipart_upload(&bucket, &key, &request.upload_id)
            .unwrap()
            .upload_id,
        request.upload_id
    );
}

#[test]
fn multipart_completion_stale_retry_rechecks_expired_route_before_reload() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, _object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    let contender =
        Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "expirestaleretry");
    let (contender_request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "stalecontender");

    let clock = crate::clock::test_time_override_guard(1_000);
    cluster.test_store_route_map_lease(
        crate::RouteMapValidity::until_ms(5_000).unwrap(),
        Some(4_000),
    );
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    cluster.test_store_route_map_validity(crate::RouteMapValidity::until_ms(10_000).unwrap());

    let contender_for_hook = Arc::clone(&contender);
    let contender_request_for_hook = contender_request.clone();
    let replace_once = Arc::new(AtomicBool::new(true));
    let replace_once_for_hook = Arc::clone(&replace_once);
    let replace_hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            if replace_once_for_hook.swap(false, Ordering::SeqCst) {
                contender_for_hook
                    .complete_multipart_upload_commit_serialized(contender_request_for_hook.clone())
                    .expect("contender completion should replace the stale payload source");
            }
        }));
    let stale_builds = Arc::new(AtomicUsize::new(0));
    let stale_builds_for_hook = Arc::clone(&stale_builds);
    let stale_source_loads = Arc::new(AtomicUsize::new(0));
    let stale_source_loads_for_hook = Arc::clone(&stale_source_loads);
    let target_upload_id = request.upload_id.clone();
    let clock_for_hook = clock.control();
    let stale_retry_hook = cluster.test_install_multipart_completion_stale_retry_hook(Arc::new(
        move |event, upload_id| {
            if *upload_id != target_upload_id {
                return;
            }
            match event {
                crate::cluster::request_ops::MultipartCompletionStaleRetryTestEvent::BeforeStalePayloadSourceLoad => {
                    stale_source_loads_for_hook.fetch_add(1, Ordering::SeqCst);
                }
                crate::cluster::request_ops::MultipartCompletionStaleRetryTestEvent::AfterStaleCommandBuild => {
                    stale_builds_for_hook.fetch_add(1, Ordering::SeqCst);
                    clock_for_hook.set(4_500);
                }
            }
        },
    ));

    let route = admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap();
    let error = route
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::MultipartCompletionFailureKind::RetryableConvergence
    );
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
    assert!(!replace_once.load(Ordering::SeqCst));
    assert_eq!(stale_builds.load(Ordering::SeqCst), 1);
    assert_eq!(
        stale_source_loads.load(Ordering::SeqCst),
        1,
        "expired stale retry must not issue its second payload-source RPC"
    );
    drop(stale_retry_hook);
    drop(replace_hook);
    assert_eq!(
        cluster
            .load_in_progress_multipart_upload(&bucket, &key, &request.upload_id)
            .unwrap()
            .upload_id,
        request.upload_id
    );
    assert_bucket_write_reservations_released(&map, &bucket);

    drop(route);
    drop(admission);
    clock.set(1_000);
    let fresh_admission = handle.admit_current_route().unwrap();
    let fresh_route = fresh_admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap();
    fresh_route
        .complete_multipart_upload_commit_serialized(request)
        .unwrap();
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_metadata_command_retry_reuses_pending_partial_replica_command() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let reservation_id = crate::SessionId::try_from("14".repeat(16)).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put metadata command partial apply retry";
    let segment_okh = [64; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let mut commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    commit_req.versioning = crate::BucketVersioningState::Enabled;
    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected direct put metadata command apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .expect("published direct PUT must hand trailing convergence to recovery")
        .expect("direct PUT preparation should produce an outcome");
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial direct PUT metadata command must remain pending"
    );
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let slot = pg
            .pending_metadata_command_slot(NodeId::new(1).as_u32(), ClusterEpoch::INITIAL)
            .unwrap()
            .expect("partial direct PUT should leave durable primary pending slot");
        assert_eq!(slot.scope_bucket.as_ref(), Some(&bucket));
    }
    {
        let node_id = NodeId::new(2);
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
    {
        let bucket_primary = map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg_id))
            .unwrap()
            .storage_node();
        let bucket_pg = bucket_primary.get_pg(bucket_pg_id).unwrap();
        assert_eq!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
                .unwrap()
                .len(),
            1,
            "partial direct PUT command must keep its command-owned bucket write proof live"
        );
    }
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(stored.as_live().unwrap().generation_id, generation_id);
    }

    let pg_id = PgId::new(object_pg);
    let pending_command = pending_metadata_command_for_test(&map, pg_id, &bucket)
        .expect("partial direct PUT metadata command must remain pending");
    let owner_ready = Arc::new(Barrier::new(2));
    let owner_release = Arc::new(Barrier::new(2));
    let owner_ready_hook = Arc::clone(&owner_ready);
    let owner_release_hook = Arc::clone(&owner_release);
    let owner_command = pending_command.clone();
    let block_owner_once = Arc::new(AtomicBool::new(true));
    let block_owner_once_hook = Arc::clone(&block_owner_once);
    let owner_hook = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |_node_id, command| {
            if *command == owner_command && block_owner_once_hook.swap(false, Ordering::SeqCst) {
                owner_ready_hook.wait();
                owner_release_hook.wait();
            }
            Ok(())
        },
    ));
    let outcome = thread::scope(|scope| {
        let (retry_result_tx, retry_result_rx) = std::sync::mpsc::sync_channel(1);
        let owner_cluster = &cluster;
        let owner_command = &pending_command;
        let owner = scope.spawn(move || {
            owner_cluster.drain_pending_metadata_command_with_authorized_recovery_route(
                pg_id,
                owner_command,
                owner_cluster,
            )
        });
        owner_ready.wait();
        let retry_cluster = &cluster;
        let retry_request = &commit_req;
        let retry_shards = &written.written_shards;
        let waiter = scope.spawn(move || {
            let result = retry_cluster.commit_direct_put_object_from_payload_shards(
                retry_request,
                retry_shards,
                |_| -> Result<(), ()> { panic!("retry must reuse the pending direct PUT command") },
            );
            retry_result_tx.send(result).unwrap();
        });
        let outcome = retry_result_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("exact direct PUT retry must use the published result without waiting for trailing recovery")
            .unwrap()
            .unwrap();
        owner_release.wait();
        assert_eq!(
            owner.join().unwrap().unwrap(),
            PendingMetadataCommandOutcome::Applied,
            "recovery owner must apply the pending direct PUT command"
        );
        waiter.join().unwrap();
        outcome
    });
    drop(owner_hook);
    assert!(!block_owner_once.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    {
        let bucket_primary = map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg_id))
            .unwrap()
            .storage_node();
        let bucket_pg = bucket_primary.get_pg(bucket_pg_id).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
                .unwrap()
                .is_empty(),
            "direct PUT retry convergence must release the command-owned bucket write proof"
        );
    }
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        assert!(pg
            .pending_metadata_command_slot(NodeId::new(1).as_u32(), ClusterEpoch::INITIAL)
            .unwrap()
            .is_none());
    }
    assert_direct_put_metadata_on_acting_nodes(&map, &node_ids, object_pg, &commit_req, &outcome);
    assert_object_version_counter_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        outcome.version_id.to_u64() + 1,
    );
}

#[test]
fn direct_put_open_time_convergence_releases_bucket_write_reservation() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let reservation_id = crate::SessionId::try_from("51".repeat(16)).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put metadata command open-time convergence";
    let segment_okh = [81; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    let failed = Arc::new(AtomicBool::new(false));
    let hook_failed = Arc::clone(&failed);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(2)
                        && !hook_failed.swap(true, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected direct put reopen apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .expect("published direct PUT must hand trailing convergence to recovery")
        .expect("direct PUT preparation should produce an outcome");
    drop(hook_guard);
    assert!(failed.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial direct PUT should leave a pending command for open-time convergence"
    );
    {
        let bucket_primary = map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg_id))
            .unwrap()
            .storage_node();
        let bucket_pg = bucket_primary.get_pg(bucket_pg_id).unwrap();
        assert_eq!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
                .unwrap()
                .len(),
            1
        );
    }
    drop(cluster);
    drop(map);

    let reopened =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap());
    assert!(
        pending_metadata_command_for_test(&reopened, PgId::new(object_pg), &bucket).is_none(),
        "open-time convergence should clear the direct PUT pending command"
    );
    for node_id in node_ids {
        let pg = reopened
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(stored.as_live().unwrap().generation_id, generation_id);
    }
    {
        let bucket_primary = reopened
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg_id))
            .unwrap()
            .storage_node();
        let bucket_pg = bucket_primary.get_pg(bucket_pg_id).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
                .unwrap()
                .is_empty(),
            "open-time convergence must release the command-owned bucket write proof"
        );
    }
    assert_clean_metadata_command_stream(&reopened, &[object_pg]);
}

#[test]
fn object_generation_reservation_waits_for_pending_direct_put_recovery() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let reservation_id = crate::SessionId::try_from("22".repeat(16)).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put metadata command production retry";
    let segment_okh = [72; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected direct put metadata command apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .expect("published direct PUT must hand trailing convergence to recovery")
        .expect("direct PUT preparation should produce an outcome");
    drop(hook_guard);
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial direct PUT metadata command must remain pending"
    );

    let unrelated_key = crate::ObjectKey::try_from(format!("{key}-unrelated")).unwrap();
    let next_reservation_id = crate::SessionId::try_from("23".repeat(16)).unwrap();
    let pg_id = PgId::new(object_pg);
    let next_generation_id = thread::scope(|scope| {
        let (reservation_tx, reservation_rx) = std::sync::mpsc::sync_channel(1);
        let reservation_cluster = &cluster;
        let reservation_bucket = &bucket;
        let reservation_key = &unrelated_key;
        let reservation_id = &next_reservation_id;
        scope.spawn(move || {
            reservation_tx
                .send(reservation_cluster.reserve_put_object_generation(
                    reservation_bucket,
                    reservation_key,
                    reservation_id,
                ))
                .unwrap();
        });

        let pending_command = pending_metadata_command_for_test(&map, pg_id, &bucket)
            .expect("transferred direct PUT command must remain pending");
        let handoff_deadline = Instant::now() + Duration::from_secs(5);
        while !cluster.test_metadata_command_recovery_awaiting_authorized(pg_id, &pending_command) {
            assert!(
                Instant::now() < handoff_deadline,
                "unrelated reservation did not relinquish direct PUT recovery authority"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(
            reservation_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert_eq!(
            cluster
                .drain_pending_metadata_command_with_authorized_recovery_route(
                    pg_id,
                    &pending_command,
                    &cluster,
                )
                .unwrap(),
            PendingMetadataCommandOutcome::Applied
        );
        reservation_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("unrelated reservation did not finish after direct PUT recovery")
            .expect("unrelated reservation must retry after authorized recovery")
    });
    assert_eq!(next_generation_id.get(), generation_id.get());
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(stored.as_live().unwrap().generation_id, generation_id);
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &unrelated_key,
                &next_reservation_id,
            )
            .unwrap(),
            next_generation_id
        );
    }
}

#[test]
fn object_delete_waits_for_pending_direct_put_authorized_recovery_before_delete() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let old_committed =
        write_committed_direct_segment_for(&cluster, &bucket, &key, b"old direct object");

    let reservation_id = crate::SessionId::try_from("22".repeat(16)).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    assert!(generation_id.get() > old_committed.generation_id.get());
    let payload = b"new direct object with pending command";
    let segment_okh = [73; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected direct put metadata command apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .expect("published direct PUT must hand trailing convergence to recovery")
        .expect("direct PUT preparation should produce an outcome");
    drop(hook_guard);
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial direct PUT metadata command must remain pending"
    );
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(stored.as_live().unwrap().generation_id, generation_id);
    }

    let pending_command = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("transferred direct PUT command must remain pending");
    let pg_id = PgId::new(object_pg);
    let (recovery_wait_tx, recovery_wait_rx) = std::sync::mpsc::sync_channel(1);
    let pending_id = pending_command.id();
    let signalled = Arc::new(AtomicBool::new(false));
    let signalled_hook = Arc::clone(&signalled);
    let _recovery_wait_hook = cluster
        .test_install_pending_object_metadata_command_recovery_transferred_hook(Arc::new(
            move |command| {
                if command.id() == pending_id && !signalled_hook.swap(true, Ordering::SeqCst) {
                    recovery_wait_tx.send(()).unwrap();
                }
            },
        ));
    let condition_ran = Arc::new(AtomicBool::new(false));
    let outcome = thread::scope(|scope| {
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
        let delete_cluster = Arc::clone(&cluster);
        let delete_bucket = bucket.clone();
        let delete_key = key.clone();
        let condition_ran_for_delete = Arc::clone(&condition_ran);
        scope.spawn(move || {
            result_tx
                .send(delete_cluster.delete_current_object_if(
                    &delete_bucket,
                    &delete_key,
                    |stored| {
                        let stored =
                            stored.expect("pending direct PUT should be applied before delete");
                        let live = stored
                            .as_live()
                            .expect("pending direct PUT should publish a live object");
                        assert_eq!(live.generation_id, generation_id);
                        condition_ran_for_delete.store(true, Ordering::SeqCst);
                        Ok::<(), ()>(())
                    },
                ))
                .unwrap();
        });

        recovery_wait_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("object delete did not wait for authorized direct PUT recovery");
        assert!(matches!(
            result_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert!(
            !condition_ran.load(Ordering::SeqCst),
            "delete condition must not run before the pending direct PUT converges"
        );
        assert_eq!(
            cluster
                .drain_pending_metadata_command_with_authorized_recovery_route(
                    pg_id,
                    &pending_command,
                    &cluster,
                )
                .unwrap(),
            PendingMetadataCommandOutcome::Applied
        );
        result_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("object delete did not resume after authorized direct PUT recovery")
            .unwrap()
            .unwrap()
    });
    assert!(condition_ran.load(Ordering::SeqCst));
    assert!(matches!(
        outcome.deleted,
        crate::DeletedCurrentObject::Live {
            generation_id: deleted_generation_id,
            ..
        } if deleted_generation_id == generation_id
    ));
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }

    let next_reservation_id = crate::SessionId::try_from("23".repeat(16)).unwrap();
    let next_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &next_reservation_id)
        .unwrap();
    assert!(next_generation_id.get() > generation_id.get());
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(
                matches!(
                    crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                    Err(crate::MetadataError::ObjectNotFound)
                ),
                "later reservation must not resurrect the deleted pending direct PUT on node {node_id:?}"
            );
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &next_reservation_id,
            )
            .unwrap(),
            next_generation_id
        );
    }
}

#[test]
fn multipart_completion_command_publishes_streamed_part_segments_to_all_acting_nodes() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (mut req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "streamedcomplete");
    req.versioning = crate::BucketVersioningState::Enabled;

    let replacement_session_id = crate::SessionId::try_from("52".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &replacement_session_id,
        )
        .unwrap();
    let replacement_payload = b"replacement stream session";
    let replacement_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(replacement_payload, 2, 0);
    let replacement_segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &replacement_session_id,
        0,
        &replacement_encrypted,
    );
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(cluster
            .test_payload_shard_file_exists(
                replacement_segment.data_pg_id,
                ec_shape,
                &replacement_segment.segment_okh,
                replacement_segment.segment_vid,
                shard_index
            )
            .unwrap());
    }
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .unwrap();
    let requested_parts = req
        .part_records
        .iter()
        .map(|part| part.part_number)
        .collect::<Vec<_>>();
    let completion_snapshot = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            &requested_parts,
        )
        .unwrap();
    req.expected_stale_payload_source = completion_snapshot.stale_payload_source;
    req.selected_streaming_segments = completion_snapshot.selected_streaming_segments;
    req.expected_cleanup = completion_snapshot.cleanup;

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    expected_segment.version_id = outcome.version_id.to_u64();

    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
    );
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &replacement_session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(
            crate::PgMetadataStore::list_stream_segments(&*pg, &replacement_session_id)
                .unwrap()
                .is_empty(),
            "completion must delete staged replacement stream segments on node {node_id:?}"
        );
    }
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    replacement_segment.data_pg_id,
                    ec_shape,
                    &replacement_segment.segment_okh,
                    replacement_segment.segment_vid,
                    shard_index
                )
                .unwrap(),
            "completion must delete staged replacement stream shard {shard_index}"
        );
    }
    assert_object_version_counter_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        outcome.version_id.to_u64() + 1,
    );
}

#[test]
fn already_recorded_multipart_completion_fanout_cleans_terminal_stream_uploads() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, _) = seed_streamed_multipart_completion(&cluster, &bucket, &key, "mpufanout");
    let stale_session_id = crate::SessionId::try_from("69".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &stale_session_id,
        )
        .unwrap();
    let (mut command, _) = pending_multipart_completion_command_for_test(
        &map,
        &cluster,
        PgId::new(object_pg),
        &req,
        1234,
    );
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let active_session = crate::PgMetadataStore::get_stream_upload(&*pg, &stale_session_id)
            .expect("active UploadPart stream session");
        let stream_upload_segments =
            crate::PgMetadataStore::list_stream_segments(&*pg, &stale_session_id)
                .expect("active UploadPart stream segments");
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
            unreachable!("test helper must build a multipart completion command");
        };
        commit.stream_uploads = vec![crate::TerminalStreamCleanupRecord::from(&active_session)];
        commit.stream_upload_segments = stream_upload_segments;
        command = MetadataCommandEnvelope::new(command.id(), payload);
    }

    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(1), &command)
        .unwrap();

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        crate::PgMetadataStore::create_stream_upload(
            &*pg,
            &crate::CreateStreamUploadReq {
                session_id: stale_session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: crate::StreamUploadTarget::UploadPart {
                    upload_id: req.upload_id.clone(),
                    part_number: 2,
                },
                encryption: req.encryption.clone(),
            },
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }

    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(1), &command)
        .unwrap();

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &stale_session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn multipart_completion_over_standard_object_reopens_with_valid_digest() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let (bucket, key, object_pg, _) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let old =
        write_committed_direct_segment_for(&cluster, &bucket, &key, b"old standard object payload");
    let (req, expected_segment) = seed_streamed_multipart_completion_with_existing(
        &cluster,
        &bucket,
        &key,
        "stdoverwrite",
        true,
    );

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    assert_eq!(
        outcome.stale_payload_generation_id(),
        Some(old.generation_id),
        "multipart overwrite should record stale standard payload"
    );
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
        2,
    );
    for node_id in &node_ids {
        let pg = map
            .nodes
            .get(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert_eq!(
            pg.test_metadata_digest_table_mismatches().unwrap(),
            Vec::<(String, u64, u64)>::new(),
            "node {node_id:?} should keep digest cache in sync before reopen"
        );
    }

    drop(cluster);
    drop(map);
    LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("multipart overwrite should leave restart digest valid");
}

#[test]
fn conditional_multipart_completion_rejects_object_created_after_snapshot() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap());
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(topology);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (mut req, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "conditionalrace");
    req.conditional_completion = true;

    let replacement =
        write_committed_direct_segment_for(&cluster, &bucket, &key, b"intervening object");
    let error = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::MultipartConditionalRequestConflict
    ));
    cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .expect("a conditional conflict must preserve the multipart upload");
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(
            stored.as_live().unwrap().generation_id,
            replacement.generation_id,
            "the rejected completion must preserve the intervening object on {node_id:?}"
        );
    }
}

#[test]
fn conditional_multipart_completion_detects_same_millisecond_null_marker_replacement() {
    let _clock = crate::clock::test_time_override_guard(1_725_000_000_123);
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap());
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(topology);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Suspended);
    let owner = crate::OwnerIdentity::from_principal("owner");
    let first_marker = cluster
        .insert_current_delete_marker_if(
            &bucket,
            &key,
            crate::BucketVersioningState::Suspended,
            owner.clone(),
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap();
    let first_last_modified = match cluster.test_get_object_meta(&bucket, &key).unwrap() {
        crate::StoredObject::DeleteMarker(marker) => marker.last_modified,
        crate::StoredObject::Live(_) => panic!("first suspended delete must publish a marker"),
    };
    let (mut req, _) = seed_streamed_multipart_completion_with_existing(
        &cluster,
        &bucket,
        &key,
        "conditionalnullmarker",
        false,
    );
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .unwrap();
    let snapshot = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
            &[1],
        )
        .unwrap();
    req.versioning = crate::BucketVersioningState::Suspended;
    req.expected_current_object_identity = snapshot.current_object_identity;
    req.conditional_completion = true;
    assert_eq!(
        req.expected_current_object_identity,
        upload.initiated_object_identity
    );

    let second_marker = cluster
        .insert_current_delete_marker_if(
            &bucket,
            &key,
            crate::BucketVersioningState::Suspended,
            owner,
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(first_marker.version_id, crate::VersionId::Null);
    assert_eq!(second_marker.version_id, crate::VersionId::Null);
    let second_last_modified = match cluster.test_get_object_meta(&bucket, &key).unwrap() {
        crate::StoredObject::DeleteMarker(marker) => marker.last_modified,
        crate::StoredObject::Live(_) => panic!("second suspended delete must publish a marker"),
    };
    assert_eq!(first_last_modified, second_last_modified);

    let error = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::MultipartConditionalRequestConflict
    ));
    cluster
        .load_in_progress_multipart_upload(&bucket, &key, &req.upload_id)
        .expect("conditional conflict must preserve the multipart upload");
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
}

#[test]
fn multipart_completion_rejects_stale_selected_part_row() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, _) = seed_streamed_multipart_completion(&cluster, &bucket, &key, "stalepart");

    let (_replacement_shards, replacement_part, _replacement_segment, _replacement_encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &key,
            &req.upload_id,
            1,
            [0x5A; 16],
            b"replacement part payload",
        );
    assert_ne!(
        replacement_part, req.part_records[0],
        "test must replace the selected part row after completion snapshot"
    );

    let err = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::StaleMultipartCompletionSnapshot
        ),
        "stale selected part row must fail closed, got {err:?}"
    );
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none(),
        "stale multipart completion must not publish a pending command"
    );
}

#[test]
fn non_current_epoch_multipart_completion_fails_closed_without_mutation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = local_map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut local_map, object_pg, NodeId::new(1));

    let map = Arc::new(local_map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let (req, _) =
        seed_streamed_multipart_completion(&current_cluster, &bucket, &key, "stalecomplete");
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale multipart completion should fail closed at the metadata-primary boundary, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale multipart completion must not append an object-PG command"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "stale multipart completion must not publish object metadata on node {node_id:?}"
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &req.upload_id).is_ok(),
            "stale multipart completion must leave upload in progress on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(
                &*pg,
                &req.upload_id,
                req.part_records[0].part_number
            )
            .unwrap(),
            req.part_records[0],
            "stale multipart completion must preserve selected part row on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*pg,
                &req.upload_id
            )
            .unwrap(),
            req.selected_streaming_segments,
            "stale multipart completion must preserve staged segment rows on node {node_id:?}"
        );
    }
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn control_plane_peering_multipart_completion_old_primary_fails_closed_without_mutation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("sockets")
                            .join(format!("node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();
    let configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("storage")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let (req, _) = seed_streamed_multipart_completion(
        &source_cluster,
        &bucket,
        &key,
        "controlplanepeeringcomplete",
    );
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary multipart completion should fail closed after control-plane Peering transition, got {err:?}"
    );

    for node_id in node_ids {
        let pg = current_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let state = pg.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary multipart completion must not append an object-PG command on node {node_id:?}"
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary multipart completion must not publish object metadata on node {node_id:?}"
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &req.upload_id).is_ok(),
            "old-primary multipart completion must leave upload in progress on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(
                &*pg,
                &req.upload_id,
                req.part_records[0].part_number
            )
            .unwrap(),
            req.part_records[0],
            "old-primary multipart completion must preserve selected part row on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*pg,
                &req.upload_id
            )
            .unwrap(),
            req.selected_streaming_segments,
            "old-primary multipart completion must preserve staged segment rows on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary multipart completion must not leave a source-epoch pending command on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary multipart completion must not leave a current-epoch pending command on node {node_id:?}"
        );
    }

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for node_id in node_ids {
        let pg = current_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(bucket_pg)
            .unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*pg, &bucket)
                .unwrap()
                .is_empty(),
            "old-primary multipart completion must leave no bucket write reservation on node {node_id:?}"
        );
    }
}

#[test]
fn versioned_direct_put_and_multipart_completion_allocate_versions_via_command_stream() {
    #[derive(Default)]
    struct VersionRaceState {
        direct_at_apply: bool,
        multipart_at_apply: bool,
        release_direct: bool,
    }

    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Enabled);
    let (mut multipart_req, mut expected_multipart_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "versionraceupload");
    multipart_req.versioning = crate::BucketVersioningState::Enabled;

    let reservation_id = crate::SessionId::try_from("73".repeat(16)).unwrap();
    let direct_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let direct_payload = b"versioned direct put races multipart completion";
    let direct_okh = [73; 16];
    let direct_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        direct_generation_id,
        0,
        &direct_okh,
        direct_payload,
    )
    .unwrap();
    let mut direct_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: reservation_id.clone(),
            generation_id: direct_generation_id,
            payload: direct_payload,
            segment_okh: direct_okh,
            written: &direct_written,
        },
    );
    direct_req.versioning = crate::BucketVersioningState::Enabled;

    let _serial = lock_metadata_command_apply_hook_test();
    let race_state = Arc::new((Mutex::new(VersionRaceState::default()), Condvar::new()));
    let direct_seen = Arc::new(AtomicBool::new(false));
    let multipart_seen = Arc::new(AtomicBool::new(false));
    let hook_key = key.clone();
    let hook_reservation_id = reservation_id.clone();
    let hook_upload_id = multipart_req.upload_id.clone();
    let expected_multipart_req = multipart_req.clone();
    let hook_race_state = Arc::clone(&race_state);
    let hook_direct_seen = Arc::clone(&direct_seen);
    let hook_multipart_seen = Arc::clone(&multipart_seen);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |_node_id, command| {
            let (lock, cvar) = &*hook_race_state;
            match command.payload() {
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.key == hook_key
                        && commit.generation_reservation_id == hook_reservation_id
                        && !hook_direct_seen.swap(true, Ordering::SeqCst) =>
                {
                    let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                    state.direct_at_apply = true;
                    cvar.notify_all();
                    while !state.release_direct {
                        state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
                    }
                }
                MetadataCommandPayload::CommitMultipartObject(commit)
                    if commit.upload_id == hook_upload_id
                        && !hook_multipart_seen.swap(true, Ordering::SeqCst) =>
                {
                    let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                    state.multipart_at_apply = true;
                    cvar.notify_all();
                }
                _ => {}
            }
            Ok(())
        },
    ));

    let direct_cluster = Arc::clone(&cluster);
    let direct_written_shards = direct_written.written_shards.clone();
    let direct_thread = std::thread::spawn(move || {
        direct_cluster.commit_direct_put_object_from_payload_shards(
            &direct_req,
            &direct_written_shards,
            |_| Ok::<_, ()>(()),
        )
    });

    {
        let (lock, cvar) = &*race_state;
        let state = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = cvar
            .wait_timeout_while(state, Duration::from_secs(5), |state| {
                !state.direct_at_apply
            })
            .unwrap();
        assert!(
            state.direct_at_apply,
            "direct PUT did not reach command apply"
        );
    }

    let multipart_cluster = Arc::clone(&cluster);
    let multipart_thread = std::thread::spawn(move || {
        multipart_cluster.complete_multipart_upload_commit_serialized(multipart_req)
    });

    {
        let (lock, cvar) = &*race_state;
        let state = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (mut state, _) = cvar
            .wait_timeout_while(state, Duration::from_millis(100), |state| {
                !state.multipart_at_apply
            })
            .unwrap();
        assert!(
            !state.multipart_at_apply,
            "multipart completion applied while direct PUT held the bucket command stream"
        );
        state.release_direct = true;
        cvar.notify_all();
    }

    let direct_outcome = direct_thread.join().unwrap().unwrap().unwrap();
    let multipart_outcome = multipart_thread.join().unwrap().unwrap();
    drop(hook_guard);

    assert_eq!(direct_outcome.version_id, crate::VersionId::from_u64(1));
    assert_eq!(multipart_outcome.version_id, crate::VersionId::from_u64(2));
    expected_multipart_segment.version_id = multipart_outcome.version_id.to_u64();

    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let direct_version = crate::PgMetadataStore::get_object_version(
            &*pg,
            &bucket,
            &key,
            direct_outcome.version_id,
        )
        .unwrap();
        let direct_live = direct_version.as_live().unwrap();
        assert_eq!(direct_live.generation_id, direct_generation_id);
        assert!(direct_live.became_noncurrent_at.is_some());
    }
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        object_pg,
        &expected_multipart_req,
        &expected_multipart_segment,
        &multipart_outcome,
        2,
    );
    assert_object_version_counter_on_acting_nodes(&map, &node_ids, object_pg, &bucket, &key, 3);
}

#[test]
fn versioned_multipart_completion_uses_time_budget_under_sustained_pg_contention() {
    const CONTENDING_VERSION_RESERVATIONS: usize = 65;

    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let contender = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Enabled);
    let (mut req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "sustainedversioncontention");
    req.versioning = crate::BucketVersioningState::Enabled;

    let _serial = lock_metadata_command_apply_hook_test();
    let remaining = Arc::new(AtomicUsize::new(CONTENDING_VERSION_RESERVATIONS));
    let hook_remaining = Arc::clone(&remaining);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_guard =
        cluster.test_install_before_object_version_command_id_hook(Arc::new(move || {
            if hook_remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                contender
                    .reserve_next_object_version(PgId::new(object_pg), &hook_bucket, &hook_key)
                    .unwrap();
            }
        }));

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    drop(hook_guard);

    assert_eq!(remaining.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.version_id,
        crate::VersionId::from_u64(CONTENDING_VERSION_RESERVATIONS as u64 + 1)
    );
    expected_segment.version_id = outcome.version_id.to_u64();
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
    );
    assert_object_version_counter_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        outcome.version_id.to_u64() + 1,
    );
}

#[test]
fn stream_upload_part_staging_and_finalize_use_object_metadata_commands() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("streampartcmd");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: sse_s3_multipart_test_encryption(),
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();

    let session_id = crate::SessionId::try_from("43".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap();

    let payload = b"streamed multipart command part";
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(payload, 1, 0);
    let segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &session_id,
        0,
        &encrypted,
    );
    assert_encrypted_test_stream_segment_stored(&cluster, &segment, &encrypted);

    let payload_crc64 = checksum::crc64::checksum(payload);
    let expected_part = crate::MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 0,
        size: payload.len() as u64,
        payload_crc64,
        etag: payload_crc64.to_be_bytes().to_vec(),
        etag_kind: crate::EtagKind::Crc64,
        part_vid: cluster
            .test_object_generation_reservation(&bucket, &key, &session_id)
            .unwrap(),
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
        last_modified: 123_456,
        checksum: None,

        published_segment_cutoff: stream_part_published_cutoff(
            &cluster,
            &bucket,
            &key,
            &session_id,
        ),
    };
    let expected_part = cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &session_id,
                1,
                expected_part.size,
                expected_part.payload_crc64,
            ),
            |_| Ok::<_, ()>(prepared_stream_part(expected_part.clone(), &expected_part)),
        )
        .unwrap()
        .unwrap()
        .value;

    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    let expected_segments = vec![crate::MultipartPartSegmentRecord {
        shard_integrity: segment.shard_integrity.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
        part_number: 1,
        segment_index: segment.segment_index,
        size: segment.size,
        segment_crc64: segment.segment_crc64,
        segment_okh: segment.segment_okh,
        segment_vid: segment.segment_vid,
        data_pg_id: segment.data_pg_id,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
    }];
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(&*pg, &upload_id, 1).unwrap(),
            expected_part
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part_segments_for_upload_part(
                &*pg, &bucket, &key, &upload_id, 1
            )
            .unwrap(),
            expected_segments
        );
    }
}

fn stream_upload_part_create_rejects_raced_upload_state(target_state: crate::UploadState) {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("streamraced");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();

    let _serial = lock_metadata_command_apply_hook_test();
    let did_flip = Arc::new(AtomicBool::new(false));
    let hook_map = Arc::clone(&map);
    let hook_upload_id = upload_id.clone();
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_node_ids = node_ids;
    let hook_did_flip = Arc::clone(&did_flip);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |_node_id, command| {
            if let MetadataCommandPayload::CreateStreamUpload(create) = command.payload() {
                let is_target_upload = matches!(
                    &create.session.target,
                    crate::StreamUploadTarget::UploadPart { upload_id, .. }
                        if upload_id == &hook_upload_id
                );
                if create.session.bucket == hook_bucket
                    && create.session.key == hook_key
                    && is_target_upload
                    && !hook_did_flip.swap(true, Ordering::SeqCst)
                {
                    for node_id in hook_node_ids {
                        let node = hook_map.node(node_id).unwrap().storage_node();
                        let pg = node.get_pg(object_pg).unwrap();
                        crate::PgMetadataStore::set_upload_state(
                            &*pg,
                            &hook_upload_id,
                            target_state,
                        )
                        .unwrap();
                        pg.refresh_metadata_command_state_digest().unwrap();
                    }
                }
            }
            Ok(())
        },
    ));

    let session_id = crate::SessionId::try_from("44".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let err = cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap_err();
    drop(hook_guard);

    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Metadata(crate::MetadataError::NoSuchUpload { .. })
        ),
        "expected raced upload state to reject stream session creation, got {err:?}"
    );
    assert!(did_flip.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
}

#[test]
fn stream_upload_part_create_rejects_raced_multipart_abort() {
    stream_upload_part_create_rejects_raced_upload_state(crate::UploadState::Aborting);
}

#[test]
fn stream_upload_part_create_rejects_raced_multipart_completion() {
    stream_upload_part_create_rejects_raced_upload_state(crate::UploadState::Completing);
}

#[test]
fn multipart_barrier_sequence_is_bucket_primary_serialized_across_object_pgs() {
    #[derive(Default)]
    struct CompletionRaceState {
        first_at_apply: bool,
        second_at_apply: bool,
        release_first: bool,
    }

    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key_a, key_b, object_pg_a, object_pg_b) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let bucket = bucket_for_pg(topology, 0, "mpu-order-bucket-");
        let key_a = key_for_object_pg(topology, &bucket, 1, "mpu-order-a-");
        let key_b = key_for_object_pg(topology, &bucket, 2, "mpu-order-b-");
        (bucket, key_a, key_b, 1, 2)
    };
    set_route_primary(&mut map, object_pg_a, NodeId::new(1));
    set_route_primary(&mut map, object_pg_b, NodeId::new(2));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req_a, _) = seed_streamed_multipart_completion(&cluster, &bucket, &key_a, "bucketordera");
    let (req_b, _) = seed_streamed_multipart_completion(&cluster, &bucket, &key_b, "bucketorderb");

    let _serial = lock_metadata_command_apply_hook_test();
    let race_state = Arc::new((Mutex::new(CompletionRaceState::default()), Condvar::new()));
    let first_seen = Arc::new(AtomicBool::new(false));
    let second_seen = Arc::new(AtomicBool::new(false));
    let hook_key_a = key_a.clone();
    let hook_key_b = key_b.clone();
    let hook_race_state = Arc::clone(&race_state);
    let hook_first_seen = Arc::clone(&first_seen);
    let hook_second_seen = Arc::clone(&second_seen);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |_node_id, command| {
            let MetadataCommandPayload::CommitMultipartObject(commit) = command.payload() else {
                return Ok(());
            };
            let (lock, cvar) = &*hook_race_state;
            if commit.object.key == hook_key_a && !hook_first_seen.swap(true, Ordering::SeqCst) {
                let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                state.first_at_apply = true;
                cvar.notify_all();
                while !state.release_first {
                    state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
                }
            } else if commit.object.key == hook_key_b
                && !hook_second_seen.swap(true, Ordering::SeqCst)
            {
                let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                state.second_at_apply = true;
                cvar.notify_all();
            }
            Ok(())
        },
    ));

    let cluster_a = Arc::clone(&cluster);
    let first =
        std::thread::spawn(move || cluster_a.complete_multipart_upload_commit_serialized(req_a));

    {
        let (lock, cvar) = &*race_state;
        let state = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = cvar
            .wait_timeout_while(state, Duration::from_secs(5), |state| !state.first_at_apply)
            .unwrap();
        assert!(
            state.first_at_apply,
            "first completion did not reach command apply"
        );
    }

    let cluster_b = Arc::clone(&cluster);
    let second =
        std::thread::spawn(move || cluster_b.complete_multipart_upload_commit_serialized(req_b));

    {
        let (lock, cvar) = &*race_state;
        let state = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (mut state, _) = cvar
            .wait_timeout_while(state, Duration::from_millis(100), |state| {
                !state.second_at_apply
            })
            .unwrap();
        state.release_first = true;
        cvar.notify_all();
    }

    let first_outcome = first.join().unwrap().unwrap();
    let second_outcome = second.join().unwrap().unwrap();
    drop(hook_guard);

    assert_eq!(first_outcome.version_id, crate::VersionId::Null);
    assert_eq!(second_outcome.version_id, crate::VersionId::Null);
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let bucket_pg = node
            .get_pg(node.pg_topology().bucket_pg_for(&bucket))
            .unwrap();
        assert_eq!(
            bucket_pg
                .multipart_completion_barrier_sequence_for_bucket(&bucket)
                .unwrap(),
            2,
            "node {node_id:?} did not catch up bucket completed MPU order"
        );
    }
}

#[test]
fn identical_multipart_completions_help_partial_barrier_without_contention() {
    struct TrailingApplyReleaseGuard {
        gate: Arc<(Mutex<bool>, Condvar)>,
    }

    impl TrailingApplyReleaseGuard {
        fn release(&self) {
            let (released, wake) = &*self.gate;
            *released.lock().unwrap_or_else(|error| error.into_inner()) = true;
            wake.notify_all();
        }
    }

    impl Drop for TrailingApplyReleaseGuard {
        fn drop(&mut self) {
            self.release();
        }
    }

    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "samebarrierhelper");
    let upload_id = request.upload_id.clone();
    let completion_fingerprint = request.completion_fingerprint;

    let _serial = lock_metadata_command_apply_hook_test();
    let trailing_attempts = Arc::new(AtomicUsize::new(0));
    let block_first_trailing_apply = Arc::new(AtomicBool::new(true));
    let hook_attempts = Arc::clone(&trailing_attempts);
    let hook_block = Arc::clone(&block_first_trailing_apply);
    let hook_bucket = bucket.clone();
    let (trailing_reached_tx, trailing_reached_rx) = std::sync::mpsc::channel();
    let trailing_release = TrailingApplyReleaseGuard {
        gate: Arc::new((Mutex::new(false), Condvar::new())),
    };
    let hook_release = Arc::clone(&trailing_release.gate);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            let MetadataCommandPayload::AdvanceMultipartCompletionBarrier(advance) =
                command.payload()
            else {
                return Ok(());
            };
            if advance.bucket != hook_bucket
                || advance.barrier_sequence != 1
                || node_id != NodeId::new(2)
            {
                return Ok(());
            }

            hook_attempts.fetch_add(1, Ordering::SeqCst);
            if hook_block.swap(false, Ordering::SeqCst) {
                trailing_reached_tx
                    .send(())
                    .expect("test should observe the blocked trailing barrier apply");
                let (released, wake) = &*hook_release;
                let mut released = released.lock().unwrap_or_else(|error| error.into_inner());
                while !*released {
                    released = wake
                        .wait(released)
                        .unwrap_or_else(|error| error.into_inner());
                }
            }
            Ok(())
        },
    ));

    let first_cluster = Arc::clone(&cluster);
    let first_request = request.clone();
    let (first_result_tx, first_result_rx) = std::sync::mpsc::channel();
    let first = std::thread::spawn(move || {
        first_result_tx
            .send(first_cluster.complete_multipart_upload_commit_serialized(first_request))
            .expect("test should retain the first completion receiver");
    });
    trailing_reached_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first completion did not reach the trailing barrier apply");

    let (pending_observed_tx, pending_observed_rx) = std::sync::mpsc::channel();
    let pending_bucket = bucket.clone();
    let pending_hook = cluster.test_install_multipart_completion_pending_barrier_observed_hook(
        Arc::new(move |command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::AdvanceMultipartCompletionBarrier(advance)
                    if advance.bucket == pending_bucket && advance.barrier_sequence == 1
            ) {
                pending_observed_tx
                    .send(())
                    .expect("test should retain the pending-barrier observation receiver");
                return true;
            }
            false
        }),
    );
    let confirmation_deadlines = Arc::new(Mutex::new(Vec::new()));
    let confirmation_deadlines_for_hook = Arc::clone(&confirmation_deadlines);
    let inspection_hook = cluster.test_install_post_budget_metadata_command_inspection_hook(
        Arc::new(move |node_id, deadline| {
            confirmation_deadlines_for_hook
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(deadline);
            (node_id == NodeId::new(2)).then(|| {
                Err(StoreError::Io {
                    context: "injected post-budget metadata command inspection timeout",
                    source: std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "injected post-budget metadata command inspection timeout",
                    ),
                })
            })
        }),
    );
    let second_cluster = Arc::clone(&cluster);
    let second_request = request.clone();
    let (second_result_tx, second_result_rx) = std::sync::mpsc::channel();
    let second = std::thread::spawn(move || {
        second_result_tx
            .send(second_cluster.complete_multipart_upload_commit_serialized(second_request))
            .expect("test should retain the second completion receiver");
    });
    pending_observed_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second completion did not observe the partial barrier");
    let second_result = second_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second completion did not classify the expired partial barrier");
    assert!(matches!(
        second_result,
        Err(crate::ObjectPgActionError::MultipartPrepublicationBarrierExhausted)
    ));
    let confirmation_deadlines = confirmation_deadlines
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    assert_eq!(confirmation_deadlines.len(), node_ids.len());
    assert!(
        confirmation_deadlines
            .iter()
            .all(|deadline| *deadline == confirmation_deadlines[0]),
        "all post-budget actor inspections must share one absolute deadline"
    );
    drop(confirmation_deadlines);
    drop(inspection_hook);
    drop(pending_hook);

    let pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    let pending_command = pending_metadata_command_for_test(&map, pg_id, &bucket)
        .expect("partial barrier command must remain pending");

    let integrity_pending_command = pending_command.clone();
    let integrity_pending_hook = cluster
        .test_install_multipart_completion_pending_barrier_observed_hook(Arc::new(
            move |command| command == &integrity_pending_command,
        ));
    let integrity_inspection_hook = cluster
        .test_install_post_budget_metadata_command_inspection_hook(Arc::new(
            move |node_id, _deadline| {
                Some(Err(StoreError::StorageRpc {
                    node_id: node_id.as_u32(),
                    operation: "inspect metadata command log hashes",
                    failure: crate::storage_rpc::StorageRpcErrorCode::MetadataCommandIntegrity,
                    detail: crate::StorageNodeFailureDetail::new(
                        "injected authenticated metadata command integrity failure",
                    ),
                }))
            },
        ));
    let integrity_error = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap_err();
    drop(integrity_inspection_hook);
    drop(integrity_pending_hook);
    assert!(matches!(
        integrity_error,
        crate::ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: crate::storage_rpc::StorageRpcErrorCode::MetadataCommandIntegrity,
            ..
        })
    ));

    let expired_route_observed = Arc::new(AtomicBool::new(false));
    let expired_route_observed_for_hook = Arc::clone(&expired_route_observed);
    let expired_route_cluster = Arc::clone(&cluster);
    let expired_route_command = pending_command.clone();
    let expired_route_hook = cluster
        .test_install_multipart_completion_pending_barrier_observed_hook(Arc::new(
            move |command| {
                if command != &expired_route_command
                    || expired_route_observed_for_hook.swap(true, Ordering::SeqCst)
                {
                    return false;
                }
                expired_route_cluster
                    .test_store_route_map_validity(crate::RouteMapValidity::until_ms(0).unwrap());
                true
            },
        ));
    let expired_route_cluster = Arc::clone(&cluster);
    let expired_route_request = request.clone();
    let (expired_route_result_tx, expired_route_result_rx) = std::sync::mpsc::channel();
    let expired_route_helper = std::thread::spawn(move || {
        expired_route_result_tx
            .send(
                expired_route_cluster
                    .complete_multipart_upload_commit_serialized(expired_route_request),
            )
            .expect("test should retain the expired-route helper result receiver");
    });
    let expired_route_result = expired_route_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("expired-route helper did not classify the partial barrier");
    cluster.test_store_route_map_validity(crate::RouteMapValidity::Forever);
    drop(expired_route_hook);
    expired_route_helper.join().unwrap();
    assert!(expired_route_observed.load(Ordering::SeqCst));
    assert!(matches!(
        expired_route_result,
        Err(crate::ObjectPgActionError::MultipartPrepublicationBarrierExhausted)
    ));

    let recovery_owner_cluster = Arc::clone(&cluster);
    let recovery_owner_command = pending_command.clone();
    let (recovery_owner_result_tx, recovery_owner_result_rx) = std::sync::mpsc::channel();
    let recovery_owner = std::thread::spawn(move || {
        recovery_owner_result_tx
            .send(
                recovery_owner_cluster.drain_pending_metadata_command_with_recovery_gate(
                    pg_id,
                    &recovery_owner_command,
                ),
            )
            .expect("test should retain the recovery-owner result receiver");
    });
    let recovery_flight_deadline = Instant::now() + Duration::from_secs(5);
    while cluster.test_metadata_command_recovery_flight_count() != 1 {
        assert!(
            Instant::now() < recovery_flight_deadline,
            "recovery owner did not register the pending-command flight"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        cluster.test_metadata_command_recovery_flight_count(),
        1,
        "recovery owner must retain the command flight while trailing apply is blocked"
    );

    let timeout_selected = Arc::new(Barrier::new(2));
    let retry_selected = Arc::new(Barrier::new(2));
    cluster.test_install_metadata_command_recovery_wait_hook(
        pg_id,
        &pending_command,
        Arc::clone(&timeout_selected),
        retry_selected,
    );
    let timeout_command = pending_command.clone();
    let timeout_observed = Arc::new(AtomicBool::new(false));
    let timeout_observed_for_hook = Arc::clone(&timeout_observed);
    let timeout_hook =
        cluster.test_install_pending_command_recovery_timeout_hook(Arc::new(move |command| {
            command == &timeout_command && !timeout_observed_for_hook.swap(true, Ordering::SeqCst)
        }));
    let recovery_waiter_cluster = Arc::clone(&cluster);
    let recovery_waiter_command = pending_command.clone();
    let (recovery_waiter_result_tx, recovery_waiter_result_rx) = std::sync::mpsc::channel();
    let recovery_waiter = std::thread::spawn(move || {
        recovery_waiter_result_tx
            .send(
                recovery_waiter_cluster.drain_pending_metadata_command_with_recovery_gate(
                    pg_id,
                    &recovery_waiter_command,
                ),
            )
            .expect("test should retain the recovery-waiter result receiver");
    });
    timeout_selected.wait();
    let recovery_waiter_result = recovery_waiter_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("recovery waiter did not classify its expired wait budget");
    drop(timeout_hook);
    assert!(timeout_observed.load(Ordering::SeqCst));
    assert_eq!(
        recovery_waiter_result.unwrap(),
        crate::cluster::PendingMetadataCommandOutcome::PublishedPendingRecovery
    );
    assert_eq!(
        cluster.test_take_metadata_command_recovery_wait_hook_observation(),
        (1, 0),
        "expired recovery wait must classify confirmed publication without retrying"
    );

    let owner_release_selected = Arc::new(Barrier::new(2));
    cluster.test_install_metadata_command_recovery_owner_completion_hook(
        pg_id,
        &pending_command,
        Arc::clone(&owner_release_selected),
    );
    let waited_cluster = Arc::clone(&cluster);
    let waited_command = pending_command.clone();
    let (waited_result_tx, waited_result_rx) = std::sync::mpsc::channel();
    let waited_recovery = std::thread::spawn(move || {
        waited_result_tx
            .send(
                waited_cluster
                    .drain_pending_metadata_command_with_recovery_gate(pg_id, &waited_command),
            )
            .expect("test should retain the waited-recovery result receiver");
    });
    owner_release_selected.wait();
    trailing_release.release();
    let first_result = first_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first completion did not finish after releasing the trailing apply")
        .expect("first completion should publish the object");
    let _ = recovery_owner_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("recovery owner did not finish after releasing the trailing apply")
        .expect("recovery owner should converge the pending barrier");
    let waited_result = waited_result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waited recovery did not classify its expired budget");
    assert_eq!(
        waited_result.unwrap(),
        crate::cluster::PendingMetadataCommandOutcome::Applied
    );
    assert_eq!(
        cluster.test_take_metadata_command_recovery_wait_hook_observation(),
        (1, 0),
        "owner completion must return its recorded terminal outcome without fresh slot inspection"
    );
    first.join().unwrap();
    second.join().unwrap();
    recovery_owner.join().unwrap();
    recovery_waiter.join().unwrap();
    waited_recovery.join().unwrap();
    drop(hook_guard);

    let primary = map
        .metadata_pg_primary_node(cluster.operation_epoch(), PgId::new(object_pg))
        .unwrap()
        .storage_node();
    let pg = primary.get_pg(object_pg).unwrap();
    let replay = pg
        .get_multipart_completion_replay(&bucket, &key, &upload_id)
        .unwrap()
        .expect("the coordinator must be able to reauthorize the completed upload");
    assert_eq!(replay.version_id, first_result.version_id);
    assert_eq!(replay.fingerprint, completion_fingerprint);
    drop(pg);
    assert!(
        trailing_attempts.load(Ordering::SeqCst) >= 1,
        "the delayed trailing barrier apply must be exercised"
    );
    assert_clean_metadata_command_stream(
        &map,
        &[cluster.bucket_metadata_pg_id(&bucket), object_pg],
    );
}

#[test]
fn multipart_completion_zero_apply_failure_retains_pending_command_for_retry() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "zerofailcomplete");

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitMultipartObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(0)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::Io {
                        context: "injected multipart completion command apply failure",
                        source: std::io::Error::other(
                            "injected multipart completion command apply failure",
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    let err = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::Io {
                context: "injected multipart completion command apply failure",
                ..
            })
        ),
        "expected injected zero-apply failure, got {err:?}"
    );
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "zero-apply multipart completion failure must keep its pending command"
    );
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &req.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_partial_apply_reopens_and_converges() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).expect("open local map");
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "completereopen");

    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = req.upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CommitMultipartObject(commit)
                    if commit.upload_id == hook_upload_id
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::Io {
                        context: "injected multipart completion reopen failure",
                        source: std::io::Error::other(
                            "injected multipart completion reopen failure",
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    let published_outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    assert_eq!(published_outcome.live_size, 19);
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial multipart completion command must remain durable before reopen"
    );
    drop(cluster);
    drop(map);

    let reopened = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("reopen local map with in-flight multipart completion");
    let reopened = Arc::new(reopened);
    assert!(
        pending_metadata_command_for_test(&reopened, PgId::new(object_pg), &bucket).is_none(),
        "open-time recovery should converge and clear the partial completion command"
    );

    let first_pg = reopened
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(object_pg)
        .unwrap();
    let stored = crate::PgMetadataStore::get_object_meta(&*first_pg, &bucket, &key).unwrap();
    let live = stored.as_live().unwrap();
    let recovered_outcome = crate::CompleteMultipartCommitOutcome {
        version_id: live.version_id,
        stale_payload_generation_id: None,
        live_tags: live.tags.clone(),
        live_size: live.size,
        live_last_modified: live.last_modified,
    };
    assert_eq!(recovered_outcome.version_id, published_outcome.version_id);
    assert_eq!(recovered_outcome.live_size, published_outcome.live_size);
    assert_eq!(
        recovered_outcome.live_last_modified,
        published_outcome.live_last_modified
    );
    expected_segment.version_id = published_outcome.version_id.to_u64();
    drop(first_pg);

    assert_streamed_multipart_completion_on_acting_nodes(
        &reopened,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &published_outcome,
    );
    assert_terminal_multipart_upload_invariants(
        &reopened,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &req.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    assert_clean_metadata_command_stream(&reopened, &[object_pg]);
    assert_bucket_write_reservations_released(&reopened, &bucket);
}

#[test]
fn multipart_completion_retries_after_witness_outlives_inner_confirmation_deadline() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "slowprimarycomplete");

    let delayed = Arc::new(AtomicBool::new(false));
    let delayed_for_hook = Arc::clone(&delayed);
    let hook_upload_id = request.upload_id.clone();
    let hook = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            if node_id == NodeId::new(1)
                && matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitMultipartObject(commit)
                        if commit.upload_id == hook_upload_id
                )
                && !delayed_for_hook.swap(true, Ordering::SeqCst)
            {
                std::thread::sleep(Duration::from_millis(1_050));
            }
            Ok(())
        },
    ));

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect("witnessed completion should use the remaining request budget");
    drop(hook);

    assert!(delayed.load(Ordering::SeqCst));
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &request.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_races_classify_published_pending_command_by_manifest() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "pendingracecomplete");

    let hook_upload_id = request.upload_id.clone();
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitMultipartObject(commit)
                    if commit.upload_id == hook_upload_id && node_id == NodeId::new(2)
            ) {
                return Err(StoreError::Io {
                    context: "injected persistent trailing multipart completion failure",
                    source: std::io::Error::other(
                        "injected persistent trailing multipart completion failure",
                    ),
                });
            }
            Ok(())
        },
    ));

    let published = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap();
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "published completion must remain pending while a trailing replica is unavailable"
    );

    let reservation_ids = || {
        let pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
        let primary = map
            .metadata_pg_primary_node(cluster.operation_epoch(), pg_id)
            .unwrap();
        let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
        let mut ids = crate::PgMetadataStore::durable_bucket_write_reservations(&*pg, &bucket)
            .unwrap()
            .into_iter()
            .map(|reservation| reservation.reservation_id)
            .collect::<Vec<_>>();
        ids.sort();
        ids
    };

    let mut projected_manifest_request = request.clone();
    projected_manifest_request.completion_fingerprint =
        crate::MultipartCompletionFingerprint::from_bytes([0x4a; 32]);
    let projected_error = cluster
        .complete_multipart_upload_commit_serialized(projected_manifest_request)
        .unwrap_err();
    assert!(matches!(
        projected_error,
        crate::ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { .. })
    ));
    let projected_pending_command =
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
            .expect("different-manifest projection must retain the completion command");
    assert!(cluster.test_metadata_command_recovery_awaiting_authorized(
        PgId::new(object_pg),
        &projected_pending_command,
    ));

    let reservations_before_typed_timeout = reservation_ids();
    let typed_timeout_observed = Arc::new(AtomicBool::new(false));
    let typed_timeout_observed_for_hook = Arc::clone(&typed_timeout_observed);
    let typed_timeout_hook =
        cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
            move |event, _proof| {
                event
                    == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::PendingDrain
                    && !typed_timeout_observed_for_hook.swap(true, Ordering::SeqCst)
            },
        ));
    let mut typed_timeout_request = request.clone();
    typed_timeout_request.completion_fingerprint =
        crate::MultipartCompletionFingerprint::from_bytes([0x5a; 32]);
    let error = cluster
        .complete_multipart_upload_commit_serialized(typed_timeout_request)
        .unwrap_err();
    drop(typed_timeout_hook);
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { .. })
    ));
    assert!(typed_timeout_observed.load(Ordering::SeqCst));
    let pending_command = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("different-manifest handoff must retain the completion command");
    assert!(cluster.test_metadata_command_recovery_awaiting_authorized(
        PgId::new(object_pg),
        &pending_command,
    ));
    assert_eq!(
        reservation_ids(),
        reservations_before_typed_timeout,
        "recovery transfer must release the retry's auxiliary reservation"
    );

    let auxiliary_release_observed = Arc::new(AtomicBool::new(false));
    let auxiliary_release_observed_for_hook = Arc::clone(&auxiliary_release_observed);
    let cluster_for_hook = Arc::clone(&cluster);
    let auxiliary_release_hook =
        cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
            move |event, proof| {
                if event
                    == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::ExactPending
                    && !auxiliary_release_observed_for_hook.swap(true, Ordering::SeqCst)
                {
                    cluster_for_hook
                        .release_bucket_write_reservation_proof(proof)
                        .expect("test should remove the retry's auxiliary reservation");
                }
                false
            },
        ));
    let replay = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap();
    drop(auxiliary_release_hook);
    assert!(auxiliary_release_observed.load(Ordering::SeqCst));
    assert_eq!(replay.version_id, published.version_id);
    assert_eq!(replay.live_size, published.live_size);
    assert_eq!(replay.live_last_modified, published.live_last_modified);

    let mut different_manifest = request.clone();
    different_manifest.completion_fingerprint =
        crate::MultipartCompletionFingerprint::from_bytes([0xa5; 32]);
    let error = cluster
        .complete_multipart_upload_commit_serialized(different_manifest)
        .unwrap_err();
    assert!(
        matches!(
            &error,
            crate::ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { .. })
        ),
        "unexpected different-manifest result after exact recovery: {error:?}"
    );

    drop(hook_guard);
    let command_release_response_lost = Arc::new(AtomicBool::new(false));
    let command_release_response_lost_for_hook = Arc::clone(&command_release_response_lost);
    let release_upload_id = request.upload_id.clone();
    let reservations_before_command_release = reservation_ids();
    let command_release_hook = cluster
        .test_install_metadata_command_terminal_reservation_release_hook(Arc::new(
            move |command| {
                if matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitMultipartObject(commit)
                        if commit.upload_id == release_upload_id
                ) && !command_release_response_lost_for_hook.swap(true, Ordering::SeqCst)
                {
                    return Err(crate::BucketSnapshotLoadError::Store(StoreError::Io {
                        context: "injected multipart command reservation release response loss",
                        source: std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "injected failure before command reservation release",
                        ),
                    }));
                }
                Ok(())
            },
        ));
    let cleanup_deferred = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap();
    assert_eq!(cleanup_deferred.version_id, published.version_id);
    assert!(command_release_response_lost.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "reservation release failure must retain the pending slot as a durable cleanup owner"
    );
    assert_eq!(reservation_ids(), reservations_before_command_release);
    drop(command_release_hook);

    let converged = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .unwrap();
    assert_eq!(converged.version_id, published.version_id);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert!(reservation_ids().is_empty());
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &published,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_command_id_race_drains_winner_and_resnapshots_stale_payload() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut first_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = first_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "mpu-complete-id-race-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut first_map, 1, NodeId::new(1));
    set_route_primary(&mut first_map, 2, NodeId::new(1));

    let mut second_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    set_route_primary(&mut second_map, 1, NodeId::new(1));
    set_route_primary(&mut second_map, 2, NodeId::new(1));

    let first_map = Arc::new(first_map);
    let second_map = Arc::new(second_map);
    let first_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&first_map)).unwrap();
    let second_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&second_map)).unwrap();
    create_test_bucket(&first_cluster, &bucket);
    let (req, expected_segment) =
        seed_streamed_multipart_completion(&first_cluster, &bucket, &key, "completeidrace");

    let winner_payload = b"winner before multipart completion command id";
    let winner_reservation_id =
        crate::SessionId::try_from("8a8a8a8a8a8a8a8a8a8a8a8a8a8a8a8a".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &key,
        winner_generation_id,
        0,
        &[0x8a; 16],
        winner_payload,
    )
    .unwrap();
    let winner_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: winner_reservation_id,
            generation_id: winner_generation_id,
            payload: winner_payload,
            segment_okh: [0x8a; 16],
            written: &winner_written,
        },
    );
    let winner_shard_batch: Vec<(&ShardKey, WriteAck)> = winner_written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect();
    second_cluster
        .register_payload_shard_acks(winner_req.data_pg_id, &winner_shard_batch)
        .unwrap();
    let winner_command = {
        let primary = second_map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
            .unwrap();
        let pg = primary.storage_node().get_pg(2).unwrap();
        second_cluster
            .prepare_commit_direct_put_object_command(
                PgId::new(2),
                &pg,
                &winner_req,
                &winner_written.written_shards,
                crate::VersionId::Null,
                winner_req.bucket_write_reservation.clone(),
            )
            .unwrap()
    };

    let slot_installed = Arc::new(AtomicBool::new(false));
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_command = winner_command.clone();
    let hook_slot_installed = Arc::clone(&slot_installed);
    let hook_guard = first_cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |_node_id, command| {
            let MetadataCommandPayload::AdvanceMultipartCompletionBarrier(advance) =
                command.payload()
            else {
                return Ok(());
            };
            if advance.bucket == hook_bucket && !hook_slot_installed.swap(true, Ordering::SeqCst) {
                let pg_id = PgId::new(2);
                let primary = hook_map
                    .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                    .unwrap();
                let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
                pg.try_insert_pending_metadata_command_slot(
                    primary.node_id().as_u32(),
                    &hook_command,
                    Some(&hook_bucket),
                )
                .unwrap();
            }
            Ok(())
        },
    ));

    let outcome = first_cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();
    drop(hook_guard);

    assert!(slot_installed.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());
    assert_eq!(
        outcome.stale_payload_generation_id(),
        Some(winner_generation_id),
        "completion must resnapshot stale payload after draining the winning object command"
    );
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &first_map,
        &node_ids,
        2,
        &req,
        &expected_segment,
        &outcome,
        2,
    );
    assert_clean_metadata_command_stream(&first_map, &[1, 2]);
}

#[test]
fn multipart_completion_retries_partial_bucket_barrier_command() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "mpu-order-retry-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "orderretrycomplete");

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_bucket = bucket.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::AdvanceMultipartCompletionBarrier(advance)
                    if advance.bucket == hook_bucket
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::Io {
                        context: "injected completed MPU order apply failure",
                        source: std::io::Error::other("injected completed MPU order apply failure"),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .expect("one-shot trailing barrier failure must converge within the request");
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));

    assert!(pending_metadata_command_for_test(&map, PgId::new(1), &bucket).is_none());
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        2,
        &req,
        &expected_segment,
        &outcome,
    );
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(1).unwrap();
        let info = crate::traits::PgMetadataStore::head_bucket_record_raw(&*pg, &bucket).unwrap();
        assert_eq!(
            info.multipart_completion_barrier_sequence, 2,
            "retry reservation must establish a fresh barrier after draining the partial command on node {node_id:?}"
        );
    }
    assert_clean_metadata_command_stream(&map, &[1, 2]);
}

#[test]
fn multipart_completion_partial_exact_retry_retains_witnessed_progress() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "partialprogress");

    let _serial = lock_metadata_command_apply_hook_test();
    let injected = Arc::new(AtomicBool::new(false));
    let injected_for_hook = Arc::clone(&injected);
    let hook_map = Arc::clone(&map);
    let hook_cluster = Arc::clone(&cluster);
    let hook_upload_id = request.upload_id.clone();
    let hook = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            let MetadataCommandPayload::CommitMultipartObject(commit) = command.payload() else {
                return Ok(());
            };
            if commit.upload_id != hook_upload_id
                || node_id != NodeId::new(1)
                || injected_for_hook.swap(true, Ordering::SeqCst)
            {
                return Ok(());
            }

            hook_map
                .node(node_id)
                .unwrap()
                .storage_node()
                .get_pg(command.id().pg_id().get())?
                .apply_metadata_command_and_record(node_id.as_u32(), command)
                .map_err(|error| match error {
                    crate::BucketSnapshotLoadError::Store(error) => error,
                    crate::BucketSnapshotLoadError::Metadata(error) => {
                        panic!("manual primary completion apply failed: {error}")
                    }
                })?;
            hook_cluster
                .release_bucket_write_reservation_proof(&commit.bucket_write_reservation)
                .expect("test should expire admission after witness publication");
            std::thread::sleep(
                crate::cluster::request_ops::METADATA_COMMAND_PUBLICATION_CONFIRM_BUDGET
                    + Duration::from_millis(20),
            );
            Err(StoreError::MetadataCommandLogConflict {
                node_id: node_id.as_u32(),
                pg_id: command.id().pg_id().get(),
                cluster_epoch: command.id().cluster_epoch(),
                log_index: command.id().log_index().get(),
            })
        },
    ));

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect("partial exact retry must retain witnessed progress after reservation expiry");
    drop(hook);

    assert!(injected.load(Ordering::SeqCst));
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_adopts_marker_only_pending_command_after_reservation_expires() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let owner = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&owner, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&owner, &bucket, &key, "markeronlytakeover");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &owner, pg_id, &request, 42_000);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    primary
        .storage_node()
        .get_pg(object_pg)
        .unwrap()
        .mark_pending_metadata_command_publication_started(primary.node_id().as_u32(), &command)
        .unwrap();
    let proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };
    let bucket_pg_id = PgId::new(owner.bucket_metadata_pg_id(&bucket));
    map.metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
        .unwrap()
        .storage_node()
        .get_pg(bucket_pg_id.get())
        .unwrap()
        .test_set_bucket_write_reservation_lease_deadline(
            &proof.reservation_id,
            crate::clock::current_time_millis().saturating_sub(1),
        )
        .unwrap();
    for node_id in node_ids {
        assert!(map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap()
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
    }

    let takeover = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let outcome = takeover
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect("takeover must reconstruct the marker before reservation admission");

    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_reissues_unmarked_pending_command_after_reservation_expires() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let owner = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&owner, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&owner, &bucket, &key, "unmarkedtakeover");
    let pg_id = PgId::new(object_pg);
    let (mut command, _) =
        pending_multipart_completion_command_for_test(&map, &owner, pg_id, &request, 42_500);
    let expired_lease_deadline = crate::clock::current_time_millis().saturating_sub(1);
    let mut payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
        unreachable!("test command changed payload kind");
    };
    commit.bucket_write_reservation.lease_deadline = expired_lease_deadline;
    command = MetadataCommandEnvelope::new(command.id(), payload);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };
    let bucket_pg_id = PgId::new(owner.bucket_metadata_pg_id(&bucket));
    map.metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
        .unwrap()
        .storage_node()
        .get_pg(bucket_pg_id.get())
        .unwrap()
        .test_set_bucket_write_reservation_lease_deadline(
            &proof.reservation_id,
            expired_lease_deadline,
        )
        .unwrap();
    for node_id in node_ids {
        assert!(map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap()
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
    }

    let takeover = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let outcome = takeover
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect("takeover must reissue an unmarked command under its fresh reservation");

    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_takeover_resolves_post_commit_replacement_failure() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "postcommitreplace");
    let pg_id = PgId::new(object_pg);
    let (mut command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_625);
    let expired_lease_deadline = crate::clock::current_time_millis().saturating_sub(1);
    let mut payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
        unreachable!("test command changed payload kind");
    };
    commit.bucket_write_reservation.lease_deadline = expired_lease_deadline;
    command = MetadataCommandEnvelope::new(command.id(), payload);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let original_proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };
    let bucket_pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    map.metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
        .unwrap()
        .storage_node()
        .get_pg(bucket_pg_id.get())
        .unwrap()
        .test_set_bucket_write_reservation_lease_deadline(
            &original_proof.reservation_id,
            expired_lease_deadline,
        )
        .unwrap();
    map.node(NodeId::new(1))
        .unwrap()
        .storage_node()
        .get_pg(object_pg)
        .unwrap()
        .fail_next_pending_slot_replace_after_commit();

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect("takeover must inspect and adopt a replacement committed before error response");

    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_takeover_lock_wait_uses_caller_deadline() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "takeoverlocktimeout");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_750);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);

    let reached = Arc::new(AtomicBool::new(false));
    let reached_for_hook = Arc::clone(&reached);
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let release_rx_for_hook = Arc::clone(&release_rx);
    let hook = cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
        move |event, _proof| {
            if event
                == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::ExactPending
                && !reached_for_hook.swap(true, Ordering::SeqCst)
            {
                arrived_tx.send(()).unwrap();
                release_rx_for_hook.lock().unwrap().recv().unwrap();
            }
            false
        },
    ));

    let cluster_for_takeover = Arc::clone(&cluster);
    let request_for_takeover = request.clone();
    let takeover = std::thread::spawn(move || {
        cluster_for_takeover.complete_multipart_upload_commit_serialized(request_for_takeover)
    });
    if arrived_rx.recv_timeout(Duration::from_secs(2)).is_err() {
        let _ = release_tx.send(());
        let _ = takeover.join();
        panic!("takeover did not reach exact-pending preparation");
    }
    let bucket_pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    let bucket_primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
        .unwrap()
        .storage_node();
    let held_bucket_pg = bucket_primary.get_pg(bucket_pg_id.get()).unwrap();
    release_tx.send(()).unwrap();
    std::thread::sleep(
        crate::cluster::request_ops::METADATA_COMMAND_PUBLICATION_CONFIRM_BUDGET
            + Duration::from_millis(50),
    );
    drop(held_bucket_pg);

    let outcome = takeover
        .join()
        .unwrap()
        .expect("takeover must retain the caller deadline while the bucket PG is held");
    drop(hook);
    assert!(reached.load(Ordering::SeqCst));
    assert_streamed_multipart_completion_on_acting_nodes(
        &map,
        &node_ids,
        object_pg,
        &request,
        &expected_segment,
        &outcome,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

fn assert_multipart_completion_expired_caller_budget_does_not_reissue_adopted_command(
    expire_original_reservation: bool,
    expiry_event: crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent,
) {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "expiredtakeoverbudget");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_812);
    let expired_lease_deadline = crate::clock::current_time_millis().saturating_sub(1);
    let command = if expire_original_reservation {
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
            unreachable!("test command changed payload kind");
        };
        commit.bucket_write_reservation.lease_deadline = expired_lease_deadline;
        MetadataCommandEnvelope::new(command.id(), payload)
    } else {
        command
    };
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let original_proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };
    let bucket_pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    if expire_original_reservation {
        map.metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
            .unwrap()
            .storage_node()
            .get_pg(bucket_pg_id.get())
            .unwrap()
            .test_set_bucket_write_reservation_lease_deadline(
                &original_proof.reservation_id,
                expired_lease_deadline,
            )
            .unwrap();
    }

    let expired = Arc::new(AtomicBool::new(false));
    let expired_for_hook = Arc::clone(&expired);
    let hook = cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
        move |event, _proof| {
            event == expiry_event && !expired_for_hook.swap(true, Ordering::SeqCst)
        },
    ));

    let error = cluster
        .complete_multipart_upload_commit_serialized(request)
        .expect_err("expired caller budget must not install a replacement command");
    drop(hook);
    assert!(expired.load(Ordering::SeqCst));
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Store(ref source)
            if source.operation_failure_class()
                == crate::StoreOperationFailureClass::RetryableConvergence
    ));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
    }
    let reservations = crate::PgMetadataStore::durable_bucket_write_reservations(
        &*map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
            .unwrap()
            .storage_node()
            .get_pg(bucket_pg_id.get())
            .unwrap(),
        &bucket,
    )
    .unwrap();
    assert!(reservations.is_empty());
}

#[test]
fn multipart_completion_expired_caller_budget_abandons_valid_adopted_command() {
    assert_multipart_completion_expired_caller_budget_does_not_reissue_adopted_command(
        false,
        crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::AfterAuxiliaryRelease,
    );
}

#[test]
fn multipart_completion_expired_caller_budget_does_not_reissue_adopted_command() {
    assert_multipart_completion_expired_caller_budget_does_not_reissue_adopted_command(
        true,
        crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::ExactPending,
    );
}

#[test]
fn multipart_completion_inconclusive_post_budget_probe_does_not_publish() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "inconclusivepostbudget");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_813);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let original_proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };

    let pg_lock = map.runtime_state().metadata_command_pg_lock(pg_id);
    let (start_tx, start_rx) = std::sync::mpsc::sync_channel(1);
    let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let holder = std::thread::spawn(move || {
        start_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("auxiliary cleanup must start the PG-lock holder");
        let _pg_guard = pg_lock.lock();
        locked_tx.send(()).unwrap();
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("test must release the metadata-command PG lock");
    });
    let expired = Arc::new(AtomicBool::new(false));
    let expired_for_hook = Arc::clone(&expired);
    let locked_rx = Arc::new(Mutex::new(locked_rx));
    let locked_rx_for_hook = Arc::clone(&locked_rx);
    let hook = cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
        move |event, _proof| {
            if event
                == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::AfterAuxiliaryRelease
                && !expired_for_hook.swap(true, Ordering::SeqCst)
            {
                start_tx.send(()).unwrap();
                locked_rx_for_hook
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .recv_timeout(Duration::from_secs(5))
                    .expect("metadata-command PG lock must be held before budget expiry");
                return true;
            }
            false
        },
    ));

    let result = cluster.complete_multipart_upload_commit_serialized(request);
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    drop(hook);
    assert!(expired.load(Ordering::SeqCst));
    assert!(matches!(
        result,
        Err(crate::ObjectPgActionError::Store(
            StoreError::MetadataCommandIrrevocableConvergencePending {
                pg_id: error_pg_id,
                log_index,
                ..
            }
        )) if error_pg_id == object_pg && log_index == command.id().log_index().get()
    ));
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone())
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(pg
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
    }
    let bucket_pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    let reservations = crate::PgMetadataStore::durable_bucket_write_reservations(
        &*map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
            .unwrap()
            .storage_node()
            .get_pg(bucket_pg_id.get())
            .unwrap(),
        &bucket,
    )
    .unwrap();
    assert!(reservations
        .iter()
        .any(|record| record.reservation_id == original_proof.reservation_id));
}

#[test]
fn multipart_completion_inconclusive_probe_preserves_uncertainty_before_budget_expiry() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "inconclusiveprebudget");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_815);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    primary
        .storage_node()
        .get_pg(object_pg)
        .unwrap()
        .mark_pending_metadata_command_publication_started(primary.node_id().as_u32(), &command)
        .unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let apply_command_id = command.id();
    let apply_hook = cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(
        move |attempted_command| {
            if attempted_command.id() == apply_command_id {
                attempts_for_hook.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::RouteMapExpired {
                    cluster_epoch: ClusterEpoch::INITIAL,
                    valid_until_ms: 0,
                    now_ms: 1,
                });
            }
            Ok(())
        },
    ));
    let pg_lock = map.runtime_state().metadata_command_pg_lock(pg_id);
    let pg_guard = pg_lock.lock();

    let result = cluster.complete_multipart_upload_commit_serialized(request);

    drop(pg_guard);
    drop(apply_hook);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(
        result,
        Err(crate::ObjectPgActionError::Store(
            StoreError::MetadataCommandIrrevocableConvergencePending {
                pg_id: error_pg_id,
                log_index,
                ..
            }
        )) if error_pg_id == object_pg && log_index == command.id().log_index().get()
    ));
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone())
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(pg
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
    }
}

#[test]
fn multipart_completion_deadline_crossing_preserves_raw_log_conflict() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "deadlineconflict");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_816);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);

    let pg_lock = map.runtime_state().metadata_command_pg_lock(pg_id);
    let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let holder = std::thread::spawn(move || {
        let _pg_guard = pg_lock.lock();
        locked_tx.send(()).unwrap();
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("test must release the metadata-command PG lock");
    });
    locked_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("metadata-command PG lock must hide the initial publication probe");

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let apply_command_id = command.id();
    let apply_hook = cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(
        move |attempted_command| {
            if attempted_command.id() != apply_command_id {
                return Ok(());
            }
            attempts_for_hook.fetch_add(1, Ordering::SeqCst);
            Err(StoreError::MetadataCommandLogConflict {
                node_id: NodeId::new(0).as_u32(),
                pg_id: apply_command_id.pg_id().get(),
                cluster_epoch: apply_command_id.cluster_epoch(),
                log_index: apply_command_id.log_index().get(),
            })
        },
    ));
    let expired = Arc::new(AtomicBool::new(false));
    let expired_for_hook = Arc::clone(&expired);
    let expiry_hook = cluster
        .test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
            move |event, _proof| {
                event
                    == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::AfterApplyFailure
                    && !expired_for_hook.swap(true, Ordering::SeqCst)
            },
        ));

    let result = cluster.complete_multipart_upload_commit_serialized(request);

    release_tx.send(()).unwrap();
    drop(expiry_hook);
    drop(apply_hook);
    holder.join().unwrap();
    assert!(expired.load(Ordering::SeqCst));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    match &result {
        Err(crate::ObjectPgActionError::Store(StoreError::MetadataCommandLogConflict {
            pg_id: error_pg_id,
            cluster_epoch,
            log_index,
            ..
        })) if *error_pg_id == object_pg
            && *cluster_epoch == command.id().cluster_epoch()
            && *log_index == command.id().log_index().get() => {}
        Err(crate::ObjectPgActionError::Store(error)) => {
            panic!("deadline-crossing raw conflict became {error:?}")
        }
        other => panic!("deadline-crossing raw conflict became {other:?}"),
    }
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone())
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(pg
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
    }
}

#[test]
fn multipart_completion_preserves_publication_marker_across_apply_failure() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "markerapplyfailure");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_814);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    primary
        .storage_node()
        .get_pg(object_pg)
        .unwrap()
        .mark_pending_metadata_command_publication_started(primary.node_id().as_u32(), &command)
        .unwrap();

    let expired = Arc::new(AtomicBool::new(false));
    let expired_for_hook = Arc::clone(&expired);
    let expiry_hook = cluster
        .test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
            move |event, _proof| {
                event
                    == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::ExactPending
                    && !expired_for_hook.swap(true, Ordering::SeqCst)
            },
        ));
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let apply_command_id = command.id();
    let apply_hook = cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(
        move |attempted_command| {
            if attempted_command.id() == apply_command_id {
                attempts_for_hook.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::RouteMapExpired {
                    cluster_epoch: ClusterEpoch::INITIAL,
                    valid_until_ms: 0,
                    now_ms: 1,
                });
            }
            Ok(())
        },
    ));

    let result = cluster.complete_multipart_upload_commit_serialized(request);
    drop(apply_hook);
    drop(expiry_hook);
    assert!(expired.load(Ordering::SeqCst));
    assert!(attempts.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        result,
        Err(crate::ObjectPgActionError::Store(
            StoreError::MetadataCommandIrrevocableConvergencePending {
                pg_id: error_pg_id,
                log_index,
                ..
            }
        )) if error_pg_id == object_pg && log_index == command.id().log_index().get()
    ));
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone())
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(pg
            .applied_metadata_command_log_entry_hashes(node_id.as_u32(), &command)
            .unwrap()
            .is_none());
        assert!(crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).is_err());
    }
}

#[test]
fn multipart_completion_missing_takeover_reissue_releases_fresh_reservation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "missingreissue");
    let pg_id = PgId::new(object_pg);
    let (mut command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 42_875);
    let expired_lease_deadline = crate::clock::current_time_millis().saturating_sub(1);
    let mut payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
        unreachable!("test command changed payload kind");
    };
    commit.bucket_write_reservation.lease_deadline = expired_lease_deadline;
    command = MetadataCommandEnvelope::new(command.id(), payload);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let original_proof = match command.payload() {
        MetadataCommandPayload::CommitMultipartObject(commit) => {
            commit.bucket_write_reservation.clone()
        }
        _ => unreachable!("test command changed payload kind"),
    };
    let bucket_pg_id = PgId::new(cluster.bucket_metadata_pg_id(&bucket));
    map.metadata_pg_primary_node(ClusterEpoch::INITIAL, bucket_pg_id)
        .unwrap()
        .storage_node()
        .get_pg(bucket_pg_id.get())
        .unwrap()
        .test_set_bucket_write_reservation_lease_deadline(
            &original_proof.reservation_id,
            expired_lease_deadline,
        )
        .unwrap();

    let cleared = Arc::new(AtomicBool::new(false));
    let cleared_for_hook = Arc::clone(&cleared);
    let map_for_hook = Arc::clone(&map);
    let hook = cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
        move |event, _proof| {
            if event
                == crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::ExactPending
                && !cleared_for_hook.swap(true, Ordering::SeqCst)
            {
                clear_pending_metadata_command_for_node_for_test(
                    &map_for_hook,
                    NodeId::new(1),
                    pg_id,
                );
            }
            false
        },
    ));

    let error = cluster
        .complete_multipart_upload_commit_serialized(request)
        .expect_err("missing takeover reissue must fail without retaining the fresh proof");
    drop(hook);
    assert!(cleared.load(Ordering::SeqCst));
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Store(StoreError::MetadataCommandContention { .. })
    ));
    assert_bucket_write_reservations_released(&map, &bucket);
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
}

#[test]
fn multipart_completion_exact_probes_honor_the_apply_attempt_deadline() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (request, _) = seed_streamed_multipart_completion(&cluster, &bucket, &key, "boundedprobe");
    let pg_id = PgId::new(object_pg);
    let (command, _) =
        pending_multipart_completion_command_for_test(&map, &cluster, pg_id, &request, 43_000);
    let deadline = Instant::now();

    let exact_error = cluster
        .metadata_command_is_applied_on_all_acting_nodes_until(pg_id, &command, deadline)
        .expect_err("expired exact-state probe must not start a fresh RPC deadline");
    assert!(matches!(
        exact_error,
        crate::BucketSnapshotLoadError::Store(ref error)
            if error.operation_failure_class()
                == crate::StoreOperationFailureClass::RetryableConvergence
    ));

    let source = crate::BucketSnapshotLoadError::Store(StoreError::MetadataCommandLogConflict {
        node_id: NodeId::new(1).as_u32(),
        pg_id: pg_id.get(),
        cluster_epoch: command.id().cluster_epoch(),
        log_index: command.id().log_index().get(),
    });
    let partial_error = cluster
        .retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes_until(
            pg_id, &command, 1, &source, deadline,
        )
        .expect_err("expired partial-state probe must share the exact attempt deadline");
    assert!(matches!(
        partial_error,
        crate::BucketSnapshotLoadError::Store(ref error)
            if error.operation_failure_class()
                == crate::StoreOperationFailureClass::RetryableConvergence
    ));
}

#[test]
fn multipart_completion_no_such_upload_survives_missing_auxiliary_reservation() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);
    let (request, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "missingcleanup");

    let upload_removed = Arc::new(AtomicBool::new(false));
    let cleanup_reached = Arc::new(AtomicBool::new(false));
    let upload_removed_for_hook = Arc::clone(&upload_removed);
    let cleanup_reached_for_hook = Arc::clone(&cleanup_reached);
    let hook_map = Arc::clone(&map);
    let hook_cluster = Arc::clone(&cluster);
    let hook_upload_id = request.upload_id.clone();
    let hook = cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
        move |event, proof| {
            match event {
                crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::BeforeCommandBuild
                    if !upload_removed_for_hook.swap(true, Ordering::SeqCst) =>
                {
                    for node_id in node_ids {
                        let pg = hook_map
                            .node(node_id)
                            .unwrap()
                            .storage_node()
                            .get_pg(object_pg)
                            .unwrap();
                        crate::PgMetadataStore::delete_multipart_upload(&*pg, &hook_upload_id)
                            .unwrap();
                        pg.refresh_metadata_command_state_digest().unwrap();
                    }
                }
                crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::NoSuchUploadCleanup
                    if !cleanup_reached_for_hook.swap(true, Ordering::SeqCst) =>
                {
                    hook_cluster
                        .release_bucket_write_reservation_proof(proof)
                        .expect("test should remove the auxiliary reservation before cleanup");
                }
                _ => {}
            }
            false
        },
    ));

    let error = cluster
        .complete_multipart_upload_commit_serialized(request.clone())
        .expect_err("removed upload must remain NoSuchUpload despite cleanup response loss");
    drop(hook);

    assert!(upload_removed.load(Ordering::SeqCst));
    assert!(cleanup_reached.load(Ordering::SeqCst));
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { upload_id })
            if upload_id == request.upload_id.as_str()
    ));
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_barrier_command_id_race_drains_winner_and_retries() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "mpu-order-command-id-race-");
    set_route_primary(&mut map, 1, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let contender = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let hook_once = Arc::new(AtomicBool::new(true));
    let hook_once_for_closure = Arc::clone(&hook_once);
    let _hook_guard = cluster.test_install_before_multipart_completion_barrier_command_id_hook(
        Arc::new(move || {
            if !hook_once_for_closure.swap(false, Ordering::SeqCst) {
                return;
            }
            let pg_id = PgId::new(1);
            let command = MetadataCommandEnvelope::new(
                contender.next_metadata_command_id(pg_id).unwrap(),
                MetadataCommandPayload::AdvanceMultipartCompletionBarrier(
                    AdvanceMultipartCompletionBarrierCommand {
                        bucket: hook_bucket.clone(),
                        barrier_sequence: 1,
                    },
                ),
            );
            insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &command);
        }),
    );

    let barrier_sequence = cluster
        .test_establish_multipart_completion_barrier(&bucket)
        .unwrap();

    assert!(!hook_once.load(Ordering::SeqCst));
    assert_eq!(barrier_sequence, 2);
    assert!(pending_metadata_command_for_test(&map, PgId::new(1), &bucket).is_none());
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(1).unwrap();
        let info = crate::traits::PgMetadataStore::head_bucket_record_raw(&*pg, &bucket).unwrap();
        assert_eq!(info.multipart_completion_barrier_sequence, 2);
    }
    assert_clean_metadata_command_stream(&map, &[1]);
}

#[test]
fn multipart_completion_barrier_drain_crossing_deadline_is_prepublication_exhaustion() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "mpu-order-drain-deadline-");
    set_route_primary(&mut map, 1, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let contender = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let install_once = Arc::new(AtomicBool::new(true));
    let install_once_for_hook = Arc::clone(&install_once);
    let _command_id_hook = cluster
        .test_install_before_multipart_completion_barrier_command_id_hook(Arc::new(move || {
            if !install_once_for_hook.swap(false, Ordering::SeqCst) {
                return;
            }
            let pg_id = PgId::new(1);
            let command = MetadataCommandEnvelope::new(
                contender.next_metadata_command_id(pg_id).unwrap(),
                MetadataCommandPayload::AdvanceMultipartCompletionBarrier(
                    AdvanceMultipartCompletionBarrierCommand {
                        bucket: hook_bucket.clone(),
                        barrier_sequence: 1,
                    },
                ),
            );
            insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &command);
        }));
    let drained = Arc::new(AtomicUsize::new(0));
    let drained_for_hook = Arc::clone(&drained);
    let _drained_hook =
        cluster.test_install_multipart_completion_barrier_drained_hook(Arc::new(move || {
            drained_for_hook.fetch_add(1, Ordering::SeqCst);
            true
        }));

    let error = cluster
        .test_establish_multipart_completion_barrier(&bucket)
        .unwrap_err();

    assert!(matches!(
        error,
        crate::ObjectPgActionError::MultipartPrepublicationBarrierExhausted
    ));
    assert!(!install_once.load(Ordering::SeqCst));
    assert_eq!(drained.load(Ordering::SeqCst), 1);
    assert!(pending_metadata_command_for_test(&map, PgId::new(1), &bucket).is_none());
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(1).unwrap();
        let info = crate::traits::PgMetadataStore::head_bucket_record_raw(&*pg, &bucket).unwrap();
        assert_eq!(info.multipart_completion_barrier_sequence, 1);
    }
    assert_clean_metadata_command_stream(&map, &[1]);
}

#[test]
fn multipart_completion_barrier_boundary_maps_generic_contention() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "mpu-order-contention-boundary-");
    set_route_primary(&mut map, 1, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let error = cluster
        .test_establish_multipart_completion_barrier_with_route_error(
            &bucket,
            crate::StoreError::MetadataCommandContention {
                context: "injected multipart prepublication contention",
            },
        )
        .unwrap_err();

    assert!(matches!(
        error,
        crate::ObjectPgActionError::MultipartPrepublicationBarrierExhausted
    ));
    assert!(pending_metadata_command_for_test(&map, PgId::new(1), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(1).unwrap();
        let info = crate::traits::PgMetadataStore::head_bucket_record_raw(&*pg, &bucket).unwrap();
        assert_eq!(info.multipart_completion_barrier_sequence, 0);
    }
    assert_clean_metadata_command_stream(&map, &[1]);
}

#[test]
fn multipart_completion_drains_matching_pending_completion() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "samecomplete");
    let pg_id = PgId::new(object_pg);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let last_modified_millis = 987_657;
    let (pending_completion, write_sequence) = pending_multipart_completion_command_for_test(
        &map,
        &cluster,
        pg_id,
        &req,
        last_modified_millis,
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending_completion);

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();

    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_tags, req.tags);
    assert_eq!(outcome.live_size, req.size);
    assert_eq!(outcome.live_last_modified, last_modified_millis);
    assert!(outcome.stale_payload_generation_id().is_none());
    expected_segment.version_id = crate::VersionId::Null.to_u64();
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
        write_sequence,
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &req.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    for node_id in node_ids {
        let bucket_pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(bucket_pg_id)
            .unwrap();
        let info =
            crate::traits::PgMetadataStore::head_bucket_record_raw(&*bucket_pg, &bucket).unwrap();
        assert_eq!(
            info.multipart_completion_barrier_sequence, 0,
            "manually injected matching completion must not allocate a barrier on node {node_id:?}"
        );
    }
    assert_clean_metadata_command_stream(&map, &[bucket_pg_id, object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_pending_install_conflict_with_matching_completion_returns_success() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "racecomplete");
    let pg_id = PgId::new(object_pg);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let last_modified_millis = 987_659;
    let (pending_completion, write_sequence) = pending_multipart_completion_command_for_test(
        &map,
        &cluster,
        pg_id,
        &req,
        last_modified_millis,
    );

    let hook_runs = Arc::new(AtomicUsize::new(0));
    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let hook_command_template = pending_completion.clone();
    let hook_runs_for_closure = Arc::clone(&hook_runs);
    let _hook_guard =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            // The admitted completion now fences both the bucket-PG barrier
            // and final object-PG install. Inject the matching contender only
            // at the latter boundary.
            if hook_runs_for_closure.fetch_add(1, Ordering::SeqCst) != 1 {
                return;
            }
            let payload = hook_command_template.payload().clone();
            let hook_command = MetadataCommandEnvelope::new(hook_command_template.id(), payload);
            insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &hook_command);
        }));

    let contender_transition_observed = Arc::new(AtomicBool::new(false));
    let contender_transition_observed_for_hook = Arc::clone(&contender_transition_observed);
    let _contender_budget_hook =
        cluster.test_install_multipart_completion_auxiliary_reservation_hook(Arc::new(
            move |event, _proof| {
                if event
                    != crate::cluster::request_ops::MultipartCompletionAuxiliaryReservationTestEvent::MatchingContender
                    || contender_transition_observed_for_hook.swap(true, Ordering::SeqCst)
                {
                    return false;
                }
                false
            },
        ));

    let outcome = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap();

    assert!(hook_runs.load(Ordering::SeqCst) >= 2);
    assert!(contender_transition_observed.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_tags, req.tags);
    assert_eq!(outcome.live_size, req.size);
    assert_eq!(outcome.live_last_modified, last_modified_millis);
    assert!(outcome.stale_payload_generation_id().is_none());
    expected_segment.version_id = crate::VersionId::Null.to_u64();
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
        write_sequence,
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &req.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    assert_clean_metadata_command_stream(&map, &[bucket_pg_id, object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn multipart_completion_drains_other_upload_same_key_and_resnapshots_stale_payload() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (first_req, first_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "firstsamekey");
    let (second_req, mut second_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "secondsamekey");
    assert_ne!(first_req.upload_id, second_req.upload_id);
    assert_ne!(first_req.generation_id, second_req.generation_id);
    let pg_id = PgId::new(object_pg);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let first_last_modified_millis = 987_658;
    let (pending_first_completion, _first_write_sequence) =
        pending_multipart_completion_command_for_test(
            &map,
            &cluster,
            pg_id,
            &first_req,
            first_last_modified_millis,
        );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending_first_completion);

    let second_outcome = cluster
        .complete_multipart_upload_commit_serialized(second_req.clone())
        .unwrap();

    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert_eq!(
        second_outcome.stale_payload_generation_id(),
        Some(first_req.generation_id),
        "second completion should reclaim the first completed upload payload, got {:?}",
        second_outcome.stale_payload_generation_id()
    );
    second_segment.version_id = crate::VersionId::Null.to_u64();
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let object_pg_store = node.get_pg(object_pg).unwrap();
        let stored =
            crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key).unwrap();
        let live = stored.as_live().unwrap();
        assert_eq!(live.generation_id, second_req.generation_id);
        assert_eq!(live.version_id, second_outcome.version_id);
        assert_eq!(live.size, second_req.size);
        assert_eq!(live.last_modified, second_outcome.live_last_modified);
        assert_eq!(
            crate::PgMetadataStore::get_object_parts(
                &*object_pg_store,
                &bucket,
                &key,
                second_outcome.version_id
            )
            .unwrap(),
            crate::node_client::complete_multipart_expected_object_parts(
                &second_req,
                second_outcome.version_id,
                node.pg_topology(),
            )
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part_segments(
                &*object_pg_store,
                &bucket,
                &key,
                second_outcome.version_id,
                second_segment.part_number,
            )
            .unwrap(),
            vec![second_segment.clone()]
        );
        assert!(crate::PgMetadataStore::payload_reclaim_exists(
            &*object_pg_store,
            &bucket,
            &key,
            first_req.generation_id
        )
        .unwrap());
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*object_pg_store,
                &first_req.upload_id
            )
            .unwrap(),
            Vec::<crate::MultipartPartSegmentRecord>::new(),
            "first completed upload staging rows should be removed on node {node_id:?}"
        );
        let bucket_pg_store = node.get_pg(bucket_pg_id).unwrap();
        let info =
            crate::traits::PgMetadataStore::head_bucket_record_raw(&*bucket_pg_store, &bucket)
                .unwrap();
        assert_eq!(
            info.multipart_completion_barrier_sequence, 1,
            "only the non-injected completion should allocate a barrier on node {node_id:?}"
        );
    }
    let first_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(b"streamed completion", 1, 0);
    let mut first_readback = Vec::new();
    cluster
        .read_segment_payload_stored_bytes_into(
            encrypted_test_multipart_part_segment_read_request(&first_segment, &first_encrypted),
            &mut first_readback,
        )
        .unwrap();
    assert_eq!(first_readback, first_encrypted.storage_bytes);
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &first_req.upload_id,
        TerminalMultipartOutcome::SupersededCompletion,
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &second_req.upload_id,
        TerminalMultipartOutcome::Completed,
    );
    assert_clean_metadata_command_stream(&map, &[bucket_pg_id, object_pg]);
}

#[test]
fn multipart_completion_drains_pending_abort_before_completing() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, uploaded_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "abortwinscomplete");

    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(cluster
            .test_payload_shard_file_exists(
                uploaded_segment.data_pg_id,
                ec_shape,
                &uploaded_segment.segment_okh,
                uploaded_segment.segment_vid,
                shard_index,
            )
            .unwrap());
    }

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = req.upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::AbortMultipartUpload(abort)
                    if abort.upload_id == hook_upload_id
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected multipart abort before completion failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    assert!(matches!(
        cluster.abort_multipart_upload(&bucket, &key, &req.upload_id),
        Err(crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery)
    ));
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial abort must remain pending for completion to drain"
    );

    let err = cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Metadata(crate::MetadataError::NoSuchUpload { .. })
        ),
        "completion should observe the pending abort as the terminal upload outcome, got {err:?}"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &req.upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    uploaded_segment.data_pg_id,
                    ec_shape,
                    &uploaded_segment.segment_okh,
                    uploaded_segment.segment_vid,
                    shard_index,
                )
                .unwrap(),
            "completion draining abort should delete uploaded part shard {shard_index}"
        );
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &req.upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}
