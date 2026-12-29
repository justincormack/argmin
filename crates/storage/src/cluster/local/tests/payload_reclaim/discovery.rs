// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn durable_reclaim_discovery_passes_deferred_and_leased_roots_after_restart() {
    for leased in [false, true] {
        let tmp = test_util::tempdir();
        let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
        let pg_ids = [0, 1, 2, 3];
        let ec = EcShape { k: 2, m: 1 };
        let bucket = BucketName::try_from("bucket").unwrap();
        let (first, second) = {
            let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap());
            let topology = map
                .node(NodeId::new(0))
                .unwrap()
                .storage_node()
                .pg_topology();
            let first_key = key_for_object_pg(topology, &bucket, 1, "a-deferred-");
            let second_key = key_for_object_pg(topology, &bucket, 1, "z-ready-");
            assert!(first_key < second_key);
            assert_eq!(topology.object_pg_for(&bucket, &first_key), 1);
            assert_eq!(topology.object_pg_for(&bucket, &second_key), 1);
            let cluster = StorageCluster::from_static_local_map(map).unwrap();
            let first = write_committed_direct_segment_for_with_okh(
                &cluster,
                &bucket,
                &first_key,
                [0x81; 16],
                b"protected first payload",
            );
            let second = write_committed_direct_segment_for_with_okh(
                &cluster,
                &bucket,
                &second_key,
                [0x82; 16],
                b"independent second payload",
            );
            for key in [&first_key, &second_key] {
                cluster
                    .delete_current_object_if(&bucket, key, |_| Ok::<(), ()>(()))
                    .unwrap()
                    .unwrap();
            }
            ((first_key, first), (second_key, second))
        };
        // Reopen, rather than relying on the deletion-generated queue hints.
        let cluster = StorageCluster::from_static_local_map(Arc::new(
            LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap(),
        ))
        .unwrap();
        assert!(cluster.try_take_reclaim_work().is_none());
        let first_root = (bucket.clone(), first.0.clone(), first.1.generation_id);
        let second_root = (bucket.clone(), second.0.clone(), second.1.generation_id);
        let lease = leased.then(|| {
            cluster
                .acquire_object_payload_lease(&bucket, &first.0, first.1.generation_id)
                .unwrap()
        });
        let excluded = if leased {
            HashSet::new()
        } else {
            HashSet::from([first_root.clone()])
        };
        let scan = |excluded: &HashSet<_>| {
            let batch = cluster.enqueue_durable_reclaim_work_batch_excluding(
                None,
                pg_ids.len(),
                excluded,
                &HashSet::new(),
                &HashSet::new(),
            );
            assert_eq!(batch.outcome, crate::DurableReclaimScanOutcome::Complete);
            assert_eq!(batch.next_pg_id, None);
            assert!(batch.retry_pass_required);
        };
        let take_payload = || loop {
            match cluster.try_take_reclaim_work() {
                Some(ReclaimWorkItem::BucketDelete(root)) => {
                    // Successful reclaim also wakes bucket finalization. This
                    // fixture keeps the bucket live; consume only its wake hint.
                    assert_eq!(root.bucket, bucket);
                    assert_eq!(root.bucket_incarnation_generation, 1);
                    cluster.finish_bucket_delete_finalize_work(&root);
                }
                work => break work,
            }
        };
        scan(&excluded);
        assert!(take_payload().is_none(), "first root must remain deferred");
        scan(&excluded);
        assert_eq!(
            take_payload(),
            Some(ReclaimWorkItem::ObjectPayload(second_root.clone()))
        );
        assert!(cluster
            .reclaim_object_payload_if_unleased(&bucket, &second.0, second.1.generation_id)
            .unwrap());
        cluster.finish_object_payload_reclaim_work(&bucket, &second.0, second.1.generation_id);
        assert!(!cluster
            .payload_reclaim_exists(&bucket, &second.0, second.1.generation_id)
            .unwrap());
        assert!(cluster
            .payload_reclaim_exists(&bucket, &first.0, first.1.generation_id)
            .unwrap());
        let mut stored = Vec::new();
        cluster
            .read_segment_payload_stored_bytes_into(
                crate::SegmentStoredBytesRequest {
                    data_pg_id: first.1.written.data_pg_id,
                    segment_okh: first.1.segment_okh,
                    segment_vid: first.1.generation_id,
                    stored_size: first.1.encrypted.storage_bytes.len(),
                    segment_crc64: first.1.encrypted.storage_crc64,
                    ec,
                },
                &mut stored,
            )
            .unwrap();
        assert_eq!(stored, first.1.encrypted.storage_bytes);

        drop(lease);
        scan(&HashSet::new());
        assert_eq!(
            take_payload(),
            Some(ReclaimWorkItem::ObjectPayload(first_root))
        );
        assert!(cluster
            .reclaim_object_payload_if_unleased(&bucket, &first.0, first.1.generation_id)
            .unwrap());
        cluster.finish_object_payload_reclaim_work(&bucket, &first.0, first.1.generation_id);
        let clean = cluster.enqueue_durable_reclaim_work_batch_excluding(
            None,
            pg_ids.len(),
            &HashSet::new(),
            &HashSet::new(),
            &HashSet::new(),
        );
        assert!(!clean.retry_pass_required);
        assert!(take_payload().is_none());
    }
}

#[test]
fn reclaim_refills_a_backlogged_pg_one_root_at_a_time() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &[NodeId::new(0)], &[0], EcShape { k: 1, m: 0 }).unwrap(),
    );
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = BucketName::try_from("bucket").unwrap();
    let pg = PgId::new(0);
    let runtime = map.runtime_state();
    let hooks = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&hooks);
    let _apply =
        cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(move |command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::DeleteObjectPayloadReclaim(_)
                    | MetadataCommandPayload::DeleteObjectVersion(_)
                    | MetadataCommandPayload::CommitDirectPutObject(_)
                    | MetadataCommandPayload::ReserveObjectGeneration(_)
            ) {
                let queues = runtime.fresh_command_queues.lock().unwrap();
                assert!(
                    queues[&pg].try_lock().is_none(),
                    "publication lost its turn"
                );
                observed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }));
    let mut roots = HashSet::new();
    for i in 1..=5 {
        let key = ObjectKey::try_from(format!("reclaim-{i}")).unwrap();
        let committed = write_committed_direct_segment_for_with_okh(
            &cluster, &bucket, &key, [i; 16], b"refill",
        );
        cluster
            .delete_current_object_if(&bucket, &key, |_| Ok::<(), ()>(()))
            .unwrap()
            .unwrap();
        roots.insert((bucket.clone(), key, committed.generation_id));
    }
    let runtime = map.runtime_state();
    let queue = runtime.fresh_command_queues.lock().unwrap()[&pg].clone();
    let probe = Arc::clone(&queue);
    let checked = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&checked);
    map.node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(0)
        .unwrap()
        .test_after_pending_slot_row_read(move || {
            assert!(
                probe.try_lock().is_none(),
                "reclaim must share fresh admission"
            );
            seen.store(true, Ordering::SeqCst);
        });
    let _claim = cluster.test_install_after_reclaim_claim_acquired_hook(Arc::new(move || {
        assert!(
            queue.try_lock().is_some(),
            "release the turn before shard deletion"
        );
        Ok(())
    }));

    let mut refills = 0;
    while let Some(work) = cluster.try_take_reclaim_work() {
        let ReclaimWorkItem::ObjectPayload(root) = work else {
            continue;
        };
        assert!(roots.remove(&root));
        assert!(cluster
            .reclaim_object_payload_if_unleased(&root.0, &root.1, root.2)
            .unwrap());
        assert!(!cluster
            .payload_reclaim_exists(&root.0, &root.1, root.2)
            .unwrap());
        if let Some(refill) = cluster.finish_object_payload_reclaim_work(&root.0, &root.1, root.2) {
            assert_eq!(refill, pg);
            refills += 1;
            cluster.refill_object_payload_reclaim_pg(refill, &HashSet::from([root]));
        }
    }
    assert!(checked.load(Ordering::SeqCst));
    assert!(roots.is_empty());
    assert_eq!(
        refills, 4,
        "two initial slots, three refills and a final empty lookup"
    );
    assert_eq!(hooks.load(Ordering::SeqCst), 20);
}
