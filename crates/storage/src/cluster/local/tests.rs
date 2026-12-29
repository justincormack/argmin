// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::cluster::{MetadataCommandRecoveryWaiterOutcome, PendingMetadataCommandOutcome};
use crate::metadata_command::{
    metadata_command_log_hash, AbortMultipartUploadCommand, AbortStreamUploadCommand,
    AdvanceMultipartCompletionBarrierCommand, AppendStreamSegmentCommand, BucketPropertyMutation,
    BucketSubresourceMutation, CommitDirectPutObjectCommand, CommitMultipartObjectCommand,
    CommitStreamPartCommand, CreateBucketCommand, DeleteObjectVersionCommand,
    DeleteObjectVersionTarget, InsertDeleteMarkerCommand, MarkBucketDeletingCommand,
    MetadataCommandEnvelope, MetadataCommandId, MetadataCommandLogIndex, MetadataCommandPayload,
    PutBucketAclCommand, PutBucketSubresourceCommand, PutBucketVersioningCommand,
    PutObjectMetadataCommand, PutObjectMetadataMutation, ReserveObjectGenerationCommand,
    ReserveObjectVersionCommand, COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
};
use crate::storage_node_server::{StorageNodePgRoute, StorageNodeProcessConfig, StorageNodeServer};
use crate::StorageCluster;
use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestCaseResult};
use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

/// Common retry budgets retain exhaustion rather than synthesizing contention.
/// Unmigrated operations retain their legacy class and must not acquire scoped
/// PUT mutation/publication authority from the common budget representation.
fn assert_legacy_metadata_retry_budget(error: &StoreError, expected_context: &str) {
    assert_eq!(
        error.operation_failure_class(),
        crate::StoreOperationFailureClass::MetadataCommandContention
    );
    let StoreError::MetadataCommandRetryWorkExhausted {
        context,
        publication,
        observed_put_mutation,
        observation,
    } = error
    else {
        panic!("expected retained retry budget, got {error:?}");
    };
    assert_eq!(*context, expected_context);
    assert_eq!(*publication, crate::PutPublicationKnowledge::Unspecified);
    assert!(!observed_put_mutation);
    assert!(observation.is_none());
}

static METADATA_COMMAND_APPLY_HOOK_TEST_SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
static PAYLOAD_CLEANUP_HOOK_TEST_SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
static BUCKET_SCOPED_HOOK_TEST_SERIAL: OnceLock<Mutex<()>> = OnceLock::new();
static STREAMED_MULTIPART_PART_SESSION_NONCE: AtomicU64 = AtomicU64::new(1);

#[test]
fn metadata_command_pg_lock_admits_waiters_in_arrival_order() {
    let lock = Arc::new(MetadataCommandPgLock::default());
    let guard = lock.lock();
    let acquisition_order = Arc::new(Mutex::new(Vec::new()));
    let mut threads = Vec::new();

    for waiter in 0..8 {
        let waiter_lock = Arc::clone(&lock);
        let waiter_order = Arc::clone(&acquisition_order);
        threads.push(thread::spawn(move || {
            let _guard = waiter_lock.lock();
            waiter_order
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(waiter);
        }));
        while lock.waiting_for_test() != waiter + 1 {
            thread::yield_now();
        }
    }

    drop(guard);
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(
        *acquisition_order
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
        (0..8).collect::<Vec<_>>()
    );
}

#[test]
fn metadata_command_pg_lock_removes_expired_waiter() {
    let lock = Arc::new(MetadataCommandPgLock::default());
    let guard = lock.lock();
    let waiter_lock = Arc::clone(&lock);
    let waiter = thread::spawn(move || {
        waiter_lock
            .lock_until(Instant::now() + Duration::from_secs(1))
            .is_some()
    });
    let enqueue_deadline = Instant::now() + Duration::from_secs(5);
    while lock.waiting_for_test() != 1 {
        assert!(
            Instant::now() < enqueue_deadline,
            "deadline waiter was not enqueued"
        );
        thread::yield_now();
    }
    assert!(!waiter.join().unwrap());
    assert_eq!(lock.waiting_for_test(), 0);
    drop(guard);
    assert!(lock.try_lock().is_some());
}

fn lock_metadata_command_apply_hook_test() -> std::sync::MutexGuard<'static, ()> {
    METADATA_COMMAND_APPLY_HOOK_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn lock_payload_cleanup_hook_test() -> std::sync::MutexGuard<'static, ()> {
    PAYLOAD_CLEANUP_HOOK_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn lock_bucket_scoped_hook_test() -> std::sync::MutexGuard<'static, ()> {
    BUCKET_SCOPED_HOOK_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn prepared_stream_part<T>(
    value: T,
    part: &crate::MultipartPartRecord,
) -> crate::PreparedStreamPartCommit<T> {
    crate::PreparedStreamPartCommit {
        value,
        last_modified: part.last_modified,
        checksum: part.checksum.clone(),
    }
}

fn stream_part_published_cutoff(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    session_id: &crate::SessionId,
) -> Option<u64> {
    let pg_id = cluster.object_metadata_pg(bucket, key).pg_id();
    let primary = cluster
        .local_map
        .metadata_pg_primary_node(cluster.operation_epoch(), pg_id)
        .unwrap();
    primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .load_stream_published_segment_cutoff(session_id)
        .unwrap()
}

fn stream_part_finalize_input<'a>(
    upload_id: &'a crate::UploadId,
    session_id: &'a crate::SessionId,
    part_number: u32,
    total_size: u64,
    payload_crc64: u64,
) -> crate::StreamPartFinalizeInput<'a> {
    crate::StreamPartFinalizeInput {
        upload_id,
        session_id,
        part_number,
        total_size,
        payload_crc64,
    }
}

fn placed_segment_shard_repair_work_item(index: usize) -> PlacedSegmentShardRepairWorkItem {
    let mut segment_okh = [0u8; 16];
    segment_okh[..8].copy_from_slice(&(index as u64).to_be_bytes());
    PlacedSegmentShardRepairWorkItem {
        request: crate::SegmentStoredBytesRequest {
            data_pg_id: 7,
            segment_okh,
            segment_vid: GenerationId::new(42).unwrap(),
            stored_size: 1024,
            segment_crc64: index as u64,
            ec: EcShape { k: 4, m: 2 },
        },
        shard_index: ShardIndex::new((index % 6) as u8),
        shard_integrity: None,
    }
}

#[test]
fn local_cluster_tightens_existing_readable_node_data_dir() {
    let tmp = test_util::tempdir();
    let root = tmp.path().join("cluster");
    let node_dir = root.join("node-0000");
    std::fs::create_dir_all(&node_dir).unwrap();
    std::fs::set_permissions(&node_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    let node_ids = [
        NodeId::new(0),
        NodeId::new(1),
        NodeId::new(2),
        NodeId::new(3),
        NodeId::new(4),
        NodeId::new(5),
    ];
    let _map = LocalClusterMap::open(&root, &node_ids, &[0], EcShape { k: 4, m: 2 }).unwrap();

    let mode = std::fs::metadata(&node_dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
}

#[test]
fn local_cluster_rejects_existing_writable_node_data_dir() {
    let tmp = test_util::tempdir();
    let root = tmp.path().join("cluster");
    let node_dir = root.join("node-0000");
    std::fs::create_dir_all(&node_dir).unwrap();
    std::fs::set_permissions(&node_dir, std::fs::Permissions::from_mode(0o777)).unwrap();

    let node_ids = [
        NodeId::new(0),
        NodeId::new(1),
        NodeId::new(2),
        NodeId::new(3),
        NodeId::new(4),
        NodeId::new(5),
    ];
    let err = LocalClusterMap::open(&root, &node_ids, &[0], EcShape { k: 4, m: 2 })
        .expect_err("world-writable node dir must fail");

    assert!(matches!(
        err.open_local_node_store_error(),
        Some((_, StoreError::Io { source, .. }))
            if source.kind() == std::io::ErrorKind::PermissionDenied
    ));
    let _ = std::fs::set_permissions(&node_dir, std::fs::Permissions::from_mode(0o700));
}

#[test]
fn placed_segment_shard_repair_hint_queue_is_bounded() {
    let state = LocalClusterRuntimeState::new();
    for index in 0..LOCAL_PLACED_SEGMENT_SHARD_REPAIR_HINT_QUEUE_LIMIT {
        assert!(
            state.enqueue_placed_segment_shard_repair(placed_segment_shard_repair_work_item(index))
        );
    }

    assert!(
        !state.enqueue_placed_segment_shard_repair(placed_segment_shard_repair_work_item(
            LOCAL_PLACED_SEGMENT_SHARD_REPAIR_HINT_QUEUE_LIMIT
        ))
    );
    assert!(!state.enqueue_placed_segment_shard_repair(placed_segment_shard_repair_work_item(0)));

    for index in 0..LOCAL_PLACED_SEGMENT_SHARD_REPAIR_HINT_QUEUE_LIMIT {
        assert_eq!(
            state.try_take_placed_segment_shard_repair_work(),
            Some(placed_segment_shard_repair_work_item(index))
        );
    }
    assert!(state.try_take_placed_segment_shard_repair_work().is_none());
}

fn acquire_test_bucket_write_proof(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    operation_kind: &'static str,
    target_context: Option<&str>,
) -> crate::metadata_command::BucketWriteReservationProof {
    let reservation = cluster
        .acquire_durable_bucket_write_reservation(bucket, operation_kind, target_context)
        .unwrap();
    crate::metadata_command::BucketWriteReservationProof::from(&reservation.record)
}

fn assert_bucket_write_reservations_released(map: &LocalClusterMap, bucket: &crate::BucketName) {
    let pg_id = PgId::new(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology()
            .bucket_pg_for(bucket),
    );
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let bucket_pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, bucket)
            .unwrap()
            .is_empty(),
        "metadata command convergence must release the durable bucket write reservation"
    );
}

struct CommittedDirectSegment {
    version_id: crate::VersionId,
    generation_id: crate::GenerationId,
    segment_okh: [u8; 16],
    payload: Vec<u8>,
    encrypted: crate::tests::SseS3SegmentTestFixture,
    written: crate::DirectPutWrittenSegment,
    locations: Vec<ShardLocation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReplayStateSnapshot {
    state: crate::metadata_command::MetadataCommandReplicaState,
    max_log_index: u64,
}

fn collect_metadata_replay_snapshot(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    pg_ids: &[u32],
) -> std::collections::BTreeMap<(u32, u32), ReplayStateSnapshot> {
    let mut snapshot = std::collections::BTreeMap::new();
    for &node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        for &pg_id in pg_ids {
            let pg = node.get_pg(pg_id).unwrap();
            snapshot.insert(
                (node_id.as_u32(), pg_id),
                ReplayStateSnapshot {
                    state: pg.metadata_command_replica_state().unwrap(),
                    max_log_index: pg
                        .max_metadata_command_log_index(ClusterEpoch::INITIAL)
                        .unwrap(),
                },
            );
        }
    }
    snapshot
}

fn assert_clean_metadata_command_stream_at_epoch(
    map: &LocalClusterMap,
    pg_ids: &[u32],
    cluster_epoch: ClusterEpoch,
) {
    let pg_ids: Vec<PgId> = pg_ids.iter().copied().map(PgId::new).collect();
    assert_no_pending_metadata_command_slots_at_epoch(map, &pg_ids, cluster_epoch);
    for &pg_id in &pg_ids {
        for node_id in map.node_ids() {
            let pg = map
                .node(node_id)
                .unwrap()
                .storage_node()
                .get_pg(pg_id.get())
                .unwrap();
            let state = pg.metadata_command_replica_state().unwrap();
            let max_log_index = pg.max_metadata_command_log_index(cluster_epoch).unwrap();
            assert_eq!(
                state.applied_log_index,
                max_log_index,
                "node {} PG {} has unapplied metadata command log tail",
                node_id.as_u32(),
                pg_id.get()
            );
        }
    }
    validate_metadata_command_replay_state(&map.nodes, &map.pg_routes, &pg_ids, cluster_epoch)
        .expect("metadata command stream should validate");
}

fn assert_no_pending_metadata_command_slots_at_epoch(
    map: &LocalClusterMap,
    pg_ids: &[PgId],
    cluster_epoch: ClusterEpoch,
) {
    for &pg_id in pg_ids {
        for node_id in map.node_ids() {
            let pg = map
                .node(node_id)
                .unwrap()
                .storage_node()
                .get_pg(pg_id.get())
                .unwrap();
            assert!(
                pg.pending_metadata_command_slot(node_id.as_u32(), cluster_epoch)
                    .unwrap()
                    .is_none(),
                "node {} PG {} should not have an unresolved pending command slot",
                node_id.as_u32(),
                pg_id.get()
            );
        }
    }
}

fn assert_clean_metadata_command_stream(map: &LocalClusterMap, pg_ids: &[u32]) {
    assert_clean_metadata_command_stream_at_epoch(map, pg_ids, ClusterEpoch::INITIAL);
}

#[derive(Clone, Copy, Debug)]
enum TerminalMultipartOutcome {
    Aborted,
    Completed,
    SupersededCompletion,
}

fn assert_terminal_multipart_upload_invariants(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    object_pg: u32,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    upload_id: &crate::UploadId,
    expected_outcome: TerminalMultipartOutcome,
) {
    for &node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(
                matches!(
                    crate::PgMetadataStore::get_multipart_upload(&*pg, upload_id),
                    Err(crate::MetadataError::NoSuchUpload { .. })
                ),
                "terminal upload {upload_id:?} should not leave a multipart_uploads row on node {node_id:?}"
            );

        let mut active_sessions = Vec::new();
        for session in crate::PgMetadataStore::list_all_stream_uploads(&*pg).unwrap() {
            if session.bucket != *bucket || session.key != *key {
                continue;
            }
            if matches!(
                &session.target,
                crate::StreamUploadTarget::UploadPart {
                    upload_id: session_upload_id,
                    ..
                } if session_upload_id == upload_id
            ) {
                let segments =
                    crate::PgMetadataStore::list_stream_segments(&*pg, &session.session_id)
                        .unwrap();
                active_sessions.push((session, segments));
            }
        }
        assert!(
                active_sessions.is_empty(),
                "terminal upload {upload_id:?} should not leave active UploadPart stream sessions on node {node_id:?}: {active_sessions:?}"
            );

        let completed = pg
            .get_multipart_completion_replay(bucket, key, upload_id)
            .unwrap();
        match expected_outcome {
            TerminalMultipartOutcome::Aborted | TerminalMultipartOutcome::SupersededCompletion => {
                let terminal_state = match expected_outcome {
                    TerminalMultipartOutcome::Aborted => "aborted",
                    TerminalMultipartOutcome::SupersededCompletion => "superseded completed",
                    TerminalMultipartOutcome::Completed => unreachable!(),
                };
                assert!(
                        completed.is_none(),
                        "{terminal_state} upload {upload_id:?} should not leave completion replay state on node {node_id:?}: {completed:?}"
                    );
                let segments = crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                    &*pg, upload_id,
                )
                .unwrap();
                assert!(
                        segments.is_empty(),
                        "{terminal_state} upload {upload_id:?} should not leave multipart part segment rows on node {node_id:?}: {segments:?}"
                    );
            }
            TerminalMultipartOutcome::Completed => {
                let completed = completed.unwrap_or_else(|| {
                        panic!(
                            "completed upload {upload_id:?} should leave replay state on its object version on node {node_id:?}"
                        )
                    });
                assert_eq!(completed.bucket, *bucket);
                assert_eq!(completed.key, *key);

                let segments = crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                    &*pg, upload_id,
                )
                .unwrap();
                let mut object_parts_by_version = BTreeMap::<u64, BTreeSet<u32>>::new();
                for segment in &segments {
                    assert_ne!(
                            segment.version_id,
                            crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
                            "completed upload {upload_id:?} should not leave staging multipart segment rows on node {node_id:?}: {segment:?}"
                        );
                    let version_id = crate::VersionId::from_u64(segment.version_id);
                    let part_numbers =
                            object_parts_by_version
                                .entry(segment.version_id)
                                .or_insert_with(|| {
                            let stored = crate::PgMetadataStore::get_object_version(
                                &*pg, bucket, key, version_id,
                            )
                            .unwrap_or_else(|err| {
                                panic!(
                                    "completed upload {upload_id:?} segment {segment:?} should reference an existing object version on node {node_id:?}: {err:?}"
                                )
                            });
                            let live = stored.as_live().unwrap_or_else(|| {
                                panic!(
                                    "completed upload {upload_id:?} segment {segment:?} should reference a live object version on node {node_id:?}: {stored:?}"
                                )
                            });
                            assert!(
                                matches!(live.layout, crate::ObjectLayout::MultipartManifest { .. }),
                                "completed upload {upload_id:?} segment {segment:?} should reference a multipart object version on node {node_id:?}: {live:?}"
                            );
                            crate::PgMetadataStore::get_object_parts(
                                &*pg, bucket, key, version_id,
                            )
                            .unwrap()
                            .into_iter()
                            .map(|part| part.part_number)
                            .collect()
                        });
                    assert!(
                            part_numbers.contains(&segment.part_number),
                            "completed upload {upload_id:?} segment {segment:?} should be referenced by an object part row on node {node_id:?}"
                        );
                }
            }
        }
    }
}

fn write_committed_direct_segment(
    cluster: &crate::StorageCluster,
    payload: &[u8],
) -> CommittedDirectSegment {
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    write_committed_direct_segment_for(cluster, &bucket, &key, payload)
}

fn write_committed_direct_segment_for(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    payload: &[u8],
) -> CommittedDirectSegment {
    write_committed_direct_segment_for_with_okh(cluster, bucket, key, [41; 16], payload)
}

fn write_committed_direct_segment_for_with_okh(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    segment_okh: [u8; 16],
    payload: &[u8],
) -> CommittedDirectSegment {
    write_committed_direct_segment_for_with_versioning(
        cluster,
        bucket,
        key,
        crate::BucketVersioningState::Disabled,
        [1; 16],
        segment_okh,
        payload,
    )
}

fn write_committed_direct_segment_for_with_versioning(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    versioning: crate::BucketVersioningState,
    reservation_bytes: [u8; 16],
    segment_okh: [u8; 16],
    payload: &[u8],
) -> CommittedDirectSegment {
    ensure_test_bucket(cluster, bucket);
    let reservation_id = crate::SessionId::try_from(
        reservation_bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    )
    .unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(bucket, key, &reservation_id)
        .unwrap();
    let encrypted = crate::tests::sse_s3_segment_test_fixture(payload, 0);
    let written = cluster
        .write_direct_put_segment_payload_shards(
            bucket,
            key,
            generation_id,
            0,
            &segment_okh,
            &encrypted.storage_bytes,
        )
        .unwrap();
    let bucket_snapshot = cluster
        .load_bucket_snapshot(bucket, crate::BucketSnapshotRequest::default())
        .unwrap();
    let bucket_subject = bucket_snapshot.bucket_incarnation_read_subject();
    let object_subject = crate::ObjectEncryptionSubject::standard_object(
        bucket_subject.bucket_incarnation_generation(),
        bucket,
        key,
        generation_id,
        &encrypted.encryption,
    );
    let committed_encryption = encrypted.committed_encryption(&object_subject);
    let commit_req = crate::CommitDirectPutObjectReq {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_reservation_id: reservation_id,
        versioning,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        generation_id,
        size: encrypted.logical_size,
        etag_crc64: checksum::crc64::checksum(payload),
        ec: written.ec,
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption: committed_encryption,
        segment_index: 0,
        segment_crc64: encrypted.storage_crc64,
        segment_okh,
        segment_vid: generation_id,
        data_pg_id: written.data_pg_id,
        bucket_write_reservation: acquire_test_bucket_write_proof(
            cluster,
            bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        ),
    };
    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    let data_pg_id = DataPgId::new_for_test(PgId::new(written.data_pg_id));
    let placement_key = super::super::segment_payload_placement_key(&segment_okh, generation_id);
    let locations = cluster
        .place_payload_shards(data_pg_id, written.ec, &placement_key)
        .unwrap();

    CommittedDirectSegment {
        version_id: outcome.version_id,
        generation_id,
        segment_okh,
        payload: payload.to_vec(),
        encrypted,
        written,
        locations,
    }
}

fn bucket_key_with_distinct_object_and_data_pg(
    topology: &crate::PgTopology,
) -> (crate::BucketName, crate::ObjectKey, u32, u32) {
    bucket_key_with_distinct_object_and_data_pg_for_generation(topology, crate::GenerationId::MIN)
}

fn bucket_key_with_distinct_object_and_data_pg_for_generation(
    topology: &crate::PgTopology,
    generation_id: crate::GenerationId,
) -> (crate::BucketName, crate::ObjectKey, u32, u32) {
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    for index in 0..1000 {
        let key = crate::ObjectKey::try_from(format!("key-{index}")).unwrap();
        let object_pg = topology.object_pg_for(&bucket, &key);
        let data_pg = topology
            .object_generation_segment_data_pg(&bucket, &key, generation_id, 0)
            .get();
        if object_pg != data_pg {
            return (bucket, key, object_pg, data_pg);
        }
    }
    panic!("test topology did not produce distinct object/data PGs");
}

fn key_for_object_pg(
    topology: &crate::PgTopology,
    bucket: &crate::BucketName,
    target_pg_id: u32,
    prefix: &str,
) -> crate::ObjectKey {
    for index in 0..10_000 {
        let key = crate::ObjectKey::try_from(format!("{prefix}{index}")).unwrap();
        if topology.object_pg_for(bucket, &key) == target_pg_id {
            return key;
        }
    }
    panic!("test topology did not produce a key for PG {target_pg_id}");
}

fn bucket_for_pg(
    topology: &crate::PgTopology,
    target_pg_id: u32,
    prefix: &str,
) -> crate::BucketName {
    for index in 0..10_000 {
        let bucket = crate::BucketName::try_from(format!("{prefix}{index}")).unwrap();
        if topology.bucket_pg_for(&bucket) == target_pg_id {
            return bucket;
        }
    }
    panic!("test topology did not produce a bucket for PG {target_pg_id}");
}

fn create_test_bucket(cluster: &crate::StorageCluster, bucket: &crate::BucketName) {
    let owner = crate::CanonicalUserId::from_principal("owner");
    let acl_grants = crate::AclGrants::default();
    cluster
        .create_bucket_with_config_and_load_info(&crate::CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: "owner",
            owner_canonical_id: &owner,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: crate::BucketVersioningState::Disabled,
            object_lock: crate::BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();
}

fn ensure_test_bucket(cluster: &crate::StorageCluster, bucket: &crate::BucketName) {
    if cluster
        .load_bucket_snapshot(bucket, crate::BucketSnapshotRequest::default())
        .is_err()
    {
        create_test_bucket(cluster, bucket);
    }
}

fn assert_stream_next_segment_vid(
    map: &LocalClusterMap,
    node_id: NodeId,
    object_pg: u32,
    session_id: &crate::SessionId,
    expected: u64,
) {
    let node = map.node(node_id).unwrap().storage_node();
    let pg = node.get_pg(object_pg).unwrap();
    assert_eq!(
        crate::PgMetadataStore::get_stream_upload(&*pg, session_id)
            .unwrap()
            .next_segment_vid
            .get(),
        expected
    );
}

fn issued_stream_cutoff_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    session_id: &crate::SessionId,
) -> Option<u64> {
    map.metadata_pg_primary_node(map.epoch, pg_id)
        .unwrap()
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .test_stream_segment_preparation_cutoff(session_id)
}

fn pending_metadata_command_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    bucket: &BucketName,
) -> Option<MetadataCommandEnvelope> {
    pending_metadata_command_for_epoch_test(map, ClusterEpoch::INITIAL, pg_id, bucket)
}

fn pending_metadata_command_for_epoch_test(
    map: &LocalClusterMap,
    cluster_epoch: ClusterEpoch,
    pg_id: PgId,
    bucket: &BucketName,
) -> Option<MetadataCommandEnvelope> {
    let primary = map.metadata_pg_primary_node(cluster_epoch, pg_id).unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let command = pg
        .pending_metadata_command_envelope(primary.node_id().as_u32(), cluster_epoch)
        .unwrap();
    if let Some(command) = &command {
        assert_eq!(command.bucket_name(), bucket);
    }
    command
}

fn object_payload_reclaim_claim_count_for_test(map: &LocalClusterMap, pg_id: PgId) -> usize {
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    usize::from(
        crate::PgMetadataStore::object_payload_reclaim_claim(&*pg)
            .unwrap()
            .is_some(),
    )
}

fn insert_pending_metadata_command_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    bucket: &BucketName,
    command: &MetadataCommandEnvelope,
) {
    if force_insert_terminal_pending_metadata_command_for_test(map, pg_id, bucket, command) {
        return;
    }
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    if matches!(
        command.payload(),
        MetadataCommandPayload::MarkBucketDeleting(_)
    ) {
        let now = crate::clock::current_time_millis();
        let drain = crate::PgMetadataStore::durable_bucket_write_drain(&*pg, bucket)
            .unwrap()
            .unwrap_or_else(|| {
                crate::PgMetadataStore::begin_durable_bucket_write_drain(
                    &*pg,
                    bucket,
                    &format!("test-mark-drain-{}", command.id().log_index().get()),
                    "test-mark-owner",
                    command.id().cluster_epoch(),
                    now,
                    now.saturating_add(60_000),
                )
                .unwrap()
            });
        crate::PgMetadataStore::record_bucket_delete_attempt_outcome(
            &*pg,
            &crate::BucketDeleteAttemptOutcomeRecord {
                bucket: bucket.clone(),
                drain_id: drain.drain_id,
                cluster_epoch: drain.cluster_epoch,
                bucket_execution_generation: drain.bucket_execution_generation,
                outcome: crate::BucketDeleteAttemptOutcomeKind::Retryable,
                phase: crate::BucketDeleteAttemptPhase::FinalVisibilityProven,
                detail: "test pending mark final visibility proof".to_string(),
                post_reservation_next_object_pg_id: None,
                stream_cleanup_next_object_pg_id: None,
                stream_cleanup_next_session_id_marker: None,
                stream_cleanup_aborted_uploads: false,
                final_visibility_next_object_pg_id: None,
                finalizer_next_object_pg_id: None,
                updated_at: now,
            },
        )
        .unwrap();
    }
    if command.payload().is_bucket_control_pending_slot_payload() {
        assert!(
            pg.try_insert_bucket_control_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                command,
                bucket,
            )
            .unwrap(),
            "test bucket-control command must install through its dedicated endpoint"
        );
    } else {
        pg.try_insert_pending_metadata_command_slot(
            primary.node_id().as_u32(),
            command,
            Some(bucket),
        )
        .unwrap();
    }
}

fn force_insert_pending_metadata_command_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    bucket: &BucketName,
    command: &MetadataCommandEnvelope,
) {
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    pg.test_replace_pending_metadata_command_slot(command, Some(bucket))
        .unwrap();
}

fn force_insert_pending_metadata_command_for_node_for_test(
    map: &LocalClusterMap,
    node_id: NodeId,
    pg_id: PgId,
    bucket: &BucketName,
    command: &MetadataCommandEnvelope,
) {
    let pg = map
        .node(node_id)
        .unwrap()
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap();
    pg.test_replace_pending_metadata_command_slot(command, Some(bucket))
        .unwrap();
}

fn clear_pending_metadata_command_for_node_for_test(
    map: &LocalClusterMap,
    node_id: NodeId,
    pg_id: PgId,
) {
    let pg = map
        .node(node_id)
        .unwrap()
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap();
    assert!(pg.test_clear_pending_metadata_command_slot().unwrap());
}

fn force_insert_terminal_pending_metadata_command_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    bucket: &BucketName,
    command: &MetadataCommandEnvelope,
) -> bool {
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let terminal_exists = pg
        .has_matching_applied_metadata_command_log_entry(
            primary.node_id().as_u32(),
            command,
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_hash
                .value(),
        )
        .unwrap_or(false)
        || matches!(
            pg.applied_metadata_command_log_entry_hashes(primary.node_id().as_u32(), command),
            Ok(Some(_))
        );
    drop(pg);
    if terminal_exists {
        force_insert_pending_metadata_command_for_test(map, pg_id, bucket, command);
    }
    terminal_exists
}

fn create_bucket_metadata_command(
    pg_id: PgId,
    log_index: u64,
    bucket: crate::BucketName,
) -> MetadataCommandEnvelope {
    let owner = crate::CanonicalUserId::from_principal("owner");
    let acl_grants = crate::AclGrants::default();
    let config = crate::CreateBucketConfig {
        name: bucket.as_str(),
        owner_principal: "owner",
        owner_canonical_id: &owner,
        acl_grants: &acl_grants,
        public_read: false,
        public_write: false,
        versioning: crate::BucketVersioningState::Disabled,
        object_lock: crate::BucketObjectLockConfig::default(),
        ownership_controls: crate::BucketOwnershipControls {
            object_ownership: crate::BucketObjectOwnership::ObjectWriter,
        },
    };
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id,
            MetadataCommandLogIndex::new(log_index).unwrap(),
        ),
        MetadataCommandPayload::CreateBucket(
            CreateBucketCommand::from_config_for_test(&config, 1_234, log_index).unwrap(),
        ),
    )
}

fn create_bucket_metadata_command_with_epoch(
    pg_id: PgId,
    log_index: u64,
    bucket: crate::BucketName,
    epoch: ClusterEpoch,
) -> MetadataCommandEnvelope {
    let owner = crate::CanonicalUserId::from_principal("owner");
    let acl_grants = crate::AclGrants::default();
    let config = crate::CreateBucketConfig {
        name: bucket.as_str(),
        owner_principal: "owner",
        owner_canonical_id: &owner,
        acl_grants: &acl_grants,
        public_read: false,
        public_write: false,
        versioning: crate::BucketVersioningState::Disabled,
        object_lock: crate::BucketObjectLockConfig::default(),
        ownership_controls: crate::BucketOwnershipControls {
            object_ownership: crate::BucketObjectOwnership::ObjectWriter,
        },
    };
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            epoch,
            pg_id,
            MetadataCommandLogIndex::new(log_index).unwrap(),
        ),
        MetadataCommandPayload::CreateBucket(
            CreateBucketCommand::from_config_for_test(&config, 1_234, log_index).unwrap(),
        ),
    )
}

fn create_test_bucket_with_versioning(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    versioning: crate::BucketVersioningState,
) {
    create_test_bucket(cluster, bucket);
    if versioning != crate::BucketVersioningState::Disabled {
        cluster
            .put_bucket_versioning_and_load_info(bucket, versioning)
            .unwrap();
    }
}

fn put_test_lifecycle(cluster: &crate::StorageCluster, bucket: &crate::BucketName) {
    cluster
        .put_bucket_subresource_and_load_info(
            bucket,
            crate::PutBucketSubresource {
                kind: crate::BucketSubresourceKind::Lifecycle,
                body: "<LifecycleConfiguration/>",
                aux: crate::BucketSubresourceAux::None,
            },
        )
        .unwrap();
}

fn current_bucket_incarnation(cluster: &crate::StorageCluster, bucket: &crate::BucketName) -> u64 {
    cluster
        .head_bucket_info(bucket)
        .unwrap()
        .bucket_incarnation_generation
}

struct DirectPutCommitReqFixture<'a> {
    bucket: &'a crate::BucketName,
    key: &'a crate::ObjectKey,
    reservation_id: crate::SessionId,
    generation_id: crate::GenerationId,
    payload: &'a [u8],
    segment_okh: [u8; 16],
    written: &'a EncryptedDirectPutWrittenSegment,
}

struct EncryptedDirectPutWrittenSegment {
    plaintext_crc64: u64,
    encrypted: crate::tests::SseS3SegmentTestFixture,
    written: crate::DirectPutWrittenSegment,
}

impl std::ops::Deref for EncryptedDirectPutWrittenSegment {
    type Target = crate::DirectPutWrittenSegment;

    fn deref(&self) -> &Self::Target {
        &self.written
    }
}

fn write_encrypted_direct_put_segment_payload_shards(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    generation_id: crate::GenerationId,
    segment_index: u32,
    segment_okh: &[u8; 16],
    plaintext: &[u8],
) -> Result<EncryptedDirectPutWrittenSegment, crate::StoreError> {
    let encrypted = crate::tests::sse_s3_segment_test_fixture(plaintext, segment_index);
    let written = cluster.write_direct_put_segment_payload_shards(
        bucket,
        key,
        generation_id,
        segment_index,
        segment_okh,
        &encrypted.storage_bytes,
    )?;
    Ok(EncryptedDirectPutWrittenSegment {
        plaintext_crc64: checksum::crc64::checksum(plaintext),
        encrypted,
        written,
    })
}

fn direct_put_commit_req(
    cluster: &crate::StorageCluster,
    fixture: DirectPutCommitReqFixture<'_>,
) -> crate::CommitDirectPutObjectReq {
    let bucket_write_reservation = acquire_test_bucket_write_proof(
        cluster,
        fixture.bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(fixture.key.as_str()),
    );
    direct_put_commit_req_with_bucket_write_proof(fixture, bucket_write_reservation)
}

/// A real staged Direct PUT for tests of its generation-release derivative.
/// Stream creation no longer has a separately acquired generation to clean up.
fn staged_direct_put_recovery_command(
    cluster: &StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    reservation_id: &crate::SessionId,
) -> MetadataCommandEnvelope {
    let generation_id = cluster
        .reserve_put_object_generation(bucket, key, reservation_id)
        .unwrap();
    let payload = b"Direct PUT recovery cleanup";
    let segment_okh = crate::direct_put_segment_key_hash(reservation_id, 0);
    let written = write_encrypted_direct_put_segment_payload_shards(
        cluster,
        bucket,
        key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let request = direct_put_commit_req(
        cluster,
        DirectPutCommitReqFixture {
            bucket,
            key,
            reservation_id: reservation_id.clone(),
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    let pg_id = cluster.object_metadata_pg(bucket, key).pg_id();
    let primary = cluster
        .local_map
        .metadata_pg_primary_node(cluster.operation_epoch(), pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    cluster
        .prepare_commit_direct_put_object_command(
            pg_id,
            &pg,
            &request,
            &written.written_shards,
            crate::VersionId::Null,
            request.bucket_write_reservation.clone(),
        )
        .unwrap()
}

fn direct_put_commit_req_with_bucket_write_proof(
    fixture: DirectPutCommitReqFixture<'_>,
    bucket_write_reservation: crate::metadata_command::BucketWriteReservationProof,
) -> crate::CommitDirectPutObjectReq {
    assert_eq!(
        fixture.payload.len() as u64,
        fixture.written.encrypted.logical_size
    );
    assert_eq!(
        checksum::crc64::checksum(fixture.payload),
        fixture.written.plaintext_crc64
    );
    let encryption = committed_test_object_encryption(
        &fixture.written.encrypted,
        &bucket_write_reservation,
        fixture.bucket,
        fixture.key,
        fixture.generation_id,
    );
    crate::CommitDirectPutObjectReq {
        bucket: fixture.bucket.clone(),
        key: fixture.key.clone(),
        generation_reservation_id: fixture.reservation_id,
        versioning: crate::BucketVersioningState::Disabled,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        generation_id: fixture.generation_id,
        size: fixture.written.encrypted.logical_size,
        etag_crc64: fixture.written.plaintext_crc64,
        ec: fixture.written.ec,
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption,
        segment_index: 0,
        segment_crc64: fixture.written.encrypted.storage_crc64,
        segment_okh: fixture.segment_okh,
        segment_vid: fixture.generation_id,
        data_pg_id: fixture.written.data_pg_id,
        bucket_write_reservation,
    }
}

struct EncryptedDirectPutCommitReqFixture<'a> {
    bucket: &'a crate::BucketName,
    key: &'a crate::ObjectKey,
    reservation_id: crate::SessionId,
    generation_id: crate::GenerationId,
    versioning: crate::BucketVersioningState,
    segment_okh: [u8; 16],
    written: &'a crate::DirectPutWrittenSegment,
    plaintext: &'a [u8],
    encrypted: &'a crate::tests::SseS3SegmentTestFixture,
}

fn encrypted_direct_put_commit_req(
    cluster: &crate::StorageCluster,
    fixture: EncryptedDirectPutCommitReqFixture<'_>,
) -> crate::CommitDirectPutObjectReq {
    let bucket_write_reservation = acquire_test_bucket_write_proof(
        cluster,
        fixture.bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(fixture.key.as_str()),
    );
    encrypted_direct_put_commit_req_with_bucket_write_proof(fixture, bucket_write_reservation)
}

fn encrypted_direct_put_commit_req_with_bucket_write_proof(
    fixture: EncryptedDirectPutCommitReqFixture<'_>,
    bucket_write_reservation: crate::metadata_command::BucketWriteReservationProof,
) -> crate::CommitDirectPutObjectReq {
    let encryption = committed_test_object_encryption(
        fixture.encrypted,
        &bucket_write_reservation,
        fixture.bucket,
        fixture.key,
        fixture.generation_id,
    );
    crate::CommitDirectPutObjectReq {
        bucket: fixture.bucket.clone(),
        key: fixture.key.clone(),
        generation_reservation_id: fixture.reservation_id,
        versioning: fixture.versioning,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        generation_id: fixture.generation_id,
        size: fixture.encrypted.logical_size,
        etag_crc64: checksum::crc64::checksum(fixture.plaintext),
        ec: fixture.written.ec,
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption,
        segment_index: 0,
        segment_crc64: fixture.encrypted.storage_crc64,
        segment_okh: fixture.segment_okh,
        segment_vid: fixture.generation_id,
        data_pg_id: fixture.written.data_pg_id,
        bucket_write_reservation,
    }
}

fn committed_test_object_encryption(
    encrypted: &crate::tests::SseS3SegmentTestFixture,
    bucket_write_reservation: &crate::metadata_command::BucketWriteReservationProof,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    generation_id: crate::GenerationId,
) -> crate::ObjectEncryption {
    committed_test_object_encryption_for_incarnation(
        encrypted,
        bucket_write_reservation.bucket_incarnation_generation,
        bucket,
        key,
        generation_id,
    )
}

fn committed_test_object_encryption_for_incarnation(
    encrypted: &crate::tests::SseS3SegmentTestFixture,
    bucket_incarnation_generation: u64,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    generation_id: crate::GenerationId,
) -> crate::ObjectEncryption {
    let subject = crate::ObjectEncryptionSubject::standard_object(
        bucket_incarnation_generation,
        bucket,
        key,
        generation_id,
        &encrypted.encryption,
    );
    encrypted.committed_encryption(&subject)
}

fn committed_stream_test_encryption(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    session_id: &crate::SessionId,
    encrypted: &crate::tests::SseS3SegmentTestFixture,
) -> crate::ObjectEncryption {
    let bucket_snapshot = cluster
        .load_bucket_snapshot(bucket, crate::BucketSnapshotRequest::default())
        .unwrap();
    let generation_id = cluster
        .test_object_generation_reservation_for(bucket, key, session_id)
        .unwrap();
    let subject = crate::ObjectEncryptionSubject::standard_object(
        bucket_snapshot
            .bucket_incarnation_read_subject()
            .bucket_incarnation_generation(),
        bucket,
        key,
        generation_id,
        &encrypted.encryption,
    );
    encrypted.committed_encryption(&subject)
}

fn committed_metadata_only_test_encryption_for_incarnation(
    provisional: &crate::ObjectEncryption,
    bucket_incarnation_generation: u64,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    generation_id: crate::GenerationId,
) -> crate::ObjectEncryption {
    let subject = crate::ObjectEncryptionSubject::standard_object(
        bucket_incarnation_generation,
        bucket,
        key,
        generation_id,
        provisional,
    );
    provisional
        .bind_committed_object_ciphertexts(
            &subject,
            [0x72; crate::OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0xB8; crate::OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; crate::OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .unwrap()
}

fn committed_metadata_only_stream_test_encryption(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    session_id: &crate::SessionId,
    provisional: &crate::ObjectEncryption,
) -> crate::ObjectEncryption {
    let bucket_snapshot = cluster
        .load_bucket_snapshot(bucket, crate::BucketSnapshotRequest::default())
        .unwrap();
    let generation_id = cluster
        .test_object_generation_reservation_for(bucket, key, session_id)
        .unwrap();
    committed_metadata_only_test_encryption_for_incarnation(
        provisional,
        bucket_snapshot
            .bucket_incarnation_read_subject()
            .bucket_incarnation_generation(),
        bucket,
        key,
        generation_id,
    )
}

fn assert_direct_put_metadata_on_acting_nodes(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    object_pg: u32,
    commit_req: &crate::CommitDirectPutObjectReq,
    outcome: &crate::FinalizeDirectPutObjectOutcome,
) {
    let expected_segment = crate::ObjectSegmentRecord {
        shard_integrity: None,
        bucket: commit_req.bucket.clone(),
        key: commit_req.key.clone(),
        version_id: outcome.version_id,
        segment_index: commit_req.segment_index,
        size: commit_req.size,
        segment_crc64: commit_req.segment_crc64,
        segment_okh: commit_req.segment_okh,
        segment_vid: commit_req.segment_vid,
        placement_cluster_epoch: map.epoch(),
        data_pg_id: commit_req.data_pg_id,
        ec_k: commit_req.ec.k,
        ec_m: commit_req.ec.m,
    };

    for node_id in node_ids {
        let node = map.node(*node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let stored =
            crate::PgMetadataStore::get_object_meta(&*pg, &commit_req.bucket, &commit_req.key)
                .unwrap();
        let live = stored.as_live().unwrap();
        assert_eq!(live.version_id, outcome.version_id);
        assert_eq!(live.generation_id, commit_req.generation_id);
        assert_eq!(live.size, commit_req.size);
        assert_eq!(
            live.etag,
            crate::ObjectEtag::single_part(commit_req.etag_crc64)
        );
        assert_eq!(live.last_modified, outcome.live_last_modified);
        assert_eq!(live.metadata_blob, Some(commit_req.metadata_blob.clone()));
        assert_eq!(
            live.system_metadata_blob,
            Some(commit_req.system_metadata_blob.clone())
        );
        assert_eq!(live.object_lock, commit_req.object_lock);
        assert_eq!(live.encryption, commit_req.encryption);
        let segments = crate::PgMetadataStore::get_object_segments(
            &*pg,
            &commit_req.bucket,
            &commit_req.key,
            outcome.version_id,
        )
        .unwrap();
        assert_eq!(segments.len(), 1);
        let mut expected_segment = expected_segment.clone();
        expected_segment.shard_integrity = segments[0].shard_integrity.clone();
        assert_eq!(segments, vec![expected_segment]);
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &commit_req.bucket,
                &commit_req.key,
                &commit_req.generation_reservation_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }
}

fn assert_object_version_counter_on_acting_nodes(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    object_pg: u32,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    expected_next_version_id: u64,
) {
    for node_id in node_ids {
        let node = map.node(*node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let next_version_id = pg
            .test_object_version_counter(bucket, key)
            .unwrap()
            .unwrap_or(0);
        assert_eq!(
            next_version_id, expected_next_version_id,
            "unexpected object version counter on node {node_id:?}"
        );
    }
}

fn assert_bucket_execution_counter_on_acting_nodes(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    bucket_pg: u32,
    expected_current_generation: u64,
) {
    for node_id in node_ids {
        let node = map.node(*node_id).unwrap().storage_node();
        let pg = node.get_pg(bucket_pg).unwrap();
        let next_generation = pg.test_bucket_execution_generation().unwrap();
        assert_eq!(
            next_generation, expected_current_generation,
            "unexpected bucket execution counter on node {node_id:?}"
        );
    }
}

fn seed_streamed_multipart_completion(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    upload_label: &str,
) -> (
    crate::CompleteMultipartCommitRequest,
    crate::MultipartPartSegmentRecord,
) {
    seed_streamed_multipart_completion_with_existing(cluster, bucket, key, upload_label, false)
}

fn seed_streamed_multipart_completion_with_existing(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    upload_label: &str,
    expect_existing_object: bool,
) -> (
    crate::CompleteMultipartCommitRequest,
    crate::MultipartPartSegmentRecord,
) {
    let upload_id = upload_id_from_label(upload_label);
    cluster
        .create_multipart_upload(
            bucket,
            key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert_eq!(existing_object.is_some(), expect_existing_object);
                Ok::<_, ()>((
                    (),
                    crate::CreateMultipartUploadReq {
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
                    },
                ))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(bucket, key, &upload_id)
        .unwrap();
    let bucket_snapshot = cluster
        .load_bucket_snapshot(bucket, crate::BucketSnapshotRequest::default())
        .unwrap();
    let bucket_subject = bucket_snapshot.bucket_incarnation_read_subject();
    let object_subject = crate::ObjectEncryptionSubject::standard_object(
        bucket_subject.bucket_incarnation_generation(),
        bucket,
        key,
        upload.object_generation_id,
        &upload.encryption,
    );
    let (_shard_keys, part, mut expected_segment, encrypted) = upload_streamed_test_multipart_part(
        cluster,
        bucket,
        key,
        &upload_id,
        1,
        [0xCD; 16],
        b"streamed completion",
    );
    let committed_encryption = encrypted.committed_encryption(&object_subject);

    let selected_streaming_segment = expected_segment.clone();
    expected_segment.version_id = crate::VersionId::Null.to_u64();
    (
        crate::CompleteMultipartCommitRequest {
            bucket: bucket.clone(),
            key: key.clone(),
            upload_id,
            completion_fingerprint: crate::MultipartCompletionFingerprint::from_bytes([0x11; 32]),
            versioning: crate::BucketVersioningState::Disabled,
            owner: upload.owner,
            acl_grants: upload.acl_grants,
            public_read: upload.public_read,
            generation_id: upload.object_generation_id,
            size: part.size,
            etag_crc64: [0x44; 8],
            tags: upload.tags,
            metadata_blob: Some(upload.metadata_blob),
            system_metadata_blob: Some(upload.system_metadata_blob),
            object_lock: upload.object_lock,
            encryption: committed_encryption,
            expected_stale_payload_source: None,
            expected_current_object_identity: None,
            conditional_completion: false,
            part_records: vec![part],
            selected_streaming_segments: vec![selected_streaming_segment],
            expected_cleanup: crate::CompleteMultipartCommitCleanup::default(),
        },
        expected_segment,
    )
}

fn pending_multipart_completion_command_for_test(
    map: &LocalClusterMap,
    cluster: &crate::StorageCluster,
    pg_id: PgId,
    req: &crate::CompleteMultipartCommitRequest,
    last_modified_millis: u64,
) -> (MetadataCommandEnvelope, u64) {
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let parts_count =
        std::num::NonZeroU32::new(u32::try_from(req.part_records.len()).unwrap()).unwrap();
    let object_parts = crate::node_client::complete_multipart_expected_object_parts(
        req,
        crate::VersionId::Null,
        primary.storage_node().pg_topology(),
    );
    let mut selected_streaming_segments =
        crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(&*pg, &req.upload_id)
            .unwrap();
    for segment in &mut selected_streaming_segments {
        segment.version_id = crate::VersionId::Null.to_u64();
    }
    let write_sequence = pg
        .next_object_write_sequence(req.bucket.as_str(), req.key.as_str())
        .unwrap();
    drop(pg);
    let bucket_write_reservation = acquire_test_bucket_write_proof(
        cluster,
        &req.bucket,
        COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some(req.key.as_str()),
    );
    (
        MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                pg_id,
                map.test_next_metadata_command_log_index(pg_id),
            ),
            MetadataCommandPayload::CommitMultipartObject(Box::new(CommitMultipartObjectCommand {
                upload_id: req.upload_id.clone(),
                completion_fingerprint: req.completion_fingerprint,
                bucket_write_reservation,
                object: crate::PutLiveObjectReq {
                    bucket: req.bucket.clone(),
                    key: req.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: req.owner.clone(),
                    acl_grants: req.acl_grants.clone(),
                    public_read: req.public_read,
                    generation_id: req.generation_id,
                    size: req.size,
                    etag: crate::ObjectEtag::MultipartComposite {
                        crc64: req.etag_crc64,
                        parts: parts_count,
                    },
                    ec: EcShape { k: 0, m: 0 },
                    layout: crate::ObjectLayout::MultipartManifest { parts_count },
                    tags: req.tags.clone(),
                    metadata_blob: req.metadata_blob.clone(),
                    system_metadata_blob: req.system_metadata_blob.clone(),
                    object_lock: req.object_lock,
                    encryption: req.encryption.clone(),
                },
                parts: object_parts,
                selected_streaming_segments,
                omitted_parts: Vec::new(),
                omitted_streaming_segments: Vec::new(),
                stream_uploads: Vec::new(),
                stream_upload_segments: Vec::new(),
                published_segment_cutoff: None,
                prepared_segments: Vec::new(),
                write_sequence,
                last_modified_millis,
                stale_payload: None,
            })),
        ),
        write_sequence,
    )
}

fn assert_streamed_multipart_completion_on_acting_nodes(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    object_pg: u32,
    req: &crate::CompleteMultipartCommitRequest,
    expected_segment: &crate::MultipartPartSegmentRecord,
    outcome: &crate::CompleteMultipartCommitOutcome,
) {
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        map,
        node_ids,
        object_pg,
        req,
        expected_segment,
        outcome,
        1,
    );
}

fn assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
    map: &LocalClusterMap,
    node_ids: &[NodeId],
    object_pg: u32,
    req: &crate::CompleteMultipartCommitRequest,
    expected_segment: &crate::MultipartPartSegmentRecord,
    outcome: &crate::CompleteMultipartCommitOutcome,
    expected_write_sequence: u64,
) {
    for node_id in node_ids {
        let node = map.node(*node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &req.bucket, &req.key)
            .unwrap()
            .as_live()
            .unwrap()
            .clone();
        assert_eq!(stored.version_id, outcome.version_id);
        assert_eq!(stored.generation_id, req.generation_id);
        assert_eq!(stored.size, req.size);
        assert_eq!(stored.last_modified, outcome.live_last_modified);
        assert_eq!(stored.layout.parts_count(), Some(1));
        assert_eq!(
            pg.object_write_sequence(req.bucket.as_str(), req.key.as_str(), outcome.version_id)
                .unwrap(),
            Some(expected_write_sequence)
        );

        let parts = crate::PgMetadataStore::get_object_parts(
            &*pg,
            &req.bucket,
            &req.key,
            outcome.version_id,
        )
        .unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_vid, req.part_records[0].part_vid);

        let segments = crate::PgMetadataStore::get_multipart_part_segments(
            &*pg,
            &req.bucket,
            &req.key,
            outcome.version_id,
            1,
        )
        .unwrap();
        assert_eq!(segments, vec![expected_segment.clone()]);
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &req.upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        let replay = pg
            .get_multipart_completion_replay(&req.bucket, &req.key, &req.upload_id)
            .unwrap()
            .expect("completed object should retain exact replay state");
        assert_eq!(replay.fingerprint, req.completion_fingerprint);
        assert_eq!(replay.version_id, outcome.version_id);
    }
}

fn seed_bucket_record(
    map: &LocalClusterMap,
    node_id: NodeId,
    pg_id: u32,
    bucket: &crate::BucketName,
    owner: &crate::CanonicalUserId,
) {
    let node = map.node(node_id).unwrap().storage_node();
    let pg = node.get_pg(pg_id).unwrap();
    crate::PgMetadataStore::create_bucket(
        &*pg,
        bucket,
        "owner",
        owner,
        &crate::AclGrants::default(),
        false,
        false,
    )
    .unwrap();
}

fn upload_id_from_label(label: &str) -> crate::UploadId {
    let mut upload_id = String::from(label);
    upload_id.extend(std::iter::repeat_n(
        '.',
        crate::UPLOAD_ID_LEN - upload_id.len(),
    ));
    crate::UploadId::try_from(upload_id).unwrap()
}

fn next_stream_generation_for_test(
    map: &LocalClusterMap,
    pg_id: PgId,
    bucket: &BucketName,
    key: &ObjectKey,
) -> GenerationId {
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    crate::PgMetadataStore::next_generation_id(&*pg, bucket, key).unwrap()
}

fn sse_s3_multipart_test_encryption() -> crate::ObjectEncryption {
    crate::tests::sse_s3_multipart_segment_test_fixture(b"", 1, 0).encryption
}

fn append_encrypted_test_multipart_stream_segment(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    session_id: &crate::SessionId,
    segment_index: u32,
    encrypted: &crate::tests::SseS3SegmentTestFixture,
) -> crate::StreamUploadSegmentRecord {
    let (_target, mut segment) = cluster
        .prepare_stream_segment_append(
            bucket,
            key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
        )
        .unwrap();
    let written_shards = cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let shard_batch = written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    let shard_integrity = crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
        segment.data_pg_id,
        crate::EcShape {
            k: segment.ec_k,
            m: segment.ec_m,
        },
        &segment.segment_okh,
        segment.segment_vid,
        encrypted.storage_bytes.len() as u64,
        segment.segment_crc64,
        &shard_batch,
    )
    .unwrap()
    .durable_record();
    cluster
        .commit_stream_segment_append(
            bucket,
            key,
            session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap();
    segment.shard_integrity = Some(shard_integrity);
    segment
}

fn stream_segment_with_shard_integrity(
    mut segment: crate::StreamUploadSegmentRecord,
    stored_segment_size: usize,
    written_shards: &[crate::WrittenShardAck],
) -> crate::StreamUploadSegmentRecord {
    let shard_batch = written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    segment.shard_integrity = Some(
        crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
            segment.data_pg_id,
            crate::EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            &segment.segment_okh,
            segment.segment_vid,
            stored_segment_size as u64,
            segment.segment_crc64,
            &shard_batch,
        )
        .unwrap()
        .durable_record(),
    );
    segment
}

fn encrypted_test_stream_segment_read_request(
    segment: &crate::StreamUploadSegmentRecord,
    encrypted: &crate::tests::SseS3SegmentTestFixture,
) -> crate::SegmentStoredBytesRequest {
    crate::SegmentStoredBytesRequest {
        data_pg_id: segment.data_pg_id,
        segment_okh: segment.segment_okh,
        segment_vid: segment.segment_vid,
        stored_size: encrypted.storage_bytes.len(),
        segment_crc64: encrypted.storage_crc64,
        ec: EcShape {
            k: segment.ec_k,
            m: segment.ec_m,
        },
    }
}

fn encrypted_test_multipart_part_segment_read_request(
    segment: &crate::MultipartPartSegmentRecord,
    encrypted: &crate::tests::SseS3SegmentTestFixture,
) -> crate::SegmentStoredBytesRequest {
    crate::SegmentStoredBytesRequest {
        data_pg_id: segment.data_pg_id,
        segment_okh: segment.segment_okh,
        segment_vid: segment.segment_vid,
        stored_size: encrypted.storage_bytes.len(),
        segment_crc64: encrypted.storage_crc64,
        ec: EcShape {
            k: segment.ec_k,
            m: segment.ec_m,
        },
    }
}

fn assert_encrypted_test_stream_segment_stored(
    cluster: &crate::StorageCluster,
    segment: &crate::StreamUploadSegmentRecord,
    encrypted: &crate::tests::SseS3SegmentTestFixture,
) {
    let mut readback = Vec::new();
    cluster
        .read_segment_payload_stored_bytes_into(
            encrypted_test_stream_segment_read_request(segment, encrypted),
            &mut readback,
        )
        .unwrap();
    assert_eq!(readback, encrypted.storage_bytes);
}

fn seed_multipart_upload_record(
    map: &LocalClusterMap,
    node_id: NodeId,
    pg_id: u32,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    upload_id: &crate::UploadId,
    state: crate::UploadState,
) {
    let node = map.node(node_id).unwrap().storage_node();
    let pg = node.get_pg(pg_id).unwrap();
    crate::PgMetadataStore::create_multipart_upload(
        &*pg,
        &crate::CreateMultipartUploadReq {
            upload_id: upload_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            tags: None,
            metadata_blob: crate::SerializedMetadataBlob::default(),
            system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
            initiator: crate::OwnerIdentity::from_principal("owner"),
            owner: crate::OwnerIdentity::from_principal("owner"),
            acl_grants: crate::AclGrants::default(),
            public_read: false,
            object_lock: crate::ObjectLockState::default(),
            checksum: None,
            encryption: crate::tests::metadata_only_test_encryption(),
        },
    )
    .unwrap();
    if state != crate::UploadState::InProgress {
        crate::PgMetadataStore::set_upload_state(&*pg, upload_id, state).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
}

fn upload_streamed_test_multipart_part(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    upload_id: &crate::UploadId,
    part_number: u32,
    session_seed: [u8; 16],
    payload: &[u8],
) -> (
    Vec<ShardKey>,
    crate::MultipartPartRecord,
    crate::MultipartPartSegmentRecord,
    crate::tests::SseS3SegmentTestFixture,
) {
    let session_seed = session_seed[0];
    let session_nonce = STREAMED_MULTIPART_PART_SESSION_NONCE.fetch_add(1, Ordering::SeqCst);
    let session_id = crate::SessionId::try_from(format!(
        "{session_nonce:016x}{:014x}{session_seed:02x}",
        u64::from(part_number),
    ))
    .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(bucket, key, upload_id)
        .unwrap();
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(
        payload,
        u16::try_from(part_number).expect("test part number must fit the durable nonce scope"),
        0,
    );
    assert_eq!(
        upload.encryption, encrypted.encryption,
        "payload-bearing multipart fixtures must bind ciphertext to the upload encryption state"
    );
    let authorized_upload = crate::AuthorizedMultipartUploadRecord::assume_authorized(upload);
    cluster
        .create_upload_part_stream_session(&authorized_upload, part_number, &session_id)
        .unwrap();

    let (_target, segment) = cluster
        .prepare_stream_segment_append(
            bucket,
            key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
        )
        .unwrap();
    assert_eq!(
        segment.segment_okh,
        crate::stream_segment_key_hash(&session_id, segment.segment_index)
    );
    let written_shards = cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let shard_batch = written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    let shard_integrity = crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
        segment.data_pg_id,
        crate::EcShape {
            k: segment.ec_k,
            m: segment.ec_m,
        },
        &segment.segment_okh,
        segment.segment_vid,
        encrypted.storage_bytes.len() as u64,
        segment.segment_crc64,
        &shard_batch,
    )
    .unwrap()
    .durable_record();
    cluster
        .commit_stream_segment_append(
            bucket,
            key,
            &session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap();

    assert_encrypted_test_stream_segment_stored(cluster, &segment, &encrypted);

    cluster
        .finalize_upload_part_stream(
            bucket,
            key,
            stream_part_finalize_input(
                upload_id,
                &session_id,
                part_number,
                encrypted.logical_size,
                encrypted.payload_crc64,
            ),
            |_| {
                Ok::<_, ()>(crate::PreparedStreamPartCommit {
                    value: (),
                    last_modified: 123,
                    checksum: None,
                })
            },
        )
        .unwrap()
        .unwrap();
    let mut completion_snapshot = cluster
        .load_multipart_completion_snapshot(&authorized_upload, &[part_number])
        .unwrap();
    assert_eq!(completion_snapshot.part_records.len(), 1);
    let part = completion_snapshot.part_records.remove(0);

    let uploaded_segment = crate::MultipartPartSegmentRecord {
        shard_integrity: Some(shard_integrity),
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
        part_number,
        segment_index: segment.segment_index,
        size: segment.size,
        segment_crc64: segment.segment_crc64,
        segment_okh: segment.segment_okh,
        segment_vid: segment.segment_vid,
        data_pg_id: segment.data_pg_id,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
    };
    (
        written_shards
            .into_iter()
            .map(|written| written.key)
            .collect(),
        part,
        uploaded_segment,
        encrypted,
    )
}

fn set_route_primary(map: &mut LocalClusterMap, pg_id: u32, primary_node_id: NodeId) {
    let route = map.pg_routes.get_mut(&PgId::new(pg_id)).unwrap();
    route.acting_set = Arc::from([NodeId::new(0), NodeId::new(1), NodeId::new(2)]);
    route.primary_node_id = primary_node_id;
}

fn set_route_state(map: &mut LocalClusterMap, pg_id: u32, state: PgState) {
    map.pg_routes.get_mut(&PgId::new(pg_id)).unwrap().state = state;
}

mod ack_delegation;
mod allocation_lifetime;
mod bucket_commands;
mod bucket_delete;
mod cleanup_discovery;
mod command_fanout;
mod command_recovery;
mod direct_put;
mod late_stream_cleanup;
mod metadata_replay;
mod multipart;
mod multipart_authority_race;
mod multipart_completion;
mod multipart_trace;
mod object_commands;
mod object_metadata;
mod object_read;
mod payload_reclaim;
mod placement;
mod reclaim_trace;
mod shard_scavenger;
mod stream_commands;
mod stream_put;
mod stream_release_ownership;
mod trace;
mod unix_clients;

use trace::{current_cluster, trace_node_ids};

#[test]
fn fresh_command_admission_is_independent_and_releases_before_recovery_wait() {
    let runtime = Arc::new(LocalClusterRuntimeState::new());
    let pg = PgId::new(1);
    let command = create_bucket_metadata_command(pg, 1, BucketName::try_from("bucket").unwrap());
    let mut budget = crate::cluster::RequestWorkBudget::new(Duration::from_secs(5), None);
    budget.admit_fresh_command(&runtime, pg);
    assert!(budget.fresh_turn.is_some());
    let queue = runtime.fresh_command_queues.lock().unwrap()[&pg].clone();
    assert!(runtime.metadata_command_pg_lock(pg).try_lock().is_some());
    assert!(runtime
        .fresh_command_turn(PgId::new(2), budget.deadline())
        .is_some());
    assert!(runtime.fresh_command_turn(pg, Instant::now()).is_none());
    assert!(runtime.fresh_command_turn(pg, budget.deadline()).is_none());
    assert_eq!(queue.waiting_for_test(), 0);
    assert!(queue.try_lock().is_none());

    let MetadataCommandRecoveryAdmission::Leader(owner) =
        runtime.join_metadata_command_recovery(pg, &command)
    else {
        panic!("recovery must bypass fresh admission");
    };
    let selected = Arc::new(Barrier::new(2));
    runtime.test_install_metadata_command_recovery_owner_completion_hook(
        pg,
        &command,
        Arc::clone(&selected),
    );
    let waiter =
        thread::spawn(move || runtime.join_publication_recovery(pg, &command, &mut budget, true));
    selected.wait();
    let _next = queue
        .try_lock()
        .expect("a recovery waiter must relinquish its turn");
    drop(owner);
    assert!(matches!(
        waiter.join().unwrap(),
        MetadataCommandRecoveryAdmission::Waited { .. }
    ));
}
