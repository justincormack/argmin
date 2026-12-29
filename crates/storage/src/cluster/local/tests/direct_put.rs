// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::metadata_command::ReleaseObjectGenerationCommand;

#[path = "direct_put_payload_model.rs"]
mod payload_model;

#[path = "direct_put_overlap_model.rs"]
mod overlap_model;

#[path = "direct_put_reservation_placement.rs"]
mod reservation_placement;

#[path = "allocator_install.rs"]
mod allocator_install;

#[path = "direct_put_scope.rs"]
mod scope;

#[path = "direct_put_cleanup_retry.rs"]
mod cleanup_retry;

#[path = "direct_put_snapshot_cleanup.rs"]
mod snapshot_cleanup;

#[derive(Clone, Copy)]
struct DirectPayloadTestIdentity {
    data_pg_id: u32,
    ec: EcShape,
    segment_okh: [u8; 16],
    segment_vid: GenerationId,
}

fn direct_payload_test_identity(
    payload: &crate::DirectPutPayloadWrite<'_>,
) -> DirectPayloadTestIdentity {
    DirectPayloadTestIdentity {
        data_pg_id: payload.written.data_pg_id,
        ec: payload.written.ec,
        segment_okh: payload.segment_okh,
        segment_vid: payload.segment_vid,
    }
}

fn prepared_encrypted_direct_put(
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    versioning: crate::BucketVersioningState,
    plaintext: &[u8],
    fixture: &crate::tests::SseS3SegmentTestFixture,
) -> crate::PreparedDirectPutObjectCommit {
    crate::PreparedDirectPutObjectCommit {
        versioning,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        etag_crc64: checksum::crc64::checksum(plaintext),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption: fixture.encryption.clone(),
        bucket_write_reservation: acquire_test_bucket_write_proof(
            cluster,
            bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        ),
    }
}

fn assert_direct_payload_shards_exist(
    cluster: &crate::StorageCluster,
    identity: DirectPayloadTestIdentity,
) {
    for shard_index in 0..identity.ec.k + identity.ec.m {
        assert!(cluster
            .test_payload_shard_file_exists(
                identity.data_pg_id,
                identity.ec,
                &identity.segment_okh,
                identity.segment_vid,
                shard_index,
            )
            .unwrap());
    }
}

fn assert_direct_payload_staging_cleaned(
    map: &LocalClusterMap,
    cluster: &crate::StorageCluster,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    reservation_id: &crate::SessionId,
    identity: DirectPayloadTestIdentity,
) {
    for shard_index in 0..identity.ec.k + identity.ec.m {
        assert!(!cluster
            .test_payload_shard_file_exists(
                identity.data_pg_id,
                identity.ec,
                &identity.segment_okh,
                identity.segment_vid,
                shard_index,
            )
            .unwrap());
    }
    let object_pg_id = cluster.object_metadata_pg(bucket, key).pg_id().get();
    for node in map.nodes.values() {
        let node = node.storage_node();
        let pg = node.get_pg(object_pg_id).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                bucket,
                key,
                reservation_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }
}

fn assert_single_generation_release(
    map: &LocalClusterMap,
    pg_id: u32,
    bucket: &BucketName,
    key: &ObjectKey,
    reservation_id: &crate::SessionId,
) {
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(pg_id).unwrap();
        let last = pg
            .metadata_command_replica_state()
            .unwrap()
            .applied_log_index;
        let releases = pg
            .retained_metadata_command_log_entries(
                node.node_id().as_u32(),
                ClusterEpoch::INITIAL,
                MetadataCommandLogIndex::new(1).unwrap(),
                MetadataCommandLogIndex::new(last).unwrap(),
            )
            .unwrap()
            .into_iter()
            .filter(|entry| {
                matches!(
                    &entry.kind,
                    crate::metadata_command::MetadataCommandLogRangeEntryKind::Applied(command)
                        if matches!(command.payload(),
                            MetadataCommandPayload::ReleaseObjectGeneration(release)
                                if release.matches_request(bucket, key, reservation_id))
                )
            })
            .count();
        assert_eq!(
            releases,
            1,
            "cleanup must publish one release on {:?}",
            node.node_id()
        );
    }
}

#[test]
fn direct_put_rejected_precondition_releases_generation_once() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("single-release");
    let key = crate::tests::object_key("object");
    create_test_bucket(&cluster, &bucket);
    let reservation_id = crate::tests::stream_session_id("rejected-put");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"rejected Direct PUT staging";
    let segment_okh = [0x71; 16];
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
    let identity = DirectPayloadTestIdentity {
        data_pg_id: written.data_pg_id,
        ec: written.ec,
        segment_okh,
        segment_vid: generation_id,
    };
    assert_direct_payload_shards_exist(&cluster, identity);
    let request = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: reservation_id.clone(),
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(&request, &written.written_shards, |_| {
            Err::<(), _>("precondition rejected")
        })
        .unwrap();
    assert!(matches!(outcome, Err("precondition rejected")));
    assert_single_generation_release(&map, 0, &bucket, &key, &reservation_id);
    assert_direct_payload_staging_cleaned(&map, &cluster, &bucket, &key, &reservation_id, identity);
    assert_bucket_write_reservations_released(&map, &bucket);
    assert!(pending_metadata_command_for_test(&map, PgId::new(0), &bucket).is_none());
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(0).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
}

#[test]
fn opaque_direct_put_payload_rejects_crossed_object_routes() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-handle-bucket");
    let other_bucket = crate::tests::bucket_name("direct-put-handle-other-bucket");
    let key = crate::tests::object_key("direct-put-handle-key");
    let other_key = crate::tests::object_key("direct-put-handle-other-key");
    create_test_bucket(&cluster, &bucket);
    create_test_bucket(&cluster, &other_bucket);

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let crossed_key_route = admission
        .active_put_object_route(&bucket, &other_key)
        .unwrap();
    let plaintext = b"opaque direct payload";
    let fixture = crate::tests::sse_s3_segment_test_fixture(plaintext, 0);
    let crossed_reservation_id = crate::tests::stream_session_id("cross-gen");
    let crossed_reservation = route
        .test_reserve_generation_with_id(&crossed_reservation_id)
        .unwrap();
    let error = crossed_key_route
        .write_direct_object_payload(
            crossed_reservation.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "invalid_request");
    let object_pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id().get();
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(object_pg_id).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &crossed_reservation_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }

    let commit_reservation_id = crate::tests::stream_session_id("opaque-commit");
    let commit_generation_id = route
        .test_reserve_generation_with_id(&commit_reservation_id)
        .unwrap();
    let commit_payload = route
        .write_direct_object_payload(
            commit_generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let commit_identity = direct_payload_test_identity(&commit_payload);
    assert_direct_payload_shards_exist(&cluster, commit_identity);
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        plaintext,
        &fixture,
    );

    let error = crossed_key_route
        .commit_direct_object(commit_payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "invalid_request");
    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &commit_reservation_id,
        commit_identity,
    );

    let discard_reservation_id = crate::tests::stream_session_id("opaque-discard");
    let discard_generation_id = route
        .test_reserve_generation_with_id(&discard_reservation_id)
        .unwrap();
    let discard_payload = route
        .write_direct_object_payload(
            discard_generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let discard_identity = direct_payload_test_identity(&discard_payload);
    assert_direct_payload_shards_exist(&cluster, discard_identity);
    let crossed_bucket_route = admission
        .active_put_object_route(&other_bucket, &key)
        .unwrap();
    let error = crossed_bucket_route
        .discard_direct_object_payload(discard_payload)
        .unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "invalid_request");
    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &discard_reservation_id,
        discard_identity,
    );
}

#[test]
fn opaque_direct_put_payload_rejects_same_epoch_cross_cluster_commit_and_cleans_owner() {
    let issuer_tmp = test_util::tempdir();
    let receiver_tmp = test_util::tempdir();
    let issuer_map = Arc::new(
        LocalClusterMap::open(
            issuer_tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let receiver_map = Arc::new(
        LocalClusterMap::open(
            receiver_tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let issuer = current_cluster(&issuer_map);
    let receiver = current_cluster(&receiver_map);
    assert_eq!(issuer.cluster_epoch(), receiver.cluster_epoch());
    let bucket = crate::tests::bucket_name("cross-cluster-direct-put");
    let key = crate::tests::object_key("same-subject");
    create_test_bucket(&issuer, &bucket);
    create_test_bucket(&receiver, &bucket);

    let issuer_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&issuer));
    let receiver_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&receiver));
    let issuer_admission = issuer_handle.admit_current_route().unwrap();
    let receiver_admission = receiver_handle.admit_current_route().unwrap();
    let issuer_route = issuer_admission
        .active_put_object_route(&bucket, &key)
        .unwrap();
    let receiver_route = receiver_admission
        .active_put_object_route(&bucket, &key)
        .unwrap();
    let plaintext = b"same epoch issuer payload";
    let fixture = crate::tests::sse_s3_segment_test_fixture(plaintext, 0);
    let reservation_id = crate::tests::stream_session_id("cross-cluster");
    let generation_id = issuer_route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let payload = issuer_route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&payload);
    assert_direct_payload_shards_exist(&issuer, payload_identity);
    let prepared = prepared_encrypted_direct_put(
        &receiver,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        plaintext,
        &fixture,
    );

    let error = receiver_route
        .commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "invalid_request");
    assert_direct_payload_staging_cleaned(
        &issuer_map,
        &issuer,
        &bucket,
        &key,
        &reservation_id,
        payload_identity,
    );
    let receiver_pg_id = receiver.object_metadata_pg(&bucket, &key).pg_id().get();
    for node_id in trace_node_ids() {
        let pg = receiver_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(receiver_pg_id)
            .unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
}

#[test]
fn direct_put_generation_reservations_are_minted_exclusively_and_drop_independently() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("dropped-direct-put-generation");
    let key = crate::tests::object_key("unencrypted-payload");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let first_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let first = route.reserve_generation(&first_proof).unwrap();
    let first_id = first.reservation_id.clone();
    let first_generation = first.generation_id();
    let second_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let second = route.reserve_generation(&second_proof).unwrap();
    let second_id = second.reservation_id.clone();
    let second_generation = second.generation_id();

    assert_ne!(first_id, second_id);
    assert_ne!(first_generation, second_generation);
    let object_pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id().get();
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(object_pg_id).unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg, &bucket, &key, &first_id,
            )
            .unwrap(),
            first_generation
        );
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg, &bucket, &key, &second_id,
            )
            .unwrap(),
            second_generation
        );
    }

    drop(first);

    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(object_pg_id).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg, &bucket, &key, &first_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg, &bucket, &key, &second_id,
            )
            .unwrap(),
            second_generation
        );
    }

    drop(second);

    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(object_pg_id).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg, &bucket, &key, &second_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }
    cluster
        .release_bucket_write_reservation_proof(&first_proof)
        .unwrap();
    cluster
        .release_bucket_write_reservation_proof(&second_proof)
        .unwrap();
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_generation_reservation_rejects_crossed_bucket_write_authority_before_mutation() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-proof-subject");
    let key = crate::tests::object_key("target");
    let crossed_key = crate::tests::object_key("crossed");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();

    let cases = [
        (
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(crossed_key.as_str()),
            crate::tests::stream_session_id("cross-key"),
        ),
        (
            crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
            crate::tests::stream_session_id("cross-op"),
        ),
    ];
    let object_pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id().get();
    for (operation, target, reservation_id) in cases {
        let proof = acquire_test_bucket_write_proof(&cluster, &bucket, operation, target);
        let error = route
            .test_reserve_generation_with_id_and_proof(&reservation_id, &proof)
            .unwrap_err();
        assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
        assert_eq!(error.diagnostic_cause_label(), "invalid_request");
        for node in map.nodes.values() {
            let pg = node.storage_node().get_pg(object_pg_id).unwrap();
            assert!(matches!(
                crate::PgMetadataStore::get_object_generation_reservation(
                    &*pg,
                    &bucket,
                    &key,
                    &reservation_id,
                ),
                Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
            ));
        }
        cluster
            .release_bucket_write_reservation_proof(&proof)
            .unwrap();
        assert_bucket_write_reservations_released(&map, &bucket);
    }

    let reservation_id = crate::tests::stream_session_id("cross-inc");
    let proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let mut crossed_incarnation = proof.clone();
    crossed_incarnation.bucket_incarnation_generation = crossed_incarnation
        .bucket_incarnation_generation
        .checked_add(1)
        .unwrap();
    let error = route
        .test_reserve_generation_with_id_and_proof(&reservation_id, &crossed_incarnation)
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::DirectPutFailureKind::MetadataCommandContention
    );
    assert_eq!(
        error.diagnostic_cause_label(),
        "bucket_write_reservation_conflict"
    );
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(object_pg_id).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &reservation_id,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }
    cluster
        .release_bucket_write_reservation_proof(&proof)
        .unwrap();
    assert_bucket_write_reservations_released(&map, &bucket);

    let valid_reservation_id = crate::tests::stream_session_id("valid-after");
    let valid_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let valid = route
        .test_reserve_generation_with_id_and_proof(&valid_reservation_id, &valid_proof)
        .unwrap();
    assert_eq!(
        valid.generation_id(),
        crate::GenerationId::MIN,
        "rejected proof subjects must not advance the object-generation allocator"
    );
    drop(valid);
    cluster
        .release_bucket_write_reservation_proof(&valid_proof)
        .unwrap();
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn dropping_armed_direct_put_payload_cleans_issuer_staging() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("dropped-direct-put");
    let key = crate::tests::object_key("uncommitted");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("drop-direct");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let encryption = crate::tests::metadata_only_test_encryption();
    let payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&encryption),
            20,
            b"drop cleans payload",
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&payload);
    assert_direct_payload_shards_exist(&cluster, payload_identity);

    drop(payload);

    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &reservation_id,
        payload_identity,
    );
}

#[test]
fn direct_put_payload_rejects_same_nonce_changed_key_material_before_command_construction() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-encryption-subject");
    let key = crate::tests::object_key("crossed-instance");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("encryption-cross");
    let reservation = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let plaintext = b"encryption-subject payload";
    let fixture = crate::tests::sse_s3_segment_test_fixture(plaintext, 0);
    let payload = route
        .write_direct_object_payload(
            reservation.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&payload);
    let mut prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        plaintext,
        &fixture,
    );
    let crate::ObjectEncryption::SseS3(staged_encryption) = &fixture.encryption else {
        panic!("direct PUT test fixture must use SSE-S3");
    };
    prepared.encryption = crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
        staged_encryption.wrapping_key_id(),
        *staged_encryption.wrap_nonce(),
        [0xa5; crate::SSE_S3_WRAPPED_DEK_LEN],
        *staged_encryption.segment_nonce_prefix(),
    ));
    let crate::ObjectEncryption::SseS3(prepared_encryption) = &prepared.encryption else {
        unreachable!("prepared encryption was constructed as SSE-S3");
    };
    assert_eq!(
        prepared_encryption.wrap_nonce(),
        staged_encryption.wrap_nonce()
    );
    assert_ne!(prepared.encryption, fixture.encryption);

    let error = route.commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()));
    let error = error.unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "invalid_request");
    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &reservation_id,
        payload_identity,
    );
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn matching_pending_direct_put_retries_transient_abandonment_scan_and_preserves_fatal_error() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-inspection-failure");
    let key = crate::tests::object_key("pending-command");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("inspect-failure");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    let data = b"payload owned by a matching pending command";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&payload);
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        data,
        &fixture,
    );
    let request = encrypted_direct_put_commit_req_with_bucket_write_proof(
        EncryptedDirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: reservation_id.clone(),
            generation_id: expected_generation_id,
            versioning: crate::BucketVersioningState::Disabled,
            segment_okh: payload.segment_okh,
            written: &payload.written,
            plaintext: data,
            encrypted: &fixture,
        },
        prepared.bucket_write_reservation.clone(),
    );
    let shard_batch: Vec<(&ShardKey, WriteAck)> = payload
        .written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect();
    cluster
        .register_payload_shard_acks(request.data_pg_id, &shard_batch)
        .unwrap();
    let pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id();
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let command = cluster
        .prepare_commit_direct_put_object_command(
            pg_id,
            &pg,
            &request,
            &payload.written.written_shards,
            crate::VersionId::Null,
            request.bucket_write_reservation.clone(),
        )
        .unwrap();
    drop(pg);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls_for_hook = Arc::clone(&hook_calls);
    let hook_guard = cluster.test_install_before_direct_put_abandoned_log_inspection_hook(
        Arc::new(move |command| {
            assert!(matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(_)
            ));
            if hook_calls_for_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(StoreError::StorageRpc {
                    node_id: 2,
                    operation: "injected direct PUT abandonment observation",
                    failure: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                    detail: crate::StorageNodeFailureDetail::new(
                        "transient response loss before fatal observation",
                    ),
                }
                .into());
            }
            Err(StoreError::MetadataCommandLogChecksumMismatch {
                node_id: 2,
                pg_id: command.id().pg_id().get(),
                cluster_epoch: command.id().cluster_epoch(),
                log_index: command.id().log_index().get(),
                stored_checksum: 1,
                computed_checksum: 2,
            }
            .into())
        }),
    );
    let error = route
        .commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert_eq!(error.kind(), crate::DirectPutFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "store_integrity_failure");
    assert!(hook_calls.load(Ordering::SeqCst) >= 2);

    let retained = pending_metadata_command_for_test(&map, pg_id, &bucket)
        .expect("matching durable command must remain pending");
    assert_eq!(retained.id(), command.id());
    assert_direct_payload_shards_exist(&cluster, payload_identity);
    for node_id in trace_node_ids() {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &reservation_id,
            )
            .unwrap(),
            expected_generation_id,
            "durable pending ownership must retain the generation reservation"
        );
    }

    drop(hook_guard);
}

#[test]
fn matching_published_direct_put_returns_before_trailing_payload_ack_work() {
    let tmp = test_util::tempdir();
    let node_ids = trace_node_ids();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &node_ids,
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-published-handoff");
    let key = crate::tests::object_key("pending-command");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("published");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    let data = b"payload owned by a published pending command";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        data,
        &fixture,
    );
    let request = encrypted_direct_put_commit_req_with_bucket_write_proof(
        EncryptedDirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id: expected_generation_id,
            versioning: crate::BucketVersioningState::Disabled,
            segment_okh: payload.segment_okh,
            written: &payload.written,
            plaintext: data,
            encrypted: &fixture,
        },
        prepared.bucket_write_reservation.clone(),
    );
    let pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id();
    let primary = map
        .metadata_pg_primary_node(cluster.operation_epoch(), pg_id)
        .unwrap();
    let primary_pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let command = cluster
        .prepare_commit_direct_put_object_command(
            pg_id,
            &primary_pg,
            &request,
            &payload.written.written_shards,
            crate::VersionId::Null,
            request.bucket_write_reservation.clone(),
        )
        .unwrap();
    drop(primary_pg);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .mark_pending_metadata_command_publication_started(primary.node_id().as_u32(), &command)
        .unwrap();
    let witness = node_ids
        .iter()
        .copied()
        .find(|node_id| *node_id != primary.node_id())
        .unwrap();
    for node_id in [witness, primary.node_id()] {
        map.node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap()
            .apply_metadata_command_and_record(node_id.as_u32(), &command)
            .unwrap();
    }
    let trailing = node_ids
        .iter()
        .copied()
        .find(|node_id| *node_id != witness && *node_id != primary.node_id())
        .unwrap();

    let scan_hook =
        cluster.test_install_before_direct_put_abandoned_log_inspection_hook(Arc::new(|_| {
            Err(StoreError::StorageRpc {
                node_id: 2,
                operation: "injected published direct PUT abandonment observation",
                failure: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                detail: crate::StorageNodeFailureDetail::new(
                    "injected response loss after direct PUT publication",
                ),
            }
            .into())
        }));
    let budget_command = command.clone();
    let budget_hook = cluster.test_install_direct_put_abandonment_observation_budget_hook(
        Arc::new(move |command| command == &budget_command),
    );
    let ack_registration_calls = Arc::new(AtomicUsize::new(0));
    let ack_registration_calls_for_hook = Arc::clone(&ack_registration_calls);
    let ack_registration_hook = cluster
        .test_install_before_direct_put_payload_ack_registration_hook(Arc::new(move || {
            ack_registration_calls_for_hook.fetch_add(1, Ordering::SeqCst);
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "published direct PUT continued into payload acknowledgement registration"
                    .to_owned(),
            })
        }));
    let outcome = route
        .commit_direct_object(payload, &prepared, |_| -> Result<(), ()> {
            panic!("matching published direct PUT must not rerun its precondition")
        })
        .unwrap()
        .unwrap();
    drop(ack_registration_hook);
    drop(budget_hook);
    drop(scan_hook);

    assert_eq!(
        ack_registration_calls.load(Ordering::SeqCst),
        0,
        "confirmed publication must return before payload acknowledgement work"
    );
    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_size, data.len() as u64);
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone()),
        "confirmed publication must leave trailing convergence to recovery"
    );
    let trailing_pg = map
        .node(trailing)
        .unwrap()
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*trailing_pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
}

#[test]
fn physically_mismatched_pending_direct_put_partitions_mixed_overlap_cleanup() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &trace_node_ids(),
            &[0],
            SharedStorageNode::DEFAULT_EC_SHAPE,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("direct-put-physical-mismatch");
    let key = crate::tests::object_key("pending-command");
    create_test_bucket(&cluster, &bucket);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("phys-mismatch");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    let data = b"payload whose staging keys overlap the pending command";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let pending_payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&pending_payload);
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Disabled,
        data,
        &fixture,
    );
    let mut pending_request = encrypted_direct_put_commit_req_with_bucket_write_proof(
        EncryptedDirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: reservation_id.clone(),
            generation_id: expected_generation_id,
            versioning: crate::BucketVersioningState::Disabled,
            segment_okh: pending_payload.segment_okh,
            written: &pending_payload.written,
            plaintext: data,
            encrypted: &fixture,
        },
        prepared.bucket_write_reservation.clone(),
    );
    assert!(
        payload_identity.ec.m > 0,
        "the regression requires at least one parity shard"
    );
    pending_request.ec = EcShape {
        k: payload_identity.ec.k,
        m: payload_identity.ec.m - 1,
    };
    let command_shard_count = usize::from(pending_request.ec.k + pending_request.ec.m);
    assert!(
        command_shard_count < usize::from(payload_identity.ec.k + payload_identity.ec.m),
        "the regression requires caller shards beyond the command's overlapping prefix"
    );
    let shard_batch: Vec<(&ShardKey, WriteAck)> = pending_payload
        .written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect();
    cluster
        .register_payload_shard_acks(pending_request.data_pg_id, &shard_batch)
        .unwrap();
    let pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id();
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    let command = cluster
        .prepare_commit_direct_put_object_command(
            pg_id,
            &pg,
            &pending_request,
            &pending_payload.written.written_shards[..command_shard_count],
            crate::VersionId::Null,
            pending_request.bucket_write_reservation.clone(),
        )
        .unwrap();
    drop(pg);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    pending_payload.disarm();

    let mismatched_payload = route
        .test_write_direct_object_payload_for_generation(
            &reservation_id,
            expected_generation_id,
            &fixture.encryption,
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    assert_eq!(
        direct_payload_test_identity(&mismatched_payload).segment_okh,
        payload_identity.segment_okh,
        "the regression must exercise overlapping command staging keys"
    );
    let error = route
        .commit_direct_object(mismatched_payload, &prepared, |_| -> Result<(), ()> {
            panic!("a physically mismatched pending command must not enter recovery")
        })
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::DirectPutFailureKind::MetadataCommandContention
    );
    assert_eq!(
        error.diagnostic_cause_label(),
        "store_metadata_command_contention"
    );

    let retained = pending_metadata_command_for_test(&map, pg_id, &bucket)
        .expect("physically mismatched command must remain pending");
    assert_eq!(retained.id(), command.id());
    for shard_index in 0..payload_identity.ec.k + payload_identity.ec.m {
        assert_eq!(
            cluster
                .test_payload_shard_file_exists(
                    payload_identity.data_pg_id,
                    payload_identity.ec,
                    &payload_identity.segment_okh,
                    payload_identity.segment_vid,
                    shard_index,
                )
                .unwrap(),
            usize::from(shard_index) < command_shard_count,
            "command-owned overlap must survive while caller-only shards are cleaned"
        );
    }
    for node_id in trace_node_ids() {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &reservation_id,
            )
            .unwrap(),
            expected_generation_id,
            "the pending command must retain its generation reservation"
        );
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
}

#[test]
fn direct_put_fanout_rejects_live_crossed_reservation_subjects() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("direct-put-crossed-proof-bucket");
    let key = crate::tests::object_key("direct-put-crossed-proof-key");
    create_test_bucket(&cluster, &bucket);

    let reservation_id = crate::tests::stream_session_id("crossed-proof");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let operation_reservation = cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let operation_proof =
        crate::metadata_command::BucketWriteReservationProof::from(&operation_reservation.record);
    let target_reservation = cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some("direct-put-other-key"),
        )
        .unwrap();
    let target_proof =
        crate::metadata_command::BucketWriteReservationProof::from(&target_reservation.record);

    let pg_id = PgId::new(0);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let write_sequence = primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .next_object_write_sequence(bucket.as_str(), key.as_str())
        .unwrap();
    let command_with_proof = |proof| {
        MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                pg_id,
                map.test_next_metadata_command_log_index(pg_id),
            ),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(
                crate::metadata_command::CommitDirectPutObjectCommand {
                    staging: None,
                    object: crate::PutLiveObjectReq {
                        bucket: bucket.clone(),
                        key: key.clone(),
                        version_id: crate::VersionId::Null,
                        owner: crate::OwnerIdentity::from_principal("owner"),
                        acl_grants: crate::AclGrants::default(),
                        public_read: false,
                        generation_id,
                        size: 0,
                        etag: crate::ObjectEtag::single_part(checksum::crc64::checksum(&[])),
                        ec: ec_shape,
                        layout: crate::ObjectLayout::Standard,
                        tags: None,
                        metadata_blob: Some(crate::SerializedMetadataBlob::default()),
                        system_metadata_blob: Some(crate::SerializedSystemMetadataBlob::default()),
                        object_lock: crate::ObjectLockState::default(),
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                    segments: Vec::new(),
                    generation_reservation_id: reservation_id.clone(),
                    write_sequence,
                    last_modified_millis: 1,
                    stale_payload: None,
                    bucket_write_reservation: proof,
                },
            )),
        )
    };

    for (case, proof) in [
        ("operation", operation_proof.clone()),
        ("target", target_proof),
    ] {
        let command = command_with_proof(proof);
        let error = cluster
            .validate_metadata_command_bucket_write_reservation(&command)
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::BucketSnapshotLoadError::Metadata(
                    crate::MetadataError::BucketWriteReservationConflict { .. }
                )
            ),
            "crossed direct PUT proof {case} must fail central fanout validation, got {error:?}"
        );
    }

    let command = command_with_proof(operation_proof);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let states = node_ids.map(|node_id| {
        map.node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap()
            .metadata_command_replica_state()
            .unwrap()
    });
    let error = cluster
        .drain_pending_object_metadata_commands_for_bucket(pg_id, &bucket)
        .unwrap_err();
    assert!(
        matches!(
            error,
            crate::ObjectPgActionError::Store(crate::StoreError::RouteCapabilitySubjectMismatch {
                operation: "put-object-terminal-generation-owner"
            })
        ),
        "{error:?}"
    );
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket).as_ref(),
        Some(&command)
    );
    assert_eq!(
        crate::PgMetadataStore::durable_bucket_write_reservation(
            &*primary.storage_node().get_pg(pg_id.get()).unwrap(),
            &bucket,
            &operation_reservation.record.reservation_id,
        )
        .unwrap()
        .as_ref(),
        Some(&operation_reservation.record),
    );
    for (node_id, before) in node_ids.into_iter().zip(states) {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(pg.metadata_command_replica_state().unwrap(), before);
        assert!(!pg
            .metadata_command_abandoned(node_id.as_u32(), &command)
            .unwrap());
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &reservation_id
            )
            .unwrap(),
            generation_id
        );
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
}

#[test]
fn direct_put_terminal_install_conflict_reinspects_before_draining_newer_command() {
    let _guard = lock_metadata_command_apply_hook_test();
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
    let bucket = bucket_for_pg(topology, 1, "direct-put-pending-race-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    let newer_key = key_for_object_pg(topology, &bucket, 2, "newer-");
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

    let loser_payload = b"loser direct put";
    let loser_reservation_id =
        crate::SessionId::try_from("11111111111111111111111111111111".to_string()).unwrap();
    let loser_generation_id = first_cluster
        .reserve_put_object_generation(&bucket, &key, &loser_reservation_id)
        .unwrap();
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &first_cluster,
        &bucket,
        &key,
        loser_generation_id,
        0,
        &[0x91; 16],
        loser_payload,
    )
    .unwrap();
    let loser_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: [0x91; 16],
            written: &loser_written,
        },
    );

    let winner_payload = b"winner direct put";
    let winner_reservation_id =
        crate::SessionId::try_from("22222222222222222222222222222222".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &key,
        winner_generation_id,
        0,
        &[0x92; 16],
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
            segment_okh: [0x92; 16],
            written: &winner_written,
        },
    );

    let hook_ran = Arc::new(AtomicBool::new(false));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let hook_cluster = Arc::clone(&second_cluster);
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_req = winner_req.clone();
    let hook_written_shards = winner_written.written_shards.clone();
    let hook_newer_key = newer_key;
    let newer_command = Arc::new(Mutex::new(None));
    let newer_command_for_hook = Arc::clone(&newer_command);
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let _hook_guard = first_cluster.test_install_before_metadata_command_pending_install_hook(
        Arc::new(move || {
            if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                return;
            }
            let pg_id = PgId::new(2);
            let shard_batch: Vec<(&ShardKey, WriteAck)> = hook_written_shards
                .iter()
                .map(|written| (&written.key, written.ack))
                .collect();
            hook_cluster
                .register_payload_shard_acks(hook_req.data_pg_id, &shard_batch)
                .unwrap();
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let command = hook_cluster
                .prepare_commit_direct_put_object_command(
                    pg_id,
                    &pg,
                    &hook_req,
                    &hook_written_shards,
                    crate::VersionId::Null,
                    hook_req.bucket_write_reservation.clone(),
                )
                .unwrap();
            drop(pg);
            hook_cluster
                .test_apply_metadata_command_to_acting_set_from_origin(primary.node_id(), &command)
                .unwrap();
            let newer = MetadataCommandEnvelope::new(
                hook_cluster.next_object_metadata_command_id(pg_id).unwrap(),
                MetadataCommandPayload::ReserveObjectGeneration(
                    ReserveObjectGenerationCommand::new(
                        hook_bucket.clone(),
                        hook_newer_key.clone(),
                        crate::SessionId::try_from("23".repeat(16)).unwrap(),
                        GenerationId::new(203).unwrap(),
                        crate::clock::current_time_millis(),
                    ),
                ),
            );
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &newer,
                Some(&hook_bucket),
            )
            .unwrap();
            *newer_command_for_hook.lock().unwrap() = Some(newer);
        }),
    );

    let snapshot_read_attempts = Arc::new(AtomicUsize::new(0));
    let snapshot_read_attempts_for_hook = Arc::clone(&snapshot_read_attempts);
    let map_for_snapshot_hook = Arc::clone(&first_map);
    let bucket_for_snapshot_hook = bucket.clone();
    let newer_command_for_snapshot_hook = Arc::clone(&newer_command);
    let _snapshot_read_hook = first_cluster.test_install_direct_put_snapshot_read_hook(Arc::new(
        move || {
            match snapshot_read_attempts_for_hook.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(()),
                1 => Err(crate::ObjectPgActionError::Store(
                    crate::StoreError::MetadataCommandContention {
                        context: "injected direct PUT snapshot read contention",
                    },
                )),
                2 => {
                    assert_eq!(
                        pending_metadata_command_for_test(
                            &map_for_snapshot_hook,
                            PgId::new(2),
                            &bucket_for_snapshot_hook,
                        ),
                        newer_command_for_snapshot_hook.lock().unwrap().clone(),
                        "a transient snapshot read failure must not permit the newer command to be drained",
                    );
                    Ok(())
                }
                _ => Ok(()),
            }
        },
    ));

    let calls_for_action = Arc::clone(&action_calls);
    let map_for_action = Arc::clone(&first_map);
    let bucket_for_action = bucket.clone();
    let newer_command_for_action = Arc::clone(&newer_command);
    let pending_install_backoffs = || {
        observability::metadata_command_backoff_dimension_snapshot()
            .into_iter()
            .filter(|sample| {
                sample.pg_id == Some(2)
                    && sample.operation == "commit_direct_put_metadata"
                    && sample.context == "direct PUT pending install retry budget exhausted"
            })
            .map(|sample| sample.count)
            .sum::<u64>()
    };
    let backoffs_before = pending_install_backoffs();
    let result = first_cluster
        .commit_direct_put_object_from_payload_shards(
            &loser_req,
            &loser_written.written_shards,
            move |snapshot| {
                let call = calls_for_action.fetch_add(1, Ordering::SeqCst);
                if call == 1 {
                    assert_eq!(
                        pending_metadata_command_for_test(
                            &map_for_action,
                            PgId::new(2),
                            &bucket_for_action,
                        ),
                        newer_command_for_action.lock().unwrap().clone(),
                        "snapshot reinspection must precede draining a newer pending command"
                    );
                }
                if snapshot.existing_etag.is_some() {
                    Err("object already exists")
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
    assert!(matches!(result, Err("object already exists")));
    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(
        pending_install_backoffs(),
        backoffs_before,
        "draining a predecessor is progress and must immediately re-enter FIFO admission"
    );
    assert_eq!(
        action_calls.load(Ordering::SeqCst),
        2,
        "direct PUT precondition must be rerun after slot contention changes object state"
    );
    assert_eq!(
        snapshot_read_attempts.load(Ordering::SeqCst),
        3,
        "snapshot reinspection must remain latched across one transient read failure"
    );
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());

    for node_id in node_ids {
        let pg = first_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(2)
            .unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored.as_live().expect("winner object is live");
        assert_eq!(live.generation_id, winner_generation_id);
        assert_eq!(live.size, winner_payload.len() as u64);
    }
}

#[test]
fn direct_put_transferred_contender_wait_expiry_exits_without_retrying_drain() {
    let _guard = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-contender-convergence-");
    let key = key_for_object_pg(topology, &bucket, 2, "candidate-");
    let contender_key = key_for_object_pg(topology, &bucket, 2, "contender-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id = crate::SessionId::try_from("23".repeat(16)).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let segment_okh = [0x93; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        b"uninstalled direct PUT candidate",
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload: b"uninstalled direct PUT candidate",
            segment_okh,
            written: &written,
        },
    );

    let pg_id = PgId::new(2);
    let contender = MetadataCommandEnvelope::new(
        cluster.next_object_metadata_command_id(pg_id).unwrap(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            contender_key,
            crate::SessionId::try_from("24".repeat(16)).unwrap(),
            GenerationId::new(24).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    let contender_id = contender.id();
    let install_ran = Arc::new(AtomicBool::new(false));
    let install_ran_for_hook = Arc::clone(&install_ran);
    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let hook_contender = contender.clone();
    let _install_hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            if install_ran_for_hook.swap(true, Ordering::SeqCst) {
                return;
            }
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &hook_contender,
                Some(&hook_bucket),
            )
            .unwrap();
        }));

    let drain_attempts = Arc::new(AtomicUsize::new(0));
    let drain_attempts_for_hook = Arc::clone(&drain_attempts);
    let _drain_hook =
        cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(move |command| {
            if command.id() == contender_id {
                drain_attempts_for_hook.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::RouteMapExpired {
                    cluster_epoch: contender_id.cluster_epoch(),
                    valid_until_ms: 1,
                    now_ms: 2,
                });
            }
            Ok(())
        }));

    // Expire the wait with the slot still occupied. Cancellation must report
    // blocked generation cleanup without trying to take over the contender.
    let wait_entered = Arc::new(AtomicBool::new(false));
    let wait_entered_hook = Arc::clone(&wait_entered);
    let _wait = cluster.test_install_direct_put_pending_drain_hook(Arc::new(move || {
        wait_entered_hook.store(true, Ordering::SeqCst);
        true
    }));
    let started = Instant::now();
    let error = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "transferred contender took {:?} to leave the request path",
        started.elapsed()
    );
    // The contender transferred to recovery. Cancellation now reports that its
    // generation release is blocked, rather than hiding that cleanup failure
    // behind the earlier transfer notification. It must not re-drain the flight.
    assert!(
        matches!(
            &error,
            crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
        ),
        "{error:?}"
    );
    assert!(wait_entered.load(Ordering::SeqCst));
    assert!(install_ran.load(Ordering::SeqCst));
    assert_eq!(drain_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(
        crate::DirectPutFailure::from_object_pg_action(error).kind(),
        crate::DirectPutFailureKind::MetadataCommandContention
    );
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(contender),
        "the unrelated converging command must remain available to recovery"
    );
    for node in map.nodes.values() {
        let pg = node.storage_node().get_pg(pg_id.get()).unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &commit_req.generation_reservation_id,
            )
            .unwrap(),
            generation_id,
            "blocked cleanup must retain its generation on every replica",
        );
    }
    assert_bucket_write_reservations_released(&map, &bucket);
    for shard_index in 0..written.ec.k + written.ec.m {
        assert!(!cluster
            .test_payload_shard_file_exists(
                written.data_pg_id,
                written.ec,
                &segment_okh,
                generation_id,
                shard_index,
            )
            .unwrap());
    }
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
}

#[test]
fn direct_put_empty_slot_requires_expired_install_and_unadvanced_log_for_cleanup() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-install-uncertain-no-slot-");
    let key = key_for_object_pg(topology, &bucket, 2, "candidate-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);

    let pg_id = PgId::new(2);
    let mut command = MetadataCommandEnvelope::new(
        cluster.next_object_metadata_command_id(pg_id).unwrap(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            key,
            crate::SessionId::try_from("67".repeat(16)).unwrap(),
            GenerationId::new(101).unwrap(),
            crate::clock::current_time_millis().saturating_add(60_000),
        )),
    );

    let (observed_tx, observed_rx) = std::sync::mpsc::sync_channel(1);
    let observation_signalled = Arc::new(AtomicBool::new(false));
    let observation_signalled_for_hook = Arc::clone(&observation_signalled);
    let _inspection_hook =
        cluster.test_install_post_budget_metadata_command_inspection_hook(Arc::new(move |_, _| {
            if !observation_signalled_for_hook.swap(true, Ordering::SeqCst) {
                observed_tx.send(()).unwrap();
            }
            None
        }));
    let pg_lock = map.runtime_state().metadata_command_pg_lock(pg_id);
    let pg_guard = pg_lock.lock();
    let finish_cluster = Arc::clone(&cluster);
    let mut expired_candidate = command.clone();
    let worker = std::thread::spawn(move || {
        let confirmation = Instant::now() + Duration::from_secs(5);
        let active = finish_cluster.observe_put_pending_install_until(
            &mut command,
            confirmation,
            confirmation,
        );
        assert!(matches!(
            active,
            Err(crate::ObjectPgActionError::Store(
                StoreError::MetadataCommandOutcomeUnconfirmed { .. }
            ))
        ));
        finish_cluster.observe_put_pending_install_until(&mut command, Instant::now(), confirmation)
    });
    observed_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("publication inspection must observe the busy PG serialization boundary");
    drop(pg_guard);
    assert!(matches!(
        worker.join().unwrap().unwrap(),
        crate::cluster::PutInstallObservation::InstallationExcluded
    ));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    // A different terminal entry at this index moves the log beyond
    // what an empty slot can tell us about the original owner's payload.
    let other = MetadataCommandEnvelope::new(
        expired_candidate.id(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            key_for_object_pg(
                map.node(NodeId::new(0))
                    .unwrap()
                    .storage_node()
                    .pg_topology(),
                &bucket,
                2,
                "winner-",
            ),
            crate::SessionId::try_from("68".repeat(16)).unwrap(),
            GenerationId::new(102).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(1), &other)
        .unwrap();
    let expired = Instant::now();
    assert!(matches!(
        cluster.observe_put_pending_install_until(
            &mut expired_candidate,
            expired,
            expired + Duration::from_secs(5)
        ),
        Err(crate::ObjectPgActionError::Store(
            StoreError::MetadataCommandOutcomeUnconfirmed { .. }
        ))
    ));
    assert_clean_metadata_command_stream(&map, &[pg_id.get()]);
}

#[test]
fn snapshot_sensitive_install_drains_only_the_observed_contender() {
    let _guard = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "snapshot-install-one-drain-");
    let first_key = key_for_object_pg(topology, &bucket, 2, "first-");
    let candidate_key = key_for_object_pg(topology, &bucket, 2, "candidate-");
    let second_key = key_for_object_pg(topology, &bucket, 2, "second-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);

    let pg_id = PgId::new(2);
    let first_id = cluster.next_object_metadata_command_id(pg_id).unwrap();
    let first = MetadataCommandEnvelope::new(
        first_id,
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            first_key,
            crate::SessionId::try_from("61".repeat(16)).unwrap(),
            GenerationId::new(101).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &first);

    let next_log_index = MetadataCommandLogIndex::new(first_id.log_index().get() + 1).unwrap();
    let candidate = MetadataCommandEnvelope::new(
        MetadataCommandId::new(ClusterEpoch::INITIAL, pg_id, next_log_index),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            candidate_key,
            crate::SessionId::try_from("62".repeat(16)).unwrap(),
            GenerationId::new(102).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );

    let inserted_after_drain = Arc::new(Mutex::new(None));
    let hook_cluster = Arc::clone(&cluster);
    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let inserted_after_drain_for_hook = Arc::clone(&inserted_after_drain);
    let _hook_guard = cluster.test_install_after_metadata_command_drain_hook(Arc::new(move || {
        let command_id = hook_cluster.next_object_metadata_command_id(pg_id).unwrap();
        assert_eq!(command_id.log_index(), next_log_index);
        let second = MetadataCommandEnvelope::new(
            command_id,
            MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
                hook_bucket.clone(),
                second_key.clone(),
                crate::SessionId::try_from("63".repeat(16)).unwrap(),
                GenerationId::new(103).unwrap(),
                crate::clock::current_time_millis(),
            )),
        );
        insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &second);
        *inserted_after_drain_for_hook.lock().unwrap() = Some(second);
    }));

    let outcome = cluster
        .install_snapshot_sensitive_metadata_command_or_drain(
            crate::metadata_command::metadata_command_publisher!(
                CommitDirectPutObjectFromPayloadShards
            ),
            pg_id,
            &bucket,
            &candidate,
            None,
            &mut crate::cluster::SnapshotSensitiveRetryPhase::default().snapshot_evaluated(),
        )
        .unwrap();
    assert_eq!(
        outcome,
        crate::cluster::SnapshotSensitiveInstallOutcome::ContenderDrained
    );
    let inserted_after_drain = inserted_after_drain.lock().unwrap().clone().unwrap();
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(inserted_after_drain),
        "typed installation must return after draining its observed contender"
    );
}

#[test]
fn snapshot_sensitive_install_recognizes_its_exact_terminal_command() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "snapshot-install-terminal-");
    let key = key_for_object_pg(topology, &bucket, 2, "terminal-");
    let contender_key = key_for_object_pg(topology, &bucket, 2, "contender-");
    let candidate_key = key_for_object_pg(topology, &bucket, 2, "candidate-");
    let newer_key = key_for_object_pg(topology, &bucket, 2, "newer-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    // Put the primary after the deterministic witness in publication order.
    // Terminal replay must not depend on which actor reports the conflict.
    set_route_primary(&mut map, 2, NodeId::new(0));

    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    create_test_bucket(&cluster, &bucket);

    let pg_id = PgId::new(2);
    let command = MetadataCommandEnvelope::new(
        cluster.next_object_metadata_command_id(pg_id).unwrap(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            key,
            crate::SessionId::try_from("64".repeat(16)).unwrap(),
            GenerationId::new(104).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(0), &command)
        .unwrap();
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        pg.record_current_metadata_command_checkpoint(node_id.as_u32(), ClusterEpoch::INITIAL)
            .unwrap();
        assert!(matches!(
            pg.compact_metadata_command_log(ClusterEpoch::INITIAL)
                .unwrap(),
            crate::pg_store::MetadataCommandLogCompactionStatus::Compacted {
                deleted_entries: 1,
                ..
            }
        ));
        assert_eq!(
            pg.metadata_command_log_stats(ClusterEpoch::INITIAL)
                .unwrap()
                .retained_entries,
            0
        );
    }

    let outcome = cluster
        .install_snapshot_sensitive_metadata_command_or_drain(
            crate::metadata_command::metadata_command_publisher!(
                CommitDirectPutObjectFromPayloadShards
            ),
            pg_id,
            &bucket,
            &command,
            None,
            &mut crate::cluster::SnapshotSensitiveRetryPhase::default().snapshot_evaluated(),
        )
        .unwrap();

    assert_eq!(
        outcome,
        crate::cluster::SnapshotSensitiveInstallOutcome::Installed,
        "an exact command applied while its insert response was lost must not be treated as a contender"
    );
    let mut work_budget = crate::cluster::RequestWorkBudget::new(Duration::from_secs(1), None)
        .for_operation("test_exact_terminal_pending_install")
        .for_pg(pg_id);
    assert!(matches!(
        cluster
            .apply_new_object_metadata_command_for_bucket_or_reinspect(
                pg_id,
                &bucket,
                &command,
                &mut work_budget,
            )
            .unwrap(),
        crate::cluster::request_ops::NewObjectMetadataCommandApplyOutcome::Applied
    ));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    let contender_id = cluster.next_object_metadata_command_id(pg_id).unwrap();
    let contender = MetadataCommandEnvelope::new(
        contender_id,
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            contender_key,
            crate::SessionId::try_from("65".repeat(16)).unwrap(),
            GenerationId::new(105).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(NodeId::new(0), &contender)
        .unwrap();
    let candidate = MetadataCommandEnvelope::new(
        contender_id,
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            candidate_key,
            crate::SessionId::try_from("66".repeat(16)).unwrap(),
            GenerationId::new(106).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    let newer = MetadataCommandEnvelope::new(
        cluster.next_object_metadata_command_id(pg_id).unwrap(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            newer_key,
            crate::SessionId::try_from("67".repeat(16)).unwrap(),
            GenerationId::new(107).unwrap(),
            crate::clock::current_time_millis(),
        )),
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &newer);
    assert_eq!(
        cluster
            .install_snapshot_sensitive_metadata_command_or_drain(
                crate::metadata_command::metadata_command_publisher!(
                    CommitDirectPutObjectFromPayloadShards
                ),
                pg_id,
                &bucket,
                &candidate,
                None,
                &mut crate::cluster::SnapshotSensitiveRetryPhase::default().snapshot_evaluated(),
            )
            .unwrap(),
        crate::cluster::SnapshotSensitiveInstallOutcome::ReinspectSnapshot,
        "a different terminal command at the candidate index must trigger reinspection"
    );
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(newer),
        "a stale candidate must not drain a newer command before snapshot reinspection"
    );
    cluster
        .drain_pending_object_metadata_commands_for_bucket(pg_id, &bucket)
        .unwrap();
    assert_clean_metadata_command_stream(&map, &[2]);
}

#[test]
fn direct_put_pending_install_race_keeps_bucket_write_proof_for_retry() {
    let _guard = lock_metadata_command_apply_hook_test();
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
    let bucket = bucket_for_pg(topology, 1, "direct-put-proof-race-");
    let loser_key = key_for_object_pg(topology, &bucket, 2, "loser-");
    let winner_key = key_for_object_pg(topology, &bucket, 2, "winner-");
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

    let loser_payload = b"loser direct put with command proof";
    let loser_reservation_id =
        crate::SessionId::try_from("51515151515151515151515151515151".to_string()).unwrap();
    let loser_generation_id = first_cluster
        .reserve_put_object_generation(&bucket, &loser_key, &loser_reservation_id)
        .unwrap();
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &first_cluster,
        &bucket,
        &loser_key,
        loser_generation_id,
        0,
        &[0xb1; 16],
        loser_payload,
    )
    .unwrap();
    let command_reservation = first_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(loser_key.as_str()),
        )
        .unwrap();
    let loser_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &loser_key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: [0xb1; 16],
            written: &loser_written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(&command_reservation.record),
    );

    let winner_payload = b"winner unrelated direct put";
    let winner_reservation_id =
        crate::SessionId::try_from("52525252525252525252525252525252".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &winner_key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &winner_key,
        winner_generation_id,
        0,
        &[0xb2; 16],
        winner_payload,
    )
    .unwrap();
    let winner_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &winner_key,
            reservation_id: winner_reservation_id,
            generation_id: winner_generation_id,
            payload: winner_payload,
            segment_okh: [0xb2; 16],
            written: &winner_written,
        },
    );

    let hook_ran = Arc::new(AtomicBool::new(false));
    let mut action_calls = 0;
    let hook_cluster = Arc::clone(&second_cluster);
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_req = winner_req.clone();
    let hook_written_shards = winner_written.written_shards.clone();
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let local_pg_lock = first_map
        .runtime_state()
        .metadata_command_pg_lock(PgId::new(2));
    let action_pg_lock = Arc::clone(&local_pg_lock);
    let build_checks = Arc::new(AtomicUsize::new(0));
    let checks_before_insert = Arc::clone(&build_checks);
    let _hook_guard = first_cluster.test_install_before_metadata_command_pending_install_hook(
        Arc::new(move || {
            if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                return;
            }
            assert_eq!(checks_before_insert.load(Ordering::SeqCst), 1);
            assert!(
                local_pg_lock.try_lock().is_none(),
                "a local writer could reuse the candidate index before insertion"
            );
            let pg_id = PgId::new(2);
            let shard_batch: Vec<(&ShardKey, WriteAck)> = hook_written_shards
                .iter()
                .map(|written| (&written.key, written.ack))
                .collect();
            hook_cluster
                .register_payload_shard_acks(hook_req.data_pg_id, &shard_batch)
                .unwrap();
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let command = hook_cluster
                .prepare_commit_direct_put_object_command(
                    pg_id,
                    &pg,
                    &hook_req,
                    &hook_written_shards,
                    crate::VersionId::Null,
                    hook_req.bucket_write_reservation.clone(),
                )
                .unwrap();
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &command,
                Some(&hook_bucket),
            )
            .unwrap();
        }),
    );

    first_cluster
        .commit_direct_put_object_from_payload_shards(
            &loser_req,
            &loser_written.written_shards,
            |snapshot| {
                assert!(
                    action_pg_lock.try_lock().is_some(),
                    "preconditions must run outside PG admission"
                );
                // The initial slot probe is over. The builder reads the slot
                // again when choosing the candidate log index on the primary.
                let lock = Arc::clone(&action_pg_lock);
                let checks = Arc::clone(&build_checks);
                first_map
                    .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
                    .unwrap()
                    .storage_node()
                    .get_pg(2)
                    .unwrap()
                    .test_after_pending_slot_row_read(move || {
                        assert!(
                            lock.try_lock().is_none(),
                            "direct PUT must hold PG admission while choosing the log index"
                        );
                        checks.fetch_add(1, Ordering::SeqCst);
                    });
                action_calls += 1;
                assert!(snapshot.existing_etag.is_none());
                Ok::<(), ()>(())
            },
        )
        .unwrap()
        .unwrap();
    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(build_checks.load(Ordering::SeqCst), 2);
    assert_eq!(
        action_calls, 2,
        "direct PUT must rerun after install contention while keeping its write proof"
    );
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());
    let object_pg = first_map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    let stored = crate::PgMetadataStore::get_object_meta(&*object_pg, &bucket, &loser_key).unwrap();
    assert_eq!(stored.as_live().unwrap().generation_id, loser_generation_id);
    drop(object_pg);
    let bucket_pg = first_map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(1))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty()
    );
    drop(bucket_pg);
    assert_clean_metadata_command_stream(&first_map, &[2]);
}

#[test]
fn direct_put_committed_response_loss_retry_returns_existing_commit() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-response-loss-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("53535353535353535353535353535353".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put committed response loss retry";
    let segment_okh = [0xb3; 16];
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
    let hook_guard =
        cluster.test_install_after_direct_put_metadata_publish_hook(Arc::new(|_, _| {
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "injected direct PUT response loss".to_string(),
            })
        }));

    let first_err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            first_err,
            crate::ObjectPgActionError::InvalidRequest { ref reason }
                if reason == "injected direct PUT response loss"
        ),
        "expected injected post-commit direct PUT response-loss error, got {first_err:?}"
    );
    drop(hook_guard);

    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            |_| -> Result<(), ()> { panic!("committed direct PUT retry must not rerun action") },
        )
        .unwrap()
        .unwrap();

    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_size, payload.len() as u64);
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    assert_clean_metadata_command_stream(&map, &[2]);
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(2).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored.as_live().expect("direct PUT object should be live");
        assert_eq!(live.generation_id, generation_id);
        assert_eq!(live.size, payload.len() as u64);
    }
}

#[test]
fn direct_put_budget_expiry_after_pending_install_is_pressure_and_cleans_staging() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("install-expiry");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let data = b"direct PUT inherited budget expiry after pending install";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let payload_identity = direct_payload_test_identity(&payload);
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Enabled,
        data,
        &fixture,
    );

    let _serial = lock_metadata_command_apply_hook_test();
    let expired = Arc::new(AtomicBool::new(false));
    let expired_hook = Arc::clone(&expired);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_guard =
        cluster.test_install_direct_put_pending_installed_hook(Arc::new(move |command| {
            matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                && !expired_hook.swap(true, Ordering::SeqCst)
            )
        }));
    let reinspection_hook =
        cluster.test_install_snapshot_reinspection_hook(Arc::new(|| Duration::from_millis(250)));
    let before_action_hook =
        cluster.test_install_before_snapshot_reinspection_action_hook(Arc::new(|| {
            thread::sleep(Duration::from_millis(300))
        }));
    let action_calls = AtomicUsize::new(0);
    let error = route
        .commit_direct_object(payload, &prepared, |_| {
            action_calls.fetch_add(1, Ordering::SeqCst);
            Ok::<(), ()>(())
        })
        .unwrap_err();
    drop(before_action_hook);
    drop(reinspection_hook);
    drop(hook_guard);

    assert!(expired.load(Ordering::SeqCst));
    assert_eq!(
        error.kind(),
        crate::DirectPutFailureKind::MetadataCommandContention
    );
    assert_eq!(
        error.execution_cause(),
        crate::StorageExecutionCause::Pressure(crate::StoragePressureCause::RetryWorkExhausted)
    );
    assert_eq!(
        error.publication_knowledge(),
        crate::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(action_calls.load(Ordering::SeqCst), 1);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &reservation_id,
        payload_identity,
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ));
    }
}

#[test]
fn direct_put_retry_reconstructs_matching_witness_before_reservation_validation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("adopt-witness");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    let data = b"direct PUT matching pending witness adoption";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let payload = route
        .write_direct_object_payload(
            generation_id.bind_encryption(&fixture.encryption),
            fixture.logical_size,
            &fixture.storage_bytes,
        )
        .unwrap();
    let prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Enabled,
        data,
        &fixture,
    );
    let request = encrypted_direct_put_commit_req_with_bucket_write_proof(
        EncryptedDirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: reservation_id.clone(),
            generation_id: expected_generation_id,
            versioning: crate::BucketVersioningState::Enabled,
            segment_okh: payload.segment_okh,
            written: &payload.written,
            plaintext: data,
            encrypted: &fixture,
        },
        prepared.bucket_write_reservation.clone(),
    );
    let shard_batch = payload
        .written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    cluster
        .register_payload_shard_acks(request.data_pg_id, &shard_batch)
        .unwrap();
    let pg_id = PgId::new(object_pg);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let primary_pg = primary.storage_node().get_pg(object_pg).unwrap();
    let command = cluster
        .prepare_commit_direct_put_object_command(
            pg_id,
            &primary_pg,
            &request,
            &payload.written.written_shards,
            crate::VersionId::from_u64(1),
            prepared.bucket_write_reservation.clone(),
        )
        .unwrap();
    drop(primary_pg);
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    map.node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(object_pg)
        .unwrap()
        .apply_metadata_command_and_record(NodeId::new(0).as_u32(), &command)
        .unwrap();
    cluster
        .release_bucket_write_reservation_proof(&prepared.bucket_write_reservation)
        .unwrap();

    let outcome = route
        .commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap()
        .unwrap();
    assert_eq!(outcome.version_id, crate::VersionId::from_u64(1));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let live = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key)
            .unwrap()
            .into_live()
            .expect("recovered direct PUT must publish a live object");
        assert_eq!(live.version_id, outcome.version_id);
        assert_eq!(live.generation_id, expected_generation_id);
    }
}

#[test]
fn versioned_direct_put_hands_transported_trailing_contention_to_recovery() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let overwrite_generation_id = crate::GenerationId::new(2).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg_for_generation(
            topology,
            overwrite_generation_id,
        )
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Enabled);

    let prior = write_committed_direct_segment_for_with_versioning(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Enabled,
        [0x31; 16],
        [0x31; 16],
        b"known value before the publication gap",
    );
    assert_eq!(prior.version_id, crate::VersionId::from_u64(1));

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("direct-timeout");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    assert_eq!(expected_generation_id, overwrite_generation_id);
    let data = b"versioned direct PUT replica timeout";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let mut prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Enabled,
        data,
        &fixture,
    );
    let committed_encryption = committed_test_object_encryption(
        &fixture,
        &prepared.bucket_write_reservation,
        &bucket,
        &key,
        expected_generation_id,
    );
    prepared.encryption = committed_encryption.clone();
    let encryption_reservation = generation_id
        .bind_encryption(&fixture.encryption)
        .bind_standard_segment(fixture.logical_size)
        .bind_committed_encryption(&committed_encryption)
        .unwrap();
    let payload = route
        .write_direct_object_segment_payload(encryption_reservation, &fixture.storage_bytes)
        .unwrap();

    let _serial = lock_metadata_command_apply_hook_test();
    let trailing_replica_attempts = Arc::new(AtomicUsize::new(0));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let trailing_replica_attempts_hook = Arc::clone(&trailing_replica_attempts);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket
                        && commit.object.key == hook_key
                        && node_id == NodeId::new(2)
            ) {
                trailing_replica_attempts_hook.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::StorageRpc {
                    node_id: node_id.as_u32(),
                    operation: "apply metadata command",
                    failure: crate::storage_rpc::StorageRpcErrorCode::MetadataCommandContention,
                    detail: crate::error::StorageNodeFailureDetail::new(
                        "injected transported direct PUT trailing-replica contention",
                    ),
                });
            }
            Ok(())
        },
    ));
    let outcome = route
        .commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap()
        .unwrap();
    drop(hook_guard);
    assert_eq!(
        trailing_replica_attempts.load(Ordering::SeqCst),
        1,
        "published direct PUT must hand the first failed trailing apply to recovery"
    );
    assert_eq!(outcome.version_id, crate::VersionId::from_u64(2));
    let pending = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("published command must retain its exact recovery slot");
    let expected_identity = (
        pending.id().cluster_epoch(),
        pending.id().log_index(),
        pending.checksum_crc64(),
    );

    for node_id in [NodeId::new(0), NodeId::new(1)] {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored.as_live().expect("direct PUT object should be live");
        assert_eq!(live.version_id, outcome.version_id);
        assert_eq!(live.generation_id, expected_generation_id);
        assert_eq!(live.size, data.len() as u64);
        let segments =
            crate::PgMetadataStore::get_object_segments(&*pg, &bucket, &key, outcome.version_id)
                .unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].data_pg_id, data_pg);
        assert_ne!(segments[0].data_pg_id, object_pg);
    }
    let trailing_pg = map
        .node(NodeId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(object_pg)
        .unwrap();
    assert_eq!(
        crate::PgMetadataStore::get_object_meta(&*trailing_pg, &bucket, &key)
            .unwrap()
            .as_live()
            .unwrap()
            .version_id,
        prior.version_id,
        "the trailing replica still has the known value"
    );
    drop(trailing_pg);

    // Frontend B must read the published value through a production route,
    // including its real payload shards, while the trailing command is pending.
    drop(route);
    drop(admission);
    drop(handle);
    drop(cluster);
    let frontend_b = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let read_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&frontend_b));
    let read_admission = read_handle.admit_current_route().unwrap();
    for (requested_version, expected_version, expected_bytes) in [
        (None, outcome.version_id, fixture.storage_bytes.as_slice()),
        (
            Some(prior.version_id),
            prior.version_id,
            prior.encrypted.storage_bytes.as_slice(),
        ),
        (
            Some(outcome.version_id),
            outcome.version_id,
            fixture.storage_bytes.as_slice(),
        ),
    ] {
        let read_route = read_admission
            .active_object_read_route(
                &bucket,
                &key,
                requested_version,
                crate::ObjectReadSnapshotMode::FullPayloadLayout,
            )
            .unwrap();
        let read = read_route
            .load_leased_object_read_snapshot_if(|_| Ok::<_, ()>(()))
            .unwrap()
            .unwrap();
        assert_eq!(
            read.snapshot().stored.as_live().unwrap().version_id,
            expected_version
        );
        let segment = read.snapshot().object_segments[0].clone();
        let (_, _, lease) = read.into_parts();
        let retained = read_route
            .retain_object_payload_read(lease)
            .unwrap()
            .unwrap();
        let mut bytes = Vec::new();
        retained
            .read_segment_payload_stored_bytes_into(&segment, &mut bytes)
            .unwrap();
        assert_eq!(bytes, expected_bytes);
    }
    drop(read_admission);
    drop(read_handle);

    let control_pg = (0..4).find(|pg| *pg != object_pg).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let control_bucket = bucket_for_pg(topology, control_pg, "publication-control-");
    let control_key = (0..10_000)
        .map(|index| crate::tests::object_key(format!("control-{index}")))
        .find(|key| {
            topology.object_pg_for(&control_bucket, key) == control_pg
                && topology
                    .object_generation_segment_data_pg(
                        &control_bucket,
                        key,
                        crate::GenerationId::MIN,
                        0,
                    )
                    .get()
                    != object_pg
        })
        .expect("control object must avoid the affected metadata and data PG");
    let control = write_committed_direct_segment_for_with_versioning(
        &frontend_b,
        &control_bucket,
        &control_key,
        crate::BucketVersioningState::Disabled,
        [0x32; 16],
        [0x32; 16],
        b"independent PG remains writable",
    );
    assert_eq!(
        frontend_b
            .object_metadata_pg(&control_bucket, &control_key)
            .pg_id(),
        PgId::new(control_pg)
    );
    assert_eq!(control.version_id, crate::VersionId::Null);
    assert_ne!(control.written.data_pg_id, object_pg);
    assert_eq!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket),
        Some(pending.clone()),
        "independent PG progress must not drain the affected command"
    );

    let recovered_identities = Arc::new(Mutex::new(Vec::new()));
    let recovered_identities_hook = Arc::clone(&recovered_identities);
    let recovery_bucket = bucket.clone();
    let recovery_key = key.clone();
    let recovery_hook = frontend_b.test_install_after_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if node_id == NodeId::new(2)
                        && commit.object.bucket == recovery_bucket
                        && commit.object.key == recovery_key
            ) {
                recovered_identities_hook
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push((
                        command.id().cluster_epoch(),
                        command.id().log_index(),
                        command.checksum_crc64(),
                    ));
            }
            Ok(())
        },
    ));
    assert_eq!(
        frontend_b
            .drain_pending_metadata_command_with_authorized_recovery_route(
                PgId::new(object_pg),
                &pending,
                &frontend_b,
            )
            .unwrap(),
        PendingMetadataCommandOutcome::Applied
    );
    drop(recovery_hook);
    let recovered_identities = recovered_identities
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    assert_eq!(
        recovered_identities.as_slice(),
        &[expected_identity],
        "recovery must replay the exact published command"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn versioned_direct_put_converges_primary_apply_response_loss_before_success() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, &key).unwrap();
    let reservation_id = crate::tests::stream_session_id("response-loss");
    let generation_id = route
        .test_reserve_generation_with_id(&reservation_id)
        .unwrap();
    let expected_generation_id = generation_id.generation_id();
    let data = b"versioned direct PUT apply response loss";
    let fixture = crate::tests::sse_s3_segment_test_fixture(data, 0);
    let mut prepared = prepared_encrypted_direct_put(
        &cluster,
        &bucket,
        &key,
        crate::BucketVersioningState::Enabled,
        data,
        &fixture,
    );
    let committed_encryption = committed_test_object_encryption(
        &fixture,
        &prepared.bucket_write_reservation,
        &bucket,
        &key,
        expected_generation_id,
    );
    prepared.encryption = committed_encryption.clone();
    let encryption_reservation = generation_id
        .bind_encryption(&fixture.encryption)
        .bind_standard_segment(fixture.logical_size)
        .bind_committed_encryption(&committed_encryption)
        .unwrap();
    let payload = route
        .write_direct_object_segment_payload(encryption_reservation, &fixture.storage_bytes)
        .unwrap();

    let _serial = lock_metadata_command_apply_hook_test();
    let primary_response_lost = Arc::new(AtomicBool::new(false));
    let witness_response_lost = Arc::new(AtomicBool::new(false));
    let observed_command_identities = Arc::new(Mutex::new(Vec::new()));
    let attempted_command_identities = Arc::new(Mutex::new(Vec::new()));
    let attempt_count = Arc::new(AtomicUsize::new(0));
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let primary_response_lost_hook = Arc::clone(&primary_response_lost);
    let witness_response_lost_hook = Arc::clone(&witness_response_lost);
    let observed_command_identities_hook = Arc::clone(&observed_command_identities);
    let attempted_command_identities_hook = Arc::clone(&attempted_command_identities);
    let attempt_count_hook = Arc::clone(&attempt_count);
    let attempt_hook_bucket = bucket.clone();
    let attempt_hook_key = key.clone();
    let attempt_hook =
        cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(move |command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == attempt_hook_bucket
                        && commit.object.key == attempt_hook_key
            ) {
                attempted_command_identities_hook
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push((
                        command.id().cluster_epoch(),
                        command.id().log_index(),
                        command.checksum_crc64(),
                    ));
                if attempt_count_hook.fetch_add(1, Ordering::SeqCst) == 1 {
                    return Err(StoreError::RouteMapExpired {
                        cluster_epoch: ClusterEpoch::INITIAL,
                        valid_until_ms: 0,
                        now_ms: 1,
                    });
                }
            }
            Ok(())
        }));
    let hook_guard = cluster.test_install_after_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            if let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() {
                if commit.object.bucket == hook_bucket && commit.object.key == hook_key {
                    observed_command_identities_hook
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .push((
                            command.id().cluster_epoch(),
                            command.id().log_index(),
                            command.checksum_crc64(),
                        ));
                    if node_id == NodeId::new(1)
                        && !primary_response_lost_hook.swap(true, Ordering::SeqCst)
                    {
                        return Err(StoreError::StorageRpc {
                            node_id: node_id.as_u32(),
                            operation: "apply metadata command",
                            failure: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                            detail: crate::error::StorageNodeFailureDetail::new(
                                "injected response loss after durable primary apply",
                            ),
                        });
                    }
                    if node_id == NodeId::new(0)
                        && !witness_response_lost_hook.swap(true, Ordering::SeqCst)
                    {
                        return Err(StoreError::StorageRpc {
                            node_id: node_id.as_u32(),
                            operation: "apply metadata command",
                            failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                            detail: crate::error::StorageNodeFailureDetail::new(
                                "injected response loss after durable replica apply",
                            ),
                        });
                    }
                }
            }
            Ok(())
        },
    ));
    let outcome = route
        .commit_direct_object(payload, &prepared, |_| Ok::<(), ()>(()))
        .unwrap()
        .unwrap();
    drop(hook_guard);
    drop(attempt_hook);
    assert!(
        primary_response_lost.load(Ordering::SeqCst),
        "direct PUT must cross the durable primary response-loss boundary"
    );
    assert!(
        witness_response_lost.load(Ordering::SeqCst),
        "direct PUT must cross the durable witness response-loss boundary"
    );
    let observed_command_identities = observed_command_identities
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let expected_identity = observed_command_identities[0];
    assert!(
        observed_command_identities
            .iter()
            .all(|identity| *identity == expected_identity),
        "every publication-confirmation replay must retain epoch, index, and checksum"
    );
    drop(observed_command_identities);
    let attempted_command_identities = attempted_command_identities
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    assert!(
        attempted_command_identities.len() >= 3,
        "witness loss, an unrelated route expiry, and primary loss must all preserve exact-command confirmation"
    );
    assert!(
        attempted_command_identities
            .iter()
            .all(|identity| *identity == expected_identity),
        "every apply attempt must retain the exact epoch, index, and checksum"
    );
    assert_eq!(outcome.version_id, crate::VersionId::from_u64(1));
    let pending = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("primary response loss must retain the exact recovery slot");
    assert_eq!(
        (
            pending.id().cluster_epoch(),
            pending.id().log_index(),
            pending.checksum_crc64(),
        ),
        expected_identity,
        "recovery handoff must retain the published command identity"
    );
    assert_eq!(
        cluster
            .drain_pending_metadata_command_with_authorized_recovery_route(
                PgId::new(object_pg),
                &pending,
                &cluster,
            )
            .unwrap(),
        PendingMetadataCommandOutcome::Applied
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored.as_live().expect("direct PUT object should be live");
        assert_eq!(live.version_id, outcome.version_id);
        assert_eq!(live.generation_id, expected_generation_id);
        assert_eq!(live.size, data.len() as u64);
    }
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn direct_put_overwrite_committed_response_loss_retry_preserves_reclaim_generation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-overwrite-response-loss-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let first_reservation_id =
        crate::SessionId::try_from("54545454545454545454545454545454".to_string()).unwrap();
    let first_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &first_reservation_id)
        .unwrap();
    let first_payload = b"original direct put object";
    let first_segment_okh = [0xc4; 16];
    let first_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        first_generation_id,
        0,
        &first_segment_okh,
        first_payload,
    )
    .unwrap();
    let first_commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: first_reservation_id,
            generation_id: first_generation_id,
            payload: first_payload,
            segment_okh: first_segment_okh,
            written: &first_written,
        },
    );
    let first_outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &first_commit_req,
            &first_written.written_shards,
            |_| Ok::<(), ()>(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(first_outcome.stale_generation_id, None);

    let overwrite_reservation_id =
        crate::SessionId::try_from("55555555555555555555555555555555".to_string()).unwrap();
    let overwrite_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &overwrite_reservation_id)
        .unwrap();
    let overwrite_payload = b"replacement direct put object after response loss";
    let overwrite_segment_okh = [0xc5; 16];
    let overwrite_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        overwrite_generation_id,
        0,
        &overwrite_segment_okh,
        overwrite_payload,
    )
    .unwrap();
    let overwrite_commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: overwrite_reservation_id,
            generation_id: overwrite_generation_id,
            payload: overwrite_payload,
            segment_okh: overwrite_segment_okh,
            written: &overwrite_written,
        },
    );

    let _serial = lock_metadata_command_apply_hook_test();
    let hook_guard =
        cluster.test_install_after_direct_put_metadata_publish_hook(Arc::new(|_, _| {
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "injected direct PUT overwrite response loss".to_string(),
            })
        }));

    let first_err = cluster
        .commit_direct_put_object_from_payload_shards(
            &overwrite_commit_req,
            &overwrite_written.written_shards,
            |_| Ok::<(), ()>(()),
        )
        .unwrap_err();
    assert!(
        matches!(
            first_err,
            crate::ObjectPgActionError::InvalidRequest { ref reason }
                if reason == "injected direct PUT overwrite response loss"
        ),
        "expected injected post-commit direct PUT response-loss error, got {first_err:?}"
    );
    drop(hook_guard);

    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &overwrite_commit_req,
            &overwrite_written.written_shards,
            |_| -> Result<(), ()> {
                panic!("committed direct PUT overwrite retry must not rerun action")
            },
        )
        .unwrap()
        .unwrap();

    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_size, overwrite_payload.len() as u64);
    assert_eq!(outcome.stale_generation_id, Some(first_generation_id));
    assert!(cluster
        .payload_reclaim_exists(&bucket, &key, first_generation_id)
        .unwrap());
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    assert_clean_metadata_command_stream(&map, &[2]);
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(2).unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored
            .as_live()
            .expect("direct PUT overwrite object should be live");
        assert_eq!(live.generation_id, overwrite_generation_id);
        assert_eq!(live.size, overwrite_payload.len() as u64);
    }
}

#[test]
fn copy_object_destination_committed_response_loss_retry_returns_existing_commit() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "copy-object-response-loss-");
    let source_key = key_for_object_pg(topology, &bucket, 2, "source-");
    let dst_key = key_for_object_pg(topology, &bucket, 2, "dest-");
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(1));
    }

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let source_payload = b"copied object payload after response loss";
    let source_segment = write_committed_direct_segment_for_with_okh(
        &cluster,
        &bucket,
        &source_key,
        [0xcb; 16],
        source_payload,
    );

    let reservation_id =
        crate::SessionId::try_from("56565656565656565656565656565656".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &dst_key, &reservation_id)
        .unwrap();
    let dst_segment_okh = [0xcc; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &dst_key,
        generation_id,
        0,
        &dst_segment_okh,
        &source_segment.payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &dst_key,
            reservation_id,
            generation_id,
            payload: &source_segment.payload,
            segment_okh: dst_segment_okh,
            written: &written,
        },
    );

    let _serial = lock_metadata_command_apply_hook_test();
    let hook_guard =
        cluster.test_install_after_direct_put_metadata_publish_hook(Arc::new(|_, _| {
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "injected CopyObject destination response loss".to_string(),
            })
        }));

    let first_err = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            |snapshot| {
                assert!(
                    snapshot.existing_etag.is_none(),
                    "copy destination should not exist before first publish"
                );
                Ok::<(), ()>(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            first_err,
            crate::ObjectPgActionError::InvalidRequest { ref reason }
                if reason == "injected CopyObject destination response loss"
        ),
        "expected injected post-commit CopyObject response-loss error, got {first_err:?}"
    );
    drop(hook_guard);

    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            |_| -> Result<(), ()> {
                panic!("committed CopyObject destination retry must not rerun action")
            },
        )
        .unwrap()
        .unwrap();

    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(outcome.live_size, source_segment.payload.len() as u64);
    assert_eq!(outcome.stale_generation_id, None);
    let dst_object_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .object_pg_for(&bucket, &dst_key);
    assert_direct_put_metadata_on_acting_nodes(
        &map,
        &node_ids,
        dst_object_pg,
        &commit_req,
        &outcome,
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(dst_object_pg), &bucket).is_none());
    assert_clean_metadata_command_stream(&map, &[dst_object_pg]);
    assert_bucket_write_reservations_released(&map, &bucket);
    let source_object_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .object_pg_for(&bucket, &source_key);
    for node_id in node_ids {
        let source_pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(source_object_pg)
            .unwrap();
        let stored =
            crate::PgMetadataStore::get_object_meta(&*source_pg, &bucket, &source_key).unwrap();
        assert_eq!(
            stored.as_live().unwrap().generation_id,
            source_segment.generation_id,
            "committed CopyObject retry must preserve source object on node {node_id:?}"
        );
    }
}

#[test]
fn stale_direct_put_reservation_cannot_resurrect_deleted_null_version() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "stale-direct-put-delete-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let stale_payload = b"stale direct put";
    let stale_reservation_id =
        crate::SessionId::try_from("61616161616161616161616161616161".to_string()).unwrap();
    let stale_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &stale_reservation_id)
        .unwrap();
    let stale_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        stale_generation_id,
        0,
        &[0xa1; 16],
        stale_payload,
    )
    .unwrap();
    let stale_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: stale_reservation_id,
            generation_id: stale_generation_id,
            payload: stale_payload,
            segment_okh: [0xa1; 16],
            written: &stale_written,
        },
    );
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap();
    let object_pg_store = primary.storage_node().get_pg(2).unwrap();
    let stale_command = cluster
        .prepare_commit_direct_put_object_command(
            PgId::new(2),
            &object_pg_store,
            &stale_req,
            &stale_written.written_shards,
            crate::VersionId::Null,
            stale_req.bucket_write_reservation.clone(),
        )
        .unwrap();
    drop(object_pg_store);

    for (label, payload, segment_byte) in [
        ("newer-a", b"newer direct put a".as_slice(), 0xa2),
        ("newer-b", b"newer direct put b".as_slice(), 0xa3),
    ] {
        let reservation_id =
            crate::SessionId::try_from(format!("{segment_byte:02x}").repeat(16)).unwrap();
        let generation_id = cluster
            .reserve_put_object_generation(&bucket, &key, &reservation_id)
            .unwrap();
        let written = write_encrypted_direct_put_segment_payload_shards(
            &cluster,
            &bucket,
            &key,
            generation_id,
            0,
            &[segment_byte; 16],
            payload,
        )
        .unwrap();
        let req = direct_put_commit_req(
            &cluster,
            DirectPutCommitReqFixture {
                bucket: &bucket,
                key: &key,
                reservation_id,
                generation_id,
                payload,
                segment_okh: [segment_byte; 16],
                written: &written,
            },
        );
        let outcome = cluster
            .commit_direct_put_object_from_payload_shards(&req, &written.written_shards, |_| {
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            outcome.live_size,
            payload.len() as u64,
            "{label} commit should be live before cleanup"
        );
    }

    cluster
        .delete_current_object_if(&bucket, &key, |_| Ok::<_, ()>(()))
        .unwrap()
        .unwrap();

    let stale_late_command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(2),
            map.test_next_metadata_command_log_index(PgId::new(2)),
        ),
        stale_command.payload().clone(),
    );
    let stale_result = cluster.test_apply_metadata_command_to_acting_set_from_origin(
        primary.node_id(),
        &stale_late_command,
    );
    assert!(
        matches!(
            stale_result,
            Err(crate::BucketSnapshotLoadError::Metadata(
                crate::MetadataError::StaleObjectWriteCommand {
                    ref bucket,
                    ref key,
                    write_sequence: 1,
                    generation_id: Some(1),
                }
            )) if bucket == &stale_req.bucket && key == &stale_req.key
        ),
        "expected stale object write command after newer writes and delete, got {stale_result:?}"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    for node_id in node_ids {
        let pg = map.node(node_id).unwrap().storage_node().get_pg(2).unwrap();
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "stale direct PUT must not resurrect object on node {node_id:?}"
        );
    }
}

#[test]
fn direct_put_pre_command_route_error_releases_bucket_write_proof() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = local_map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut local_map, object_pg, NodeId::new(1));
    set_route_primary(&mut local_map, data_pg, NodeId::new(2));

    let mut map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let bucket_pg_id = cluster.bucket_metadata_pg_id(&bucket);
    let reservation_id =
        crate::SessionId::try_from("53535353535353535353535353535353".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put route failure";
    let segment_okh = [0xb3; 16];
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
    let command_reservation = cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(&command_reservation.record),
    );
    drop(cluster);

    Arc::get_mut(&mut map)
        .unwrap()
        .pg_routes
        .get_mut(&PgId::new(object_pg))
        .unwrap()
        .state = PgState::Peering;
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(matches!(
        err,
        crate::ObjectPgActionError::Store(StoreError::PgNotActive {
            pg_id,
            state: PgState::Peering,
            ..
        }) if pg_id == object_pg
    ));

    let bucket_pg = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg_id))
        .unwrap()
        .storage_node()
        .get_pg(bucket_pg_id)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "pre-command storage errors must release caller-owned bucket write proof"
    );
}

#[test]
fn non_current_epoch_direct_put_commit_fails_closed_and_cleans_unowned_state() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = local_map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    set_route_primary(&mut local_map, object_pg, NodeId::new(1));
    set_route_primary(&mut local_map, data_pg, NodeId::new(2));

    let map = Arc::new(local_map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("54545454545454545454545454545454".to_string()).unwrap();
    let generation_id = current_cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let payload = b"stale epoch direct put";
    let segment_okh = [0xb4; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &current_cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let bucket_write_reservation = current_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(
            &bucket_write_reservation.record,
        ),
    );
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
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
        "stale direct PUT commit should fail closed at the metadata-primary boundary, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale direct PUT commit must not append an object-PG command"
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "stale direct PUT must not publish object metadata on node {node_id:?}"
        );
    }
    assert_bucket_write_reservations_released(&map, &bucket);
    for shard_index in 0..written.ec.k + written.ec.m {
        assert!(!current_cluster
            .test_payload_shard_file_exists(
                written.data_pg_id,
                written.ec,
                &segment_okh,
                generation_id,
                shard_index,
            )
            .unwrap());
    }
}

#[test]
fn control_plane_peering_direct_put_old_primary_fails_closed_and_cleans_unowned_state() {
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

    let reservation_id =
        crate::SessionId::try_from("67676767676767676767676767676767".to_string()).unwrap();
    let generation_id = source_cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let payload = b"control-plane peering stale direct put";
    let segment_okh = [0xc7; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &source_cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    source_cluster
        .test_register_payload_shard_acks(written.data_pg_id, &written.written_shards)
        .unwrap();
    {
        let source_data_pg_primary = source_map
            .node(
                source_map
                    .pg_route(PgId::new(written.data_pg_id))
                    .unwrap()
                    .primary_node_id(),
            )
            .unwrap()
            .storage_node()
            .get_pg(written.data_pg_id)
            .unwrap();
        for written_shard in &written.written_shards {
            source_data_pg_primary
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
    let bucket_write_reservation = source_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(
            &bucket_write_reservation.record,
        ),
    );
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
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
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
        "old-primary direct PUT commit should fail closed after control-plane Peering transition, got {err:?}"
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
            "old-primary direct PUT must not append an object-PG command on node {node_id:?}"
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary direct PUT must not publish object metadata on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary direct PUT must not leave a source-epoch pending command on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary direct PUT must not leave a current-epoch pending command on node {node_id:?}"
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
            "old-primary direct PUT must release bucket write reservations on node {node_id:?}"
        );
    }
    let current_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&current_map)).unwrap();
    for shard_index in 0..written.ec.k + written.ec.m {
        assert!(!current_cluster
            .test_payload_shard_file_exists(
                written.data_pg_id,
                written.ec,
                &segment_okh,
                generation_id,
                shard_index,
            )
            .unwrap());
    }
    let source_data_pg_route = current_map
        .reconstructed_pg_route_at_epoch(PgId::new(written.data_pg_id), source_epoch)
        .unwrap();
    let source_data_pg_primary = current_map
        .node(source_data_pg_route.primary_node_id())
        .unwrap()
        .storage_node()
        .get_pg(written.data_pg_id)
        .unwrap();
    for written_shard in &written.written_shards {
        assert!(
            matches!(
                source_data_pg_primary
                    .validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "old-primary direct PUT must delete retained data-PG ack row for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn control_plane_peering_copy_object_destination_old_primary_fails_closed_and_cleans_staging() {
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
                            .join(format!("copy-node-{}.sock", node_id.as_u32()))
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
                    .join("copy-storage")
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
    let (bucket, dst_key, dst_object_pg, _dst_data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_key = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let source_pg = pg_ids
            .iter()
            .copied()
            .find(|pg_id| *pg_id != dst_object_pg)
            .unwrap();
        key_for_object_pg(topology, &bucket, source_pg, "copy-source-")
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let source_payload = b"control-plane peering stale copy source payload";
    let source_segment = write_committed_direct_segment_for_with_okh(
        &source_cluster,
        &bucket,
        &source_key,
        [0xc9; 16],
        source_payload,
    );

    let reservation_id =
        crate::SessionId::try_from("69696969696969696969696969696969".to_string()).unwrap();
    let generation_id = source_cluster
        .reserve_put_object_generation(&bucket, &dst_key, &reservation_id)
        .unwrap();
    let before_dst_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &dst_key)
        .unwrap();
    let dst_segment_okh = [0xca; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &source_cluster,
        &bucket,
        &dst_key,
        generation_id,
        0,
        &dst_segment_okh,
        &source_segment.payload,
    )
    .unwrap();
    source_cluster
        .test_register_payload_shard_acks(written.data_pg_id, &written.written_shards)
        .unwrap();
    let bucket_write_reservation = source_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(dst_key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &dst_key,
            reservation_id,
            generation_id,
            payload: &source_segment.payload,
            segment_okh: dst_segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(
            &bucket_write_reservation.record,
        ),
    );
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(
            PgId::new(dst_object_pg),
            vec![NodeId::new(1), NodeId::new(2)],
        )
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == dst_object_pg {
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
        current_map
            .pg_route(PgId::new(dst_object_pg))
            .unwrap()
            .state(),
        PgState::Peering,
        "control-plane acting-set change should put the destination object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(dst_object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the destination acting set"
    );
    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();

    let err = old_primary_cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == dst_object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary CopyObject destination commit should fail closed after control-plane Peering transition, got {err:?}"
    );

    for node_id in node_ids {
        let dst_pg = current_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(dst_object_pg)
            .unwrap();
        let state = dst_pg.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_dst_object_pg_proof,
            "old-primary CopyObject destination must not append an object-PG command on node {node_id:?}"
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*dst_pg, &bucket, &dst_key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary CopyObject destination must not publish destination metadata on node {node_id:?}"
        );
        assert!(
            dst_pg
                .pending_metadata_command_envelope(node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary CopyObject destination must not leave a source-epoch pending command on node {node_id:?}"
        );
        assert!(
            dst_pg
                .pending_metadata_command_envelope(node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary CopyObject destination must not leave a current-epoch pending command on node {node_id:?}"
        );
    }
    let source_object_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .object_pg_for(&bucket, &source_key);
    for node_id in node_ids {
        let source_pg = current_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(source_object_pg)
            .unwrap();
        let stored =
            crate::PgMetadataStore::get_object_meta(&*source_pg, &bucket, &source_key).unwrap();
        let live = stored.as_live().unwrap();
        assert_eq!(
            live.generation_id, source_segment.generation_id,
            "failed CopyObject destination commit must preserve source object on node {node_id:?}"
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
            "old-primary CopyObject destination must release bucket write reservations on node {node_id:?}"
        );
    }
    let current_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&current_map)).unwrap();
    for shard_index in 0..written.ec.k + written.ec.m {
        assert!(!current_cluster
            .test_payload_shard_file_exists(
                written.data_pg_id,
                written.ec,
                &dst_segment_okh,
                generation_id,
                shard_index,
            )
            .unwrap());
    }
    let source_data_pg_route = current_map
        .reconstructed_pg_route_at_epoch(PgId::new(written.data_pg_id), source_epoch)
        .unwrap();
    let source_data_pg_primary = current_map
        .node(source_data_pg_route.primary_node_id())
        .unwrap()
        .storage_node()
        .get_pg(written.data_pg_id)
        .unwrap();
    for written_shard in &written.written_shards {
        assert!(
            matches!(
                source_data_pg_primary
                    .validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "old-primary CopyObject destination must delete retained data-PG ack row for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn direct_put_publish_validation_fails_closed_when_acknowledged_shard_file_is_missing() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-publish-validation-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));
    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("64646464646464646464646464646464".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put publish validation";
    let segment_okh = [0xd1; 16];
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
    let data_pg_id = DataPgId::new_for_test(PgId::new(written.data_pg_id));
    let placement_key =
        super::super::super::segment_payload_placement_key(&segment_okh, generation_id);
    let locations = cluster
        .place_payload_shards(data_pg_id, written.ec, &placement_key)
        .unwrap();
    let missing_shard = written.written_shards[0].key.clone();
    let missing_location = locations[usize::from(missing_shard.shard_index().get())];
    let hook_map = Arc::clone(&map);
    let hook_missing_shard = missing_shard.clone();
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let _hook_guard = cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
        if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        hook_map
            .node(missing_location.node_id())
            .unwrap()
            .storage_node()
            .delete_shard_file(missing_location.data_pg_id().get(), &hook_missing_shard)
            .unwrap();
        Ok(())
    }));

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
    let err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::ShardStore {
                ref source,
                ..
            }) if matches!(**source, StoreError::NotFound)
        ),
        "missing acknowledged shard file should fail closed before metadata publish, got {err:?}"
    );
    assert!(hook_ran.load(Ordering::SeqCst));
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_clean_metadata_command_stream(&map, &[2]);
    let object_pg = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*object_pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
}

#[test]
fn direct_put_publish_validation_rejects_truncated_shard_batch() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-truncated-shards-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));
    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("65656565656565656565656565656565".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put truncated shard batch";
    let segment_okh = [0xd3; 16];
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
    let truncated = written.written_shards[..written.written_shards.len() - 1].to_vec();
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
    let err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &truncated, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::PayloadShardSetMismatch { .. })
        ),
        "truncated shard batch should fail closed before metadata publish, got {err:?}"
    );
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_clean_metadata_command_stream(&map, &[2]);
    let object_pg = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*object_pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
}

#[test]
fn direct_put_publish_validation_rejects_shards_crossed_with_segment_checksum() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-crossed-segment-crc-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));
    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("67676767676767676767676767676767".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put crossed stored segment checksum";
    let segment_okh = [0xd4; 16];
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
    commit_req.segment_crc64 ^= 1;
    let registration_calls = Arc::new(AtomicUsize::new(0));
    let registration_calls_for_hook = Arc::clone(&registration_calls);
    let _registration_hook =
        cluster.test_install_before_direct_put_payload_ack_registration_hook(Arc::new(move || {
            registration_calls_for_hook.fetch_add(1, Ordering::SeqCst);
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "invalid integrity evidence reached acknowledgement registration"
                    .to_owned(),
            })
        }));

    let err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::PayloadShardSetMismatch { .. })
        ),
        "crossed segment checksum should fail closed before metadata publish, got {err:?}"
    );
    assert_eq!(
        registration_calls.load(Ordering::SeqCst),
        0,
        "invalid integrity evidence must be rejected before acknowledgement registration"
    );
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_clean_metadata_command_stream(&map, &[2]);
    let object_pg = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*object_pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
    for written_shard in &written.written_shards {
        assert!(matches!(
            cluster.load_payload_shard_ack(written.data_pg_id, &written_shard.key),
            Err(StoreError::NotFound)
        ));
    }
}

#[test]
fn direct_put_retries_transient_precommand_observation_within_shared_budget() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let mut local_map =
        LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], EcShape { k: 2, m: 1 })
            .unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-observation-retry-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));
    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("67676767676767676767676767676767".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put transient observation retry";
    let segment_okh = [0xd7; 16];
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

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls_for_closure = Arc::clone(&hook_calls);
    let _hook = cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
        if hook_calls_for_closure.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(crate::ObjectPgActionError::Store(
                StoreError::MetadataCommandContention {
                    context: "injected direct PUT pre-command observation contention",
                },
            ));
        }
        Ok(())
    }));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_closure = Arc::clone(&action_calls);
    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            move |_| {
                action_calls_for_closure.fetch_add(1, Ordering::SeqCst);
                Ok::<(), ()>(())
            },
        )
        .unwrap()
        .unwrap();

    assert_eq!(outcome.live_size, payload.len() as u64);
    assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
    assert_eq!(action_calls.load(Ordering::SeqCst), 2);
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    assert_clean_metadata_command_stream(&map, &[2]);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_does_not_evaluate_condition_after_local_snapshot_crosses_deadline() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let mut local_map =
        LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], EcShape { k: 2, m: 1 })
            .unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-local-snapshot-deadline-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));
    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("68686868686868686868686868686868".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put local snapshot deadline";
    let segment_okh = [0xd8; 16];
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

    let _snapshot_hook =
        cluster.test_install_after_direct_put_snapshot_loaded_hook(Arc::new(|| true));
    let allocator_calls = Arc::new(AtomicUsize::new(0));
    let allocator_calls_for_hook = Arc::clone(&allocator_calls);
    let _allocator_hook =
        cluster.test_install_before_object_version_command_id_hook(Arc::new(move || {
            allocator_calls_for_hook.fetch_add(1, Ordering::SeqCst);
        }));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_closure = Arc::clone(&action_calls);
    let error = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            move |_| {
                action_calls_for_closure.fetch_add(1, Ordering::SeqCst);
                Ok::<(), ()>(())
            },
        )
        .unwrap_err();

    let failure = crate::DirectPutFailure::from_object_pg_action(error);
    assert_eq!(
        failure.execution_cause(),
        crate::StorageExecutionCause::Pressure(crate::StoragePressureCause::RetryWorkExhausted)
    );
    assert_eq!(
        failure.publication_knowledge(),
        crate::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(action_calls.load(Ordering::SeqCst), 0);
    assert_eq!(allocator_calls.load(Ordering::SeqCst), 0);
    assert!(pending_metadata_command_for_test(&map, PgId::new(2), &bucket).is_none());
    assert_clean_metadata_command_stream(&map, &[2]);
    assert_bucket_write_reservations_released(&map, &bucket);
    let object_pg = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*object_pg, &bucket, &key),
        Err(crate::MetadataError::ObjectNotFound)
    ));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DirectPutCommandIdRaceDrainInterleaving {
    Contention,
    AwaitingAuthorizedRecovery,
    AbandonedTerminalCleanup,
}

fn assert_direct_put_command_id_race_drains_winner_and_reruns_precondition_action(
    interleaving: DirectPutCommandIdRaceDrainInterleaving,
) {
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
    let bucket = bucket_for_pg(topology, 1, "direct-put-command-id-race-");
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

    let loser_payload = b"loser direct put command id";
    let loser_reservation_id =
        crate::SessionId::try_from("31313131313131313131313131313131".to_string()).unwrap();
    let loser_generation_id = first_cluster
        .reserve_put_object_generation(&bucket, &key, &loser_reservation_id)
        .unwrap();
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &first_cluster,
        &bucket,
        &key,
        loser_generation_id,
        0,
        &[0xa1; 16],
        loser_payload,
    )
    .unwrap();
    let loser_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: [0xa1; 16],
            written: &loser_written,
        },
    );

    let winner_payload = b"winner direct put command id";
    let winner_reservation_id =
        crate::SessionId::try_from("32323232323232323232323232323232".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &key,
        winner_generation_id,
        0,
        &[0xa2; 16],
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
            segment_okh: [0xa2; 16],
            written: &winner_written,
        },
    );

    let hook_ran = Arc::new(AtomicBool::new(false));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let hook_cluster = Arc::clone(&second_cluster);
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_req = winner_req.clone();
    let hook_written_shards = winner_written.written_shards.clone();
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let install_winner: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
            return;
        }
        let pg_id = PgId::new(2);
        let shard_batch: Vec<(&ShardKey, WriteAck)> = hook_written_shards
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect();
        hook_cluster
            .register_payload_shard_acks(hook_req.data_pg_id, &shard_batch)
            .unwrap();
        let primary = hook_map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
            .unwrap();
        let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
        let command = hook_cluster
            .prepare_commit_direct_put_object_command(
                pg_id,
                &pg,
                &hook_req,
                &hook_written_shards,
                crate::VersionId::Null,
                hook_req.bucket_write_reservation.clone(),
            )
            .unwrap();
        pg.try_insert_pending_metadata_command_slot(
            primary.node_id().as_u32(),
            &command,
            Some(&hook_bucket),
        )
        .unwrap();
    });
    let _command_id_hook_guard = (interleaving
        != DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup)
        .then(|| {
            let install_winner = Arc::clone(&install_winner);
            first_cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
                install_winner();
                Ok(())
            }))
        });
    let _pending_install_hook_guard = (interleaving
        == DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup)
        .then(|| {
            first_cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(
                move || install_winner(),
            ))
        });

    let drain_interleaving_pending = Arc::new(AtomicBool::new(true));
    let drain_interleaving_pending_for_hook = Arc::clone(&drain_interleaving_pending);
    let recovery_cluster = Arc::clone(&first_cluster);
    let _drain_hook = first_cluster
        .test_install_pending_object_metadata_command_drain_attempt_hook(Arc::new(
            move |command, _work_budget| {
                if matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitDirectPutObject(commit)
                        if commit.object.generation_id == winner_generation_id
                ) && drain_interleaving_pending_for_hook.swap(false, Ordering::SeqCst)
                {
                    return match interleaving {
                        DirectPutCommandIdRaceDrainInterleaving::Contention => {
                            Err(crate::ObjectPgActionError::Store(
                                StoreError::MetadataCommandContention {
                                    context: "injected direct PUT contender drain contention",
                                },
                            ))
                        }
                        DirectPutCommandIdRaceDrainInterleaving::AwaitingAuthorizedRecovery => Err(
                            crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery,
                        ),
                        DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup => {
                            recovery_cluster
                                .test_record_abandoned_metadata_command_to_acting_set_until(
                                    command,
                                    Instant::now() + Duration::from_secs(5),
                                )
                                .unwrap();
                            Ok(())
                        }
                    };
                }
                Ok(())
            },
        ));

    let terminal_cleanup_blocked = Arc::new(AtomicBool::new(
        interleaving == DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup,
    ));
    let terminal_cleanup_blocked_for_hook = Arc::clone(&terminal_cleanup_blocked);
    let terminal_cleanup_bucket = bucket.clone();
    let _terminal_cleanup_hook = first_cluster
        .test_install_global_metadata_command_terminal_slot_removal_hook(Arc::new(
            move |command| {
                command.bucket_name() == &terminal_cleanup_bucket
                    && terminal_cleanup_blocked_for_hook.load(Ordering::SeqCst)
            },
        ));

    let result = if interleaving
        == DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup
    {
        thread::scope(|scope| {
            let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
            let commit_cluster = &first_cluster;
            let commit_req = &loser_req;
            let commit_shards = &loser_written.written_shards;
            let calls_for_action = Arc::clone(&action_calls);
            scope.spawn(move || {
                result_tx
                    .send(commit_cluster.commit_direct_put_object_from_payload_shards(
                        commit_req,
                        commit_shards,
                        move |snapshot| {
                            calls_for_action.fetch_add(1, Ordering::SeqCst);
                            if snapshot.existing_etag.is_some() {
                                Err("object already exists")
                            } else {
                                Ok(())
                            }
                        },
                    ))
                    .unwrap();
            });

            let pg_id = PgId::new(2);
            let handoff_deadline = Instant::now() + Duration::from_secs(5);
            while drain_interleaving_pending.load(Ordering::SeqCst) {
                assert!(
                    Instant::now() < handoff_deadline,
                    "contender did not enter abandoned-command recovery"
                );
                thread::sleep(Duration::from_millis(1));
            }
            let command = pending_metadata_command_for_test(&first_map, pg_id, &bucket)
                .expect("deferred abandoned cleanup must retain the pending command");
            while !first_map
                .runtime_state()
                .test_metadata_command_recovery_handoff_requested(pg_id, &command)
            {
                assert!(
                    Instant::now() < handoff_deadline,
                    "abandoned cleanup did not relinquish to authorized recovery"
                );
                thread::sleep(Duration::from_millis(1));
            }
            assert!(matches!(
                result_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            assert_eq!(
                pending_metadata_command_for_test(&first_map, pg_id, &bucket),
                Some(command.clone()),
                "non-owning waiter must not remove the retained terminal slot"
            );

            let (recovery_result_tx, recovery_result_rx) = std::sync::mpsc::sync_channel(1);
            let (retained_terminal_tx, retained_terminal_rx) = std::sync::mpsc::sync_channel(1);
            let (release_recovery_tx, release_recovery_rx) = std::sync::mpsc::sync_channel(1);
            let recovery_cluster = &first_cluster;
            let recovery_map = Arc::clone(&first_map);
            let recovery_bucket = bucket.clone();
            let initial_recovery_source = command.clone();
            scope.spawn(move || {
                let recovery_deadline = Instant::now() + Duration::from_secs(5);
                let mut retained_terminal_tx = Some(retained_terminal_tx);
                let mut initial_recovery_source = Some(initial_recovery_source);
                loop {
                    let Some(recovery_command) =
                        pending_metadata_command_for_test(&recovery_map, pg_id, &recovery_bucket)
                    else {
                        recovery_result_tx
                            .send(Ok(PendingMetadataCommandOutcome::Abandoned))
                            .unwrap();
                        break;
                    };
                    let recovery_authorized_source = match initial_recovery_source.take() {
                        Some(source) => source,
                        None => {
                            let Some(source) = recovery_map
                                .runtime_state()
                                .metadata_command_recovery_handoff_source(
                                    pg_id,
                                    &recovery_command,
                                )
                            else {
                                assert!(
                                    Instant::now() < recovery_deadline,
                                    "authorized recovery handoff did not expose its lineage root"
                                );
                                thread::sleep(Duration::from_millis(1));
                                continue;
                            };
                            source
                        }
                    };
                    let outcome = recovery_cluster
                        .drain_pending_metadata_command_with_authorized_recovery_source(
                            pg_id,
                            &recovery_command,
                            &recovery_authorized_source,
                            recovery_cluster,
                        );
                    match outcome {
                        Ok(PendingMetadataCommandOutcome::TerminalCleanupPending {
                            applied: false,
                        }) => {
                            if let Some(retained_terminal_tx) = retained_terminal_tx.take() {
                                let retained_command = pending_metadata_command_for_test(
                                    &recovery_map,
                                    pg_id,
                                    &recovery_bucket,
                                )
                                .expect("retained terminal outcome must preserve the pending slot");
                                retained_terminal_tx.send(retained_command).unwrap();
                                release_recovery_rx
                                    .recv_timeout(Duration::from_secs(5))
                                    .expect(
                                        "test did not release authorized recovery after retained terminal observation",
                                    );
                            }
                            assert!(
                                Instant::now() < recovery_deadline,
                                "authorized recovery did not remove the abandoned terminal slot"
                            );
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(crate::ObjectPgActionError::Store(
                            StoreError::MetadataCommandContention { .. },
                        )) => {
                            assert!(
                                Instant::now() < recovery_deadline,
                                "authorized recovery did not remove the abandoned terminal slot"
                            );
                            thread::sleep(Duration::from_millis(1));
                        }
                        outcome => {
                            recovery_result_tx.send(outcome).unwrap();
                            break;
                        }
                    }
                }
            });
            let retained_terminal_command = retained_terminal_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|error| {
                    panic!(
                        "authorized recovery did not observe retained terminal cleanup: {error:?}; recovery outcome: {:?}",
                        recovery_result_rx.try_recv()
                    )
                });
            match result_rx.try_recv() {
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
                early => panic!(
                    "contender completed before authorized terminal cleanup advanced the command: {early:?}"
                ),
            }
            assert_eq!(
                pending_metadata_command_for_test(&first_map, pg_id, &bucket),
                Some(retained_terminal_command),
                "retained terminal command must remain installed until authorized cleanup resumes"
            );
            let action_calls_before_cleanup = action_calls.load(Ordering::SeqCst);
            assert!(
                action_calls_before_cleanup >= 1,
                "direct PUT precondition must be evaluated before terminal cleanup"
            );
            terminal_cleanup_blocked.store(false, Ordering::SeqCst);
            release_recovery_tx
                .send(())
                .expect("authorized recovery worker stopped before cleanup release");
            let recovery_outcome = recovery_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("authorized recovery did not finish after terminal cleanup release")
                .unwrap();
            assert!(
                matches!(
                    recovery_outcome,
                    PendingMetadataCommandOutcome::Abandoned
                        | PendingMetadataCommandOutcome::Applied
                ),
                "unexpected authorized terminal cleanup outcome: {recovery_outcome:?}"
            );
            let result = result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("contender did not finish after authorized terminal cleanup")
                .unwrap();
            assert!(
                action_calls.load(Ordering::SeqCst) > action_calls_before_cleanup,
                "direct PUT precondition must be rerun after authorized terminal cleanup"
            );
            result
        })
    } else {
        let calls_for_action = Arc::clone(&action_calls);
        first_cluster
            .commit_direct_put_object_from_payload_shards(
                &loser_req,
                &loser_written.written_shards,
                move |snapshot| {
                    calls_for_action.fetch_add(1, Ordering::SeqCst);
                    if snapshot.existing_etag.is_some() {
                        Err("object already exists")
                    } else {
                        Ok(())
                    }
                },
            )
            .unwrap()
    };
    match interleaving {
        DirectPutCommandIdRaceDrainInterleaving::Contention
        | DirectPutCommandIdRaceDrainInterleaving::AwaitingAuthorizedRecovery => {
            assert!(matches!(result, Err("object already exists")));
        }
        DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup => {
            let outcome = result.expect("contender must publish after abandoned cleanup");
            assert_eq!(outcome.live_size, loser_payload.len() as u64);
        }
    }
    assert!(hook_ran.load(Ordering::SeqCst));
    assert!(!drain_interleaving_pending.load(Ordering::SeqCst));
    assert!(!terminal_cleanup_blocked.load(Ordering::SeqCst));
    match interleaving {
        DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup => {
            let action_calls = action_calls.load(Ordering::SeqCst);
            assert!(
                matches!(action_calls, 2 | 3),
                "direct PUT precondition must be rerun exactly once or twice after command-id contention, got {action_calls} evaluations"
            );
        }
        DirectPutCommandIdRaceDrainInterleaving::Contention
        | DirectPutCommandIdRaceDrainInterleaving::AwaitingAuthorizedRecovery => assert_eq!(
            action_calls.load(Ordering::SeqCst),
            2,
            "direct PUT precondition must be rerun after command-id contention changes object state"
        ),
    }
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());

    for node_id in node_ids {
        let pg = first_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(2)
            .unwrap();
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored.as_live().expect("winner object is live");
        let (expected_generation_id, expected_size) = match interleaving {
            DirectPutCommandIdRaceDrainInterleaving::Contention
            | DirectPutCommandIdRaceDrainInterleaving::AwaitingAuthorizedRecovery => {
                (winner_generation_id, winner_payload.len() as u64)
            }
            DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup => {
                (loser_generation_id, loser_payload.len() as u64)
            }
        };
        assert_eq!(live.generation_id, expected_generation_id);
        assert_eq!(live.size, expected_size);
    }
}

#[test]
fn direct_put_command_id_race_drains_winner_and_reruns_precondition_action() {
    assert_direct_put_command_id_race_drains_winner_and_reruns_precondition_action(
        DirectPutCommandIdRaceDrainInterleaving::Contention,
    );
}

#[test]
fn direct_put_command_id_race_retries_awaiting_authorized_recovery() {
    assert_direct_put_command_id_race_drains_winner_and_reruns_precondition_action(
        DirectPutCommandIdRaceDrainInterleaving::AwaitingAuthorizedRecovery,
    );
}

#[test]
fn direct_put_command_id_race_retries_abandoned_terminal_cleanup() {
    assert_direct_put_command_id_race_drains_winner_and_reruns_precondition_action(
        DirectPutCommandIdRaceDrainInterleaving::AbandonedTerminalCleanup,
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DirectPutLateConflictHandoff {
    Unrelated,
    Complete,
    CleanupDerivative,
    ExpireWaitBudget,
}

#[test]
fn direct_put_late_log_conflict_waits_for_unrelated_recovery_handoff() {
    assert_direct_put_late_log_conflict_recovery_handoff(DirectPutLateConflictHandoff::Unrelated);
}

#[test]
fn direct_put_late_log_conflict_waits_for_same_object_recovery_handoff() {
    assert_direct_put_late_log_conflict_recovery_handoff(DirectPutLateConflictHandoff::Complete);
}

#[test]
fn direct_put_late_log_conflict_waits_for_recovery_cleanup_derivative() {
    assert_direct_put_late_log_conflict_recovery_handoff(
        DirectPutLateConflictHandoff::CleanupDerivative,
    );
}

#[test]
fn direct_put_late_log_conflict_wait_failure_cleans_contender() {
    assert_direct_put_late_log_conflict_recovery_handoff(
        DirectPutLateConflictHandoff::ExpireWaitBudget,
    );
}

fn assert_direct_put_late_log_conflict_recovery_handoff(handoff: DirectPutLateConflictHandoff) {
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
    let bucket = bucket_for_pg(topology, 1, "direct-put-late-handoff-");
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

    let loser_payload = b"loser direct PUT late handoff";
    let loser_reservation_id = crate::tests::stream_session_id("late-handoff-los");
    let loser_generation_id = first_cluster
        .reserve_put_object_generation(&bucket, &key, &loser_reservation_id)
        .unwrap();
    let loser_segment_okh = [0xd1; 16];
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &first_cluster,
        &bucket,
        &key,
        loser_generation_id,
        0,
        &loser_segment_okh,
        loser_payload,
    )
    .unwrap();
    let loser_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: loser_segment_okh,
            written: &loser_written,
        },
    );

    let winner_key = if handoff == DirectPutLateConflictHandoff::Unrelated {
        let topology = first_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        key_for_object_pg(topology, &bucket, 2, "unrelated-")
    } else {
        key.clone()
    };
    let winner_payload = b"winner direct PUT late handoff";
    let winner_reservation_id = crate::tests::stream_session_id("late-handoff-win");
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &winner_key, &winner_reservation_id)
        .unwrap();
    let winner_segment_okh = [0xd2; 16];
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &winner_key,
        winner_generation_id,
        0,
        &winner_segment_okh,
        winner_payload,
    )
    .unwrap();
    let winner_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &winner_key,
            reservation_id: winner_reservation_id,
            generation_id: winner_generation_id,
            payload: winner_payload,
            segment_okh: winner_segment_okh,
            written: &winner_written,
        },
    );

    let pending_winner = Arc::new(Mutex::new(None));
    let pending_winner_for_hook = Arc::clone(&pending_winner);
    let hook_cluster = Arc::clone(&second_cluster);
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_req = winner_req.clone();
    let hook_written_shards = winner_written.written_shards.clone();
    let install_ran = Arc::new(AtomicBool::new(false));
    let install_ran_for_hook = Arc::clone(&install_ran);
    let _command_id_hook =
        first_cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
            if install_ran_for_hook.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            let shard_batch: Vec<(&ShardKey, WriteAck)> = hook_written_shards
                .iter()
                .map(|written| (&written.key, written.ack))
                .collect();
            hook_cluster
                .register_payload_shard_acks(hook_req.data_pg_id, &shard_batch)
                .unwrap();
            let pg_id = PgId::new(2);
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let command = hook_cluster
                .prepare_commit_direct_put_object_command(
                    pg_id,
                    &pg,
                    &hook_req,
                    &hook_written_shards,
                    crate::VersionId::Null,
                    hook_req.bucket_write_reservation.clone(),
                )
                .unwrap();
            let command = if handoff == DirectPutLateConflictHandoff::CleanupDerivative {
                MetadataCommandEnvelope::new(
                    command.id(),
                    MetadataCommandPayload::ReleaseObjectGeneration(
                        ReleaseObjectGenerationCommand::new(
                            hook_bucket.clone(),
                            hook_req.key.clone(),
                            hook_req.generation_reservation_id.clone(),
                        ),
                    ),
                )
            } else {
                command
            };
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &command,
                Some(&hook_bucket),
            )
            .unwrap();
            *pending_winner_for_hook.lock().unwrap() = Some(command);
            Ok(())
        }));

    let transfer_once = Arc::new(AtomicBool::new(true));
    let transfer_once_for_hook = Arc::clone(&transfer_once);
    let (transfer_reached_tx, transfer_reached_rx) = std::sync::mpsc::sync_channel(1);
    let _apply_hook =
        first_cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(move |command| {
            let is_transfer_candidate = match handoff {
                DirectPutLateConflictHandoff::CleanupDerivative => matches!(
                    command.payload(),
                    MetadataCommandPayload::ReleaseObjectGeneration(_)
                ),
                DirectPutLateConflictHandoff::Complete
                | DirectPutLateConflictHandoff::Unrelated
                | DirectPutLateConflictHandoff::ExpireWaitBudget => matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitDirectPutObject(commit)
                        if commit.object.generation_id == winner_generation_id
                ),
            };
            if is_transfer_candidate && transfer_once_for_hook.swap(false, Ordering::SeqCst) {
                transfer_reached_tx.send(()).unwrap();
                return Err(StoreError::RouteMapExpired {
                    cluster_epoch: command.id().cluster_epoch(),
                    valid_until_ms: 1,
                    now_ms: 2,
                });
            }
            Ok(())
        }));

    let transferred_wait_hook_calls = Arc::new(AtomicUsize::new(0));
    let transferred_wait_recovery_applied = Arc::new(AtomicBool::new(false));
    let _transferred_wait_hook = matches!(
        handoff,
        DirectPutLateConflictHandoff::ExpireWaitBudget | DirectPutLateConflictHandoff::Unrelated
    )
    .then(|| {
        let transferred_wait_hook_calls = Arc::clone(&transferred_wait_hook_calls);
        let transferred_wait_recovery_applied = Arc::clone(&transferred_wait_recovery_applied);
        let recovery_cluster = if handoff == DirectPutLateConflictHandoff::Unrelated {
            Arc::clone(&second_cluster)
        } else {
            Arc::clone(&first_cluster)
        };
        let pending_winner = Arc::clone(&pending_winner);
        first_cluster.test_install_direct_put_pending_drain_hook(Arc::new(move || {
            if transferred_wait_hook_calls.fetch_add(1, Ordering::SeqCst) != 1 {
                return false;
            }
            let command = pending_winner
                .lock()
                .unwrap()
                .clone()
                .expect("transferred wait must retain the winner command");
            assert_eq!(
                recovery_cluster
                    .drain_pending_metadata_command_with_authorized_recovery_route(
                        PgId::new(2),
                        &command,
                        &recovery_cluster,
                    )
                    .unwrap(),
                PendingMetadataCommandOutcome::Applied
            );
            transferred_wait_recovery_applied.store(true, Ordering::SeqCst);
            handoff == DirectPutLateConflictHandoff::ExpireWaitBudget
        }))
    });

    let action_calls = Arc::new(AtomicUsize::new(0));
    let result = thread::scope(|scope| {
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
        let action_calls_for_thread = Arc::clone(&action_calls);
        let commit_cluster = &first_cluster;
        let commit_req = &loser_req;
        let commit_shards = &loser_written.written_shards;
        scope.spawn(move || {
            result_tx
                .send(commit_cluster.commit_direct_put_object_from_payload_shards(
                    commit_req,
                    commit_shards,
                    move |snapshot| {
                        action_calls_for_thread.fetch_add(1, Ordering::SeqCst);
                        if snapshot.existing_etag.is_some() {
                            Err("object already exists")
                        } else {
                            Ok(())
                        }
                    },
                ))
                .unwrap();
        });

        transfer_reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("late log-conflict drain did not relinquish recovery");
        let command = pending_winner
            .lock()
            .unwrap()
            .clone()
            .expect("late conflict did not retain the winner command");
        let pg_id = PgId::new(2);
        match handoff {
            DirectPutLateConflictHandoff::Complete
            | DirectPutLateConflictHandoff::CleanupDerivative => {
                let handoff_deadline = Instant::now() + Duration::from_secs(5);
                while !first_cluster
                    .test_metadata_command_recovery_awaiting_authorized(pg_id, &command)
                {
                    assert!(
                        Instant::now() < handoff_deadline,
                        "late log-conflict drain did not request authorized recovery"
                    );
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    result_rx.try_recv().is_err(),
                    "same-object late conflict returned before authorized recovery"
                );
                assert_eq!(
                    first_cluster
                        .drain_pending_metadata_command_with_authorized_recovery_route(
                            pg_id,
                            &command,
                            &first_cluster,
                        )
                        .unwrap(),
                    PendingMetadataCommandOutcome::Applied
                );
                result_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("same-object direct PUT did not finish after authorized recovery")
            }
            DirectPutLateConflictHandoff::Unrelated
            | DirectPutLateConflictHandoff::ExpireWaitBudget => result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("transferred-recovery wait did not return"),
        }
    });

    match handoff {
        DirectPutLateConflictHandoff::Unrelated => {
            assert!(transferred_wait_recovery_applied.load(Ordering::SeqCst));
            assert_eq!(
                result.unwrap().unwrap().live_size,
                loser_payload.len() as u64
            );
            assert_eq!(action_calls.load(Ordering::SeqCst), 2);
            assert_eq!(
                first_cluster.test_metadata_command_recovery_flight_count(),
                0
            );
        }
        DirectPutLateConflictHandoff::Complete => {
            assert!(matches!(result, Ok(Err("object already exists"))));
            assert_eq!(action_calls.load(Ordering::SeqCst), 2);
            assert_eq!(transferred_wait_hook_calls.load(Ordering::SeqCst), 0);
        }
        DirectPutLateConflictHandoff::CleanupDerivative => {
            let outcome = result
                .expect("cleanup-derivative recovery wait must not expose contention")
                .expect("contender must publish after the cleanup derivative");
            assert_eq!(outcome.live_size, loser_payload.len() as u64);
            assert_eq!(action_calls.load(Ordering::SeqCst), 2);
            assert_eq!(transferred_wait_hook_calls.load(Ordering::SeqCst), 0);
        }
        DirectPutLateConflictHandoff::ExpireWaitBudget => {
            assert!(
                matches!(
                    &result,
                    Err(crate::ObjectPgActionError::Store(
                        StoreError::MetadataCommandRetryWorkExhausted {
                            context: "transferred metadata command recovery wait budget exhausted",
                            publication: crate::PutPublicationKnowledge::PublicationExcluded,
                            ..
                        }
                    ))
                ),
                "{result:?}"
            );
            let failure = crate::DirectPutFailure::from_object_pg_action(result.unwrap_err());
            assert_eq!(
                failure.execution_cause(),
                crate::StorageExecutionCause::Pressure(
                    crate::StoragePressureCause::RetryWorkExhausted
                )
            );
            assert_eq!(
                failure.publication_knowledge(),
                crate::PutPublicationKnowledge::PublicationExcluded
            );
            assert_eq!(action_calls.load(Ordering::SeqCst), 1);
            assert_eq!(transferred_wait_hook_calls.load(Ordering::SeqCst), 2);
            assert!(transferred_wait_recovery_applied.load(Ordering::SeqCst));
        }
    }
    assert!(install_ran.load(Ordering::SeqCst));
    assert!(!transfer_once.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());
    if handoff == DirectPutLateConflictHandoff::CleanupDerivative {
        second_cluster
            .release_bucket_write_reservation_proof(&winner_req.bucket_write_reservation)
            .unwrap();
        second_cluster.delete_direct_put_segment_payload_shards(
            winner_req.data_pg_id,
            winner_req.ec,
            &winner_req.segment_okh,
            winner_req.segment_vid,
            &winner_written.written_shards,
        );
    } else if handoff != DirectPutLateConflictHandoff::Unrelated {
        assert_direct_payload_staging_cleaned(
            &first_map,
            &first_cluster,
            &bucket,
            &key,
            &loser_req.generation_reservation_id,
            DirectPayloadTestIdentity {
                data_pg_id: loser_written.data_pg_id,
                ec: loser_written.ec,
                segment_okh: loser_segment_okh,
                segment_vid: loser_generation_id,
            },
        );
    }
    assert_bucket_write_reservations_released(&first_map, &bucket);
}

#[test]
fn direct_put_retries_irreversible_uncertainty_on_the_active_route() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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

    let reservation_id = crate::tests::stream_session_id("same-route");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct PUT same-route recovery";
    let segment_okh = [0x6d; 16];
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

    let inject_once = Arc::new(AtomicBool::new(true));
    let inject_once_for_hook = Arc::clone(&inject_once);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let _apply_hook =
        cluster.test_install_direct_put_metadata_apply_uncertainty_hook(Arc::new(move |command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket && commit.object.key == hook_key
            ) && inject_once_for_hook.swap(false, Ordering::SeqCst)
            {
                crate::cluster::request_ops::DirectPutMetadataApplyUncertaintyTestAction::Inject
            } else {
                crate::cluster::request_ops::DirectPutMetadataApplyUncertaintyTestAction::None
            }
        }));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_commit = Arc::clone(&action_calls);
    let outcome = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            move |_| {
                action_calls_for_commit.fetch_add(1, Ordering::SeqCst);
                Ok::<(), ()>(())
            },
        )
        .unwrap()
        .unwrap();

    assert!(!inject_once.load(Ordering::SeqCst));
    assert_eq!(action_calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.live_size, payload.len() as u64);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_eq!(cluster.test_metadata_command_recovery_flight_count(), 0);
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_version_reservation_churn_recovers_without_duplicate_versions() {
    check_direct_put_version_reservation_churn(VersionReservationChurnFinish::Commit);
}

#[test]
fn direct_put_version_reservation_churn_expires_without_publication() {
    check_direct_put_version_reservation_churn(VersionReservationChurnFinish::Expire);
}

#[test]
fn direct_put_version_reservation_churn_revalidates_action_before_publication() {
    check_direct_put_version_reservation_churn(VersionReservationChurnFinish::Reject);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum VersionReservationChurnFinish {
    Commit,
    Expire,
    Reject,
}

fn check_direct_put_version_reservation_churn(finish: VersionReservationChurnFinish) {
    let _serial = lock_metadata_command_apply_hook_test();
    const CONFLICTS: usize = 3;
    for initial_state in ["absent", "live", "delete-marker"] {
        let tmp = test_util::tempdir();
        let map = Arc::new(
            LocalClusterMap::open(
                tmp.path(),
                &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
                &[0],
                EcShape { k: 2, m: 1 },
            )
            .unwrap(),
        );
        let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
        let bucket = crate::BucketName::try_from("version-reservation-churn".to_string()).unwrap();
        let key = crate::ObjectKey::try_from(initial_state.to_string()).unwrap();
        let contender_key = crate::ObjectKey::try_from("other-key".to_string()).unwrap();
        let pg_id = PgId::new(0);
        create_test_bucket_with_versioning(
            &cluster,
            &bucket,
            crate::BucketVersioningState::Enabled,
        );
        let prepare = |index: u8| {
            let payload = b"version reservation churn payload";
            let reservation_id = crate::tests::stream_session_id(format!("churn-{index}"));
            let generation_id = cluster
                .reserve_put_object_generation(&bucket, &key, &reservation_id)
                .unwrap();
            let segment_okh = [index; 16];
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
            let mut request = direct_put_commit_req(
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
            request.versioning = crate::BucketVersioningState::Enabled;
            (request, written)
        };
        if initial_state != "absent" {
            let (request, written) = prepare(1);
            cluster
                .commit_direct_put_object_from_payload_shards(
                    &request,
                    &written.written_shards,
                    |_| Ok::<(), ()>(()),
                )
                .unwrap()
                .unwrap();
        }
        if initial_state == "delete-marker" {
            cluster
                .insert_current_delete_marker_if(
                    &bucket,
                    &key,
                    crate::BucketVersioningState::Enabled,
                    crate::OwnerIdentity::from_principal("owner"),
                    |_| Ok::<(), ()>(()),
                )
                .unwrap()
                .unwrap();
        }
        let baseline = cluster
            .list_object_versions_for_bucket(&bucket, None, None, None, None, 100)
            .unwrap()
            .versions;
        let (request, written) = prepare(2);
        let allocations = Arc::new(AtomicUsize::new(0));
        let allocations_for_hook = Arc::clone(&allocations);
        let allocation_hook =
            cluster.test_install_before_object_version_command_id_hook(Arc::new(move || {
                allocations_for_hook.fetch_add(1, Ordering::SeqCst);
            }));

        // Model a competing writer installing its allocator command after this
        // PUT reserved a version, but before it can construct its commit. The
        // real PUT path must drain the command and repeat snapshot evaluation.
        let builds = Arc::new(AtomicUsize::new(0));
        let builds_for_hook = Arc::clone(&builds);
        let hook_map = Arc::clone(&map);
        let hook_bucket = bucket.clone();
        let injected = Arc::new(Mutex::new(Vec::new()));
        let injected_for_hook = Arc::clone(&injected);
        let command_hook =
            cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
                let round = builds_for_hook.fetch_add(1, Ordering::SeqCst);
                if round < CONFLICTS {
                    assert!(
                        pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket).is_none()
                    );
                    let command = MetadataCommandEnvelope::new(
                        MetadataCommandId::new(
                            ClusterEpoch::INITIAL,
                            pg_id,
                            hook_map.test_next_metadata_command_log_index(pg_id),
                        ),
                        MetadataCommandPayload::ReserveObjectVersion(
                            crate::metadata_command::ReserveObjectVersionCommand::new(
                                hook_bucket.clone(),
                                contender_key.clone(),
                                crate::VersionId::from_u64(round as u64 + 1),
                            ),
                        ),
                    );
                    force_insert_pending_metadata_command_for_test(
                        &hook_map,
                        pg_id,
                        &hook_bucket,
                        &command,
                    );
                    injected_for_hook.lock().unwrap().push(command);
                }
                Ok(())
            }));
        let snapshots = Arc::new(AtomicUsize::new(0));
        let snapshots_for_hook = Arc::clone(&snapshots);
        let snapshot_hook =
            cluster.test_install_after_direct_put_snapshot_loaded_hook(Arc::new(move || {
                let round = snapshots_for_hook.fetch_add(1, Ordering::SeqCst);
                // Expire only after all injected allocator conflicts have drained;
                // this exercises the observed snapshot_reinspection_conflict exit.
                finish == VersionReservationChurnFinish::Expire && round == CONFLICTS
            }));
        let actions = AtomicUsize::new(0);
        let result = cluster.commit_direct_put_object_from_payload_shards(
            &request,
            &written.written_shards,
            |_| {
                let round = actions.fetch_add(1, Ordering::SeqCst);
                if finish == VersionReservationChurnFinish::Reject && round == CONFLICTS {
                    Err("revalidated action rejected PUT")
                } else {
                    Ok(())
                }
            },
        );
        drop(snapshot_hook);
        drop(command_hook);
        drop(allocation_hook);
        assert_eq!(
            allocations.load(Ordering::SeqCst),
            1,
            "commit contention must reuse the attempt's reserved version"
        );
        assert_eq!(snapshots.load(Ordering::SeqCst), CONFLICTS + 1);
        assert_eq!(injected.lock().unwrap().len(), CONFLICTS);
        let versions = cluster
            .list_object_versions_for_bucket(&bucket, None, None, None, None, 100)
            .unwrap()
            .versions;
        if finish != VersionReservationChurnFinish::Commit {
            if finish == VersionReservationChurnFinish::Expire {
                let error = result.unwrap_err();
                let failure = crate::DirectPutFailure::from_object_pg_action(error);
                assert_eq!(
                    failure.kind(),
                    crate::DirectPutFailureKind::MetadataCommandContention
                );
                assert_eq!(
                    failure.execution_cause(),
                    crate::StorageExecutionCause::Pressure(
                        crate::StoragePressureCause::RetryWorkExhausted
                    )
                );
                assert_eq!(
                    failure.publication_knowledge(),
                    crate::PutPublicationKnowledge::PublicationExcluded
                );
                assert_eq!(builds.load(Ordering::SeqCst), CONFLICTS);
                assert_eq!(actions.load(Ordering::SeqCst), CONFLICTS);
            } else {
                assert_eq!(
                    result.unwrap().unwrap_err(),
                    "revalidated action rejected PUT"
                );
                assert_eq!(builds.load(Ordering::SeqCst), CONFLICTS);
                assert_eq!(actions.load(Ordering::SeqCst), CONFLICTS + 1);
            }
            assert_eq!(
                versions, baseline,
                "failed PUT changed {initial_state} history"
            );
            assert_direct_payload_staging_cleaned(
                &map,
                &cluster,
                &bucket,
                &key,
                &request.generation_reservation_id,
                DirectPayloadTestIdentity {
                    data_pg_id: written.data_pg_id,
                    ec: written.ec,
                    segment_okh: request.segment_okh,
                    segment_vid: request.generation_id,
                },
            );
        } else {
            let outcome = result.unwrap().unwrap();
            assert_eq!(builds.load(Ordering::SeqCst), CONFLICTS + 1);
            assert_eq!(actions.load(Ordering::SeqCst), CONFLICTS + 1);
            assert_eq!(versions.len(), baseline.len() + 1);
            let committed = versions
                .iter()
                .find(|stored| stored.version_id() == outcome.version_id && stored.key() == &key)
                .unwrap();
            assert_eq!(
                committed.as_live().unwrap().generation_id,
                request.generation_id
            );
            for original in &baseline {
                let mut retained = cluster
                    .test_get_object_version(&bucket, &key, original.version_id())
                    .unwrap();
                if initial_state == "live" {
                    let crate::StoredObject::Live(live) = &mut retained else {
                        panic!("lost live version")
                    };
                    assert!(live.became_noncurrent_at.is_some());
                    live.became_noncurrent_at = original.became_noncurrent_at();
                }
                assert_eq!(retained, *original);
            }
        }
        assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
        assert_clean_metadata_command_stream(&map, &[0]);
        assert_bucket_write_reservations_released(&map, &bucket);
    }
}

#[test]
fn published_direct_put_cleanup_allows_two_other_keys_after_recovery() {
    check_published_direct_put_cleanup_with_two_contenders(false, false);
}

#[test]
fn published_direct_put_cleanup_expires_two_other_keys_without_publication() {
    check_published_direct_put_cleanup_with_two_contenders(true, false);
}

#[test]
fn published_direct_put_retry_exhaustion_retains_observation_after_owner_cleanup() {
    check_published_direct_put_cleanup_with_two_contenders(true, true);
}

fn check_published_direct_put_cleanup_with_two_contenders(
    expire_wait: bool,
    settle_before_cleanup: bool,
) {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0], EcShape { k: 2, m: 1 }).unwrap(),
    );
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::BucketName::try_from("three-put-cleanup".to_string()).unwrap();
    let keys = ["absent", "live", "delete-marker"]
        .map(|key| crate::ObjectKey::try_from(key.to_string()).unwrap());
    create_test_bucket_with_versioning(&cluster, &bucket, crate::BucketVersioningState::Enabled);

    let prepare = |key: &crate::ObjectKey, index: u8, payload: &[u8]| {
        let reservation_id = crate::tests::stream_session_id(format!("three-put-{index}"));
        let generation_id = cluster
            .reserve_put_object_generation(&bucket, key, &reservation_id)
            .unwrap();
        let segment_okh = [index; 16];
        let written = write_encrypted_direct_put_segment_payload_shards(
            &cluster,
            &bucket,
            key,
            generation_id,
            0,
            &segment_okh,
            payload,
        )
        .unwrap();
        let mut request = direct_put_commit_req(
            &cluster,
            DirectPutCommitReqFixture {
                bucket: &bucket,
                key,
                reservation_id,
                generation_id,
                payload,
                segment_okh,
                written: &written,
            },
        );
        request.versioning = crate::BucketVersioningState::Enabled;
        (request, written)
    };
    for (index, key) in [1_u8, 2].into_iter().zip(&keys[1..]) {
        let (request, written) = prepare(key, index, b"original destination");
        cluster
            .commit_direct_put_object_from_payload_shards(&request, &written.written_shards, |_| {
                Ok::<(), ()>(())
            })
            .unwrap()
            .unwrap();
    }
    cluster
        .insert_current_delete_marker_if(
            &bucket,
            &keys[2],
            crate::BucketVersioningState::Enabled,
            crate::OwnerIdentity::from_principal("owner"),
            |_| Ok::<(), ()>(()),
        )
        .unwrap()
        .unwrap();
    let baseline = cluster
        .list_object_versions_for_bucket(&bucket, None, None, None, None, 100)
        .unwrap()
        .versions;
    assert_eq!(baseline.len(), 3);

    // All payloads and write proofs exist before terminal cleanup is held up. This
    // isolates concurrent commit/recovery from authorization and body timing.
    let attempts: Vec<_> = [3_u8, 4, 5]
        .into_iter()
        .zip(&keys)
        .map(|(index, key)| prepare(key, index, b"replacement destination"))
        .collect();
    let winner_key = keys[0].clone();
    let cleanup_hook = cluster.test_install_global_metadata_command_terminal_slot_removal_hook(
        Arc::new(move |command| {
            matches!(command.payload(), MetadataCommandPayload::CommitDirectPutObject(commit)
                if commit.object.key == winner_key)
        }),
    );
    let (winner_request, winner_written) = &attempts[0];
    let winner = cluster
        .commit_direct_put_object_from_payload_shards(
            winner_request,
            &winner_written.written_shards,
            |_| Ok::<(), ()>(()),
        )
        .unwrap()
        .unwrap();
    let pg_id = PgId::new(0);
    let pending = pending_metadata_command_for_test(&map, pg_id, &bucket)
        .expect("successful PUT must retain the injected terminal cleanup");
    assert_eq!(
        cluster
            .test_get_object_version(&bucket, &keys[0], winner.version_id)
            .unwrap()
            .as_live()
            .unwrap()
            .generation_id,
        winner_request.generation_id,
    );

    let wait_calls = Arc::new(AtomicUsize::new(0));
    let wait_calls_for_hook = Arc::clone(&wait_calls);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let entered_tx_for_hook = entered_tx.clone();
    let (release_tx, release_rx): (Vec<_>, Vec<_>) =
        (0..2).map(|_| std::sync::mpsc::channel::<()>()).unzip();
    let release_rx: Vec<_> = release_rx.into_iter().map(Mutex::new).collect();
    let pending_id = pending.id();
    let _retry_limit = expire_wait.then(|| {
        cluster.test_limit_direct_put_retry_work(
            crate::cluster::DirectPutRetryWorkTestPoint::PendingDrain,
        )
    });
    let wait_hook = cluster.test_install_direct_put_pending_cleanup_retry_hook(Arc::new(
        move |command, budget| {
            if command.id() == pending_id {
                let index = wait_calls_for_hook.fetch_add(1, Ordering::SeqCst);
                assert!(index < 2, "each contender should wait on the winner once");
                entered_tx_for_hook.send(Ok(())).unwrap();
                // Dropping the senders also releases these gates on unwinding.
                let _ = release_rx[index].lock().unwrap().recv();
                if !expire_wait {
                    // Time spent at the test gate is not request work.
                    budget.reset_for_test(crate::cluster::DIRECT_PUT_METADATA_RETRY_BUDGET);
                }
            }
            Ok(())
        },
    ));
    let mut cleanup_hook = Some(cleanup_hook);
    thread::scope(|scope| {
        let workers: Vec<_> = attempts[1..]
            .iter()
            .map(|(request, written)| {
                let cluster = &cluster;
                let entered_tx = entered_tx.clone();
                scope.spawn(move || {
                    let result = cluster.commit_direct_put_object_from_payload_shards(
                        request,
                        &written.written_shards,
                        |_| Ok::<(), ()>(()),
                    );
                    let detail = match &result {
                        Err(crate::ObjectPgActionError::Store(
                            StoreError::MetadataCommandContention { context },
                        )) => *context,
                        _ => "no contention context",
                    };
                    let _ =
                        entered_tx.send(Err(format!("contender finished: {result:?}: {detail}")));
                    result
                })
            })
            .collect();
        // Declare the gate inside the scope so unwinding releases workers
        // before thread::scope joins them.
        let release_tx = release_tx;
        // A worker panic cannot disconnect this channel while the hook retains
        // a sender. Bound failure detection so unwinding drops both gates.
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("contender did not reach the cleanup retry hook")
            .expect("contender returned before both cleanup retries");
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("contender did not reach the cleanup retry hook")
            .expect("contender returned before both cleanup retries");
        assert_eq!(wait_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            pending_metadata_command_for_test(&map, pg_id, &bucket),
            Some(pending.clone())
        );
        if !expire_wait || settle_before_cleanup {
            // Both contenders already hold a real deferred-drain observation.
            // Settle only the winner so their own cleanup can complete; retain
            // that original observation through the actual work-counter exit.
            drop(cleanup_hook.take());
            assert_eq!(
                cluster
                    .drain_pending_metadata_command_with_authorized_recovery_route(
                        pg_id, &pending, &cluster,
                    )
                    .unwrap(),
                PendingMetadataCommandOutcome::Applied
            );
        }
        drop(release_tx);
        for worker in workers {
            let result = worker.join().unwrap();
            if expire_wait {
                let error = result.expect_err("contender must exhaust its cleanup retry");
                if settle_before_cleanup {
                    assert!(
                        matches!(
                            &error,
                            crate::ObjectPgActionError::Store(
                                StoreError::MetadataCommandRetryWorkExhausted {
                                    observation: Some(_),
                                    ..
                                }
                            )
                        ),
                        "actual retry exit lost its budget: {error:?}"
                    );
                } else {
                    assert!(
                        matches!(
                            &error,
                            crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                        ),
                        "blocked generation cleanup remains the primary error: {error:?}"
                    );
                }
                let failure = crate::DirectPutFailure::from_object_pg_action(error);
                assert_eq!(
                    failure.kind(),
                    crate::DirectPutFailureKind::MetadataCommandContention
                );
                if settle_before_cleanup {
                    assert_eq!(
                        failure.execution_cause(),
                        crate::StorageExecutionCause::Pressure(
                            crate::StoragePressureCause::RetryWorkExhausted
                        )
                    );
                    assert_eq!(
                        failure.publication_knowledge(),
                        crate::PutPublicationKnowledge::PublicationExcluded
                    );
                    assert!(failure
                        .diagnostic_cause_chain()
                        .contains(">retry_observation>"));
                } else {
                    assert_eq!(
                        failure.execution_cause(),
                        crate::StorageExecutionCause::Unclassified
                    );
                    assert_eq!(
                        failure.publication_knowledge(),
                        crate::PutPublicationKnowledge::Unspecified
                    );
                }
            } else {
                result
                    .expect("contender must resume after recovery")
                    .unwrap();
            }
        }
    });
    drop(wait_hook);
    if expire_wait && !settle_before_cleanup {
        assert_eq!(
            pending_metadata_command_for_test(&map, pg_id, &bucket),
            Some(pending.clone())
        );
        drop(cleanup_hook.take());
        assert_eq!(
            cluster
                .drain_pending_metadata_command_with_authorized_recovery_route(
                    pg_id, &pending, &cluster,
                )
                .unwrap(),
            PendingMetadataCommandOutcome::Applied
        );
    }
    let versions = cluster
        .list_object_versions_for_bucket(&bucket, None, None, None, None, 100)
        .unwrap()
        .versions;
    let contender_versions: Vec<_> = versions
        .iter()
        .filter(|stored| stored.key() != &keys[0])
        .cloned()
        .collect();
    if expire_wait {
        assert_eq!(
            contender_versions, baseline,
            "failed PUTs changed version history"
        );
        for (request, _) in attempts[1..].iter().filter(|_| settle_before_cleanup) {
            assert_direct_payload_staging_cleaned(
                &map,
                &cluster,
                &request.bucket,
                &request.key,
                &request.generation_reservation_id,
                DirectPayloadTestIdentity {
                    data_pg_id: request.data_pg_id,
                    ec: request.ec,
                    segment_okh: request.segment_okh,
                    segment_vid: request.segment_vid,
                },
            );
        }
        assert_direct_payload_shards_exist(
            &cluster,
            DirectPayloadTestIdentity {
                data_pg_id: winner_request.data_pg_id,
                ec: winner_request.ec,
                segment_okh: winner_request.segment_okh,
                segment_vid: winner_request.segment_vid,
            },
        );
    } else {
        assert_eq!(contender_versions.len(), baseline.len() + 2);
        for original in &baseline {
            let mut recovered = cluster
                .test_get_object_version(&bucket, original.key(), original.version_id())
                .unwrap();
            if original.key() == &keys[1] {
                let crate::StoredObject::Live(live) = &mut recovered else {
                    panic!("original live version must remain live");
                };
                assert!(live.became_noncurrent_at.is_some());
                // Successful replacement changes only the old current version's
                // noncurrent timestamp; its content and identity stay intact.
                live.became_noncurrent_at = original.became_noncurrent_at();
            }
            assert_eq!(recovered, *original);
        }
        for (request, _) in &attempts[1..] {
            assert!(contender_versions
                .iter()
                .any(|stored| stored
                    .as_live()
                    .is_some_and(|live| live.generation_id == request.generation_id
                        && live.key == request.key)));
        }
    }
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_terminal_cleanup_handoff_projects_same_object_and_waits_for_unrelated() {
    struct CleanupGateRelease(Option<std::sync::mpsc::SyncSender<()>>);

    impl CleanupGateRelease {
        fn release(&mut self) {
            if let Some(release) = self.0.take() {
                let _ = release.send(());
            }
        }
    }

    impl Drop for CleanupGateRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let other_key = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        key_for_object_pg(topology, &bucket, object_pg, "cleanup-handoff-other-")
    };
    set_route_primary(&mut map, object_pg, NodeId::new(1));
    set_route_primary(&mut map, data_pg, NodeId::new(2));
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id = crate::tests::stream_session_id("cleanup-handoff");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct PUT terminal cleanup handoff";
    let segment_okh = [0x4f; 16];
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

    let contender_reservation_id = crate::tests::stream_session_id("cleanup-contendr");
    let contender_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &contender_reservation_id)
        .unwrap();
    let contender_payload = b"same-object direct PUT contender";
    let contender_segment_okh = [0x50; 16];
    let contender_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        contender_generation_id,
        0,
        &contender_segment_okh,
        contender_payload,
    )
    .unwrap();
    let contender_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: contender_reservation_id.clone(),
            generation_id: contender_generation_id,
            payload: contender_payload,
            segment_okh: contender_segment_okh,
            written: &contender_written,
        },
    );

    let cleanup_attempts = Arc::new(AtomicUsize::new(0));
    let cleanup_attempts_for_hook = Arc::clone(&cleanup_attempts);
    let (cleanup_reached_tx, cleanup_reached_rx) = std::sync::mpsc::sync_channel(1);
    let (cleanup_release_tx, cleanup_release_rx) = std::sync::mpsc::sync_channel(1);
    let cleanup_release_rx = Arc::new(Mutex::new(cleanup_release_rx));
    let cleanup_release_rx_for_hook = Arc::clone(&cleanup_release_rx);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let cleanup_hook = cluster.test_install_global_metadata_command_terminal_slot_removal_hook(
        Arc::new(move |command| {
            let matches = matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket && commit.object.key == hook_key
            );
            if matches {
                let attempt = cleanup_attempts_for_hook.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    cleanup_reached_tx.send(()).unwrap();
                    cleanup_release_rx_for_hook
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .recv_timeout(Duration::from_secs(5))
                        .expect("terminal cleanup gate was not released");
                }
            }
            matches
        }),
    );

    let other_reservation_id = crate::tests::stream_session_id("cleanup-other");
    let same_object_reservation_id = crate::tests::stream_session_id("cleanup-same");
    let mut cleanup_release = CleanupGateRelease(Some(cleanup_release_tx));
    let (outcome, other_generation_id, same_object_generation_id, command) = thread::scope(
        |scope| {
            let (owner_result_tx, owner_result_rx) = std::sync::mpsc::sync_channel(1);
            let owner_cluster = &cluster;
            let owner_request = &commit_req;
            let owner_shards = &written.written_shards;
            scope.spawn(move || {
                owner_result_tx
                    .send(owner_cluster.commit_direct_put_object_from_payload_shards(
                        owner_request,
                        owner_shards,
                        |_| Ok::<(), ()>(()),
                    ))
                    .unwrap();
            });
            cleanup_reached_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("direct PUT did not reach terminal cleanup");

            let pg_id = PgId::new(object_pg);
            let command = pending_metadata_command_for_test(&map, pg_id, &bucket)
                .expect("deferred terminal cleanup must retain the direct PUT command");

            let contender_action_calls = Arc::new(AtomicUsize::new(0));
            let (contender_action_tx, contender_action_rx) = std::sync::mpsc::channel();
            let (contender_result_tx, contender_result_rx) = std::sync::mpsc::sync_channel(1);
            let contender_cluster = &cluster;
            let contender_request = &contender_req;
            let contender_shards = &contender_written.written_shards;
            let contender_action_calls_for_thread = Arc::clone(&contender_action_calls);
            scope.spawn(move || {
                contender_result_tx
                    .send(
                        contender_cluster.commit_direct_put_object_from_payload_shards(
                            contender_request,
                            contender_shards,
                            |snapshot| {
                                contender_action_calls_for_thread.fetch_add(1, Ordering::SeqCst);
                                contender_action_tx.send(()).unwrap();
                                if snapshot.existing_etag.is_some() {
                                    Err("object already exists")
                                } else {
                                    Ok(())
                                }
                            },
                        ),
                    )
                    .unwrap();
            });
            contender_action_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("same-object contender did not inspect the published winner");

            let (waiter_result_tx, waiter_result_rx) = std::sync::mpsc::sync_channel(1);
            let waiter_cluster = &cluster;
            let waiter_bucket = &bucket;
            let waiter_key = &other_key;
            let waiter_reservation_id = &other_reservation_id;
            scope.spawn(move || {
                waiter_result_tx
                    .send(waiter_cluster.reserve_put_object_generation(
                        waiter_bucket,
                        waiter_key,
                        waiter_reservation_id,
                    ))
                    .unwrap();
            });
            let waiter_selection_deadline = Instant::now() + Duration::from_secs(5);
            while !map
                .runtime_state()
                .test_metadata_command_recovery_handoff_requested(pg_id, &command)
            {
                assert!(
                    Instant::now() < waiter_selection_deadline,
                    "unrelated reservation did not select the direct PUT recovery flight"
                );
                thread::sleep(Duration::from_millis(1));
            }
            assert!(matches!(
                waiter_result_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            assert_eq!(
                cleanup_attempts.load(Ordering::SeqCst),
                1,
                "an unrelated request must not retry terminal cleanup on its request budget"
            );

            cleanup_release.release();
            let outcome = owner_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("direct PUT owner did not finish after cleanup release")
                .unwrap()
                .unwrap();
            assert!(matches!(
                waiter_result_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            let retry_observed = Arc::new(AtomicBool::new(false));
            let retry_observed_for_hook = Arc::clone(&retry_observed);
            let retry_command_id = command.id();
            let _retry_hook = cluster
                .test_install_pending_object_metadata_command_recovery_transferred_hook(Arc::new(
                    move |candidate| {
                        if candidate.id() == retry_command_id {
                            retry_observed_for_hook.store(true, Ordering::SeqCst);
                        }
                    },
                ));
            let (same_object_result_tx, same_object_result_rx) = std::sync::mpsc::sync_channel(1);
            let same_object_cluster = &cluster;
            let same_object_bucket = &bucket;
            let same_object_key = &key;
            let same_object_reservation_id = &same_object_reservation_id;
            scope.spawn(move || {
                same_object_result_tx
                    .send(same_object_cluster.reserve_put_object_generation(
                        same_object_bucket,
                        same_object_key,
                        same_object_reservation_id,
                    ))
                    .unwrap();
            });
            let retry_deadline = Instant::now() + Duration::from_secs(5);
            while !retry_observed.load(Ordering::SeqCst) {
                match same_object_result_rx.try_recv() {
                Ok(result) => panic!(
                    "same-object reservation returned before reobserving authorized recovery: {result:?}"
                ),
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    panic!("same-object reservation result channel disconnected")
                }
            }
                assert!(
                    Instant::now() < retry_deadline,
                    "same-object reservation did not reobserve authorized recovery"
                );
                thread::sleep(Duration::from_millis(1));
            }
            drop(cleanup_hook);
            assert_eq!(
                cluster
                    .drain_pending_metadata_command_with_authorized_recovery_route(
                        pg_id, &command, &cluster,
                    )
                    .unwrap(),
                PendingMetadataCommandOutcome::Applied
            );
            let other_generation_id = waiter_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("unrelated reservation did not finish after recovery")
                .expect("unrelated reservation must retry after authorized recovery");
            let same_object_generation_id = same_object_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("same-object reservation did not finish after recovery")
                .expect("same-object reservation must retry the published direct PUT");
            let contender_result = contender_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("same-object contender did not finish cleanup after recovery")
                .expect("same-object contender must project the published winner");
            assert!(matches!(contender_result, Err("object already exists")));
            assert_eq!(contender_action_calls.load(Ordering::SeqCst), 1);
            (
                outcome,
                other_generation_id,
                same_object_generation_id,
                command,
            )
        },
    );
    assert_eq!(outcome.live_size, payload.len() as u64);
    assert_eq!(other_generation_id, GenerationId::new(1).unwrap());
    assert!(same_object_generation_id.get() > generation_id.get());
    assert_eq!(cleanup_attempts.load(Ordering::SeqCst), 1);

    let pg_id = PgId::new(object_pg);
    assert_single_generation_release(&map, object_pg, &bucket, &key, &contender_reservation_id);
    for node_id in node_ids {
        let node = map.node(node_id).unwrap();
        let pg = node.storage_node().get_pg(object_pg).unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &same_object_reservation_id,
            )
            .unwrap(),
            same_object_generation_id,
        );
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &other_key,
                &other_reservation_id,
            )
            .unwrap(),
            other_generation_id,
        );
        let winner = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        assert_eq!(winner.as_live().unwrap().generation_id, generation_id);
    }
    assert_direct_payload_shards_exist(
        &cluster,
        DirectPayloadTestIdentity {
            data_pg_id: written.data_pg_id,
            ec: written.ec,
            segment_okh,
            segment_vid: generation_id,
        },
    );
    assert_bucket_write_reservations_released(&map, &bucket);
    assert!(matches!(
        command.payload(),
        MetadataCommandPayload::CommitDirectPutObject(commit)
            if commit.object.key == key && commit.object.generation_id == generation_id
    ));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    assert_direct_payload_staging_cleaned(
        &map,
        &cluster,
        &bucket,
        &key,
        &contender_reservation_id,
        DirectPayloadTestIdentity {
            data_pg_id: contender_written.data_pg_id,
            ec: contender_written.ec,
            segment_okh: contender_segment_okh,
            segment_vid: contender_generation_id,
        },
    );
}

#[test]
fn object_tagging_waits_for_direct_put_terminal_cleanup_authorized_recovery() {
    struct GateRelease(Option<std::sync::mpsc::SyncSender<()>>);

    impl GateRelease {
        fn release(&mut self) {
            if let Some(release) = self.0.take() {
                let _ = release.send(());
            }
        }
    }

    impl Drop for GateRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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

    let reservation_id = crate::tests::stream_session_id("tag-after-put");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"tag object after direct PUT terminal cleanup handoff";
    let segment_okh = [0x53; 16];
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

    let (cleanup_reached_tx, cleanup_reached_rx) = std::sync::mpsc::sync_channel(1);
    let (cleanup_release_tx, cleanup_release_rx) = std::sync::mpsc::sync_channel(1);
    let cleanup_release_rx = Arc::new(Mutex::new(cleanup_release_rx));
    let cleanup_release_rx_for_hook = Arc::clone(&cleanup_release_rx);
    let cleanup_blocked = Arc::new(AtomicBool::new(false));
    let cleanup_blocked_for_hook = Arc::clone(&cleanup_blocked);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let cleanup_hook = cluster.test_install_global_metadata_command_terminal_slot_removal_hook(
        Arc::new(move |command| {
            let matches = matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket && commit.object.key == hook_key
            );
            if matches && !cleanup_blocked_for_hook.swap(true, Ordering::SeqCst) {
                cleanup_reached_tx.send(()).unwrap();
                cleanup_release_rx_for_hook
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .recv_timeout(Duration::from_secs(5))
                    .expect("direct PUT terminal cleanup gate was not released");
            }
            matches
        }),
    );
    let mut cleanup_release = GateRelease(Some(cleanup_release_tx));
    let tags =
        "<Tagging><TagSet><Tag><Key>phase</Key><Value>ready</Value></Tag></TagSet></Tagging>";
    let expected_tags = crate::tests::object_tags(tags);

    thread::scope(|scope| {
        let (commit_result_tx, commit_result_rx) = std::sync::mpsc::sync_channel(1);
        let commit_cluster = &cluster;
        let commit_shards = &written.written_shards;
        scope.spawn(move || {
            commit_result_tx
                .send(commit_cluster.commit_direct_put_object_from_payload_shards(
                    &commit_req,
                    commit_shards,
                    |_| Ok::<(), ()>(()),
                ))
                .unwrap();
        });
        cleanup_reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("direct PUT did not reach retained terminal cleanup");

        let pg_id = PgId::new(object_pg);
        let command = pending_metadata_command_for_test(&map, pg_id, &bucket)
            .expect("retained direct PUT terminal cleanup must preserve the pending command");
        let command_id = command.id();
        let (tag_wait_tx, tag_wait_rx) = std::sync::mpsc::sync_channel(1);
        let wait_observed = Arc::new(AtomicBool::new(false));
        let wait_observed_for_hook = Arc::clone(&wait_observed);
        let _wait_hook = cluster
            .test_install_pending_object_metadata_command_recovery_transferred_hook(Arc::new(
                move |candidate| {
                    if candidate.id() == command_id
                        && !wait_observed_for_hook.swap(true, Ordering::SeqCst)
                    {
                        tag_wait_tx.send(()).unwrap();
                    }
                },
            ));

        let (tag_result_tx, tag_result_rx) = std::sync::mpsc::sync_channel(1);
        let tag_cluster = &cluster;
        let tag_bucket = &bucket;
        let tag_key = &key;
        scope.spawn(move || {
            tag_result_tx
                .send(
                    tag_cluster.put_object_tags_if(tag_bucket, tag_key, None, tags, |stored| {
                        Ok::<_, ()>(stored.version_id())
                    }),
                )
                .unwrap();
        });
        assert!(matches!(
            tag_result_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        cleanup_release.release();
        let commit_outcome = commit_result_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("direct PUT did not return after retaining terminal cleanup")
            .unwrap()
            .unwrap();
        assert_eq!(commit_outcome.live_size, payload.len() as u64);
        tag_wait_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("object tagging did not wait for authorized direct PUT recovery");
        assert!(matches!(
            tag_result_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert_eq!(
            pending_metadata_command_for_test(&map, pg_id, &bucket),
            Some(command.clone())
        );
        assert!(cluster.test_metadata_command_recovery_awaiting_authorized(pg_id, &command));

        drop(cleanup_hook);
        assert_eq!(
            cluster
                .drain_pending_metadata_command_with_authorized_recovery_route(
                    pg_id, &command, &cluster,
                )
                .unwrap(),
            PendingMetadataCommandOutcome::Applied
        );
        assert_eq!(
            tag_result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("object tagging did not resume after authorized direct PUT recovery")
                .unwrap()
                .unwrap(),
            crate::VersionId::Null
        );
        assert!(wait_observed.load(Ordering::SeqCst));
    });

    assert!(cleanup_blocked.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_tags(&*pg, &bucket, &key, crate::VersionId::Null)
                .unwrap(),
            Some(expected_tags.clone())
        );
    }
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_observes_application_by_an_independent_frontend() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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
    let reservation_id = crate::tests::stream_session_id("route-shift");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct PUT route transition";
    let segment_okh = [0x9d; 16];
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

    let pg_id = PgId::new(object_pg);
    // Share the storage nodes but give the second frontend its own recovery registry.
    let mut other = map.test_clone_with_route_map_validity(RouteMapValidity::Forever);
    other.runtime_state = Arc::new(LocalClusterRuntimeState::new());
    let other = crate::StorageCluster::from_static_local_map(Arc::new(other)).unwrap();
    let hook_map = Arc::clone(&map);
    let saved = Arc::new(Mutex::new(None));
    let saved_hook = Arc::clone(&saved);
    let _hook = cluster.test_install_direct_put_pending_installed_hook(Arc::new(move |command| {
        // A local drainer relinquishes before the PUT can join its own command.
        let MetadataCommandRecoveryAdmission::Leader(owner) = hook_map
            .runtime_state()
            .join_metadata_command_recovery(pg_id, command)
        else {
            panic!("expected to acquire the just-installed command")
        };
        owner.mark_irreversible_handoff(MetadataCommandRecoveryResolution::OutcomeUnconfirmed);
        owner.relinquish_for_authorized_recovery();
        let remote = other
            .drain_pending_metadata_command_with_authorized_recovery_route(pg_id, command, &other)
            .unwrap();
        assert_eq!(remote, PendingMetadataCommandOutcome::Applied);
        *saved_hook.lock().unwrap() = Some(command.clone());
        false
    }));
    let result = cluster.commit_direct_put_object_from_payload_shards(
        &commit_req,
        &written.written_shards,
        |_| Ok::<(), ()>(()),
    );
    let command = saved.lock().unwrap().clone().unwrap();
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert!(cluster
        .metadata_command_is_applied_on_all_acting_nodes(pg_id, &command)
        .unwrap());
    let outcome = result.unwrap().unwrap();
    assert_eq!(outcome.live_size, payload.len() as u64);
    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert_eq!(cluster.test_metadata_command_recovery_flight_count(), 0);
}

#[test]
fn direct_put_irreversible_handoff_wakes_static_authorized_recovery() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], ec_shape).unwrap();
    let (bucket, key, object_pg, data_pg) = {
        let topology = map
            .node(NodeId::new(0))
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
    let recovery_handle =
        crate::StorageClusterRouteHandle::from_static_cluster(Arc::clone(&cluster)).unwrap();
    let (recovery_started_tx, recovery_started_rx) = std::sync::mpsc::sync_channel(1);

    let reservation_id = crate::tests::stream_session_id("route-shift");
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct PUT route transition";
    let segment_okh = [0x9d; 16];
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
    // Only the original reservation sees this context. The recovery worker
    // must publish its proof even after the request context is gone.
    let origin = "0123456789ABCDEF";
    let trace = observability::AttachedTrace::new(observability::TraceContext::from_ids(
        observability::TraceContextIds {
            request_id: origin.into(),
            trace_id: "handoff".into(),
        },
    ));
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

    drop(trace);
    let inject_once = Arc::new(AtomicBool::new(true));
    let inject_once_for_hook = Arc::clone(&inject_once);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let _apply_hook =
        cluster.test_install_direct_put_metadata_apply_uncertainty_hook(Arc::new(move |command| {
            if matches!(
                command.payload(),
                MetadataCommandPayload::CommitDirectPutObject(commit)
                    if commit.object.bucket == hook_bucket && commit.object.key == hook_key
            ) && inject_once_for_hook.swap(false, Ordering::SeqCst)
            {
                // This hook runs with foreground recovery leadership already held.
                // Starting the sweeper earlier lets its initial scan win leadership
                // after pending installation and bypass the uncertainty injection.
                let recovery_sweeper =
                    crate::StoragePendingMetadataCommandRecoverySweeper::acquire_shared(
                        &recovery_handle,
                    )
                    .unwrap();
                let wake_count_before_handoff = recovery_sweeper.test_wake_count();
                recovery_started_tx
                    .send((recovery_sweeper, wake_count_before_handoff))
                    .unwrap();
                crate::cluster::request_ops::DirectPutMetadataApplyUncertaintyTestAction::InjectAfterBudgetExpiry
            } else {
                crate::cluster::request_ops::DirectPutMetadataApplyUncertaintyTestAction::None
            }
        }));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_commit = Arc::clone(&action_calls);
    let result = cluster.commit_direct_put_object_from_payload_shards(
        &commit_req,
        &written.written_shards,
        move |_| {
            action_calls_for_commit.fetch_add(1, Ordering::SeqCst);
            Ok::<(), ()>(())
        },
    );

    assert!(
        !inject_once.load(Ordering::SeqCst),
        "direct PUT must inject uncertainty before recovery: {result:?}"
    );
    let (recovery_sweeper, wake_count_before_handoff) = recovery_started_rx
        .try_recv()
        .expect("uncertainty injection must start the static recovery owner");
    assert_eq!(action_calls.load(Ordering::SeqCst), 1);
    match result {
        Err(crate::ObjectPgActionError::Store(StoreError::MetadataCommandOutcomeUnconfirmed {
            ..
        })) => {}
        Ok(Ok(outcome)) => {
            // Once ownership has been relinquished, the static recovery worker may apply
            // the command before the foreground request re-enters recovery admission. In
            // that ordering the request legitimately projects the authorized result.
            // Publication can be observed as TerminalCleanupPending { applied: true }
            // while the worker still owns the flight and pending slot. Check their
            // retirement in the convergence wait below, not at foreground completion.
            assert_eq!(outcome.version_id, crate::VersionId::Null);
            assert_eq!(outcome.live_size, payload.len() as u64);
            assert_eq!(outcome.stale_generation_id, None);
        }
        Ok(Err(error)) => panic!("direct PUT action unexpectedly failed: {error:?}"),
        Err(error) => panic!("unexpected direct PUT recovery handoff error: {error:?}"),
    }
    assert!(
        recovery_sweeper.test_wake_count() > wake_count_before_handoff,
        "direct PUT recovery handoff must wake the static recovery owner"
    );
    let recovery_deadline = Instant::now() + Duration::from_secs(2);
    while pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some()
        || cluster.test_metadata_command_recovery_flight_count() != 0
    {
        assert!(
            Instant::now() < recovery_deadline,
            "woken static recovery owner did not converge the direct PUT and retire its recovery flight"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(cluster.test_metadata_command_recovery_flight_count(), 0);
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let last = pg
            .metadata_command_replica_state()
            .unwrap()
            .applied_log_index;
        let entries = pg
            .retained_metadata_command_log_entries(
                node_id.as_u32(),
                ClusterEpoch::INITIAL,
                MetadataCommandLogIndex::new(1).unwrap(),
                MetadataCommandLogIndex::new(last).unwrap(),
            )
            .unwrap();
        let mut publications = Vec::new();
        for entry in entries {
            if let crate::metadata_command::MetadataCommandLogRangeEntryKind::Applied(command) =
                entry.kind
            {
                let row = crate::metadata_command::audit::inspect_command(
                    &command.command_bytes(),
                    entry.previous_log_hash.value(),
                )
                .unwrap();
                assert_eq!(row.hash, entry.log_hash.value());
                if row.publication.is_some() {
                    publications.push(row.request_id);
                }
            }
        }
        assert_eq!(
            publications,
            [Some(origin.to_owned())],
            "replica {node_id:?}"
        );
        let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
        let live = stored
            .as_live()
            .expect("recovered direct PUT must publish a live object");
        assert_eq!(live.generation_id, generation_id);
        assert_eq!(live.size, payload.len() as u64);
    }
    assert_bucket_write_reservations_released(&map, &bucket);
}

#[test]
fn direct_put_log_conflict_pending_visibility_error_cleans_new_payload() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut local_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = local_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-pending-read-error-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    let wrong_scope_bucket = bucket_for_pg(topology, 1, "wrong-pending-scope-");
    set_route_primary(&mut local_map, 1, NodeId::new(1));
    set_route_primary(&mut local_map, 2, NodeId::new(1));

    let map = Arc::new(local_map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("36363636363636363636363636363636".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"direct put pending visibility error";
    let segment_okh = [0xc6; 16];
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
            reservation_id: reservation_id.clone(),
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );

    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let hook_wrong_scope_bucket = wrong_scope_bucket.clone();
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let _hook_guard = cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
        if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let pg_id = PgId::new(2);
        let command = create_bucket_metadata_command(pg_id, 2, hook_wrong_scope_bucket.clone());
        force_insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &command);
        Ok(())
    }));

    let err = cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(hook_ran.load(Ordering::SeqCst));
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::MetadataCommandPendingConflict { .. })
        ),
        "expected malformed pending slot visibility error, got {err:?}"
    );

    assert_bucket_write_reservations_released(&map, &bucket);
    // The unreadable pending slot still blocks command-log-preserving
    // generation-reservation release. This regression pins the cleanup that
    // must not be bypassed by the pending-visibility error: the caller-owned
    // bucket write proof and unowned direct PUT payload shards.
    for shard_index in 0..written.ec.k + written.ec.m {
        assert!(!cluster
            .test_payload_shard_file_exists(
                written.data_pg_id,
                written.ec,
                &segment_okh,
                generation_id,
                shard_index,
            )
            .unwrap());
    }
}

#[test]
fn direct_put_stale_commit_snapshot_reruns_precondition_action() {
    const STALE_SNAPSHOTS: usize = 17;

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
    let bucket = bucket_for_pg(topology, 1, "direct-put-stale-snapshot-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut first_map, 1, NodeId::new(1));
    set_route_primary(&mut first_map, 2, NodeId::new(1));

    let first_map = Arc::new(first_map);
    let first_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&first_map)).unwrap();
    create_test_bucket(&first_cluster, &bucket);

    let loser_payload = b"loser direct put stale snapshot";
    let loser_reservation_id =
        crate::SessionId::try_from("41414141414141414141414141414141".to_string()).unwrap();
    let loser_generation_id = first_cluster
        .reserve_put_object_generation(&bucket, &key, &loser_reservation_id)
        .unwrap();
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &first_cluster,
        &bucket,
        &key,
        loser_generation_id,
        0,
        &[0xb1; 16],
        loser_payload,
    )
    .unwrap();
    let loser_req = direct_put_commit_req(
        &first_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: [0xb1; 16],
            written: &loser_written,
        },
    );

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_saw_existing = Arc::new(AtomicBool::new(false));
    let hook_map = Arc::clone(&first_map);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_calls_for_closure = Arc::clone(&hook_calls);
    let _hook_guard =
        first_cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
            let call = hook_calls_for_closure.fetch_add(1, Ordering::SeqCst);
            if call >= STALE_SNAPSHOTS {
                return Ok(());
            }
            if call == 0 {
                // The conditional mutation owns a ten-second operation budget. Crossing the
                // former one-second stale-snapshot sub-budget must not expose contention.
                thread::sleep(Duration::from_millis(1_100));
            }
            let pg_id = PgId::new(2);
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let generation_id = crate::GenerationId::new(10_000 + call as u64).unwrap();
            let size = 100 + call as u64;
            crate::PgMetadataStore::put_object_meta(
                &*pg,
                &crate::PutObjectReq::Live(crate::PutLiveObjectReq {
                    bucket: hook_bucket.clone(),
                    key: hook_key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("owner"),
                    acl_grants: crate::AclGrants::default(),
                    public_read: false,
                    generation_id,
                    size,
                    etag: crate::ObjectEtag::single_part(10_000 + call as u64),
                    ec: EcShape { k: 1, m: 0 },
                    layout: crate::ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: Some(crate::SerializedMetadataBlob::default()),
                    system_metadata_blob: Some(crate::SerializedSystemMetadataBlob::default()),
                    object_lock: crate::ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                }),
            )
            .unwrap();
            pg.refresh_metadata_command_state_digest().unwrap();
            Ok(())
        }));

    let calls_for_action = Arc::clone(&action_calls);
    let saw_existing_for_action = Arc::clone(&action_saw_existing);
    let hook_calls_for_action = Arc::clone(&hook_calls);
    let result = first_cluster
        .commit_direct_put_object_from_payload_shards(
            &loser_req,
            &loser_written.written_shards,
            move |snapshot| {
                calls_for_action.fetch_add(1, Ordering::SeqCst);
                if snapshot.existing_etag.is_some() {
                    saw_existing_for_action.store(true, Ordering::SeqCst);
                }
                if hook_calls_for_action.load(Ordering::SeqCst) >= STALE_SNAPSHOTS {
                    Err("object changed repeatedly")
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
    assert!(matches!(result, Err("object changed repeatedly")));
    assert_eq!(hook_calls.load(Ordering::SeqCst), STALE_SNAPSHOTS);
    assert_eq!(action_calls.load(Ordering::SeqCst), STALE_SNAPSHOTS + 1);
    assert!(action_saw_existing.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&first_map, PgId::new(2), &bucket).is_none());

    assert_bucket_write_reservations_released(&first_map, &bucket);
}

#[test]
fn direct_put_stale_retry_and_pending_drain_share_operation_budget() {
    let _guard = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "direct-put-shared-budget-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let loser_payload = b"loser direct put shared budget";
    let loser_reservation_id =
        crate::SessionId::try_from("42424242424242424242424242424242".to_string()).unwrap();
    let loser_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &loser_reservation_id)
        .unwrap();
    let loser_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        loser_generation_id,
        0,
        &[0xc1; 16],
        loser_payload,
    )
    .unwrap();
    let loser_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: loser_reservation_id,
            generation_id: loser_generation_id,
            payload: loser_payload,
            segment_okh: [0xc1; 16],
            written: &loser_written,
        },
    );

    let contender_payload = b"pending contender shared budget";
    let contender_reservation_id =
        crate::SessionId::try_from("43434343434343434343434343434343".to_string()).unwrap();
    let contender_generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &contender_reservation_id)
        .unwrap();
    let contender_written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        contender_generation_id,
        0,
        &[0xc2; 16],
        contender_payload,
    )
    .unwrap();
    let contender_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id: contender_reservation_id,
            generation_id: contender_generation_id,
            payload: contender_payload,
            segment_okh: [0xc2; 16],
            written: &contender_written,
        },
    );

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let pending_installed = Arc::new(AtomicBool::new(false));
    let hook_map = Arc::clone(&map);
    let hook_cluster = Arc::clone(&cluster);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_contender_req = contender_req.clone();
    let hook_contender_shards = contender_written.written_shards.clone();
    let hook_calls_for_closure = Arc::clone(&hook_calls);
    let pending_installed_for_closure = Arc::clone(&pending_installed);
    let _command_id_hook =
        cluster.test_install_before_direct_put_command_id_hook(Arc::new(move || {
            let call = hook_calls_for_closure.fetch_add(1, Ordering::SeqCst);
            let pg_id = PgId::new(2);
            let primary = hook_map
                .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                .unwrap();
            if call == 0 {
                thread::sleep(Duration::from_millis(1_100));
                let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
                crate::PgMetadataStore::put_object_meta(
                    &*pg,
                    &crate::PutObjectReq::Live(crate::PutLiveObjectReq {
                        bucket: hook_bucket.clone(),
                        key: hook_key.clone(),
                        version_id: crate::VersionId::Null,
                        owner: crate::OwnerIdentity::from_principal("owner"),
                        acl_grants: crate::AclGrants::default(),
                        public_read: false,
                        generation_id: crate::GenerationId::new(44_000).unwrap(),
                        size: 44,
                        etag: crate::ObjectEtag::single_part(44_000),
                        ec: EcShape { k: 1, m: 0 },
                        layout: crate::ObjectLayout::Standard,
                        tags: None,
                        metadata_blob: Some(crate::SerializedMetadataBlob::default()),
                        system_metadata_blob: Some(crate::SerializedSystemMetadataBlob::default()),
                        object_lock: crate::ObjectLockState::default(),
                        encryption: crate::tests::metadata_only_test_encryption(),
                    }),
                )
                .unwrap();
                pg.refresh_metadata_command_state_digest().unwrap();
                return Ok(());
            }
            if call != 1 {
                return Ok(());
            }
            let shard_batch: Vec<(&ShardKey, WriteAck)> = hook_contender_shards
                .iter()
                .map(|written| (&written.key, written.ack))
                .collect();
            hook_cluster
                .register_payload_shard_acks(hook_contender_req.data_pg_id, &shard_batch)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let command = hook_cluster
                .prepare_commit_direct_put_object_command(
                    pg_id,
                    &pg,
                    &hook_contender_req,
                    &hook_contender_shards,
                    crate::VersionId::Null,
                    hook_contender_req.bucket_write_reservation.clone(),
                )
                .unwrap();
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &command,
                Some(&hook_bucket),
            )
            .unwrap();
            pending_installed_for_closure.store(true, Ordering::SeqCst);
            Ok(())
        }));

    let drain_hook_ran = Arc::new(AtomicBool::new(false));
    let drain_hook_ran_for_closure = Arc::clone(&drain_hook_ran);
    let _drain_hook = cluster.test_install_direct_put_pending_drain_hook(Arc::new(move || {
        !drain_hook_ran_for_closure.swap(true, Ordering::SeqCst)
    }));

    let error = cluster
        .commit_direct_put_object_from_payload_shards(
            &loser_req,
            &loser_written.written_shards,
            |_| Ok::<(), ()>(()),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
    ));
    assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
    assert!(pending_installed.load(Ordering::SeqCst));
    assert!(drain_hook_ran.load(Ordering::SeqCst));

    let pending = pending_metadata_command_for_test(&map, PgId::new(2), &bucket)
        .expect("expired direct PUT budget must not drain the pending contender");
    assert!(matches!(
        pending.payload(),
        MetadataCommandPayload::CommitDirectPutObject(commit)
            if commit.object.generation_id == contender_generation_id
    ));
    assert!(cluster.test_metadata_command_recovery_awaiting_authorized(PgId::new(2), &pending));
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(2))
        .unwrap();
    let pg = primary.storage_node().get_pg(2).unwrap();
    let live = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key)
        .unwrap()
        .as_live()
        .cloned()
        .unwrap();
    assert_eq!(
        live.generation_id,
        crate::GenerationId::new(44_000).unwrap()
    );
}
