// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::tests::{committed_metadata_only_test_encryption, metadata_only_test_encryption};

fn retained_object_mutation_route<'a>(
    client: &'a UnixStorageNodeClient,
    pg_id: ObjectMetadataPgId,
    bucket: &BucketName,
    key: &ObjectKey,
) -> Box<dyn RetainedObjectMutationMetadataRoute + 'a> {
    client
        .open_retained_object_mutation_route(pg_id, client.cluster_epoch, bucket, key)
        .unwrap()
}

fn stream_upload_session_route<'a>(
    client: &'a UnixStorageNodeClient,
    pg_id: ObjectMetadataPgId,
    bucket: &BucketName,
    key: &ObjectKey,
    session_id: &SessionId,
) -> Box<dyn StreamUploadSessionMetadataRoute + 'a> {
    client
        .open_stream_upload_session_metadata_route(
            client.cluster_epoch,
            pg_id,
            bucket,
            key,
            session_id,
        )
        .unwrap()
}

fn object_mutation_scan_route<'a>(
    client: &'a UnixStorageNodeClient,
    pg_id: ObjectMetadataScanPgId,
) -> Box<dyn ObjectMutationScanMetadataRoute + 'a> {
    client
        .open_object_mutation_scan_metadata_route(client.cluster_epoch, pg_id)
        .unwrap()
}

fn object_payload_reclaim_route<'a>(
    client: &'a UnixStorageNodeClient,
    pg_id: ObjectMetadataPgId,
    bucket: &BucketName,
    key: &ObjectKey,
    generation_id: GenerationId,
) -> Box<dyn ObjectPayloadReclaimMetadataRoute + 'a> {
    client
        .open_object_payload_reclaim_metadata_route(
            client.cluster_epoch,
            pg_id,
            bucket,
            key,
            generation_id,
        )
        .unwrap()
}

fn raw_retained_stream_abort_request_error(
    client: &UnixStorageNodeClient,
    kind: StorageRpcMessageKind,
    node_id: NodeId,
    cluster_epoch: ClusterEpoch,
    pg_id: PgId,
    command: &MetadataCommandEnvelope,
) -> StoreError {
    let request = StorageRpcMetadataCommandRequest {
        node_id,
        cluster_epoch,
        pg_id,
        command: command.clone(),
    };
    let payload = encode_metadata_command_request(&request).unwrap();
    client.rpc_request(kind, payload).unwrap_err()
}

#[test]
fn unix_object_payload_lease_route_rejects_foreign_epoch_before_rpc() {
    let client = test_unix_storage_node_client();
    let bucket = crate::tests::bucket_name("unix-payload-lease-route-bucket");
    let key = crate::tests::object_key("unix-payload-lease-route-key");
    let generation_id = GenerationId::new(4).unwrap();
    let route_epoch = ClusterEpoch::new(client.cluster_epoch.get().saturating_add(1)).unwrap();

    assert!(matches!(
        client
            .open_object_payload_lease_route(route_epoch, &bucket, &key, generation_id)
            .err()
            .expect("foreign active route epoch must be rejected before RPC"),
        StoreError::RouteAdmissionClusterMismatch {
            admitted_epoch,
            operation_epoch,
        } if admitted_epoch == route_epoch && operation_epoch == client.cluster_epoch
    ));

    let route = client
        .open_object_payload_lease_route(client.cluster_epoch, &bucket, &key, generation_id)
        .unwrap();
    let authority = test_object_payload_reclaim_proof(route_epoch);
    assert!(matches!(
        route
            .try_begin_object_payload_reclaim(&authority)
            .unwrap_err(),
        StoreError::RouteCapabilitySubjectMismatch {
            operation: "begin object payload reclaim",
        }
    ));
}

#[test]
fn unix_retained_object_payload_reclaim_route_rejects_foreign_epoch_before_rpc() {
    let client = test_unix_storage_node_client();
    let bucket = crate::tests::bucket_name("unix-retained-payload-route-bucket");
    let key = crate::tests::object_key("unix-retained-payload-route-key");
    let generation_id = GenerationId::new(4).unwrap();
    let authority = test_object_payload_reclaim_proof(client.cluster_epoch);

    let route_epoch = ClusterEpoch::new(client.cluster_epoch.get().saturating_add(1)).unwrap();
    assert!(matches!(
        client
            .open_retained_object_payload_reclaim_route(
                route_epoch,
                &bucket,
                &key,
                generation_id,
                &authority,
            )
            .err()
            .expect("foreign retained route epoch must be rejected before RPC"),
        StoreError::RouteAdmissionClusterMismatch {
            admitted_epoch,
            operation_epoch,
        } if admitted_epoch == route_epoch && operation_epoch == client.cluster_epoch
    ));

    let mut foreign_authority = authority;
    foreign_authority.cluster_epoch = route_epoch;
    assert!(matches!(
        client
            .open_retained_object_payload_reclaim_route(
                client.cluster_epoch,
                &bucket,
                &key,
                generation_id,
                &foreign_authority,
            )
            .err()
            .expect("foreign reclaim authority epoch must be rejected before RPC"),
        StoreError::RouteCapabilitySubjectMismatch {
            operation: "open retained object payload reclaim route",
        }
    ));
}

#[test]
fn unix_retained_object_mutation_route_rejects_foreign_claim_before_rpc() {
    let client = test_unix_storage_node_client();
    let bound_bucket = crate::tests::bucket_name("unix-retained-object-route-bound-bucket");
    let bound_key = crate::tests::object_key("unix-retained-object-route-bound-key");
    let foreign_bucket = crate::tests::bucket_name("unix-retained-object-route-foreign-bucket");
    let foreign_key = crate::tests::object_key("unix-retained-object-route-foreign-key");
    let pg_id = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let epoch_error = client
        .open_retained_object_mutation_route(
            pg_id,
            ClusterEpoch::new(client.cluster_epoch.get().saturating_add(1)).unwrap(),
            &bound_bucket,
            &bound_key,
        )
        .err()
        .expect("foreign route epoch must be rejected");
    assert!(matches!(
        epoch_error,
        BucketSnapshotLoadError::Store(StoreError::StalePayloadOperation {
            pg_id: 0,
            operation_epoch,
            current_epoch,
        }) if operation_epoch.get() == client.cluster_epoch.get() + 1
            && current_epoch == client.cluster_epoch
    ));
    let route = retained_object_mutation_route(&client, pg_id, &bound_bucket, &bound_key);

    assert_route_subject_mismatch(
        route
            .release_object_payload_reclaim_claim(&test_object_payload_reclaim_claim(
                foreign_bucket,
                foreign_key,
                pg_id.get(),
            ))
            .unwrap_err(),
        "release object payload reclaim claim",
    );
    assert_route_subject_mismatch(
        route
            .release_object_payload_reclaim_claim(&test_object_payload_reclaim_claim(
                bound_bucket.clone(),
                bound_key.clone(),
                pg_id.get().saturating_add(1),
            ))
            .unwrap_err(),
        "release object payload reclaim claim",
    );
    let mut wrong_epoch = test_object_payload_reclaim_claim(bound_bucket, bound_key, pg_id.get());
    wrong_epoch.cluster_epoch = ClusterEpoch::new(2).unwrap();
    assert_route_subject_mismatch(
        route
            .release_object_payload_reclaim_claim(&wrong_epoch)
            .unwrap_err(),
        "release object payload reclaim claim",
    );
}

#[test]
fn unix_multipart_creation_route_rejects_foreign_authority_before_rpc() {
    let client = test_unix_storage_node_client();
    let bucket = crate::tests::bucket_name("unix-multipart-create-route-bucket");
    let key = crate::tests::object_key("unix-multipart-create-route-key");
    let pg_id = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let foreign_epoch = ClusterEpoch::new(client.cluster_epoch.get() + 1).unwrap();
    let epoch_error =
        ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
            &client,
            foreign_epoch,
            pg_id,
            &bucket,
            &key,
        )
        .err()
        .expect("foreign multipart creation route epoch must be rejected before RPC");
    assert!(matches!(
        epoch_error,
        ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
            pg_id: 0,
            operation_epoch,
            current_epoch,
        }) if operation_epoch == foreign_epoch && current_epoch == client.cluster_epoch
    ));

    let route = ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
        &client,
        client.cluster_epoch,
        pg_id,
        &bucket,
        &key,
    )
    .unwrap();
    let request = CreateMultipartUploadReq {
        upload_id: crate::tests::multipart_upload_id("unix-multipart-create-route"),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let mut proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    proof.operation_kind =
        crate::metadata_command::CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let expected_command =
        CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
            request.clone(),
            GenerationId::MIN,
            None,
            1,
            proof.clone(),
        );
    let mut crossed_id = request.clone();
    crossed_id.upload_id = crate::tests::multipart_upload_id("unix-multipart-create-crossed-id");
    let mut crossed_metadata = request.clone();
    crossed_metadata.metadata_blob = SerializedMetadataBlob::new(vec![1]);
    for (case, crossed_request) in [("upload ID", crossed_id), ("metadata", crossed_metadata)] {
        let error = route
            .matching_multipart_upload_initiated_at(&crossed_request, Some(&expected_command))
            .unwrap_err();
        assert!(
            matches!(
                error,
                ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "match multipart upload creation",
                })
            ),
            "crossed multipart creation {case} must fail before RPC: {error:?}"
        );
    }

    let mut foreign_request = request.clone();
    foreign_request.key = crate::tests::object_key("unix-multipart-create-route-foreign-key");
    let subject_error = route
        .build_create_multipart_upload_command(BuildCreateMultipartUploadCommandReq {
            request: &foreign_request,
            expected_current: None,
            bucket_write_reservation: &proof,
        })
        .unwrap_err();
    assert!(matches!(
        subject_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build create multipart upload command",
        })
    ));

    let mut crossed_operation = proof.clone();
    crossed_operation.operation_kind =
        crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND.to_string();
    let mut crossed_target = proof.clone();
    crossed_target.target_context = Some("unix-multipart-create-crossed-key".to_string());
    let mut crossed_epoch = proof.clone();
    crossed_epoch.cluster_epoch = foreign_epoch;
    for (case, crossed_proof) in [
        ("operation", crossed_operation),
        ("target", crossed_target),
        ("epoch", crossed_epoch),
    ] {
        let error = route
            .build_create_multipart_upload_command(BuildCreateMultipartUploadCommandReq {
                request: &request,
                expected_current: None,
                bucket_write_reservation: &crossed_proof,
            })
            .unwrap_err();
        assert!(
            matches!(
                error,
                ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "build create multipart upload command",
                })
            ),
            "crossed multipart creation proof {case} must fail before RPC: {error:?}"
        );
    }
}

#[test]
fn unix_object_payload_reclaim_claim_release_survives_expired_route() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("expired-reclaim-claim-route-bucket");
    let key = crate::tests::object_key("expired-reclaim-claim-route-key");
    let generation_id = GenerationId::new(81).unwrap();
    let claim = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::put_object_segments_reclaim(
            &*pg,
            &ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 10,
                segments: Vec::new(),
            },
        )
        .unwrap();
        let claim = PgMetadataStore::acquire_object_payload_reclaim_claim(
            &*pg,
            &bucket,
            1,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "expired-reclaim-route-claim",
            "expired-reclaim-route-owner",
            config.cluster_epoch,
            AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("seeded reclaim root must be claimable");
        pg.refresh_metadata_command_state_digest().unwrap();
        claim
    };
    config.route_map_validity =
        RouteMapValidity::until_ms(crate::clock::current_time_millis().saturating_sub(1)).unwrap();
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        config.node_id,
        config.cluster_epoch,
        config.socket_path.clone(),
    );

    retained_object_mutation_route(
        &client,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .release_object_payload_reclaim_claim(&claim)
    .expect("retained reclaim claim release must survive active route expiry");
    server_thread.join().unwrap();

    let node = SharedStorageNode::open_with_default_ec_shape(
        &config.data_dir,
        &config.pg_ids,
        config.default_ec_shape,
    )
    .unwrap();
    let pg = node.get_pg(0).unwrap();
    assert!(
        PgMetadataStore::object_payload_reclaim_claim(&*pg)
            .unwrap()
            .is_none(),
        "retained Unix reclaim cleanup must release the exact durable claim"
    );
}

#[test]
fn unix_retained_stream_abort_cleans_expired_route_session() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes = vec![
        StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: config.cluster_epoch,
            state: crate::types::PgState::Active,
            primary_node_id: config.node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![config.node_id],
        },
        StorageNodePgRoute {
            pg_id: 1,
            cluster_epoch: config.cluster_epoch,
            state: crate::types::PgState::Active,
            primary_node_id: config.node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![config.node_id],
        },
    ];
    config.route_map_validity =
        RouteMapValidity::until_ms(crate::clock::current_time_millis().saturating_sub(1)).unwrap();
    let node = SharedStorageNode::open_with_default_ec_shape(
        &config.data_dir,
        &config.pg_ids,
        config.default_ec_shape,
    )
    .unwrap();
    let (bucket, key, correct_pg_id) = (0..100)
        .map(|index| {
            let bucket = crate::tests::bucket_name(format!("retained-stream-abort-bucket-{index}"));
            let key = crate::tests::object_key(format!("retained-stream-abort-key-{index}"));
            let pg_id = node.pg_topology().object_pg_for(&bucket, &key);
            (bucket, key, pg_id)
        })
        .find(|(_, _, pg_id)| *pg_id < 2)
        .expect("two-PG topology must place a test object");
    let wrong_pg_id = if correct_pg_id == 0 { 1 } else { 0 };
    let session_id = crate::tests::stream_session_id("retained-abort");
    let segment = StreamUploadSegmentRecord {
        shard_integrity: None,
        session_id: session_id.clone(),
        segment_index: 0,
        size: 17,
        segment_crc64: 41,
        payload_crc64: 41,
        segment_okh: [0x61; 16],
        segment_vid: GenerationId::new(2).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 1,
        ec_m: 0,
    };
    for pg_id in [correct_pg_id, wrong_pg_id] {
        let pg = node.get_pg(pg_id).unwrap();
        PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &session_id).unwrap();
        PgMetadataStore::create_stream_upload(
            &*pg,
            &CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::PutObject,
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        PgMetadataStore::append_stream_segment(&*pg, &segment).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    let wrong_command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            config.cluster_epoch,
            PgId::new(wrong_pg_id),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::AbortStreamUpload(Box::new(
            crate::metadata_command::AbortStreamUploadCommand {
                published_segment_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: session_id.clone(),
                staged_segments: vec![segment.clone()],
                prepared_segment: None,
                stream_create_bucket_write_reservation: None,
            },
        )),
    );
    node.get_pg(wrong_pg_id)
        .unwrap()
        .try_insert_pending_metadata_command_slot(
            config.node_id.as_u32(),
            &wrong_command,
            Some(&bucket),
        )
        .unwrap();
    let part_upload_id = crate::tests::multipart_upload_id("retained-abort-upload");
    let part_session_id = crate::tests::stream_session_id("retained-part");
    let part_segment = StreamUploadSegmentRecord {
        shard_integrity: None,
        session_id: part_session_id.clone(),
        segment_index: 0,
        size: 23,
        segment_crc64: 43,
        payload_crc64: 43,
        segment_okh: [0x62; 16],
        segment_vid: GenerationId::new(3).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 1,
        ec_m: 0,
    };
    {
        let pg = node.get_pg(correct_pg_id).unwrap();
        PgMetadataStore::create_multipart_upload(
            &*pg,
            &CreateMultipartUploadReq {
                upload_id: part_upload_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                tags: None,
                metadata_blob: SerializedMetadataBlob::default(),
                system_metadata_blob: SerializedSystemMetadataBlob::default(),
                initiator: OwnerIdentity::from_principal("owner"),
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                object_lock: ObjectLockState::default(),
                checksum: None,
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        PgMetadataStore::create_stream_upload(
            &*pg,
            &CreateStreamUploadReq {
                session_id: part_session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::UploadPart {
                    upload_id: part_upload_id.clone(),
                    part_number: 1,
                },
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        PgMetadataStore::append_stream_segment(&*pg, &part_segment).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    drop(node);

    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..10)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        config.node_id,
        config.cluster_epoch,
        config.socket_path.clone(),
    );
    let correct_pg = ObjectMetadataPgId::new_for_test(PgId::new(correct_pg_id));
    let wrong_pg = ObjectMetadataPgId::new_for_test(PgId::new(wrong_pg_id));

    let active_error = stream_upload_session_route(&client, correct_pg, &bucket, &key, &session_id)
        .load_session()
        .unwrap_err();
    assert!(matches!(
        active_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::StaleShardLocation,
            ..
        })
    ));

    assert!(matches!(
        retained_object_mutation_route(&client, wrong_pg, &bucket, &key)
            .prepare_retained_stream_upload_abort(&session_id),
        Err(ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }))
    ));
    let wrong_apply = raw_retained_stream_abort_request_error(
        &client,
        StorageRpcMessageKind::MetadataCommandRetainedAbortApply,
        config.node_id,
        config.cluster_epoch,
        PgId::new(wrong_pg_id),
        &wrong_command,
    );
    assert!(matches!(
        wrong_apply,
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }
    ));
    let wrong_finish = raw_retained_stream_abort_request_error(
        &client,
        StorageRpcMessageKind::MetadataCommandRetainedAbortFinish,
        config.node_id,
        config.cluster_epoch,
        PgId::new(wrong_pg_id),
        &wrong_command,
    );
    assert!(matches!(
        wrong_finish,
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }
    ));

    let retained_route = retained_object_mutation_route(&client, correct_pg, &bucket, &key);
    let command = retained_route
        .prepare_retained_stream_upload_abort(&session_id)
        .unwrap()
        .expect("expired-route retained cleanup must prepare the exact abort");
    let abort = command.abort();
    assert_eq!(abort.bucket, bucket);
    assert_eq!(abort.key, key);
    assert_eq!(abort.session_id, session_id);
    assert_eq!(abort.staged_segments, vec![segment.clone()]);
    let foreign_epoch = ClusterEpoch::new(config.cluster_epoch.get() + 1).unwrap();
    let foreign_socket = config.socket_path.with_extension("foreign-epoch.sock");
    let foreign_client = UnixStorageNodeClient::new(config.node_id, foreign_epoch, foreign_socket);
    assert!(matches!(
        foreign_client
            .open_retained_stream_upload_abort_route(&command)
            .err()
            .expect("foreign retained route epoch must be rejected before RPC"),
        StoreError::RouteAdmissionClusterMismatch {
            admitted_epoch,
            operation_epoch,
        } if admitted_epoch == config.cluster_epoch && operation_epoch == foreign_epoch
    ));
    let command_route = client
        .open_retained_stream_upload_abort_route(&command)
        .unwrap();
    command_route.apply().unwrap();
    assert!(command_route.finish().unwrap());

    let part_command = retained_route
        .prepare_retained_stream_upload_abort(&part_session_id)
        .unwrap()
        .expect("expired-route retained cleanup must prepare the UploadPart abort");
    let abort = part_command.abort();
    assert_eq!(abort.bucket, bucket);
    assert_eq!(abort.key, key);
    assert_eq!(abort.session_id, part_session_id);
    assert_eq!(abort.staged_segments, vec![part_segment.clone()]);
    assert!(abort.stream_create_bucket_write_reservation.is_none());
    let part_command_route = client
        .open_retained_stream_upload_abort_route(&part_command)
        .unwrap();
    part_command_route.apply().unwrap();
    assert!(part_command_route.finish().unwrap());

    for thread in server_threads {
        thread.join().unwrap();
    }
    let node = SharedStorageNode::open_with_default_ec_shape(
        &config.data_dir,
        &config.pg_ids,
        config.default_ec_shape,
    )
    .unwrap();
    let pg = node.get_pg(correct_pg_id).unwrap();
    assert!(matches!(
        PgMetadataStore::get_stream_upload(&*pg, &session_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(matches!(
        PgMetadataStore::get_object_generation_reservation(&*pg, &bucket, &key, &session_id),
        Err(MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    assert!(PgMetadataStore::list_stream_segments(&*pg, &session_id)
        .unwrap()
        .is_empty());
    assert!(pg
        .pending_metadata_command_slot(config.node_id.as_u32(), config.cluster_epoch)
        .unwrap()
        .is_none());
    assert!(matches!(
        PgMetadataStore::get_stream_upload(&*pg, &part_session_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(
        PgMetadataStore::list_stream_segments(&*pg, &part_session_id)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        PgMetadataStore::get_multipart_upload(&*pg, &part_upload_id)
            .unwrap()
            .state,
        UploadState::InProgress
    );

    let wrong_pg = node.get_pg(wrong_pg_id).unwrap();
    assert_eq!(
        PgMetadataStore::get_stream_upload(&*wrong_pg, &session_id)
            .unwrap()
            .state,
        StreamUploadState::InProgress
    );
    assert_eq!(
        PgMetadataStore::list_stream_segments(&*wrong_pg, &session_id).unwrap(),
        vec![segment]
    );
    assert_eq!(
        wrong_pg
            .pending_metadata_command_envelope(config.node_id.as_u32(), config.cluster_epoch)
            .unwrap(),
        Some(wrong_command)
    );
}

#[test]
fn unix_retained_stream_abort_prepare_response_binds_reservation_subject() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::INITIAL,
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("retained-abort-response-bucket");
    let key = crate::tests::object_key("retained-abort-response-key");
    let session_id = crate::tests::stream_session_id("abort-response");
    let pg_id = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let mut proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id.pg_id(),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::AbortStreamUpload(Box::new(
            crate::metadata_command::AbortStreamUploadCommand {
                published_segment_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: session_id.clone(),
                staged_segments: Vec::new(),
                prepared_segment: None,
                stream_create_bucket_write_reservation: Some(proof.clone()),
            },
        )),
    );
    client
        .validate_retained_stream_upload_abort_prepare_command(
            command.clone(),
            pg_id,
            ClusterEpoch::INITIAL,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap();

    proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let upload_part_command = MetadataCommandEnvelope::new(
        command.id(),
        MetadataCommandPayload::AbortStreamUpload(Box::new(
            crate::metadata_command::AbortStreamUploadCommand {
                published_segment_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: session_id.clone(),
                staged_segments: Vec::new(),
                prepared_segment: None,
                stream_create_bucket_write_reservation: Some(proof.clone()),
            },
        )),
    );
    client
        .validate_retained_stream_upload_abort_prepare_command(
            upload_part_command,
            pg_id,
            ClusterEpoch::INITIAL,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap();

    proof.operation_kind = "put-object".to_string();
    let malformed = MetadataCommandEnvelope::new(
        command.id(),
        MetadataCommandPayload::AbortStreamUpload(Box::new(
            crate::metadata_command::AbortStreamUploadCommand {
                published_segment_cutoff: None,
                bucket: bucket.clone(),
                key: key.clone(),
                session_id: session_id.clone(),
                staged_segments: Vec::new(),
                prepared_segment: None,
                stream_create_bucket_write_reservation: Some(proof),
            },
        )),
    );
    assert!(matches!(
        client.validate_retained_stream_upload_abort_prepare_command(
            malformed,
            pg_id,
            ClusterEpoch::INITIAL,
            &bucket,
            &key,
            &session_id,
        ),
        Err(ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate retained stream upload abort prepare response",
            ..
        }))
    ));
}

#[test]
fn unix_object_metadata_scans_accept_installed_scan_pg_and_reject_unknown_pg() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes.push(StorageNodePgRoute {
        pg_id: 1,
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        state: crate::types::PgState::Active,
        primary_node_id: NodeId::new(7),
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: vec![NodeId::new(7)],
    });
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..20)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));
    let bucket = crate::tests::bucket_name("object-listing-scan-pg-bucket");
    let installed_scan_pg = ObjectMetadataScanPgId::new_for_test(PgId::new(1));
    let unknown_scan_pg = ObjectMetadataScanPgId::new_for_test(PgId::new(2));
    let future_epoch = ClusterEpoch::new(client.cluster_epoch.get() + 1).unwrap();
    assert!(matches!(
        client
            .open_object_mutation_scan_metadata_route(future_epoch, installed_scan_pg)
            .err()
            .expect("future object mutation scan epoch must fail before RPC"),
        ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
            operation_epoch,
            current_epoch,
            ..
        }) if operation_epoch == future_epoch && current_epoch == client.cluster_epoch
    ));
    let installed_route = client
        .open_object_listing_metadata_route(
            ClusterEpoch::INITIAL,
            installed_scan_pg,
            MetadataReadAuthorization::active(installed_scan_pg.pg_id()),
        )
        .unwrap();

    let objects = installed_route
        .list_objects_page(&ListObjectsReq {
            bucket: bucket.clone(),
            prefix: None,
            start_after: None,
            start_at: None,
            max_keys: 10,
        })
        .unwrap();
    assert!(objects.objects.is_empty());
    assert!(!objects.is_truncated);
    assert!(objects.next_start_after.is_none());

    let versions = installed_route
        .list_object_versions_page(&ListObjectVersionsReq {
            bucket: bucket.clone(),
            prefix: None,
            key_marker: None,
            version_id_marker: None,
            start_at: None,
            max_keys: 10,
        })
        .unwrap();
    assert!(versions.versions.is_empty());
    assert!(!versions.is_truncated);
    assert!(versions.next_key_marker.is_none());
    assert!(versions.next_version_id_marker.is_none());

    let uploads = installed_route
        .list_multipart_uploads_page(&ListMultipartUploadsReq {
            bucket: bucket.clone(),
            prefix: None,
            page_start: None,
            max_uploads: 10,
        })
        .unwrap();
    assert!(uploads.uploads.is_empty());
    assert!(!uploads.is_truncated);
    assert!(uploads.next_key_marker.is_none());
    assert!(uploads.next_upload_id_marker.is_none());

    let unknown_route = client
        .open_object_listing_metadata_route(
            ClusterEpoch::INITIAL,
            unknown_scan_pg,
            MetadataReadAuthorization::active(unknown_scan_pg.pg_id()),
        )
        .unwrap();
    let Err(object_error) = unknown_route.list_objects_page(&ListObjectsReq {
        bucket: bucket.clone(),
        prefix: None,
        start_after: None,
        start_at: None,
        max_keys: 10,
    }) else {
        panic!("unknown scan PG must not reach object listing");
    };
    assert!(matches!(
        object_error,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        })
    ));

    let Err(version_error) = unknown_route.list_object_versions_page(&ListObjectVersionsReq {
        bucket: bucket.clone(),
        prefix: None,
        key_marker: None,
        version_id_marker: None,
        start_at: None,
        max_keys: 10,
    }) else {
        panic!("unknown scan PG must not reach object-version listing");
    };
    assert!(matches!(
        version_error,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        })
    ));

    let Err(upload_error) = unknown_route.list_multipart_uploads_page(&ListMultipartUploadsReq {
        bucket: bucket.clone(),
        prefix: None,
        page_start: None,
        max_uploads: 10,
    }) else {
        panic!("unknown scan PG must not reach multipart-upload listing");
    };
    assert!(matches!(
        upload_error,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        })
    ));

    let installed_mutation_scan_route = object_mutation_scan_route(&client, installed_scan_pg);
    let bucket_streams = installed_mutation_scan_route
        .list_stream_uploads_for_bucket_page(&bucket, None, 10)
        .unwrap();
    assert!(bucket_streams.uploads.is_empty());
    assert!(bucket_streams.next_session_id_marker.is_none());

    let all_streams = installed_mutation_scan_route
        .list_all_stream_uploads_page(None, 10)
        .unwrap();
    assert!(all_streams.uploads.is_empty());
    assert!(all_streams.next_session_id_marker.is_none());

    let unknown_mutation_scan_route = object_mutation_scan_route(&client, unknown_scan_pg);
    let bucket_stream_error = unknown_mutation_scan_route
        .list_stream_uploads_for_bucket_page(&bucket, None, 10)
        .unwrap_err();
    assert!(matches!(
        bucket_stream_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        })
    ));

    let all_stream_error = unknown_mutation_scan_route
        .list_all_stream_uploads_page(None, 10)
        .unwrap_err();
    assert!(matches!(
        all_stream_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        })
    ));

    assert!(installed_mutation_scan_route
        .get_bucket_payload_reclaim_root(&bucket)
        .unwrap()
        .is_none());
    assert!(installed_mutation_scan_route
        .get_payload_reclaim_root()
        .unwrap()
        .is_none());
    assert!(installed_mutation_scan_route
        .object_payload_reclaim_claim()
        .unwrap()
        .is_none());

    for error in [
        unknown_mutation_scan_route
            .get_bucket_payload_reclaim_root(&bucket)
            .unwrap_err(),
        unknown_mutation_scan_route
            .get_payload_reclaim_root()
            .unwrap_err(),
        unknown_mutation_scan_route
            .object_payload_reclaim_claim()
            .unwrap_err(),
    ] {
        assert!(matches!(
            error,
            BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                failure: StorageRpcErrorCode::UnknownPg,
                ..
            })
        ));
    }
    assert!(
        ShardScavengerNodeClient::open_shard_scavenger_object_scan_route(
            &client,
            ClusterEpoch::INITIAL,
            installed_scan_pg,
        )
        .and_then(|route| route.list_shard_scavenger_payload_references())
        .unwrap()
        .is_empty()
    );
    assert!(matches!(
        ShardScavengerNodeClient::open_shard_scavenger_object_scan_route(
            &client,
            ClusterEpoch::INITIAL,
            unknown_scan_pg,
        )
        .and_then(|route| route.list_shard_scavenger_payload_references())
        .unwrap_err(),
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        }
    ));
    assert!(
        ShardScavengerNodeClient::open_shard_scavenger_object_scan_route(
            &client,
            ClusterEpoch::INITIAL,
            installed_scan_pg,
        )
        .and_then(|route| route
            .list_shard_scavenger_reference_page(None, std::num::NonZeroU16::new(1).unwrap(),))
        .unwrap()
        .items
        .is_empty()
    );
    assert!(matches!(
        ShardScavengerNodeClient::open_shard_scavenger_object_scan_route(
            &client,
            ClusterEpoch::INITIAL,
            unknown_scan_pg,
        )
        .and_then(|route| route
            .list_shard_scavenger_reference_page(None, std::num::NonZeroU16::new(1).unwrap(),))
        .unwrap_err(),
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::UnknownPg,
            ..
        }
    ));

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_mutation_scan_route_rejects_foreign_response_subjects() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    let topology = Arc::new(PgTopology::new(&config.pg_ids).unwrap());
    let bucket = crate::tests::bucket_name("mutation-scan-response-bucket");
    let key = (0..10_000)
        .map(|index| crate::tests::object_key(format!("mutation-scan-response-{index}")))
        .find(|key| topology.object_pg_for(&bucket, key) == 1)
        .expect("test must find a key routed outside scan PG 0");
    let generation_id = GenerationId::new(9).unwrap();
    let stream = StreamUploadRecord {
        session_id: crate::tests::stream_session_id("foreign-scan"),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        state: StreamUploadState::InProgress,
        created_at: 1,
        bucket_incarnation_generation: 1,
        cleanup_after: None,
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::new(10).unwrap(),
        bucket_write_reservation: None,
    };
    let root = PayloadReclaimRoot {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id,
    };
    let claim = ObjectPayloadReclaimClaimRecord {
        bucket: bucket.clone(),
        bucket_incarnation_generation: 1,
        key: key.clone(),
        generation_id,
        reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
        claim_id: "foreign-scan-claim".to_string(),
        owner_token: "foreign-scan-owner".to_string(),
        cluster_epoch: config.cluster_epoch,
        pg_id: 0,
        claimed_at: 1,
        lease_deadline: Some(100),
        attempt_count: 1,
        last_error: None,
    };

    private_socket_dir(config.socket_path.parent().unwrap());
    let listener = UnixListener::bind(&config.socket_path).unwrap();
    let server_thread = thread::spawn(move || {
        for _ in 0..5 {
            let (mut connection, _) = listener.accept().unwrap();
            let request = read_storage_rpc_frame_from(&mut connection).unwrap();
            let payload = match request.kind {
                StorageRpcMessageKind::ObjectStreamUploadsList
                | StorageRpcMessageKind::ObjectStreamUploadsPgList => {
                    crate::storage_rpc::encode_stream_uploads_list_response(
                        &crate::storage_rpc::StorageRpcStreamUploadsListResponse {
                            uploads: vec![stream.clone()],
                            next_session_id_marker: Some(stream.session_id.clone()),
                        },
                    )
                    .unwrap()
                }
                StorageRpcMessageKind::ObjectBucketPayloadReclaimRoot
                | StorageRpcMessageKind::ObjectPayloadReclaimRoot => {
                    crate::storage_rpc::encode_payload_reclaim_root_response(
                        &crate::storage_rpc::StorageRpcPayloadReclaimRootResponse {
                            root: Some(root.clone()),
                        },
                    )
                }
                StorageRpcMessageKind::ObjectPayloadReclaimClaimGet => {
                    crate::storage_rpc::encode_object_payload_reclaim_claim_optional_record_response(
                        &crate::storage_rpc::StorageRpcObjectPayloadReclaimClaimOptionalRecordResponse {
                            record: Some(claim.clone()),
                        },
                    )
                    .unwrap()
                }
                kind => panic!("unexpected object mutation scan RPC {kind:?}"),
            };
            write_storage_rpc_frame_to(
                &mut connection,
                &StorageRpcFrame {
                    request_id: request.request_id,
                    kind: request.kind,
                    payload: encode_storage_rpc_success_response(&payload),
                },
            )
            .unwrap();
        }
    });
    let client = UnixStorageNodeClient::new(
        config.node_id,
        config.cluster_epoch,
        config.socket_path.clone(),
    )
    .with_pg_topology(topology);
    let route =
        object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)));

    for error in [
        route
            .list_stream_uploads_for_bucket_page(&bucket, None, 1)
            .unwrap_err(),
        route.list_all_stream_uploads_page(None, 1).unwrap_err(),
    ] {
        assert!(matches!(
            error,
            ObjectPgActionError::Store(StoreError::StorageRpc {
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ));
    }
    for error in [
        route.get_bucket_payload_reclaim_root(&bucket).unwrap_err(),
        route.get_payload_reclaim_root().unwrap_err(),
        route.object_payload_reclaim_claim().unwrap_err(),
    ] {
        assert!(matches!(
            error,
            BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ));
    }
    server_thread.join().unwrap();
}

#[test]
fn unix_object_generation_metadata_client_routes_generation_reads() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("object-generation-rpc-bucket");
    let key = crate::tests::object_key("object-generation-rpc-key");
    let reservation_id = crate::tests::stream_session_id("obj-gen-rpc");
    let reserved_generation = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        let generation =
            PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &reservation_id)
                .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        generation
    };
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..2)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let route = client
        .open_object_generation_metadata_route(
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
        )
        .unwrap();
    assert_eq!(
        route
            .object_generation_reservation(&reservation_id)
            .unwrap(),
        reserved_generation
    );
    assert_eq!(
        route.next_object_generation_id().unwrap(),
        GenerationId::new(reserved_generation.get() + 1).unwrap()
    );
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_version_metadata_client_routes_version_reads() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..2)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let bucket = crate::tests::bucket_name("object-version-rpc-bucket");
    let key = crate::tests::object_key("object-version-rpc-key");

    let route = ObjectVersionMetadataNodeClient::open_object_version_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    assert_eq!(
        route.next_object_version_id().unwrap(),
        VersionId::from_u64(1)
    );
    assert_eq!(
        route.next_completion_object_version_id().unwrap(),
        VersionId::from_u64(1)
    );
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_metadata_clients_reject_wrong_object_pg_before_node_access() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes = vec![
        StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
        StorageNodePgRoute {
            pg_id: 1,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
    ];
    let reservation_id = crate::tests::stream_session_id("obj-rpc-wrong-pg");
    let (bucket, key, correct_pg_id, wrong_pg_id, reserved_generation) = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let (bucket, key, correct_pg_id) = (0..100)
            .map(|index| {
                let bucket =
                    crate::tests::bucket_name(format!("object-rpc-wrong-pg-bucket-{index}"));
                let key = crate::tests::object_key(format!("object-rpc-wrong-pg-key-{index}"));
                let pg_id = node.pg_topology().object_pg_for(&bucket, &key);
                (bucket, key, pg_id)
            })
            .find(|(_, _, pg_id)| *pg_id < 2)
            .expect("two-PG topology must place a test object");
        let wrong_pg_id = if correct_pg_id == 0 { 1 } else { 0 };
        let pg = node.get_pg(correct_pg_id).unwrap();
        let reserved_generation =
            PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &reservation_id)
                .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        let wrong_pg = node.get_pg(wrong_pg_id).unwrap();
        let wrong_pg_reserved_generation =
            PgMetadataStore::reserve_object_generation(&*wrong_pg, &bucket, &key, &reservation_id)
                .unwrap();
        wrong_pg.refresh_metadata_command_state_digest().unwrap();
        assert_eq!(
            wrong_pg_reserved_generation, reserved_generation,
            "equivalent wrong-PG state must make an unguarded direct-PUT lookup succeed"
        );
        {
            let _time = crate::clock::test_time_override_guard(1_000);
            for object_pg in [&pg, &wrong_pg] {
                PgMetadataStore::put_object_with_segments(
                    &**object_pg,
                    &PutLiveObjectReq {
                        bucket: bucket.clone(),
                        key: key.clone(),
                        version_id: VersionId::Null,
                        owner: OwnerIdentity::from_principal("owner"),
                        acl_grants: AclGrants::default(),
                        public_read: false,
                        generation_id: GenerationId::new(9).unwrap(),
                        size: 0,
                        etag: ObjectEtag::single_part(99),
                        ec: EcShape { k: 4, m: 2 },
                        layout: ObjectLayout::Standard,
                        tags: Some(SerializedTagSet::new(
                            "<Tagging><TagSet><Tag><Key>route</Key><Value>canary</Value></Tag></TagSet></Tagging>"
                                .to_string(),
                        )),
                        metadata_blob: None,
                        system_metadata_blob: None,
                        object_lock: ObjectLockState::default(),
                        encryption: committed_metadata_only_test_encryption(
                            1,
                            &bucket,
                            &key,
                            GenerationId::new(9).unwrap(),
                        ),
                    },
                    &[],
                )
                .unwrap();
                object_pg.refresh_metadata_command_state_digest().unwrap();
            }
        }
        let correct_subject = SharedStorageNode::load_object_read_auth_subject_from_object_pg(
            &pg, &bucket, &key, None,
        )
        .unwrap();
        let wrong_subject = SharedStorageNode::load_object_read_auth_subject_from_object_pg(
            &wrong_pg, &bucket, &key, None,
        )
        .unwrap();
        assert_eq!(
            wrong_subject.identity, correct_subject.identity,
            "equivalent wrong-PG state must make unguarded subject-bound reads succeed"
        );
        (bucket, key, correct_pg_id, wrong_pg_id, reserved_generation)
    };

    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..34)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let wrong_object_pg = ObjectMetadataPgId::new_for_test(PgId::new(wrong_pg_id));
    let correct_object_pg = ObjectMetadataPgId::new_for_test(PgId::new(correct_pg_id));
    let metadata_route = ObjectMutationMetadataNodeClient::open_put_object_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        correct_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let wrong_metadata_route = ObjectMutationMetadataNodeClient::open_put_object_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        wrong_object_pg,
        &bucket,
        &key,
    )
    .unwrap();

    let wrong_generation_route =
        ObjectGenerationMetadataNodeClient::open_object_generation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let reservation_error = wrong_generation_route
        .object_generation_reservation(&reservation_id)
        .unwrap_err();
    assert!(matches!(
        reservation_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let next_generation_error = wrong_generation_route
        .next_object_generation_id()
        .unwrap_err();
    assert!(matches!(
        next_generation_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let wrong_version_route = ObjectVersionMetadataNodeClient::open_object_version_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        wrong_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let version_error = wrong_version_route.next_object_version_id().unwrap_err();
    assert!(matches!(
        version_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let completion_version_error = wrong_version_route
        .next_completion_object_version_id()
        .unwrap_err();
    assert!(matches!(
        completion_version_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let correct_version_route =
        ObjectVersionMetadataNodeClient::open_object_version_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    assert_eq!(
        correct_version_route.next_object_version_id().unwrap(),
        VersionId::from_u64(1)
    );

    let correct_generation_route =
        ObjectGenerationMetadataNodeClient::open_object_generation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    assert_eq!(
        correct_generation_route
            .object_generation_reservation(&reservation_id)
            .unwrap(),
        reserved_generation
    );

    let correct_read_route = ObjectReadMetadataNodeClient::open_object_read_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        correct_object_pg,
        &bucket,
        &key,
        MetadataReadAuthorization::active(correct_object_pg.pg_id()),
    )
    .unwrap();
    let read_subject = correct_read_route
        .load_object_read_auth_subject(None)
        .unwrap();
    let wrong_read_route = ObjectReadMetadataNodeClient::open_object_read_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        wrong_object_pg,
        &bucket,
        &key,
        MetadataReadAuthorization::active(wrong_object_pg.pg_id()),
    )
    .unwrap();
    let read_subject_error = wrong_read_route
        .load_object_read_auth_subject(None)
        .unwrap_err();
    assert!(matches!(
        read_subject_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let read_snapshot_error = wrong_read_route
        .load_object_read_snapshot_for_subject(
            None,
            &read_subject.identity,
            ObjectReadSnapshotMode::StandardSegments,
        )
        .unwrap_err();
    assert!(matches!(
        read_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let metadata_stored = metadata_route
        .load_put_object_metadata_snapshot(None)
        .unwrap();
    let metadata_snapshot_error = wrong_metadata_route
        .load_put_object_metadata_snapshot(None)
        .unwrap_err();
    assert!(matches!(
        metadata_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let metadata_proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "wrong-object-pg-metadata-proof".to_string(),
        owner_token: "wrong-object-pg-metadata-owner".to_string(),
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: "put-object-metadata".to_string(),
        created_at: 10,
        lease_deadline: 20,
        target_context: Some(key.as_str().to_string()),
    };
    let mut delete_current_proof = metadata_proof.clone();
    delete_current_proof.operation_kind = "delete-current-object".to_string();
    let mut delete_specific_proof = metadata_proof.clone();
    delete_specific_proof.operation_kind = "delete-object-version".to_string();
    let mut marker_proof = metadata_proof.clone();
    marker_proof.operation_kind = "insert-delete-marker".to_string();
    let mut stream_proof = metadata_proof.clone();
    stream_proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let correct_delete_route = ObjectMutationMetadataNodeClient::open_object_delete_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        correct_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let wrong_delete_route = ObjectMutationMetadataNodeClient::open_object_delete_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        wrong_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let current_delete_snapshot = correct_delete_route
        .load_current_object_delete_snapshot()
        .unwrap();
    assert_eq!(
        current_delete_snapshot.stored.as_ref(),
        Some(&metadata_stored)
    );
    let current_delete_error = wrong_delete_route
        .load_current_object_delete_snapshot()
        .unwrap_err();
    assert!(matches!(
        current_delete_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let specific_delete_snapshot = correct_delete_route
        .load_specific_object_delete_snapshot(VersionId::Null)
        .unwrap();
    assert_eq!(
        specific_delete_snapshot.stored,
        current_delete_snapshot.stored
    );
    assert!(matches!(
        (
            specific_delete_snapshot.target.as_ref(),
            current_delete_snapshot.target.as_ref(),
        ),
        (
            Some(DeleteObjectVersionTarget::Live {
                generation_id: specific_generation,
                layout: specific_layout,
                ..
            }),
            Some(DeleteObjectVersionTarget::Live {
                generation_id: current_generation,
                layout: current_layout,
                ..
            }),
        ) if specific_generation == current_generation && specific_layout == current_layout
    ));
    let specific_delete_error = wrong_delete_route
        .load_specific_object_delete_snapshot(VersionId::Null)
        .unwrap_err();
    assert!(matches!(
        specific_delete_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let lifecycle_versions = correct_delete_route
        .list_object_versions_for_lifecycle()
        .unwrap();
    assert_eq!(lifecycle_versions, vec![metadata_stored.clone()]);
    let lifecycle_list_error = wrong_delete_route
        .list_object_versions_for_lifecycle()
        .unwrap_err();
    assert!(matches!(
        lifecycle_list_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let stream_request = CreateStreamUploadReq {
        session_id: crate::tests::stream_session_id("wrong-pg-stream"),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        encryption: metadata_only_test_encryption(),
    };
    let correct_stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            correct_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let wrong_stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            wrong_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    assert!(
        !correct_stream_creation_route
            .matching_stream_upload_exists(&stream_request, None)
            .unwrap(),
        "correctly routed absent stream session must be a positive request canary"
    );
    let stream_match_error = wrong_stream_creation_route
        .matching_stream_upload_exists(&stream_request, None)
        .unwrap_err();
    assert!(matches!(
        stream_match_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let stream_command_error = wrong_stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &stream_request,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::PutObject {
                expected_current: current_delete_snapshot.stored.as_ref(),
            },
            bucket_write_reservation: &stream_proof,
        })
        .unwrap_err();
    assert!(matches!(
        stream_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let multipart_request = CreateMultipartUploadReq {
        upload_id: crate::tests::multipart_upload_id("wrong-object-pg-multipart"),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let correct_multipart_creation_route =
        ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let wrong_multipart_creation_route =
        ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_object_pg,
            &bucket,
            &key,
        )
        .unwrap();
    assert_eq!(
        correct_multipart_creation_route
            .matching_multipart_upload_initiated_at(&multipart_request, None)
            .unwrap(),
        None,
        "correctly routed absent multipart upload must be a positive request canary"
    );
    let multipart_match_error = wrong_multipart_creation_route
        .matching_multipart_upload_initiated_at(&multipart_request, None)
        .unwrap_err();
    assert!(matches!(
        multipart_match_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let mut create_multipart_proof = metadata_proof.clone();
    create_multipart_proof.operation_kind =
        crate::metadata_command::CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let multipart_command_error = wrong_multipart_creation_route
        .build_create_multipart_upload_command(BuildCreateMultipartUploadCommandReq {
            request: &multipart_request,
            expected_current: current_delete_snapshot.stored.as_ref(),
            bucket_write_reservation: &create_multipart_proof,
        })
        .unwrap_err();
    match multipart_command_error {
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            detail,
            ..
        }) => {
            assert!(detail
                .as_str()
                .contains("multipart upload command build PG"));
            assert!(detail.as_str().contains("does not match object"));
        }
        other => panic!("wrong-PG multipart command build must fail placement: {other:?}"),
    }

    let delete_current_command_error = wrong_delete_route
        .build_delete_current_object_command(BuildDeleteCurrentObjectCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            expected_target: current_delete_snapshot.target.as_ref(),
            bucket_write_reservation: &delete_current_proof,
        })
        .unwrap_err();
    assert!(matches!(
        delete_current_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let delete_specific_command_error = wrong_delete_route
        .build_delete_specific_object_version_command(BuildDeleteSpecificObjectVersionCommandReq {
            version_id: VersionId::Null,
            expected_stored: specific_delete_snapshot.stored.as_ref(),
            expected_target: specific_delete_snapshot.target.as_ref(),
            expected_version_list: None,
            bucket_write_reservation: &delete_specific_proof,
        })
        .unwrap_err();
    assert!(matches!(
        delete_specific_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let owner = OwnerIdentity::from_principal("owner");
    let insert_delete_marker_command_error = wrong_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::from_u64(2),
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::Explicit(None),
            expected_stale_payload_source: None,
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        insert_delete_marker_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let mismatched_stale_payload_error = correct_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::from_u64(2),
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::Explicit(Some(
                ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
                    bucket: crate::tests::bucket_name("wrong-stale-payload-bucket"),
                    key: key.clone(),
                    generation_id: GenerationId::new(9).unwrap(),
                    created_at: 1_000,
                    segments: Vec::new(),
                }),
            )),
            expected_stale_payload_source: None,
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        mismatched_stale_payload_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build insert-delete-marker command",
        })
    ));

    let null_marker_without_snapshot_error = correct_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::Null,
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::Explicit(None),
            expected_stale_payload_source: None,
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        null_marker_without_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let numbered_marker_with_snapshot_error = correct_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::from_u64(2),
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::SnapshotCurrentNullLive {
                created_at: 10,
            },
            expected_stale_payload_source: current_delete_snapshot.stored.as_ref(),
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        numbered_marker_with_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let numbered_marker_with_source_error = correct_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::from_u64(2),
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::Explicit(None),
            expected_stale_payload_source: current_delete_snapshot.stored.as_ref(),
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        numbered_marker_with_source_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let mut versioned_stale_source = metadata_stored.clone();
    let StoredObject::Live(versioned_stale_record) = &mut versioned_stale_source else {
        panic!("seeded metadata object must be live");
    };
    versioned_stale_record.version_id = VersionId::from_u64(3);
    let null_marker_with_versioned_source_error = correct_delete_route
        .build_insert_delete_marker_command(BuildInsertDeleteMarkerCommandReq {
            expected_current: current_delete_snapshot.stored.as_ref(),
            version_id: VersionId::Null,
            owner: &owner,
            stale_payload: InsertDeleteMarkerStalePayload::SnapshotCurrentNullLive {
                created_at: 10,
            },
            expected_stale_payload_source: Some(&versioned_stale_source),
            bucket_write_reservation: &marker_proof,
        })
        .unwrap_err();
    assert!(matches!(
        null_marker_with_versioned_source_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let mut wrong_operation_proof = metadata_proof.clone();
    wrong_operation_proof.operation_kind = "delete-object-version".to_string();
    let mut wrong_target_proof = metadata_proof.clone();
    wrong_target_proof.target_context = Some("same-bucket-other-key".to_string());
    let mut wrong_epoch_proof = metadata_proof.clone();
    wrong_epoch_proof.cluster_epoch = ClusterEpoch::new(2).unwrap();
    for (mismatch, proof) in [
        ("operation", wrong_operation_proof),
        ("target", wrong_target_proof),
        ("epoch", wrong_epoch_proof),
    ] {
        let error = metadata_route
            .build_put_object_metadata_command(BuildPutObjectMetadataCommandReq {
                requested_version_id: None,
                expected_stored: &metadata_stored,
                version_id: VersionId::Null,
                mutation: PutObjectMetadataMutation::PutTags(SerializedTagSet::default()),
                bucket_write_reservation: &proof,
            })
            .unwrap_err();
        assert!(
            matches!(
                error,
                ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "build PUT object metadata command",
                })
            ),
            "same-bucket proof with mismatched {mismatch} must fail before RPC: {error:?}"
        );
    }

    let metadata_command_error = wrong_metadata_route
        .build_put_object_metadata_command(BuildPutObjectMetadataCommandReq {
            requested_version_id: None,
            expected_stored: &metadata_stored,
            version_id: VersionId::Null,
            mutation: PutObjectMetadataMutation::PutTags(SerializedTagSet::default()),
            bucket_write_reservation: &metadata_proof,
        })
        .unwrap_err();
    assert!(matches!(
        metadata_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let wrong_direct_put_route = DirectPutMetadataNodeClient::open_direct_put_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        wrong_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let snapshot_error = wrong_direct_put_route
        .load_direct_put_commit_snapshot(&reservation_id, reserved_generation)
        .unwrap_err();
    assert!(matches!(
        snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let correct_direct_put_route = DirectPutMetadataNodeClient::open_direct_put_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        correct_object_pg,
        &bucket,
        &key,
    )
    .unwrap();
    let snapshot = correct_direct_put_route
        .load_direct_put_commit_snapshot(&reservation_id, reserved_generation)
        .unwrap();
    let bucket_write_reservation = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "wrong-object-pg-proof".to_string(),
        owner_token: "wrong-object-pg-owner".to_string(),
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind:
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
                .to_string(),
        created_at: 10,
        lease_deadline: 20,
        target_context: Some(key.as_str().to_string()),
    };
    let direct_put_request = CommitDirectPutObjectReq {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_reservation_id: reservation_id.clone(),
        versioning: BucketVersioningState::Suspended,
        owner: OwnerIdentity {
            principal: "owner".to_string(),
            canonical_id: crate::CanonicalUserId::from_principal("owner"),
        },
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        generation_id: reserved_generation,
        size: 12,
        etag_crc64: 99,
        ec: EcShape { k: 4, m: 2 },
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
        segment_index: 0,
        segment_crc64: 99,
        segment_okh: [7; 16],
        segment_vid: GenerationId::new(10).unwrap(),
        data_pg_id: 0,
        bucket_write_reservation: bucket_write_reservation.clone(),
    };
    let command_error = wrong_direct_put_route
        .build_direct_put_commit_command(BuildDirectPutCommitCommandReq {
            shard_integrity: None,
            request: &direct_put_request,
            version_id: VersionId::Null,
            expected_snapshot: &snapshot,
            bucket_write_reservation: &bucket_write_reservation,
        })
        .unwrap_err();
    assert!(matches!(
        command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_stream_metadata_rejects_wrong_object_pg_before_node_access() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.default_ec_shape = EcShape { k: 1, m: 0 };
    config.pg_ids = vec![0, 1];
    config.pg_routes = vec![
        StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
        StorageNodePgRoute {
            pg_id: 1,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
    ];
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let node = server.test_storage_node();
    let (bucket, key, correct_pg_id) = (0..100)
        .map(|index| {
            let bucket = crate::tests::bucket_name(format!("stream-rpc-wrong-pg-bucket-{index}"));
            let key = crate::tests::object_key(format!("stream-rpc-wrong-pg-key-{index}"));
            let pg_id = node.pg_topology().object_pg_for(&bucket, &key);
            (bucket, key, pg_id)
        })
        .find(|(_, _, pg_id)| *pg_id < 2)
        .expect("two-PG topology must place a test object");
    let wrong_pg_id = if correct_pg_id == 0 { 1 } else { 0 };
    let session_id = crate::tests::stream_session_id("wrong-pg-stream");
    let create = CreateStreamUploadReq {
        session_id: session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        encryption: metadata_only_test_encryption(),
    };
    let mut current_proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    current_proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let mut renewed_proof = current_proof.clone();
    renewed_proof.lease_deadline += 1;
    let mut substituted_put_proof = renewed_proof.clone();
    substituted_put_proof.reservation_id = "wrong-pg-stream-substitute".to_string();
    let mut part_finalize_proof = current_proof.clone();
    part_finalize_proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND
            .to_string();
    let upload_id = crate::tests::multipart_upload_id("wrong-pg-stream-part-upload");
    let part_session_id = crate::tests::stream_session_id("wrong-pg-part");
    let new_part_session_id = crate::tests::stream_session_id("new-part");
    let multipart_create = CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let part_create = CreateStreamUploadReq {
        session_id: part_session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number: 1,
        },
        encryption: metadata_only_test_encryption(),
    };
    let mut reserved_generation = None;
    let _time = crate::clock::test_time_override_guard(1_000);
    for pg_id in [correct_pg_id, wrong_pg_id] {
        let pg = node.get_pg(pg_id).unwrap();
        let generation = PgMetadataStore::next_generation_id(&*pg, &bucket, &key).unwrap();
        let stream_create_command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::new(1).unwrap(),
                PgId::new(pg_id),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline_and_issuer(
                    create.clone(),
                    generation,
                    1_000,
                    Some(9_000),
                    current_proof.clone(),
                    pg.stream_allocation_issuer(config.node_id).unwrap(),
                ),
            )),
        );
        pg.apply_metadata_command(&stream_create_command).unwrap();
        PgMetadataStore::create_multipart_upload(&*pg, &multipart_create).unwrap();
        PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &part_session_id).unwrap();
        pg.test_create_stream_upload_on_node(&part_create, config.node_id)
            .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        if let Some(expected) = reserved_generation {
            assert_eq!(
                generation, expected,
                "equivalent wrong-PG state must make unguarded stream finalization succeed"
            );
        } else {
            reserved_generation = Some(generation);
        }
    }
    let multipart_upload =
        PgMetadataStore::get_multipart_upload(&*node.get_pg(correct_pg_id).unwrap(), &upload_id)
            .unwrap();
    drop(node);

    let _server_guard = spawn_test_storage_node_server(server);
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let rpc_requests_before = rpc_requests_started_for_test(&client);
    let correct_pg = ObjectMetadataPgId::new_for_test(PgId::new(correct_pg_id));
    let wrong_pg = ObjectMetadataPgId::new_for_test(PgId::new(wrong_pg_id));
    let new_part_create = CreateStreamUploadReq {
        session_id: new_part_session_id,
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number: 2,
        },
        encryption: metadata_only_test_encryption(),
    };
    let mut part_create_proof = current_proof.clone();
    part_create_proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let correct_stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            correct_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let wrong_stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            wrong_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let correct_stream_session_route =
        stream_upload_session_route(&client, correct_pg, &bucket, &key, &session_id);
    let wrong_stream_session_route =
        stream_upload_session_route(&client, wrong_pg, &bucket, &key, &session_id);
    let part_stream_session_route =
        stream_upload_session_route(&client, correct_pg, &bucket, &key, &part_session_id);
    let correct_put_finalization_route = client
        .open_stream_put_finalization_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            correct_pg,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap();
    let wrong_put_finalization_route = client
        .open_stream_put_finalization_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            wrong_pg,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap();
    let correct_part_finalization_route = client
        .open_stream_part_finalization_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            correct_pg,
            &bucket,
            &key,
            &upload_id,
            &part_session_id,
            1,
        )
        .unwrap();
    let wrong_part_finalization_route = client
        .open_stream_part_finalization_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            wrong_pg,
            &bucket,
            &key,
            &upload_id,
            &part_session_id,
            1,
        )
        .unwrap();
    let future_epoch = ClusterEpoch::new(client.cluster_epoch.get() + 1).unwrap();
    assert!(matches!(
        client
            .open_stream_upload_session_metadata_route(
                future_epoch,
                correct_pg,
                &bucket,
                &key,
                &session_id,
            )
            .err()
            .expect("future stream route epoch must fail before RPC"),
        ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
            operation_epoch,
            current_epoch,
            ..
        }) if operation_epoch == future_epoch && current_epoch == client.cluster_epoch
    ));
    assert!(matches!(
        client
            .open_stream_put_finalization_metadata_route(
                future_epoch,
                correct_pg,
                &bucket,
                &key,
                &session_id,
            )
            .err()
            .expect("future stream PUT finalization epoch must fail before RPC"),
        ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
            operation_epoch,
            current_epoch,
            ..
        }) if operation_epoch == future_epoch && current_epoch == client.cluster_epoch
    ));
    assert!(matches!(
        client
            .open_stream_part_finalization_metadata_route(
                future_epoch,
                correct_pg,
                &bucket,
                &key,
                &upload_id,
                &part_session_id,
                1,
            )
            .err()
            .expect("future stream part finalization epoch must fail before RPC"),
        ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
            operation_epoch,
            current_epoch,
            ..
        }) if operation_epoch == future_epoch && current_epoch == client.cluster_epoch
    ));
    let part_create_command = correct_stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &new_part_create,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::UploadPart {
                expected_upload: &multipart_upload,
            },
            bucket_write_reservation: &part_create_proof,
        })
        .unwrap();
    assert!(matches!(
        part_create_command.payload(),
        MetadataCommandPayload::CreateStreamUpload(command)
            if command.session.session_id == new_part_create.session_id
                && command.bucket_write_reservation == part_create_proof
    ));
    let wrong_part_create_error = wrong_stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &new_part_create,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::UploadPart {
                expected_upload: &multipart_upload,
            },
            bucket_write_reservation: &part_create_proof,
        })
        .unwrap_err();
    assert!(matches!(
        wrong_part_create_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let crossed_part_create_error = correct_stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &new_part_create,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::UploadPart {
                expected_upload: &multipart_upload,
            },
            bucket_write_reservation: &current_proof,
        })
        .unwrap_err();
    assert!(matches!(
        crossed_part_create_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build create stream upload command",
        })
    ));

    let session = correct_stream_session_route.load_session().unwrap();
    assert_eq!(session.session_id, session_id);
    assert_eq!(session.cleanup_after, Some(9_000));
    let wrong_session_error = wrong_stream_session_route.load_session().unwrap_err();
    assert!(matches!(
        wrong_session_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    assert!(correct_stream_session_route
        .load_segments()
        .unwrap()
        .is_empty());
    let wrong_segments_error = wrong_stream_session_route.load_segments().unwrap_err();
    assert!(matches!(
        wrong_segments_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let snapshot = correct_put_finalization_route.load_snapshot().unwrap();
    assert_eq!(snapshot.generation_id, reserved_generation.unwrap());
    let wrong_snapshot_error = wrong_put_finalization_route.load_snapshot().unwrap_err();
    assert!(matches!(
        wrong_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let effect_fence = crate::types::AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL);
    correct_stream_session_route
        .update_put_bucket_write_reservation(&current_proof, &renewed_proof, effect_fence)
        .unwrap();
    let wrong_update_error = wrong_stream_session_route
        .update_put_bucket_write_reservation(&current_proof, &renewed_proof, effect_fence)
        .unwrap_err();
    assert!(matches!(
        wrong_update_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let crossed_update_error = correct_stream_session_route
        .update_put_bucket_write_reservation(&part_create_proof, &part_create_proof, effect_fence)
        .unwrap_err();
    assert!(matches!(
        crossed_update_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "update stream upload bucket write reservation",
        })
    ));
    let part_target_update_error = part_stream_session_route
        .update_put_bucket_write_reservation(&renewed_proof, &renewed_proof, effect_fence)
        .unwrap_err();
    assert!(
        matches!(
            part_target_update_error,
            ObjectPgActionError::Store(StoreError::StorageRpc {
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ),
        "{part_target_update_error:?}"
    );
    let snapshot = correct_put_finalization_route.load_snapshot().unwrap();

    let commit = StreamPutCommitInput {
        versioning: BucketVersioningState::Suspended,
        version_id: VersionId::Null,
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        etag_crc64: 0,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        object_lock: ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
    };
    let correct_command = correct_put_finalization_route
        .build_commit_command(
            BuildStreamPutCommitCommandReq {
                total_size: 0,
                expected_snapshot: &snapshot,
                commit: &commit,
                bucket_write_reservation: &renewed_proof,
            },
            effect_fence,
        )
        .unwrap();
    assert!(matches!(
        correct_command.payload(),
        MetadataCommandPayload::CommitDirectPutObject(command)
            if command.matches_request(&bucket, &key, &session_id, snapshot.generation_id)
                && command.bucket_write_reservation == renewed_proof
    ));
    let wrong_command_error = wrong_put_finalization_route
        .build_commit_command(
            BuildStreamPutCommitCommandReq {
                total_size: 0,
                expected_snapshot: &snapshot,
                commit: &commit,
                bucket_write_reservation: &renewed_proof,
            },
            effect_fence,
        )
        .unwrap_err();
    assert!(matches!(
        wrong_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let crossed_put_proof_error = correct_put_finalization_route
        .build_commit_command(
            BuildStreamPutCommitCommandReq {
                total_size: 0,
                expected_snapshot: &snapshot,
                commit: &commit,
                bucket_write_reservation: &part_finalize_proof,
            },
            effect_fence,
        )
        .unwrap_err();
    assert!(matches!(
        crossed_put_proof_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build stream PUT commit command",
        })
    ));
    let substituted_put_proof_error = correct_put_finalization_route
        .build_commit_command(
            BuildStreamPutCommitCommandReq {
                total_size: 0,
                expected_snapshot: &snapshot,
                commit: &commit,
                bucket_write_reservation: &substituted_put_proof,
            },
            effect_fence,
        )
        .unwrap_err();
    assert!(matches!(
        substituted_put_proof_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));

    let append = PrepareStreamUploadSegmentAppendReq {
        session_id: session_id.clone(),
        segment_index: 0,
        size: 12,
        segment_crc64: 99,
        payload_crc64: 99,
    };
    // Send the portable deadline using the same wall clock as the server.
    drop(_time);
    let publication_fence = crate::tests::stream_preparation_fence(ClusterEpoch::INITIAL);
    let (target, _) = correct_stream_session_route
        .prepare_segment_append_with_expected_append_state(
            &append,
            Some(&crate::ExpectedStreamAppendState::PutObject {
                session: session.clone(),
                generation_id: snapshot.generation_id,
            }),
            publication_fence,
            PayloadPlacementInput::from_server_config(&config),
        )
        .unwrap();
    assert_eq!(target, StreamUploadTarget::PutObject);
    let mut crossed_append = append.clone();
    crossed_append.session_id = part_session_id.clone();
    assert!(matches!(
        correct_stream_session_route
            .prepare_segment_append_with_expected_append_state(
                &crossed_append,
                None,
                effect_fence,
                PayloadPlacementInput::from_server_config(&config)
            )
            .unwrap_err(),
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "prepare stream segment append",
        })
    ));
    let append_rpc_request = crate::storage_rpc::StorageRpcStreamSegmentAppendPrepareRequest {
        object: client.object_request(wrong_pg.pg_id(), &bucket, &key),
        request: append,
        expected_append_state: None,
        effect_deadline: publication_fence.deadline().map(|deadline| {
            crate::storage_rpc::StorageRpcAdmittedRouteEffectDeadline {
                authority_valid_until_ms: deadline.authority_valid_until_ms(),
                portable_wall_valid_until_ms: deadline.portable_wall_valid_until_ms(),
            }
        }),
    };
    let wrong_append_error = client
        .rpc_request(
            crate::storage_rpc::StorageRpcMessageKind::ObjectStreamSegmentAppendPrepare,
            crate::storage_rpc::encode_stream_segment_append_prepare_request(&append_rpc_request),
        )
        .unwrap_err();
    assert!(matches!(
        wrong_append_error,
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }
    ));

    let _time = crate::clock::test_time_override_guard(1_000);
    let part_snapshot = correct_part_finalization_route.load_snapshot().unwrap();
    assert_eq!(part_snapshot.auth_snapshot.upload.upload_id, upload_id);
    assert_eq!(
        part_snapshot.auth_snapshot.session.session_id,
        part_session_id
    );
    let wrong_part_snapshot_error = wrong_part_finalization_route.load_snapshot().unwrap_err();
    assert!(matches!(
        wrong_part_snapshot_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let part = MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 0,
        size: 0,
        payload_crc64: 0,
        etag: Vec::new(),
        etag_kind: EtagKind::Crc64,
        part_vid: part_snapshot.part_generation_id,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 1,
        checksum: None,

        published_segment_cutoff: None,
    };
    let correct_part_command = correct_part_finalization_route
        .build_commit_command(
            BuildStreamPartCommitCommandReq {
                expected_snapshot: &part_snapshot,
                part: &part,
                segments: &[],
                bucket_write_reservation: &part_finalize_proof,
            },
            effect_fence,
        )
        .unwrap();
    assert!(matches!(
        correct_part_command.payload(),
        MetadataCommandPayload::CommitStreamPart(commit)
            if commit.upload.upload_id == upload_id && commit.session_id == part_session_id
    ));
    let wrong_part_command_error = wrong_part_finalization_route
        .build_commit_command(
            BuildStreamPartCommitCommandReq {
                expected_snapshot: &part_snapshot,
                part: &part,
                segments: &[],
                bucket_write_reservation: &part_finalize_proof,
            },
            effect_fence,
        )
        .unwrap_err();
    assert!(matches!(
        wrong_part_command_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let crossed_part_proof_error = correct_part_finalization_route
        .build_commit_command(
            BuildStreamPartCommitCommandReq {
                expected_snapshot: &part_snapshot,
                part: &part,
                segments: &[],
                bucket_write_reservation: &current_proof,
            },
            effect_fence,
        )
        .unwrap_err();
    assert!(matches!(
        crossed_part_proof_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build stream part commit command",
        })
    ));
    assert_eq!(
        rpc_requests_started_for_test(&client) - rpc_requests_before,
        22,
        "route-local subject mismatches must not cross the storage RPC boundary"
    );
}

#[test]
fn unix_multipart_metadata_rejects_wrong_object_pg_before_node_access() {
    macro_rules! assert_object_payload_decode {
        ($result:expr) => {
            assert!(matches!(
                $result.unwrap_err(),
                ObjectPgActionError::Store(StoreError::StorageRpc {
                    failure: StorageRpcErrorCode::PayloadDecode,
                    ..
                })
            ));
        };
    }
    macro_rules! assert_bucket_payload_decode {
        ($result:expr) => {
            assert!(matches!(
                $result.unwrap_err(),
                BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                    failure: StorageRpcErrorCode::PayloadDecode,
                    ..
                })
            ));
        };
    }

    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes = vec![
        StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
        StorageNodePgRoute {
            pg_id: 1,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
    ];
    let node = SharedStorageNode::open_with_default_ec_shape(
        &config.data_dir,
        &config.pg_ids,
        config.default_ec_shape,
    )
    .unwrap();
    let (bucket, key, correct_pg_id) = (0..100)
        .map(|index| {
            let bucket =
                crate::tests::bucket_name(format!("multipart-rpc-wrong-pg-bucket-{index}"));
            let key = crate::tests::object_key(format!("multipart-rpc-wrong-pg-key-{index}"));
            let pg_id = node.pg_topology().object_pg_for(&bucket, &key);
            (bucket, key, pg_id)
        })
        .find(|(_, _, pg_id)| *pg_id < 2)
        .expect("two-PG topology must place a test object");
    let wrong_pg_id = if correct_pg_id == 0 { 1 } else { 0 };
    let upload_id = crate::tests::multipart_upload_id("wrong-pg-multipart");
    let owner = OwnerIdentity::from_principal("owner");
    let create = CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: owner.clone(),
        owner: owner.clone(),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let part = test_multipart_part_record(upload_id.clone(), 1);
    let _time = crate::clock::test_time_override_guard(1_000);
    let mut expected_upload = None;
    for pg_id in [correct_pg_id, wrong_pg_id] {
        let pg = node.get_pg(pg_id).unwrap();
        PgMetadataStore::create_multipart_upload(&*pg, &create).unwrap();
        PgMetadataStore::upsert_multipart_part(&*pg, &part).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        let upload = PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        if let Some(expected) = &expected_upload {
            assert_eq!(
                &upload, expected,
                "equivalent wrong-PG state must make unguarded multipart operations succeed"
            );
        } else {
            expected_upload = Some(upload);
        }
    }
    drop(_time);
    let topology = node.pg_topology().clone();
    drop(node);

    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..24)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let correct_pg = ObjectMetadataPgId::new_for_test(PgId::new(correct_pg_id));
    let wrong_pg = ObjectMetadataPgId::new_for_test(PgId::new(wrong_pg_id));
    let correct_multipart_lookup_route =
        ObjectMutationMetadataNodeClient::open_multipart_upload_lookup_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let wrong_multipart_lookup_route =
        ObjectMutationMetadataNodeClient::open_multipart_upload_lookup_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_pg,
            &bucket,
            &key,
        )
        .unwrap();

    let upload = correct_multipart_lookup_route
        .load_multipart_upload(&upload_id)
        .unwrap();
    assert_eq!(upload, expected_upload.unwrap());
    assert_bucket_payload_decode!(wrong_multipart_lookup_route.load_multipart_upload(&upload_id));

    assert_eq!(
        correct_multipart_lookup_route
            .load_in_progress_multipart_upload(&upload_id)
            .unwrap(),
        upload
    );
    assert_object_payload_decode!(
        wrong_multipart_lookup_route.load_in_progress_multipart_upload(&upload_id)
    );

    assert_eq!(
        correct_multipart_lookup_route
            .load_in_progress_multipart_upload_for_listing(&upload_id)
            .unwrap(),
        upload
    );
    assert_object_payload_decode!(
        wrong_multipart_lookup_route.load_in_progress_multipart_upload_for_listing(&upload_id)
    );

    let authorized_upload = AuthorizedMultipartUploadRecord::assume_authorized(upload.clone());
    let correct_authorized_upload_route =
        ObjectMutationMetadataNodeClient::open_authorized_multipart_upload_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_pg,
            &authorized_upload,
        )
        .unwrap();
    let wrong_authorized_upload_route =
        ObjectMutationMetadataNodeClient::open_authorized_multipart_upload_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_pg,
            &authorized_upload,
        )
        .unwrap();
    let snapshot = correct_authorized_upload_route
        .load_multipart_completion_snapshot(&[1])
        .unwrap();
    assert_eq!(
        snapshot.test_subject(),
        (
            &upload.bucket,
            &upload.key,
            &upload.upload_id,
            upload.object_generation_id,
        )
    );
    assert_eq!(snapshot.part_records, vec![part.clone()]);
    assert_eq!(
        snapshot.parts(),
        &[crate::MultipartCompletionPart {
            part_number: part.part_number,
            size: part.size,
            payload_crc64: part.payload_crc64,
            etag: part.etag.clone(),
            checksum: part.checksum.clone(),
        }]
    );
    assert_object_payload_decode!(
        wrong_authorized_upload_route.load_multipart_completion_snapshot(&[1])
    );

    correct_authorized_upload_route
        .load_multipart_completion_preflight()
        .unwrap();
    assert_object_payload_decode!(
        wrong_authorized_upload_route.load_multipart_completion_preflight()
    );

    let listed = correct_authorized_upload_route
        .list_multipart_parts(None, 10)
        .unwrap();
    assert_eq!(listed.response.parts, vec![part.clone()]);
    assert_eq!(listed.parts().len(), 1);
    assert_eq!(listed.parts()[0].part_number, part.part_number);
    assert_eq!(listed.parts()[0].size, part.size);
    assert_eq!(listed.parts()[0].etag, "\"0101010101010101\"");
    assert_object_payload_decode!(wrong_authorized_upload_route.list_multipart_parts(None, 10));

    assert!(matches!(
        correct_multipart_lookup_route
            .lookup_multipart_upload_management(&upload_id)
            .unwrap(),
        MultipartUploadManagementLookup::InProgress(current) if *current == upload
    ));
    assert_object_payload_decode!(
        wrong_multipart_lookup_route.lookup_multipart_upload_management(&upload_id)
    );

    let correct_multipart_completion_route =
        ObjectMutationMetadataNodeClient::open_multipart_completion_mutation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_pg,
            &bucket,
            &key,
        )
        .unwrap();
    let wrong_multipart_completion_route =
        ObjectMutationMetadataNodeClient::open_multipart_completion_mutation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_pg,
            &bucket,
            &key,
        )
        .unwrap();

    assert!(correct_multipart_completion_route
        .load_stale_payload_source()
        .unwrap()
        .is_none());
    assert_object_payload_decode!(wrong_multipart_completion_route.load_stale_payload_source());

    let correct_multipart_abort_route =
        ObjectMutationMetadataNodeClient::open_multipart_abort_mutation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            correct_pg,
            &bucket,
            &key,
            &upload_id,
        )
        .unwrap();
    let wrong_multipart_abort_route =
        ObjectMutationMetadataNodeClient::open_multipart_abort_mutation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            wrong_pg,
            &bucket,
            &key,
            &upload_id,
        )
        .unwrap();
    let cleanup = correct_multipart_abort_route
        .load_cleanup()
        .unwrap()
        .expect("in-progress upload has abort cleanup");
    assert_eq!(cleanup.upload, upload);
    assert_object_payload_decode!(wrong_multipart_abort_route.load_cleanup());

    let encryption_subject = crate::ObjectEncryptionSubject::standard_object(
        1,
        &bucket,
        &key,
        upload.object_generation_id,
        &upload.encryption,
    );
    let terminal_encryption = upload
        .encryption
        .bind_committed_object_ciphertexts(
            &encryption_subject,
            [0x51; crate::OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0xA2; crate::OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; crate::OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .unwrap();
    let complete_request = CompleteMultipartCommitRequest {
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        completion_fingerprint: crate::MultipartCompletionFingerprint::from_bytes([0x61; 32]),
        versioning: BucketVersioningState::Disabled,
        owner,
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id: upload.object_generation_id,
        size: part.size,
        etag_crc64: [9; 8],
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption: terminal_encryption,
        expected_stale_payload_source: snapshot.stale_payload_source.clone(),
        expected_current_object_identity: snapshot.current_object_identity,
        conditional_completion: false,
        part_records: snapshot.part_records,
        selected_streaming_segments: snapshot.selected_streaming_segments,
        expected_cleanup: snapshot.cleanup,
    };
    let expected_object_parts = crate::node_client::complete_multipart_expected_object_parts(
        &complete_request,
        VersionId::Null,
        &topology,
    );
    let mut complete_proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    complete_proof.operation_kind =
        COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let mut abort_proof = complete_proof.clone();
    abort_proof.operation_kind = ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let complete_command = correct_multipart_completion_route
        .build_complete_multipart_object_command(BuildCompleteMultipartObjectCommandReq {
            request: &complete_request,
            version_id: VersionId::Null,
            expected_object_parts: &expected_object_parts,
            bucket_write_reservation: &complete_proof,
        })
        .unwrap();
    assert!(matches!(
        complete_command.payload(),
        MetadataCommandPayload::CommitMultipartObject(commit)
            if commit.upload_id == upload_id
    ));
    assert_object_payload_decode!(wrong_multipart_completion_route
        .build_complete_multipart_object_command(BuildCompleteMultipartObjectCommandReq {
            request: &complete_request,
            version_id: VersionId::Null,
            expected_object_parts: &expected_object_parts,
            bucket_write_reservation: &complete_proof,
        },));
    let mut crossed_target_proof = complete_proof.clone();
    crossed_target_proof.target_context = Some("crossed-completion-key".to_string());
    let mut crossed_epoch_proof = complete_proof.clone();
    crossed_epoch_proof.cluster_epoch = ClusterEpoch::new(2).unwrap();
    for crossed_proof in [&abort_proof, &crossed_target_proof, &crossed_epoch_proof] {
        assert!(matches!(
            correct_multipart_completion_route.build_complete_multipart_object_command(
                BuildCompleteMultipartObjectCommandReq {
                    request: &complete_request,
                    version_id: VersionId::Null,
                    expected_object_parts: &expected_object_parts,
                    bucket_write_reservation: crossed_proof,
                },
            ),
            Err(ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "build complete multipart object command",
                }
            ))
        ));
    }
    let mut crossed_request = complete_request.clone();
    crossed_request.key = crate::tests::object_key("crossed-completion-request-key");
    assert!(matches!(
        correct_multipart_completion_route.build_complete_multipart_object_command(
            BuildCompleteMultipartObjectCommandReq {
                request: &crossed_request,
                version_id: VersionId::Null,
                expected_object_parts: &expected_object_parts,
                bucket_write_reservation: &complete_proof,
            },
        ),
        Err(ObjectPgActionError::Store(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "build complete multipart object command",
            }
        ))
    ));

    let abort_command = correct_multipart_abort_route
        .build_abort_multipart_upload_command(
            BuildAbortMultipartUploadCommandReq {
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        )
        .unwrap()
        .expect("in-progress upload produces abort command");
    assert!(matches!(
        abort_command.payload(),
        MetadataCommandPayload::AbortMultipartUpload(abort)
            if abort.upload_id == upload_id
    ));
    assert_object_payload_decode!(wrong_multipart_abort_route
        .build_abort_multipart_upload_command(
            BuildAbortMultipartUploadCommandReq {
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL)
        ));
    let mut crossed_abort_target_proof = abort_proof.clone();
    crossed_abort_target_proof.target_context = Some("crossed-abort-key".to_string());
    let mut crossed_abort_epoch_proof = abort_proof.clone();
    crossed_abort_epoch_proof.cluster_epoch = ClusterEpoch::new(2).unwrap();
    for crossed_proof in [
        &complete_proof,
        &crossed_abort_target_proof,
        &crossed_abort_epoch_proof,
    ] {
        assert!(matches!(
            correct_multipart_abort_route.build_abort_multipart_upload_command(
                BuildAbortMultipartUploadCommandReq {
                    expected_cleanup: Some(&cleanup),
                    bucket_write_reservation: crossed_proof,
                },
                AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            ),
            Err(ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "build abort multipart upload command",
                }
            ))
        ));
    }
    let mut crossed_abort_cleanup = cleanup.clone();
    crossed_abort_cleanup.upload.key = crate::tests::object_key("crossed-abort-cleanup-key");
    assert!(matches!(
        correct_multipart_abort_route.build_abort_multipart_upload_command(
            BuildAbortMultipartUploadCommandReq {
                expected_cleanup: Some(&crossed_abort_cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        ),
        Err(ObjectPgActionError::Store(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "build abort multipart upload command",
            }
        ))
    ));

    let authorized_abort =
        crate::types::AuthorizedMultipartUploadAbort::assume_authorized(upload.clone());
    correct_multipart_abort_route
        .build_authorized_abort_multipart_upload_command(
            BuildAuthorizedAbortMultipartUploadCommandReq {
                authorized_upload: &authorized_abort,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        )
        .unwrap()
        .expect("authorized in-progress upload produces abort command");
    assert_object_payload_decode!(wrong_multipart_abort_route
        .build_authorized_abort_multipart_upload_command(
            BuildAuthorizedAbortMultipartUploadCommandReq {
                authorized_upload: &authorized_abort,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        ));
    assert!(matches!(
        correct_multipart_abort_route.build_authorized_abort_multipart_upload_command(
            BuildAuthorizedAbortMultipartUploadCommandReq {
                authorized_upload: &authorized_abort,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &complete_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        ),
        Err(ObjectPgActionError::Store(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "build authorized abort multipart upload command",
            }
        ))
    ));
    let mut crossed_authorized_record = authorized_abort.record().clone();
    crossed_authorized_record.upload_id = crate::tests::multipart_upload_id("crossed-authorized");
    let crossed_authorized_upload =
        crate::types::AuthorizedMultipartUploadAbort::assume_authorized(crossed_authorized_record);
    assert!(matches!(
        correct_multipart_abort_route.build_authorized_abort_multipart_upload_command(
            BuildAuthorizedAbortMultipartUploadCommandReq {
                authorized_upload: &crossed_authorized_upload,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &abort_proof,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
        ),
        Err(ObjectPgActionError::Store(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "build authorized abort multipart upload command",
            }
        ))
    ));

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn installed_unix_object_scan_routes_reject_misplaced_durable_rows_as_payload_decode() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes.push(StorageNodePgRoute {
        pg_id: 1,
        cluster_epoch: ClusterEpoch::INITIAL,
        state: crate::types::PgState::Active,
        primary_node_id: config.node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: vec![config.node_id],
    });
    let pg_topology = Arc::new(PgTopology::new(&config.pg_ids).unwrap());
    let bucket = crate::tests::bucket_name("misplaced-unix-listing-row-bucket");
    let key = (0..10_000)
        .map(|index| crate::tests::object_key(format!("misplaced-unix-listing-row-{index}")))
        .find(|key| pg_topology.object_pg_for(&bucket, key) == 1)
        .expect("test must find a key placed on the foreign scan PG");
    let upload_id = crate::tests::multipart_upload_id("misplaced-unix-listing-upload");
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let wrong_pg = node.get_pg(0).unwrap();
        PgMetadataStore::put_object_with_segments(
            &*wrong_pg,
            &PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::new(10).unwrap(),
                size: 0,
                etag: ObjectEtag::single_part(0),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: committed_metadata_only_test_encryption(
                    1,
                    &bucket,
                    &key,
                    GenerationId::new(10).unwrap(),
                ),
            },
            &[],
        )
        .unwrap();
        PgMetadataStore::create_multipart_upload(
            &*wrong_pg,
            &CreateMultipartUploadReq {
                upload_id: upload_id.clone(),
                bucket: bucket.clone(),
                key,
                tags: None,
                metadata_blob: SerializedMetadataBlob::default(),
                system_metadata_blob: SerializedSystemMetadataBlob::default(),
                initiator: OwnerIdentity::from_principal("owner"),
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                object_lock: ObjectLockState::default(),
                checksum: None,
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        PgMetadataStore::set_upload_state(&*wrong_pg, &upload_id, UploadState::Aborting).unwrap();
        wrong_pg.refresh_metadata_command_state_digest().unwrap();
    }

    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..4)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        config.node_id,
        config.cluster_epoch,
        config.socket_path.clone(),
    )
    .with_pg_topology(pg_topology);
    let route = client
        .open_object_listing_metadata_route(
            config.cluster_epoch,
            ObjectMetadataScanPgId::new_for_test(PgId::new(0)),
            MetadataReadAuthorization::active(PgId::new(0)),
        )
        .unwrap();

    let Err(object_error) = route.list_objects_page(&ListObjectsReq {
        bucket: bucket.clone(),
        prefix: None,
        start_after: None,
        start_at: None,
        max_keys: 1,
    }) else {
        panic!("misplaced object listing row must fail over installed Unix RPC");
    };
    let Err(version_error) = route.list_object_versions_page(&ListObjectVersionsReq {
        bucket: bucket.clone(),
        prefix: None,
        key_marker: None,
        version_id_marker: None,
        start_at: None,
        max_keys: 1,
    }) else {
        panic!("misplaced version listing row must fail over installed Unix RPC");
    };
    let Err(upload_error) = route.list_multipart_uploads_page(&ListMultipartUploadsReq {
        bucket,
        prefix: None,
        page_start: None,
        max_uploads: 1,
    }) else {
        panic!("misplaced upload listing row must fail over installed Unix RPC");
    };

    let aborting_error = client
        .open_object_mutation_scan_metadata_route(
            config.cluster_epoch,
            ObjectMetadataScanPgId::new_for_test(PgId::new(0)),
        )
        .unwrap()
        .list_aborting_multipart_upload_bucket_witnesses()
        .expect_err("misplaced aborting upload witness must fail over installed Unix RPC");

    for error in [object_error, version_error, upload_error] {
        assert!(matches!(
            error,
            BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ));
    }
    assert!(matches!(
        aborting_error,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_read_metadata_client_loads_subject_and_snapshot() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("object-read-rpc-bucket");
    let key = crate::tests::object_key("object-read-rpc-key");
    let generation_id = GenerationId::new(9).unwrap();
    let segment_vid = GenerationId::new(10).unwrap();
    let encryption = committed_metadata_only_test_encryption(1, &bucket, &key, generation_id);
    let ec = EcShape { k: 4, m: 2 };
    let (segment_crc64, shard_integrity) =
        crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
            ec,
            encryption.segment_stored_size(12).unwrap(),
        );
    let segment = ObjectSegmentRecord {
        shard_integrity: Some(shard_integrity),
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: VersionId::Null,
        segment_index: 0,
        size: 12,
        segment_crc64,
        segment_okh: [3; 16],
        segment_vid,
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: ec.k,
        ec_m: ec.m,
    };
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        PgMetadataStore::put_object_with_segments(
            &*pg,
            &PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id,
                size: 12,
                etag: ObjectEtag::single_part(99),
                ec,
                layout: ObjectLayout::Standard,
                tags: Some(SerializedTagSet::new(
                    "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>"
                        .to_string(),
                )),
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption,
            },
            std::slice::from_ref(&segment),
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..2)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );

    let read_route = ObjectReadMetadataNodeClient::open_object_read_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
        MetadataReadAuthorization::active(PgId::new(0)),
    )
    .unwrap();
    let subject = read_route.load_object_read_auth_subject(None).unwrap();
    assert_eq!(subject.stored.bucket(), &bucket);
    assert_eq!(subject.stored.key(), &key);

    let snapshot = read_route
        .load_object_read_snapshot_for_subject(
            None,
            &subject.identity,
            ObjectReadSnapshotMode::StandardSegments,
        )
        .unwrap();
    assert_eq!(snapshot.stored, subject.stored);
    assert_eq!(snapshot.object_segments.len(), 1);
    assert_eq!(snapshot.object_segments[0].object_record(), Some(&segment));
    assert!(snapshot.multipart_parts.is_empty());
    assert!(snapshot.multipart_part_segments.is_empty());

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_mutation_metadata_client_loads_snapshots_and_builds_commands() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_routes[0].acting_set = (7..13).map(NodeId::new).collect();
    let bucket = crate::tests::bucket_name("object-mutation-rpc-bucket");
    let key = crate::tests::object_key("object-mutation-rpc-key");
    let listed_stream_request = CreateStreamUploadReq {
        session_id: crate::tests::stream_session_id("mut-rpc-listed"),
        bucket: bucket.clone(),
        key: crate::tests::object_key("object-mutation-listed-stream-key"),
        target: StreamUploadTarget::PutObject,
        encryption: metadata_only_test_encryption(),
    };
    let generation_id = GenerationId::new(19).unwrap();
    let reclaim_generation_id = GenerationId::new(21).unwrap();
    let segment = ObjectSegmentRecord {
        shard_integrity: None,
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: VersionId::Null,
        segment_index: 0,
        size: 12,
        segment_crc64: 100,
        segment_okh: [4; 16],
        segment_vid: GenerationId::new(20).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
    };
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        PgMetadataStore::put_object_with_segments(
            &*pg,
            &PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id,
                size: 12,
                etag: ObjectEtag::single_part(100),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: metadata_only_test_encryption(),
            },
            std::slice::from_ref(&segment),
        )
        .unwrap();
        PgMetadataStore::create_stream_upload(&*pg, &listed_stream_request).unwrap();
        pg.put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id: reclaim_generation_id,
            created_at: 12,
            segments: vec![ObjectSegmentsReclaimSegmentRecord {
                segment_index: segment.segment_index,
                segment_okh: segment.segment_okh,
                segment_vid: segment.segment_vid,
                data_pg_id: segment.data_pg_id,
                placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                ec: EcShape {
                    k: segment.ec_k,
                    m: segment.ec_m,
                },
            }],
        })
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..18)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));
    let proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "reservation-id".to_string(),
        owner_token: "owner-token".to_string(),
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: "object-mutation-test".to_string(),
        created_at: 1,
        lease_deadline: 20,
        target_context: Some(key.as_str().to_string()),
    };
    let mut metadata_proof = proof.clone();
    metadata_proof.operation_kind = "put-object-metadata".to_string();
    let mut delete_current_proof = proof.clone();
    delete_current_proof.operation_kind = "delete-current-object".to_string();
    let mut stream_proof = proof.clone();
    stream_proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();
    let mut upload_part_stream_proof = proof.clone();
    upload_part_stream_proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();

    let metadata_route = ObjectMutationMetadataNodeClient::open_put_object_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    let stored = metadata_route
        .load_put_object_metadata_snapshot(None)
        .unwrap();
    let delete_route = ObjectMutationMetadataNodeClient::open_object_delete_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    assert_eq!(stored.bucket(), &bucket);
    assert_eq!(stored.key(), &key);

    let put_command = metadata_route
        .build_put_object_metadata_command(BuildPutObjectMetadataCommandReq {
            requested_version_id: None,
            expected_stored: &stored,
            version_id: VersionId::Null,
            mutation: PutObjectMetadataMutation::PutTags(SerializedTagSet::default()),
            bucket_write_reservation: &metadata_proof,
        })
        .unwrap();
    assert!(matches!(
        put_command.payload(),
        MetadataCommandPayload::PutObjectMetadata(update)
            if update.object.bucket == bucket && update.object.key == key
    ));

    let current = delete_route.load_current_object_delete_snapshot().unwrap();
    assert_eq!(current.stored.as_ref(), Some(&stored));
    let mutation_scan_route =
        object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)));
    let stream_uploads = mutation_scan_route
        .list_stream_uploads_for_bucket_page(&bucket, None, 10)
        .unwrap();
    assert!(stream_uploads.uploads.iter().any(|upload| upload.session_id
        == listed_stream_request.session_id
        && upload.bucket == listed_stream_request.bucket
        && upload.key == listed_stream_request.key));
    let reclaim_root = mutation_scan_route
        .get_bucket_payload_reclaim_root(&bucket)
        .unwrap()
        .expect("seeded reclaim root should exist");
    assert_eq!(reclaim_root.bucket, bucket);
    assert_eq!(reclaim_root.key, key);
    assert_eq!(reclaim_root.generation_id, reclaim_generation_id);
    let pg_reclaim_root = mutation_scan_route
        .get_payload_reclaim_root()
        .unwrap()
        .expect("seeded PG reclaim root should exist");
    assert_eq!(pg_reclaim_root, reclaim_root);
    let reclaim_route =
        ObjectMutationMetadataNodeClient::open_object_payload_reclaim_metadata_route(
            &client,
            ClusterEpoch::new(1).unwrap(),
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            reclaim_generation_id,
        )
        .unwrap();
    let object_reclaim = reclaim_route
        .load_payload()
        .unwrap()
        .expect("seeded object reclaim should exist");
    assert!(matches!(
        &object_reclaim,
        ObjectPayloadReclaimCommand::Segments(reclaim)
            if reclaim.bucket == bucket
                && reclaim.key == key
                && reclaim.generation_id == reclaim_generation_id
    ));
    let claim = reclaim_route
        .acquire_claim(
            AcquireObjectPayloadReclaimClaimReq {
                reclaim_kind: object_reclaim.kind(),
                bucket_incarnation_generation: 1,
                claim_id: "object-reclaim-claim",
                owner_token: "object-reclaim-owner",
                claimed_at: 100,
                lease_deadline: Some(1_000),
                now: 100,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
        )
        .unwrap()
        .expect("seeded object reclaim claim should be acquired");
    assert_eq!(claim.bucket, bucket);
    assert_eq!(claim.key, key);
    assert_eq!(claim.generation_id, reclaim_generation_id);
    let loaded_claim = mutation_scan_route
        .object_payload_reclaim_claim()
        .unwrap()
        .expect("seeded object reclaim claim should load");
    assert_eq!(loaded_claim, claim);
    retained_object_mutation_route(
        &client,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .release_object_payload_reclaim_claim(&claim)
    .unwrap();
    assert!(object_payload_reclaim_route(
        &client,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
        reclaim_generation_id,
    )
    .exists()
    .unwrap());
    assert!(!object_payload_reclaim_route(
        &client,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
        GenerationId::new(22).unwrap(),
    )
    .exists()
    .unwrap());
    let delete_command = delete_route
        .build_delete_current_object_command(BuildDeleteCurrentObjectCommandReq {
            expected_current: current.stored.as_ref(),
            expected_target: current.target.as_ref(),
            bucket_write_reservation: &delete_current_proof,
        })
        .unwrap()
        .expect("live current object should build delete command");
    assert!(matches!(
        delete_command.payload(),
        MetadataCommandPayload::DeleteObjectVersion(delete)
            if delete.bucket == bucket && delete.key == key
    ));

    let stream_request = CreateStreamUploadReq {
        session_id: crate::tests::stream_session_id("mut-stream-rpc"),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        encryption: metadata_only_test_encryption(),
    };
    let stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            ClusterEpoch::new(1).unwrap(),
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
        )
        .unwrap();
    assert!(!stream_creation_route
        .matching_stream_upload_exists(&stream_request, None)
        .unwrap());
    let stream_command = stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &stream_request,
            cleanup_after: Some(12_345),
            precondition: CreateStreamUploadPrecondition::PutObject {
                expected_current: Some(&stored),
            },
            bucket_write_reservation: &stream_proof,
        })
        .unwrap();
    let MetadataCommandPayload::CreateStreamUpload(stream_create) = stream_command.payload() else {
        panic!("expected create stream upload command");
    };
    assert_eq!(stream_create.session.bucket, bucket);
    assert_eq!(stream_create.session.key, key);
    assert_eq!(stream_create.cleanup_after, Some(12_345));
    assert_eq!(stream_create.bucket_write_reservation, stream_proof);
    client
        .validate_stream_upload_match_response(true, Some(stream_create.as_ref()))
        .unwrap();
    let err = client
        .validate_stream_upload_match_response(true, None)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream upload match response",
            ..
        })
    ));

    let mut bad_stream_payload = stream_command.payload().clone();
    let MetadataCommandPayload::CreateStreamUpload(bad_stream_create) = &mut bad_stream_payload
    else {
        panic!("expected create stream upload command");
    };
    bad_stream_create.session.key = crate::tests::object_key("wrong-stream-key");
    let bad_stream_command = MetadataCommandEnvelope::new(stream_command.id(), bad_stream_payload);
    let err = client
        .validate_create_stream_upload_command_response(
            &bad_stream_command,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            ClusterEpoch::new(1).unwrap(),
            &BuildCreateStreamUploadCommandReq {
                effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
                placement: PayloadPlacementInput::from_server_config(&config),
                request: &stream_request,
                cleanup_after: Some(12_345),
                precondition: CreateStreamUploadPrecondition::PutObject {
                    expected_current: Some(&stored),
                },
                bucket_write_reservation: &stream_proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream upload command build response",
            ..
        })
    ));

    for cross_issuer in [false, true] {
        let mut bad_cleanup_payload = stream_command.payload().clone();
        let MetadataCommandPayload::CreateStreamUpload(bad_cleanup_create) =
            &mut bad_cleanup_payload
        else {
            panic!("expected create stream upload command");
        };
        if cross_issuer {
            bad_cleanup_create.allocation_issuer.node_id =
                NodeId::new(bad_cleanup_create.allocation_issuer.node_id.as_u32() + 1);
        } else {
            bad_cleanup_create.cleanup_after = Some(12_346);
        }
        let bad_cleanup_command =
            MetadataCommandEnvelope::new(stream_command.id(), bad_cleanup_payload);
        let err = client
            .validate_create_stream_upload_command_response(
                &bad_cleanup_command,
                ObjectMetadataPgId::new_for_test(PgId::new(0)),
                ClusterEpoch::new(1).unwrap(),
                &BuildCreateStreamUploadCommandReq {
                    effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
                    placement: PayloadPlacementInput::from_server_config(&config),
                    request: &stream_request,
                    cleanup_after: Some(12_345),
                    precondition: CreateStreamUploadPrecondition::PutObject {
                        expected_current: Some(&stored),
                    },
                    bucket_write_reservation: &stream_proof,
                },
            )
            .unwrap_err();
        assert!(matches!(
            err,
            ObjectPgActionError::Store(StoreError::StorageRpc {
                operation: "validate stream upload command build response",
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ));
    }

    let missing_upload_id = crate::tests::multipart_upload_id("mut-stream-rpc-missing-upload");
    let missing_upload = test_multipart_upload_record(
        bucket.clone(),
        key.clone(),
        missing_upload_id.clone(),
        UploadState::InProgress,
    );
    let missing_upload_part_stream_request = CreateStreamUploadReq {
        session_id: crate::tests::stream_session_id("mut-rpc-miss"),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::UploadPart {
            upload_id: missing_upload_id.clone(),
            part_number: 1,
        },
        encryption: metadata_only_test_encryption(),
    };
    let err = stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &missing_upload_part_stream_request,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::UploadPart {
                expected_upload: &missing_upload,
            },
            bucket_write_reservation: &upload_part_stream_proof,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Metadata(MetadataError::NoSuchUpload { upload_id })
            if upload_id == missing_upload_id.as_str()
    ));

    let multipart_request = CreateMultipartUploadReq {
        upload_id: crate::tests::multipart_upload_id("object-mutation-mpu-rpc"),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let mut multipart_proof = proof.clone();
    multipart_proof.operation_kind =
        crate::metadata_command::CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let multipart_creation_route =
        ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
        )
        .unwrap();
    assert_eq!(
        multipart_creation_route
            .matching_multipart_upload_initiated_at(&multipart_request, None)
            .unwrap(),
        None
    );
    let multipart_command = multipart_creation_route
        .build_create_multipart_upload_command(BuildCreateMultipartUploadCommandReq {
            request: &multipart_request,
            expected_current: Some(&stored),
            bucket_write_reservation: &multipart_proof,
        })
        .unwrap();
    let MetadataCommandPayload::CreateMultipartUpload(multipart_create) =
        multipart_command.payload()
    else {
        panic!("expected create multipart upload command");
    };
    assert_eq!(multipart_create.upload().bucket, bucket);
    assert_eq!(multipart_create.upload().key, key);
    assert_eq!(
        multipart_create.bucket_write_reservation(),
        &multipart_proof
    );
    client
        .validate_multipart_upload_match_response(
            Some(multipart_create.upload().initiated_at),
            Some(multipart_create.as_ref()),
        )
        .unwrap();
    let err = client
        .validate_multipart_upload_match_response(
            Some(multipart_create.upload().initiated_at),
            None,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart upload match response",
            ..
        })
    ));
    let err = client
        .validate_multipart_upload_match_response(
            Some(multipart_create.upload().initiated_at + 1),
            Some(multipart_create.as_ref()),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart upload match response",
            ..
        })
    ));

    let mut bad_multipart_payload = multipart_command.payload().clone();
    let MetadataCommandPayload::CreateMultipartUpload(bad_multipart_create) =
        &mut bad_multipart_payload
    else {
        panic!("expected create multipart upload command");
    };
    bad_multipart_create.upload_mut_for_test().owner = OwnerIdentity::from_principal("other-owner");
    let bad_multipart_command =
        MetadataCommandEnvelope::new(multipart_command.id(), bad_multipart_payload);
    let err = client
        .validate_create_multipart_upload_command_response(
            &bad_multipart_command,
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            &BuildCreateMultipartUploadCommandReq {
                request: &multipart_request,
                expected_current: Some(&stored),
                bucket_write_reservation: &multipart_proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart upload command build response",
            ..
        })
    ));

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_mutation_client_rejects_stale_upload_part_stream_command_epoch() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let stale_epoch = ClusterEpoch::new(config.cluster_epoch.get() + 1).unwrap();
    let client =
        UnixStorageNodeClient::new(NodeId::new(7), stale_epoch, config.socket_path.clone());
    let bucket = crate::tests::bucket_name("stale-upload-part-rpc-bucket");
    let key = crate::tests::object_key("stale-upload-part-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("stale-upload-part-rpc-upload");
    let upload = test_multipart_upload_record(
        bucket.clone(),
        key.clone(),
        upload_id.clone(),
        UploadState::InProgress,
    );
    let request = CreateStreamUploadReq {
        session_id: crate::tests::stream_session_id("stale-part-rpc"),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::UploadPart {
            upload_id,
            part_number: 1,
        },
        encryption: metadata_only_test_encryption(),
    };
    let mut proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    proof.cluster_epoch = stale_epoch;
    proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.to_string();

    let stream_creation_route = client
        .open_stream_upload_creation_metadata_route(
            stale_epoch,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
        )
        .unwrap();
    let err = stream_creation_route
        .build_create_stream_upload_command(BuildCreateStreamUploadCommandReq {
            effect_fence: AdmittedRouteEffectFence::unbounded(stale_epoch),
            placement: PayloadPlacementInput::from_server_config(&config),
            request: &request,
            cleanup_after: None,
            precondition: CreateStreamUploadPrecondition::UploadPart {
                expected_upload: &upload,
            },
            bucket_write_reservation: &proof,
        })
        .unwrap_err();

    assert!(
        matches!(
            err,
            ObjectPgActionError::Store(StoreError::StorageRpc {
                operation: "object stream upload command build",
                failure: StorageRpcErrorCode::StaleShardLocation,
                ref detail,
                ..
            }) if detail.as_str().contains(&format!("request route epoch {stale_epoch}"))
                && detail.as_str().contains(&format!("storage-node epoch {}", config.cluster_epoch))
        ),
        "stale UploadPart stream command-build RPC should fail route validation, got {err:?}"
    );
    server_thread.join().unwrap();
}

#[test]
fn unix_stream_uploads_list_requires_pg_primary() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_routes[0].primary_node_id = NodeId::new(8);
    config.pg_routes[0].acting_set = vec![NodeId::new(7), NodeId::new(8)];
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..2)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));

    let bucket = crate::tests::bucket_name("stream-upload-list-primary");
    let scan_route =
        object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)));
    let err = scan_route
        .list_stream_uploads_for_bucket_page(&bucket, None, 1)
        .unwrap_err();

    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "object stream uploads list",
            failure: StorageRpcErrorCode::NonActingSetAccess,
            ..
        })
    ));
    let err = scan_route
        .list_all_stream_uploads_page(None, 1)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "object stream uploads PG list",
            failure: StorageRpcErrorCode::NonActingSetAccess,
            ..
        })
    ));
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_stream_uploads_list_rejects_wrong_pg_rows() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes = vec![
        StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
        StorageNodePgRoute {
            pg_id: 1,
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            state: crate::types::PgState::Active,
            primary_node_id: NodeId::new(7),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![NodeId::new(7)],
        },
    ];
    let (bucket, wrong_pg_id) = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let topology = node.pg_topology();
        let bucket = crate::tests::bucket_name("stream-upload-list-wrong-pg");
        let key = (0..100)
            .map(|index| crate::tests::object_key(format!("key-{index}")))
            .find(|key| topology.object_pg_for(&bucket, key) == 1)
            .expect("two-PG topology must place a test object on PG 1");
        let wrong_pg_id = 0;
        let session_id = crate::SessionId::try_from("ef".repeat(16)).unwrap();
        let wrong_pg = node.get_pg(wrong_pg_id).unwrap();
        crate::PgMetadataStore::create_stream_upload(
            &*wrong_pg,
            &crate::CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: crate::StreamUploadTarget::PutObject,
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        wrong_pg.refresh_metadata_command_state_digest().unwrap();
        (bucket, wrong_pg_id)
    };
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..2)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));

    let scan_route = object_mutation_scan_route(
        &client,
        ObjectMetadataScanPgId::new_for_test(PgId::new(wrong_pg_id)),
    );
    let err = scan_route
        .list_stream_uploads_for_bucket_page(&bucket, None, 10)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "object stream uploads list",
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    let err = scan_route
        .list_all_stream_uploads_page(None, 10)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "object stream uploads PG list",
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_payload_reclaim_exists_requires_pg_primary() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_routes[0].primary_node_id = NodeId::new(8);
    config.pg_routes[0].acting_set = vec![NodeId::new(7), NodeId::new(8)];
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let bucket = crate::tests::bucket_name("reclaim-primary-rpc-bucket");
    let key = crate::tests::object_key("reclaim-primary-rpc-key");

    let err = object_payload_reclaim_route(
        &client,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
        GenerationId::new(1).unwrap(),
    )
    .exists()
    .unwrap_err();

    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "object payload reclaim exists",
            ..
        })
    ));
    server_thread.join().unwrap();
}

#[test]
fn unix_bucket_payload_reclaim_root_requires_pg_primary() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_routes[0].primary_node_id = NodeId::new(8);
    config.pg_routes[0].acting_set = vec![NodeId::new(7), NodeId::new(8)];
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));
    let bucket = crate::tests::bucket_name("bucket-reclaim-primary-rpc-bucket");

    let err =
        object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)))
            .get_bucket_payload_reclaim_root(&bucket)
            .unwrap_err();

    assert!(matches!(
        err,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            operation: "object bucket payload reclaim root",
            ..
        })
    ));
    server_thread.join().unwrap();
}

#[test]
fn unix_reclaim_discovery_rotates_across_client_reconnections() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("discovery-rpc-bucket");
    let roots = ["a", "z"].map(|key| crate::types::PayloadReclaimRoot {
        bucket: bucket.clone(),
        key: crate::tests::object_key(key),
        generation_id: GenerationId::new(3).unwrap(),
    });
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        // Metadata-only discovery fixtures; no payload is claimed or deleted.
        for root in &roots {
            PgMetadataStore::put_object_segments_reclaim(
                &*pg,
                &ObjectSegmentsReclaimRecord {
                    bucket: root.bucket.clone(),
                    key: root.key.clone(),
                    generation_id: root.generation_id,
                    created_at: 1,
                    segments: Vec::new(),
                },
            )
            .unwrap();
        }
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    // Each frame uses a new connection and a newly constructed scoped route.
    // Neither can reset the owning PG's discovery hint.
    for index in [0, 1, 0, 1] {
        let server = Arc::clone(&server);
        let serving = thread::spawn(move || server.accept_one().unwrap());
        let client = UnixStorageNodeClient::new(
            config.node_id,
            config.cluster_epoch,
            config.socket_path.clone(),
        )
        .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));
        assert_eq!(
            object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)))
                .get_payload_reclaim_root()
                .unwrap(),
            Some(roots[index].clone()),
        );
        drop(client);
        serving.join().unwrap();
    }
}

#[test]
fn unix_object_payload_reclaim_root_requires_pg_primary() {
    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_routes[0].primary_node_id = NodeId::new(8);
    config.pg_routes[0].acting_set = vec![NodeId::new(7), NodeId::new(8)];
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));

    let err =
        object_mutation_scan_route(&client, ObjectMetadataScanPgId::new_for_test(PgId::new(0)))
            .get_payload_reclaim_root()
            .unwrap_err();

    assert!(matches!(
        err,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            operation: "object payload reclaim root",
            ..
        })
    ));
    server_thread.join().unwrap();
}

#[test]
fn unix_object_payload_reclaim_route_rejects_crossed_kind_before_claim_mutation() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("object-reclaim-kind-rpc-bucket");
    let key = crate::tests::object_key("object-reclaim-kind-rpc-key");
    let generation_id = GenerationId::new(91).unwrap();
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::put_object_segments_reclaim(
            &*pg,
            &ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 12,
                segments: Vec::new(),
            },
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..3)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        config.node_id,
        config.cluster_epoch,
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));
    let route = ObjectMutationMetadataNodeClient::open_object_payload_reclaim_metadata_route(
        &client,
        config.cluster_epoch,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
        generation_id,
    )
    .unwrap();
    let crossed = route
        .acquire_claim(
            AcquireObjectPayloadReclaimClaimReq {
                reclaim_kind: ObjectPayloadReclaimKind::Multipart,
                bucket_incarnation_generation: 1,
                claim_id: "object-reclaim-kind-claim",
                owner_token: "object-reclaim-kind-owner",
                claimed_at: 100,
                lease_deadline: Some(1_000),
                now: 100,
            },
            AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
        )
        .unwrap_err();
    assert!(matches!(
        crossed,
        BucketSnapshotLoadError::Store(StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        })
    ));
    assert!(object_mutation_scan_route(
        &client,
        ObjectMetadataScanPgId::new_for_test(PgId::new(0)),
    )
    .object_payload_reclaim_claim()
    .unwrap()
    .is_none());

    let claim = route
        .acquire_claim(
            AcquireObjectPayloadReclaimClaimReq {
                reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
                bucket_incarnation_generation: 1,
                claim_id: "object-reclaim-kind-claim",
                owner_token: "object-reclaim-kind-owner",
                claimed_at: 100,
                lease_deadline: Some(1_000),
                now: 100,
            },
            AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
        )
        .unwrap()
        .expect("matching routed reclaim must be claimable");
    assert_eq!(claim.bucket, bucket);
    assert_eq!(claim.key, key);
    assert_eq!(claim.generation_id, generation_id);
    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_payload_reclaim_roles_reject_equivalent_wrong_pg_state() {
    macro_rules! assert_object_payload_decode {
        ($result:expr) => {
            assert!(matches!(
                $result.unwrap_err(),
                ObjectPgActionError::Store(StoreError::StorageRpc {
                    failure: StorageRpcErrorCode::PayloadDecode,
                    ..
                })
            ));
        };
    }
    macro_rules! assert_bucket_payload_decode {
        ($result:expr) => {
            assert!(matches!(
                $result.unwrap_err(),
                BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                    failure: StorageRpcErrorCode::PayloadDecode,
                    ..
                })
            ));
        };
    }

    let tmp = test_util::tempdir();
    let mut config = test_config(&tmp);
    config.pg_ids = vec![0, 1];
    config.pg_routes.push(StorageNodePgRoute {
        pg_id: 1,
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        state: crate::types::PgState::Active,
        primary_node_id: NodeId::new(7),
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: vec![NodeId::new(7)],
    });
    let bucket = crate::tests::bucket_name("object-reclaim-role-rpc-bucket");
    let generation_id = GenerationId::new(91).unwrap();
    let (key, correct_raw_pg, wrong_raw_pg, correct_claim, wrong_claim) = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let key = (0..100)
            .map(|index| crate::tests::object_key(format!("reclaim-key-{index}")))
            .find(|key| node.pg_topology().object_pg_for(&bucket, key) == 1)
            .expect("two-PG topology must place a test object on PG 1");
        let correct_raw_pg = 1;
        let wrong_raw_pg = 0;
        let reclaim = ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 12,
            segments: Vec::new(),
        };
        let mut claims = Vec::new();
        for raw_pg_id in [correct_raw_pg, wrong_raw_pg] {
            let pg = node.get_pg(raw_pg_id).unwrap();
            PgMetadataStore::put_object_segments_reclaim(&*pg, &reclaim).unwrap();
            claims.push(
                PgMetadataStore::acquire_object_payload_reclaim_claim(
                    &*pg,
                    &bucket,
                    1,
                    &key,
                    generation_id,
                    ObjectPayloadReclaimKind::ObjectSegments,
                    "object-reclaim-role-claim",
                    "object-reclaim-role-owner",
                    ClusterEpoch::new(1).unwrap(),
                    AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
                    100,
                    Some(1_000),
                    100,
                )
                .unwrap()
                .expect("seeded reclaim must be claimable on either PG"),
            );
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        (
            key,
            correct_raw_pg,
            wrong_raw_pg,
            claims.remove(0),
            claims.remove(0),
        )
    };
    let correct_pg = ObjectMetadataPgId::new_for_test(PgId::new(correct_raw_pg));
    let wrong_pg = ObjectMetadataPgId::new_for_test(PgId::new(wrong_raw_pg));
    let correct_scan_pg = ObjectMetadataScanPgId::new_for_test(PgId::new(correct_raw_pg));
    let wrong_scan_pg = ObjectMetadataScanPgId::new_for_test(PgId::new(wrong_raw_pg));

    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let server_threads: Vec<_> = (0..18)
        .map(|_| {
            let server = Arc::clone(&server);
            thread::spawn(move || server.accept_one().unwrap())
        })
        .collect();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    )
    .with_pg_topology(Arc::new(PgTopology::new(&config.pg_ids).unwrap()));

    assert!(
        object_payload_reclaim_route(&client, correct_pg, &bucket, &key, generation_id,)
            .exists()
            .unwrap()
    );
    assert_object_payload_decode!(object_payload_reclaim_route(
        &client,
        wrong_pg,
        &bucket,
        &key,
        generation_id,
    )
    .exists());

    let reclaim_route =
        ObjectMutationMetadataNodeClient::open_object_payload_reclaim_metadata_route(
            &client,
            ClusterEpoch::new(1).unwrap(),
            correct_pg,
            &bucket,
            &key,
            generation_id,
        )
        .unwrap();
    let reclaim = reclaim_route
        .load_payload()
        .unwrap()
        .expect("correctly routed reclaim must load");
    assert_eq!(reclaim.kind(), ObjectPayloadReclaimKind::ObjectSegments);
    let wrong_reclaim_route =
        ObjectMutationMetadataNodeClient::open_object_payload_reclaim_metadata_route(
            &client,
            ClusterEpoch::new(1).unwrap(),
            wrong_pg,
            &bucket,
            &key,
            generation_id,
        )
        .unwrap();
    assert_bucket_payload_decode!(wrong_reclaim_route.load_payload());

    let acquired = reclaim_route
        .acquire_claim(
            AcquireObjectPayloadReclaimClaimReq {
                reclaim_kind: reclaim.kind(),
                bucket_incarnation_generation: 1,
                claim_id: "object-reclaim-role-claim",
                owner_token: "object-reclaim-role-owner",
                claimed_at: 100,
                lease_deadline: Some(1_000),
                now: 100,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
        )
        .unwrap()
        .expect("correctly routed reclaim claim must load idempotently");
    assert_eq!(acquired, correct_claim);
    assert_bucket_payload_decode!(wrong_reclaim_route.acquire_claim(
        AcquireObjectPayloadReclaimClaimReq {
            reclaim_kind: reclaim.kind(),
            bucket_incarnation_generation: 1,
            claim_id: "object-reclaim-role-claim",
            owner_token: "object-reclaim-role-owner",
            claimed_at: 100,
            lease_deadline: Some(1_000),
            now: 100,
        },
        AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap())
    ));

    let correct_scan_route = object_mutation_scan_route(&client, correct_scan_pg);
    let wrong_scan_route = object_mutation_scan_route(&client, wrong_scan_pg);
    let bucket_root = correct_scan_route
        .get_bucket_payload_reclaim_root(&bucket)
        .unwrap()
        .expect("correct scan PG must return its reclaim root");
    assert_eq!(bucket_root.key, key);
    assert_bucket_payload_decode!(wrong_scan_route.get_bucket_payload_reclaim_root(&bucket));

    let pg_root = correct_scan_route
        .get_payload_reclaim_root()
        .unwrap()
        .expect("correct scan PG must return its reclaim root");
    assert_eq!(pg_root.key, key);
    assert_bucket_payload_decode!(wrong_scan_route.get_payload_reclaim_root());

    let loaded_claim = correct_scan_route
        .object_payload_reclaim_claim()
        .unwrap()
        .expect("correct scan PG must return its reclaim claim");
    assert_eq!(loaded_claim, correct_claim);
    assert_bucket_payload_decode!(wrong_scan_route.object_payload_reclaim_claim());

    let reclaim_command_route =
        ObjectMutationMetadataNodeClient::open_object_payload_reclaim_metadata_route(
            &client,
            ClusterEpoch::new(1).unwrap(),
            correct_pg,
            &bucket,
            &key,
            generation_id,
        )
        .unwrap();
    let command = reclaim_command_route
        .build_delete_object_payload_reclaim_command(
            BuildDeleteObjectPayloadReclaimCommandReq {
                payload: &reclaim,
                claim: &correct_claim,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
        )
        .unwrap();
    assert!(matches!(
        command.payload(),
        MetadataCommandPayload::DeleteObjectPayloadReclaim(delete)
            if delete.matches_request(&bucket, &key, generation_id)
                && delete.payload == reclaim
                && delete.reclaim_claim == ObjectPayloadReclaimClaimProof::from(&correct_claim)
    ));

    assert_object_payload_decode!(
        wrong_reclaim_route.build_delete_object_payload_reclaim_command(
            BuildDeleteObjectPayloadReclaimCommandReq {
                payload: &reclaim,
                claim: &wrong_claim,
            },
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
        )
    );

    assert_bucket_payload_decode!(
        retained_object_mutation_route(&client, wrong_pg, &bucket, &key)
            .release_object_payload_reclaim_claim(&wrong_claim)
    );
    assert_bucket_payload_decode!(wrong_scan_route.object_payload_reclaim_claim());

    retained_object_mutation_route(&client, correct_pg, &bucket, &key)
        .release_object_payload_reclaim_claim(&correct_claim)
        .unwrap();
    assert!(correct_scan_route
        .object_payload_reclaim_claim()
        .unwrap()
        .is_none());

    for thread in server_threads {
        thread.join().unwrap();
    }
}

#[test]
fn unix_object_mutation_client_rejects_malformed_multipart_read_responses() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("multipart-read-rpc-bucket");
    let key = crate::tests::object_key("multipart-read-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("multipart-read-rpc-upload");
    let upload = test_multipart_upload_record(
        bucket.clone(),
        key.clone(),
        upload_id.clone(),
        UploadState::InProgress,
    );
    let authorized_upload = AuthorizedMultipartUploadRecord::assume_authorized(upload.clone());
    let part = test_multipart_part_record(upload_id.clone(), 1);

    client
        .validate_multipart_upload_response(
            &upload,
            &bucket,
            &key,
            &upload_id,
            Some(UploadState::InProgress),
            "validate in-progress multipart upload load response",
        )
        .unwrap();
    let mut wrong_upload = upload.clone();
    wrong_upload.key = crate::tests::object_key("wrong-multipart-read-key");
    let err = client
        .validate_multipart_upload_response(
            &wrong_upload,
            &bucket,
            &key,
            &upload_id,
            Some(UploadState::InProgress),
            "validate in-progress multipart upload load response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate in-progress multipart upload load response",
            ..
        })
    ));

    let snapshot = MultipartCompletionSnapshot::from_storage(
        crate::types::MultipartCompletionSubject::new(
            crate::tests::bucket_name("malformed-completion-snapshot-bucket"),
            crate::tests::object_key("malformed-completion-snapshot-key"),
            part.upload_id.clone(),
            GenerationId::new(12).unwrap(),
        ),
        None,
        Some(crate::MultipartObjectIdentity::DeleteMarker {
            version_id: VersionId::from_u64(3),
            write_sequence: 11,
        }),
        None,
        vec![part.clone()],
        Vec::new(),
        CompleteMultipartCommitCleanup::default(),
    );
    assert_eq!(snapshot.existing_etag(), None);
    assert_eq!(snapshot.parts()[0].part_number, part.part_number);
    assert_eq!(snapshot.parts()[0].payload_crc64, part.payload_crc64);
    let snapshot_debug = format!("{snapshot:?}");
    assert!(!snapshot_debug.contains("generation_id"));
    assert!(!snapshot_debug.contains("current_object_identity"));
    assert!(!snapshot_debug.contains("stale_payload_source"));
    assert!(!snapshot_debug.contains("part_records"));
    assert!(!snapshot_debug.contains("selected_streaming_segments"));
    assert!(!snapshot_debug.contains("cleanup"));
    client
        .validate_multipart_completion_snapshot_response(&snapshot, &authorized_upload, &[1])
        .unwrap();
    let mut bad_snapshot = snapshot.clone();
    bad_snapshot.cleanup.omitted_parts.push(part.clone());
    let err = client
        .validate_multipart_completion_snapshot_response(&bad_snapshot, &authorized_upload, &[1])
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart completion snapshot response",
            ..
        })
    ));

    let listed = ListedMultipartParts::from_storage(
        upload.clone(),
        crate::types::ListPartsResp {
            parts: vec![part.clone()],
            is_truncated: false,
            next_part_number_marker: Some(1),
        },
    )
    .unwrap();
    assert_eq!(listed.parts().len(), 1);
    assert_eq!(listed.parts()[0].part_number, 1);
    assert_eq!(listed.parts()[0].etag, "\"0101010101010101\"");
    let listed_debug = format!("{listed:?}");
    assert!(!listed_debug.contains(upload_id.as_str()));
    assert!(!listed_debug.contains("placement_cluster_epoch"));

    let mut malformed_part = part.clone();
    malformed_part.etag.pop();
    assert_eq!(
        ListedMultipartParts::from_storage(
            upload.clone(),
            crate::types::ListPartsResp {
                parts: vec![malformed_part],
                is_truncated: false,
                next_part_number_marker: Some(1),
            },
        )
        .unwrap_err(),
        "etag must be exactly 8 bytes"
    );
    client
        .validate_listed_multipart_parts_response(&listed, &authorized_upload, None, 1)
        .unwrap();
    let mut bad_listed = listed.clone();
    bad_listed.response.parts[0].upload_id =
        crate::tests::multipart_upload_id("wrong-listed-upload");
    let err = client
        .validate_listed_multipart_parts_response(&bad_listed, &authorized_upload, None, 1)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let mut bad_listed = listed.clone();
    bad_listed.response.parts = vec![
        test_multipart_part_record(upload_id.clone(), 2),
        test_multipart_part_record(upload_id.clone(), 1),
    ];
    let err = client
        .validate_listed_multipart_parts_response(&bad_listed, &authorized_upload, None, 2)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let err = client
        .validate_listed_multipart_parts_response(&listed, &authorized_upload, Some(1), 1)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let mut bad_listed = listed.clone();
    bad_listed.response.next_part_number_marker = Some(2);
    let err = client
        .validate_listed_multipart_parts_response(&bad_listed, &authorized_upload, None, 1)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let mut bad_listed = listed.clone();
    bad_listed.response.is_truncated = true;
    bad_listed.response.next_part_number_marker = Some(2);
    let err = client
        .validate_listed_multipart_parts_response(&bad_listed, &authorized_upload, None, 1)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let mut truncated_listed = listed.clone();
    truncated_listed.response.is_truncated = true;
    client
        .validate_listed_multipart_parts_response(&truncated_listed, &authorized_upload, None, 1)
        .unwrap();
    let mut missing_marker_listed = listed.clone();
    missing_marker_listed.response.next_part_number_marker = None;
    let err = client
        .validate_listed_multipart_parts_response(
            &missing_marker_listed,
            &authorized_upload,
            None,
            1,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let zero_page_listed = ListedMultipartParts::from_storage(
        upload.clone(),
        crate::types::ListPartsResp {
            parts: Vec::new(),
            is_truncated: false,
            next_part_number_marker: Some(0),
        },
    )
    .unwrap();
    client
        .validate_listed_multipart_parts_response(&zero_page_listed, &authorized_upload, None, 0)
        .unwrap();
    client
        .validate_listed_multipart_parts_response(&zero_page_listed, &authorized_upload, Some(7), 1)
        .unwrap();
    client
        .validate_listed_multipart_parts_response(&zero_page_listed, &authorized_upload, Some(7), 0)
        .unwrap();
    let mut bad_zero_page_listed = zero_page_listed.clone();
    bad_zero_page_listed.response.is_truncated = true;
    let err = client
        .validate_listed_multipart_parts_response(
            &bad_zero_page_listed,
            &authorized_upload,
            None,
            0,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));
    let mut bad_zero_page_listed = zero_page_listed.clone();
    bad_zero_page_listed.response.next_part_number_marker = Some(1);
    let err = client
        .validate_listed_multipart_parts_response(
            &bad_zero_page_listed,
            &authorized_upload,
            None,
            0,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart parts list response",
            ..
        })
    ));

    client
        .validate_multipart_management_lookup_response(
            &MultipartUploadManagementLookup::InProgress(Box::new(upload.clone())),
            &bucket,
            &key,
            &upload_id,
        )
        .unwrap();
    let err = client
        .validate_multipart_management_lookup_response(
            &MultipartUploadManagementLookup::Replay(Box::new(
                crate::types::MultipartCompletionReplay {
                    upload_id,
                    bucket,
                    key: crate::tests::object_key("wrong-completed-key"),
                    fingerprint: crate::MultipartCompletionFingerprint::from_bytes([0x66; 32]),
                    version_id: VersionId::Null,
                    etag: ObjectEtag::MultipartComposite {
                        crc64: [0; 8],
                        parts: std::num::NonZeroU32::new(1).unwrap(),
                    },
                    size: 1,
                    last_modified: 2,
                    tags: None,
                    system_metadata_blob: None,
                    encryption: metadata_only_test_encryption(),
                },
            )),
            &upload.bucket,
            &upload.key,
            &upload.upload_id,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate multipart management lookup response",
            ..
        })
    ));
}

#[test]
fn unix_object_mutation_client_loads_multipart_upload_over_rpc() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("multipart-upload-load-rpc-bucket");
    let key = crate::tests::object_key("multipart-upload-load-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("multipart-upload-load-rpc-upload");
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        let create = CreateMultipartUploadReq {
            upload_id: upload_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            tags: None,
            metadata_blob: SerializedMetadataBlob::default(),
            system_metadata_blob: SerializedSystemMetadataBlob::default(),
            initiator: OwnerIdentity::from_principal("owner"),
            owner: OwnerIdentity::from_principal("owner"),
            acl_grants: AclGrants::default(),
            public_read: false,
            object_lock: ObjectLockState::default(),
            checksum: None,
            encryption: metadata_only_test_encryption(),
        };
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: "reservation-1".to_string(),
            owner_token: "owner-token".to_string(),
            cluster_epoch: ClusterEpoch::new(1).unwrap(),
            bucket_execution_generation: 1,
            bucket_incarnation_generation: 1,
            operation_kind: "create-multipart-upload".to_string(),
            created_at: 123,
            lease_deadline: 200,
            target_context: Some(key.as_str().to_string()),
        };
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::new(1).unwrap(),
                PgId::new(0),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                    create,
                    GenerationId::new(1).unwrap(),
                    None,
                    123,
                    proof,
                ),
            )),
        );
        pg.apply_metadata_command_and_record(7, &command).unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );

    let route = ObjectMutationMetadataNodeClient::open_multipart_upload_lookup_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    let upload = route.load_in_progress_multipart_upload(&upload_id).unwrap();
    assert_eq!(upload.bucket, bucket);
    assert_eq!(upload.key, key);
    assert_eq!(upload.upload_id, upload_id);
    assert_eq!(upload.state, UploadState::InProgress);
    server_thread.join().unwrap();
}

#[test]
fn unix_multipart_creation_match_accepts_ordered_command_for_provisional_id() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("ordered-multipart-match-rpc-bucket");
    let key = crate::tests::object_key("ordered-multipart-match-rpc-key");
    let upload_id_key = crate::MultipartUploadIdKey::from_bytes([0x5a; 32]);
    let provisional_upload_id = upload_id_key.issue(&bucket, &key, "owner").unwrap();
    let ordered_upload_id = upload_id_key.with_listing_position(
        &bucket,
        &key,
        &provisional_upload_id,
        ClusterEpoch::INITIAL.get(),
        1,
    );
    let request = CreateMultipartUploadReq {
        upload_id: provisional_upload_id,
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let mut ordered_request = request.clone();
    ordered_request.upload_id = ordered_upload_id;
    let expected_command =
        CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
            ordered_request,
            GenerationId::new(1).unwrap(),
            None,
            123,
            BucketWriteReservationProof {
                bucket: bucket.clone(),
                reservation_id: "reservation-1".to_string(),
                owner_token: "owner-token".to_string(),
                cluster_epoch: ClusterEpoch::INITIAL,
                bucket_execution_generation: 1,
                bucket_incarnation_generation: 1,
                operation_kind:
                    crate::metadata_command::CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND
                        .to_string(),
                created_at: 100,
                lease_deadline: 200,
                target_context: Some(key.as_str().to_string()),
            },
        );
    {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(0),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CreateMultipartUpload(Box::new(expected_command.clone())),
        );
        pg.apply_metadata_command_and_record(7, &command).unwrap();
    }
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::INITIAL,
        config.socket_path.clone(),
    );
    let route = ObjectMutationMetadataNodeClient::open_multipart_upload_creation_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();

    assert_eq!(
        route
            .matching_multipart_upload_initiated_at(&request, Some(&expected_command))
            .unwrap(),
        Some(123)
    );
    server_thread.join().unwrap();
}

#[test]
fn unix_direct_put_metadata_client_loads_commit_snapshot() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("direct-put-snapshot-rpc-bucket");
    let key = crate::tests::object_key("direct-put-snapshot-rpc-key");
    let reservation_id = crate::tests::stream_session_id("dp-snap-rpc");
    let reserved_generation = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        let generation =
            PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &reservation_id)
                .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        generation
    };
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );

    let route = DirectPutMetadataNodeClient::open_direct_put_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    let snapshot = route
        .load_direct_put_commit_snapshot(&reservation_id, reserved_generation)
        .unwrap();
    assert_eq!(snapshot.auth_snapshot.existing_etag, None);
    assert_eq!(snapshot.current, None);
    server_thread.join().unwrap();
}

#[test]
fn unix_direct_put_metadata_client_builds_commit_command() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("direct-put-build-rpc-bucket");
    let key = crate::tests::object_key("direct-put-build-rpc-key");
    let reservation_id = crate::tests::stream_session_id("dp-build-rpc");
    let reserved_generation = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        let generation =
            PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &reservation_id)
                .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        generation
    };
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
    let _stderr_guard = server.suppress_metadata_command_lock_wait_stderr();
    let server_thread = {
        let server = Arc::clone(&server);
        thread::spawn(move || server.accept_one().unwrap())
    };
    let build_server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path.clone(),
    );
    let proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "reservation-1".to_string(),
        owner_token: "owner-token".to_string(),
        cluster_epoch: ClusterEpoch::new(1).unwrap(),
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind:
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
                .to_string(),
        created_at: 123,
        lease_deadline: 200,
        target_context: Some(key.as_str().to_string()),
    };
    let encryption = metadata_only_test_encryption();
    let ec = EcShape { k: 4, m: 2 };
    let (segment_crc64, shard_integrity) =
        crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
            ec,
            encryption.segment_stored_size(12).unwrap(),
        );
    let request = CommitDirectPutObjectReq {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_reservation_id: reservation_id.clone(),
        versioning: BucketVersioningState::Suspended,
        owner: OwnerIdentity {
            principal: "owner".to_string(),
            canonical_id: crate::CanonicalUserId::from_principal("owner"),
        },
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        generation_id: reserved_generation,
        size: 12,
        etag_crc64: 99,
        ec,
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        object_lock: crate::ObjectLockState::default(),
        encryption,
        segment_index: 0,
        segment_crc64,
        segment_okh: [7; 16],
        segment_vid: GenerationId::new(10).unwrap(),
        data_pg_id: 0,
        bucket_write_reservation: proof.clone(),
    };
    let route = DirectPutMetadataNodeClient::open_direct_put_metadata_route(
        &client,
        ClusterEpoch::INITIAL,
        ObjectMetadataPgId::new_for_test(PgId::new(0)),
        &bucket,
        &key,
    )
    .unwrap();
    let snapshot = route
        .load_direct_put_commit_snapshot(&reservation_id, reserved_generation)
        .unwrap();

    let command = route
        .build_direct_put_commit_command_until(
            BuildDirectPutCommitCommandReq {
                shard_integrity: Some(&shard_integrity),
                request: &request,
                version_id: VersionId::Null,
                expected_snapshot: &snapshot,
                bucket_write_reservation: &proof,
            },
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();

    assert_eq!(command.id().pg_id(), PgId::new(0));
    let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
        panic!("expected direct PUT commit command");
    };
    assert!(commit.matches_request(&bucket, &key, &reservation_id, reserved_generation));
    assert_eq!(commit.bucket_write_reservation, proof);

    let mut crossed_request = request.clone();
    crossed_request.key = crate::tests::object_key("direct-put-crossed-route-key");
    let crossed_error = route
        .build_direct_put_commit_command(BuildDirectPutCommitCommandReq {
            shard_integrity: Some(&shard_integrity),
            request: &crossed_request,
            version_id: VersionId::Null,
            expected_snapshot: &snapshot,
            bucket_write_reservation: &proof,
        })
        .unwrap_err();
    assert!(matches!(
        crossed_error,
        ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "build direct PUT commit command",
        })
    ));

    let mut crossed_operation_proof = proof.clone();
    crossed_operation_proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND.to_string();
    let mut crossed_target_proof = proof.clone();
    crossed_target_proof.target_context = Some("direct-put-crossed-proof-key".to_string());
    let mut crossed_epoch_proof = proof.clone();
    crossed_epoch_proof.cluster_epoch = ClusterEpoch::new(2).unwrap();
    for (case, crossed_proof) in [
        ("operation", crossed_operation_proof),
        ("target", crossed_target_proof),
        ("epoch", crossed_epoch_proof),
    ] {
        let mut crossed_proof_request = request.clone();
        crossed_proof_request.bucket_write_reservation = crossed_proof.clone();
        let crossed_error = route
            .build_direct_put_commit_command(BuildDirectPutCommitCommandReq {
                shard_integrity: None,
                request: &crossed_proof_request,
                version_id: VersionId::Null,
                expected_snapshot: &snapshot,
                bucket_write_reservation: &crossed_proof,
            })
            .unwrap_err();
        assert!(
            matches!(
                crossed_error,
                ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "build direct PUT commit command",
                })
            ),
            "crossed direct PUT proof {case} must fail before RPC, got {crossed_error:?}"
        );
    }

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(bad_commit) = &mut bad_payload else {
        panic!("expected direct PUT commit command");
    };
    bad_commit.stale_payload = Some(ObjectPayloadReclaimCommand::Segments(
        ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id: reserved_generation,
            created_at: 0,
            segments: vec![ObjectSegmentsReclaimSegmentRecord {
                segment_index: 99,
                segment_okh: [9; 16],
                segment_vid: GenerationId::new(11).unwrap(),
                data_pg_id: 0,
                placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                ec: EcShape { k: 4, m: 2 },
            }],
        },
    ));
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_direct_put_command_build_response(
            &bad_command,
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            &BuildDirectPutCommitCommandReq {
                shard_integrity: None,
                request: &request,
                version_id: VersionId::Null,
                expected_snapshot: &snapshot,
                bucket_write_reservation: &proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate direct PUT commit command build response",
            ..
        })
    ));

    let mut crossed_witness_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(crossed_witness_commit) =
        &mut crossed_witness_payload
    else {
        panic!("expected direct PUT commit command");
    };
    let mut encoded_witness = vec![1];
    encoded_witness.extend_from_slice(&1_u64.to_be_bytes());
    encoded_witness.extend_from_slice(&1_u16.to_be_bytes());
    encoded_witness.extend_from_slice(&0_u64.to_be_bytes());
    crossed_witness_commit.segments[0].shard_integrity =
        Some(crate::types::SegmentShardIntegrityRecord::decode(&encoded_witness).unwrap());
    let crossed_witness_command =
        MetadataCommandEnvelope::new(command.id(), crossed_witness_payload);
    let err = client
        .validate_direct_put_command_build_response(
            &crossed_witness_command,
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            &BuildDirectPutCommitCommandReq {
                shard_integrity: None,
                request: &request,
                version_id: VersionId::Null,
                expected_snapshot: &snapshot,
                bucket_write_reservation: &proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate direct PUT commit command build response",
            ..
        })
    ));
    server_thread.join().unwrap();
    build_server_thread.join().unwrap();
}

#[test]
fn unix_object_mutation_client_rejects_malformed_stream_append_read_responses() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("stream-append-rpc-bucket");
    let key = crate::tests::object_key("stream-append-rpc-key");
    let session_id = crate::tests::stream_session_id("append-rpc");
    let session = StreamUploadRecord {
        session_id: session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        state: StreamUploadState::InProgress,
        created_at: 1,
        bucket_incarnation_generation: 1,
        cleanup_after: None,
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::new(2).unwrap(),
        bucket_write_reservation: None,
    };
    client
        .validate_stream_upload_session_response(
            &session,
            &bucket,
            &key,
            &session_id,
            "validate stream append read response",
        )
        .unwrap();
    let mut bad_session = session.clone();
    bad_session.session_id = crate::tests::stream_session_id("wrong-rpc");
    let err = client
        .validate_stream_upload_session_response(
            &bad_session,
            &bucket,
            &key,
            &session_id,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));

    let request = PrepareStreamUploadSegmentAppendReq {
        session_id: session_id.clone(),
        segment_index: 0,
        size: 16,
        segment_crc64: 44,
        payload_crc64: 44,
    };
    let segment = StreamUploadSegmentRecord {
        shard_integrity: None,
        session_id: session_id.clone(),
        segment_index: 0,
        size: request.size,
        segment_crc64: request.segment_crc64,
        payload_crc64: request.segment_crc64,
        segment_okh: crate::stream_segment_key_hash(&session_id, request.segment_index),
        segment_vid: GenerationId::new(1).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 1,
        ec_m: 0,
    };
    client
        .validate_stream_segment_append_prepare_response(
            &segment,
            &StreamUploadTarget::PutObject,
            &StreamUploadTarget::PutObject,
            &request,
            "validate stream append read response",
        )
        .unwrap();
    let mut bad_segment = segment.clone();
    bad_segment.size += 1;
    let err = client
        .validate_stream_segment_append_prepare_response(
            &bad_segment,
            &StreamUploadTarget::PutObject,
            &StreamUploadTarget::PutObject,
            &request,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));
    let mut bad_payload_crc_segment = segment.clone();
    bad_payload_crc_segment.payload_crc64 += 1;
    let err = client
        .validate_stream_segment_append_prepare_response(
            &bad_payload_crc_segment,
            &StreamUploadTarget::PutObject,
            &StreamUploadTarget::PutObject,
            &request,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));
    let upload_part_target = StreamUploadTarget::UploadPart {
        upload_id: crate::tests::multipart_upload_id("append-rpc-upload"),
        part_number: 1,
    };
    let mut bad_upload_part_segment = segment.clone();
    bad_upload_part_segment.segment_okh = [9; 16];
    let err = client
        .validate_stream_segment_append_prepare_response(
            &bad_upload_part_segment,
            &StreamUploadTarget::PutObject,
            &upload_part_target,
            &request,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));
    let err = client
        .validate_stream_segment_append_prepare_response(
            &bad_upload_part_segment,
            &upload_part_target,
            &upload_part_target,
            &request,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));
    client
        .validate_stream_upload_segments_response(
            &[
                segment.clone(),
                StreamUploadSegmentRecord {
                    shard_integrity: None,
                    segment_index: 1,
                    segment_vid: GenerationId::new(2).unwrap(),
                    ..segment.clone()
                },
            ],
            &session_id,
            "validate stream append read response",
        )
        .unwrap();
    let err = client
        .validate_stream_upload_segments_response(
            &[
                StreamUploadSegmentRecord {
                    shard_integrity: None,
                    segment_index: 1,
                    segment_vid: GenerationId::new(2).unwrap(),
                    ..segment.clone()
                },
                segment,
            ],
            &session_id,
            "validate stream append read response",
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream append read response",
            ..
        })
    ));
}

#[test]
fn unix_object_mutation_client_rejects_malformed_stream_put_commit_response() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("stream-put-rpc-bucket");
    let key = crate::tests::object_key("stream-put-rpc-key");
    let session_id = crate::tests::stream_session_id("stream-put-rpc");
    let proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    let segment = StreamUploadSegmentRecord {
        shard_integrity: None,
        session_id: session_id.clone(),
        segment_index: 0,
        size: 12,
        segment_crc64: 99,
        payload_crc64: 99,
        segment_okh: [4; 16],
        segment_vid: GenerationId::new(10).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
    };
    let snapshot = StreamPutFinalizeStorageSnapshot {
        session: StreamUploadRecord {
            session_id: session_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: StreamUploadTarget::PutObject,
            state: StreamUploadState::InProgress,
            created_at: 1,
            bucket_incarnation_generation: 1,
            cleanup_after: None,
            encryption: metadata_only_test_encryption(),
            next_segment_vid: GenerationId::new(11).unwrap(),
            bucket_write_reservation: Some(proof.clone()),
        },
        existing_etag: None,
        generation_id: GenerationId::new(20).unwrap(),
        stale_payload_source: None,
        stale_payload: None,
        staging_segments: vec![segment.clone()],
    };
    let commit_input = StreamPutCommitInput {
        versioning: BucketVersioningState::Suspended,
        version_id: VersionId::Null,
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        etag_crc64: 99,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        object_lock: ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
    };
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::new(1).unwrap(),
            PgId::new(0),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: commit_input.owner.clone(),
                acl_grants: commit_input.acl_grants.clone(),
                public_read: commit_input.public_read,
                generation_id: snapshot.generation_id,
                size: 12,
                etag: ObjectEtag::single_part(commit_input.etag_crc64),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: commit_input.tags.clone(),
                metadata_blob: Some(commit_input.metadata_blob.clone()),
                system_metadata_blob: Some(commit_input.system_metadata_blob.clone()),
                object_lock: commit_input.object_lock,
                encryption: commit_input.encryption.clone(),
            },
            segments: vec![ObjectSegmentRecord {
                shard_integrity: None,
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                segment_index: segment.segment_index,
                size: segment.size,
                segment_crc64: segment.segment_crc64,
                segment_okh: segment.segment_okh,
                segment_vid: segment.segment_vid,
                data_pg_id: segment.data_pg_id,
                placement_cluster_epoch: segment.placement_cluster_epoch,
                ec_k: segment.ec_k,
                ec_m: segment.ec_m,
            }],
            generation_reservation_id: session_id.clone(),
            write_sequence: 1,
            last_modified_millis: 1,
            stale_payload: None,
            bucket_write_reservation: proof.clone(),
        })),
    );
    let request = BuildStreamPutCommitCommandReq {
        total_size: 12,
        expected_snapshot: &snapshot,
        commit: &commit_input,
        bucket_write_reservation: &proof,
    };
    let pg_id = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let rpc_request = StorageRpcStreamPutCommitCommandBuildRequest {
        object: client.object_request(pg_id.pg_id(), &bucket, &key),
        session_id: session_id.clone(),
        total_size: request.total_size,
        expected_snapshot: snapshot.clone(),
        commit: commit_input.clone(),
        bucket_write_reservation: proof.clone(),
        effect_deadline: Some(StorageRpcAdmittedRouteEffectDeadline {
            authority_valid_until_ms: 5_000,
            portable_wall_valid_until_ms: 4_000,
        }),
    };
    let encoded_rpc_request =
        crate::storage_rpc::encode_stream_put_commit_command_build_request(&rpc_request).unwrap();
    let decoded_rpc_request =
        crate::storage_rpc::decode_stream_put_commit_command_build_request(&encoded_rpc_request)
            .unwrap();
    assert_eq!(
        decoded_rpc_request.effect_deadline,
        rpc_request.effect_deadline
    );
    let rpc_request = decoded_rpc_request;
    client
        .validate_stream_put_commit_command_response(&command, &rpc_request, &request)
        .unwrap();

    let mut substituted_proof_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(substituted_proof) =
        &mut substituted_proof_payload
    else {
        panic!("expected stream PUT commit command");
    };
    substituted_proof.bucket_write_reservation.reservation_id =
        "substituted-stream-proof".to_string();
    let substituted_proof_command =
        MetadataCommandEnvelope::new(command.id(), substituted_proof_payload);
    let err = client
        .validate_stream_put_commit_command_response(
            &substituted_proof_command,
            &rpc_request,
            &request,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream PUT commit command build response",
            ..
        })
    ));

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(bad_commit) = &mut bad_payload else {
        panic!("expected stream PUT commit command");
    };
    bad_commit.object.generation_id = GenerationId::new(21).unwrap();
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_stream_put_commit_command_response(&bad_command, &rpc_request, &request)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream PUT commit command build response",
            ..
        })
    ));

    let stale_generation = GenerationId::new(50).unwrap();
    let mut snapshot_with_stale = snapshot.clone();
    snapshot_with_stale.stale_payload_source = Some(test_live_stored_object(
        bucket.clone(),
        key.clone(),
        stale_generation,
        ObjectLayout::Standard,
    ));
    snapshot_with_stale.stale_payload = Some(test_segments_reclaim(
        bucket.clone(),
        key.clone(),
        stale_generation,
    ));
    let mut stale_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(stale_commit) = &mut stale_payload else {
        panic!("expected stream PUT commit command");
    };
    stale_commit.stale_payload = snapshot_with_stale.stale_payload.clone();
    let stale_command = MetadataCommandEnvelope::new(command.id(), stale_payload);
    let stale_request = BuildStreamPutCommitCommandReq {
        total_size: 12,
        expected_snapshot: &snapshot_with_stale,
        commit: &commit_input,
        bucket_write_reservation: &proof,
    };
    client
        .validate_stream_put_commit_command_response(&stale_command, &rpc_request, &stale_request)
        .unwrap();

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitDirectPutObject(bad_commit) = &mut bad_payload else {
        panic!("expected stream PUT commit command");
    };
    bad_commit.stale_payload = Some(test_segments_reclaim(
        bucket.clone(),
        key.clone(),
        GenerationId::new(51).unwrap(),
    ));
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_stream_put_commit_command_response(&bad_command, &rpc_request, &stale_request)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream PUT commit command build response",
            ..
        })
    ));
}

#[test]
fn unix_object_mutation_client_rejects_malformed_stream_part_commit_response() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("stream-part-rpc-bucket");
    let key = crate::tests::object_key("stream-part-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("stream-part-rpc-upload");
    let session_id = crate::tests::stream_session_id("stream-part-rpc");
    let proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    let upload = MultipartUploadRecord {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        initiated_at: 1,
        state: UploadState::InProgress,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_generation_id: GenerationId::new(30).unwrap(),
        initiated_object_identity: Some(crate::MultipartObjectIdentity::Live {
            version_id: VersionId::from_u64(1),
            generation_id: GenerationId::new(29).unwrap(),
        }),
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let snapshot = StreamUploadPartStorageSnapshot {
        auth_snapshot: StreamUploadPartSnapshot {
            session: StreamUploadRecord {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::UploadPart {
                    upload_id: upload_id.clone(),
                    part_number: 1,
                },
                state: StreamUploadState::InProgress,
                created_at: 1,
                bucket_incarnation_generation: 1,
                cleanup_after: None,
                encryption: metadata_only_test_encryption(),
                next_segment_vid: GenerationId::new(31).unwrap(),
                bucket_write_reservation: None,
            },
            upload: upload.clone(),
            existing_part_generation: None,
            staging_segments: vec![StreamUploadSegmentRecord {
                shard_integrity: None,
                session_id: session_id.clone(),
                segment_index: 0,
                size: 12,
                segment_crc64: 100,
                payload_crc64: 100,
                segment_okh: [5; 16],
                segment_vid: GenerationId::new(32).unwrap(),
                data_pg_id: 0,
                placement_cluster_epoch: ClusterEpoch::INITIAL,
                ec_k: 4,
                ec_m: 2,
            }],
            published_segment_cutoff: Some(5_000),
        },
        part_generation_id: GenerationId::new(40).unwrap(),
        existing_part: None,
        displaced_segments: Vec::new(),
    };
    let part = MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 1,
        size: 12,
        payload_crc64: 0,
        etag: vec![1; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(40).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 10,
        checksum: None,

        published_segment_cutoff: None,
    };
    let segments = vec![MultipartPartSegmentRecord {
        shard_integrity: None,
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        version_id: 1,
        part_number: 1,
        segment_index: 0,
        size: 12,
        segment_crc64: 100,
        segment_okh: [5; 16],
        segment_vid: GenerationId::new(32).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
    }];
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::new(1).unwrap(),
            PgId::new(0),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitStreamPart(Box::new(CommitStreamPartCommand {
            bucket: bucket.clone(),
            key: key.clone(),
            session_id: session_id.clone(),
            upload,
            part: part.clone(),
            segments: segments.clone(),
            existing_part: None,
            displaced_segments: Vec::new(),
            bucket_write_reservation: proof.clone(),
        })),
    );
    let request = BuildStreamPartCommitCommandReq {
        expected_snapshot: &snapshot,
        part: &part,
        segments: &segments,
        bucket_write_reservation: &proof,
    };
    let pg_id = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let rpc_request = StorageRpcStreamPartCommitCommandBuildRequest {
        object: client.object_request(pg_id.pg_id(), &bucket, &key),
        upload_id: upload_id.clone(),
        session_id: session_id.clone(),
        part_number: 1,
        expected_snapshot: snapshot.clone(),
        part: part.clone(),
        segments: segments.clone(),
        bucket_write_reservation: proof.clone(),
        effect_deadline: Some(StorageRpcAdmittedRouteEffectDeadline {
            authority_valid_until_ms: 5_000,
            portable_wall_valid_until_ms: 4_000,
        }),
    };
    let encoded_rpc_request =
        crate::storage_rpc::encode_stream_part_commit_command_build_request(&rpc_request).unwrap();
    let decoded_rpc_request =
        crate::storage_rpc::decode_stream_part_commit_command_build_request(&encoded_rpc_request)
            .unwrap();
    assert_eq!(
        decoded_rpc_request.effect_deadline,
        rpc_request.effect_deadline
    );
    let rpc_request = decoded_rpc_request;
    client
        .validate_stream_part_commit_command_response(&command, &rpc_request, &request)
        .unwrap();

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitStreamPart(bad_commit) = &mut bad_payload else {
        panic!("expected stream part commit command");
    };
    bad_commit.segments[0].key = crate::tests::object_key("wrong-stream-part-key");
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_stream_part_commit_command_response(&bad_command, &rpc_request, &request)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate stream part commit command build response",
            ..
        })
    ));
}

#[test]
fn unix_object_mutation_client_rejects_stale_stream_part_commit_command_epoch() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let stale_epoch = ClusterEpoch::new(config.cluster_epoch.get() + 1).unwrap();
    let client = UnixStorageNodeClient::new(NodeId::new(7), stale_epoch, config.socket_path);
    let bucket = crate::tests::bucket_name("stale-stream-part-rpc-bucket");
    let key = crate::tests::object_key("stale-stream-part-rpc-key");
    let mut proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    proof.cluster_epoch = stale_epoch;
    proof.operation_kind =
        crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND
            .to_string();
    let upload_id = crate::tests::multipart_upload_id("stale-stream-part-rpc-upload");
    let session_id = crate::tests::stream_session_id("staleprtcmit");
    let upload = test_multipart_upload_record(
        bucket.clone(),
        key.clone(),
        upload_id.clone(),
        UploadState::InProgress,
    );
    let snapshot = StreamUploadPartStorageSnapshot {
        auth_snapshot: StreamUploadPartSnapshot {
            session: StreamUploadRecord {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::UploadPart {
                    upload_id: upload_id.clone(),
                    part_number: 1,
                },
                state: StreamUploadState::InProgress,
                created_at: 1,
                bucket_incarnation_generation: 1,
                cleanup_after: None,
                encryption: metadata_only_test_encryption(),
                next_segment_vid: GenerationId::new(31).unwrap(),
                bucket_write_reservation: None,
            },
            upload: upload.clone(),
            existing_part_generation: None,
            staging_segments: Vec::new(),
            published_segment_cutoff: None,
        },
        part_generation_id: GenerationId::new(40).unwrap(),
        existing_part: None,
        displaced_segments: Vec::new(),
    };
    let part = MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 0,
        size: 12,
        payload_crc64: 100,
        etag: vec![0x51; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(40).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 10,
        checksum: None,

        published_segment_cutoff: None,
    };
    let segments = vec![MultipartPartSegmentRecord {
        shard_integrity: None,
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
        part_number: 1,
        segment_index: 0,
        size: 12,
        segment_crc64: 100,
        segment_okh: [0x52; 16],
        segment_vid: GenerationId::new(41).unwrap(),
        data_pg_id: 0,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
    }];

    let route = client
        .open_stream_part_finalization_metadata_route(
            stale_epoch,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            &upload_id,
            &session_id,
            1,
        )
        .unwrap();
    let err = route
        .build_commit_command(
            BuildStreamPartCommitCommandReq {
                expected_snapshot: &snapshot,
                part: &part,
                segments: &segments,
                bucket_write_reservation: &proof,
            },
            AdmittedRouteEffectFence::unbounded(stale_epoch),
        )
        .unwrap_err();

    assert!(
        matches!(
            err,
            ObjectPgActionError::Store(StoreError::StorageRpc {
                operation: "object stream part commit command build",
                failure: StorageRpcErrorCode::StaleShardLocation,
                ref detail,
                ..
            }) if detail.as_str().contains(&format!("request route epoch {stale_epoch}"))
                && detail.as_str().contains(&format!("storage-node epoch {}", config.cluster_epoch))
        ),
        "stale stream-part commit command-build RPC should fail route validation, got {err:?}"
    );
    server_thread.join().unwrap();
}

#[test]
fn unix_complete_multipart_uses_durable_initiation_identity() {
    let tmp = test_util::tempdir();
    let config = test_config(&tmp);
    let bucket = crate::tests::bucket_name("complete-mpu-identity-rpc-bucket");
    let key = crate::tests::object_key("complete-mpu-identity-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("complete-mpu-identity-rpc-upload");
    let owner = OwnerIdentity::from_principal("owner");
    let put_live = |generation_id| PutLiveObjectReq {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id: VersionId::Null,
        owner: owner.clone(),
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id: GenerationId::new(generation_id).unwrap(),
        size: 0,
        etag: ObjectEtag::single_part(generation_id),
        ec: EcShape { k: 4, m: 2 },
        layout: ObjectLayout::Standard,
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
    };
    let upload = {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(0).unwrap();
        PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &owner.canonical_id,
            &AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        PgMetadataStore::put_object_meta(&*pg, &crate::PutObjectReq::Live(put_live(1))).unwrap();
        PgMetadataStore::create_multipart_upload(
            &*pg,
            &CreateMultipartUploadReq {
                upload_id: upload_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                tags: None,
                metadata_blob: SerializedMetadataBlob::default(),
                system_metadata_blob: SerializedSystemMetadataBlob::default(),
                initiator: owner.clone(),
                owner: owner.clone(),
                acl_grants: AclGrants::default(),
                public_read: false,
                object_lock: ObjectLockState::default(),
                checksum: None,
                encryption: metadata_only_test_encryption(),
            },
        )
        .unwrap();
        pg.test_force_multipart_upload_initiated_object_identity(
            &upload_id,
            crate::MultipartObjectIdentity::Live {
                version_id: VersionId::Null,
                generation_id: GenerationId::MIN,
            },
        )
        .unwrap();
        PgMetadataStore::put_object_meta(&*pg, &crate::PutObjectReq::Live(put_live(3))).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap()
    };
    private_socket_dir(config.socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(config.clone()).unwrap();
    let server_thread = thread::spawn(move || server.accept_one().unwrap());
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        config.socket_path,
    );
    let current_identity = crate::MultipartObjectIdentity::Live {
        version_id: VersionId::Null,
        generation_id: GenerationId::new(3).unwrap(),
    };
    let part = test_multipart_part_record(upload_id.clone(), 1);
    let encryption_subject = crate::ObjectEncryptionSubject::standard_object(
        1,
        &bucket,
        &key,
        upload.object_generation_id,
        &upload.encryption,
    );
    let terminal_encryption = upload
        .encryption
        .bind_committed_object_ciphertexts(
            &encryption_subject,
            [0x51; crate::OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0xA2; crate::OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; crate::OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .unwrap();
    let request = CompleteMultipartCommitRequest {
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        completion_fingerprint: crate::MultipartCompletionFingerprint::from_bytes([0x77; 32]),
        versioning: BucketVersioningState::Disabled,
        owner,
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id: upload.object_generation_id,
        size: part.size,
        etag_crc64: [8; 8],
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption: terminal_encryption,
        expected_stale_payload_source: None,
        expected_current_object_identity: Some(current_identity),
        conditional_completion: true,
        part_records: vec![part],
        selected_streaming_segments: Vec::new(),
        expected_cleanup: CompleteMultipartCommitCleanup::default(),
    };
    let route =
        ObjectMutationMetadataNodeClient::open_multipart_completion_mutation_metadata_route(
            &client,
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
        )
        .unwrap();
    let mut proof = test_bucket_write_reservation_proof(bucket, &key);
    proof.operation_kind = COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.to_string();
    let error = route
        .build_complete_multipart_object_command(BuildCompleteMultipartObjectCommandReq {
            request: &request,
            version_id: VersionId::Null,
            expected_object_parts: &[],
            bucket_write_reservation: &proof,
        })
        .unwrap_err();
    assert!(matches!(
        error,
        ObjectPgActionError::MultipartConditionalRequestConflict
    ));
    server_thread.join().unwrap();
}

#[test]
fn unix_object_mutation_client_rejects_malformed_complete_multipart_response() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("complete-mpu-rpc-bucket");
    let key = crate::tests::object_key("complete-mpu-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("complete-mpu-rpc-upload");
    let proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    let part = MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 1,
        size: 12,
        payload_crc64: 0,
        etag: vec![1; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(40).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 10,
        checksum: None,

        published_segment_cutoff: None,
    };
    let request = CompleteMultipartCommitRequest {
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        completion_fingerprint: crate::MultipartCompletionFingerprint::from_bytes([0x55; 32]),
        versioning: BucketVersioningState::Enabled,
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id: GenerationId::new(30).unwrap(),
        size: 12,
        etag_crc64: [8; 8],
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
        expected_stale_payload_source: None,
        expected_current_object_identity: Some(crate::MultipartObjectIdentity::Live {
            version_id: VersionId::from_u64(2),
            generation_id: GenerationId::new(31).unwrap(),
        }),
        conditional_completion: true,
        part_records: vec![part.clone()],
        selected_streaming_segments: Vec::new(),
        expected_cleanup: CompleteMultipartCommitCleanup::default(),
    };
    let version_id = VersionId::from_u64(9);
    let parts_count = std::num::NonZeroU32::new(1).unwrap();
    let expected_object_parts = vec![ObjectPartRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id,
        part_number: part.part_number,
        size: part.size,
        payload_crc64: 0,
        etag: part.etag.clone(),
        etag_kind: part.etag_kind,
        part_vid: part.part_vid,
        placement_cluster_epoch: part.placement_cluster_epoch,
        ec_k: part.ec_k,
        ec_m: part.ec_m,
        data_pg_id: 0,
        checksum: part.checksum.clone(),
    }];
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::new(1).unwrap(),
            PgId::new(0),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitMultipartObject(Box::new(CommitMultipartObjectCommand {
            upload_id: upload_id.clone(),
            completion_fingerprint: request.completion_fingerprint,
            bucket_write_reservation: proof.clone(),
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id,
                owner: request.owner.clone(),
                acl_grants: request.acl_grants.clone(),
                public_read: request.public_read,
                generation_id: request.generation_id,
                size: request.size,
                etag: ObjectEtag::MultipartComposite {
                    crc64: request.etag_crc64,
                    parts: parts_count,
                },
                ec: EcShape { k: 0, m: 0 },
                layout: ObjectLayout::MultipartManifest { parts_count },
                tags: request.tags.clone(),
                metadata_blob: request.metadata_blob.clone(),
                system_metadata_blob: request.system_metadata_blob.clone(),
                object_lock: request.object_lock,
                encryption: request.encryption.clone(),
            },
            parts: expected_object_parts.clone(),
            selected_streaming_segments: Vec::new(),
            omitted_parts: Vec::new(),
            omitted_streaming_segments: Vec::new(),
            stream_uploads: Vec::new(),
            stream_upload_segments: Vec::new(),
            published_segment_cutoff: None,
            prepared_segments: Vec::new(),
            write_sequence: 1,
            last_modified_millis: 3,
            stale_payload: None,
        })),
    );
    let route_epoch = ClusterEpoch::INITIAL;
    let route_pg = ObjectMetadataPgId::new_for_test(PgId::new(0));
    let build = BuildCompleteMultipartObjectCommandReq {
        request: &request,
        version_id,
        expected_object_parts: &expected_object_parts,
        bucket_write_reservation: &proof,
    };
    client
        .validate_complete_multipart_command_response(&command, route_epoch, route_pg, &build)
        .unwrap();

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(bad_commit) = &mut bad_payload else {
        panic!("expected complete multipart command");
    };
    bad_commit.parts[0].key = crate::tests::object_key("wrong-complete-mpu-key");
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_complete_multipart_command_response(&bad_command, route_epoch, route_pg, &build)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate complete multipart command build response",
            ..
        })
    ));

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(bad_commit) = &mut bad_payload else {
        panic!("expected complete multipart command");
    };
    bad_commit.parts[0].data_pg_id = 424_242;
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_complete_multipart_command_response(&bad_command, route_epoch, route_pg, &build)
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate complete multipart command build response",
            ..
        })
    ));

    let mut missing_cleanup_request = request.clone();
    missing_cleanup_request.expected_cleanup.omitted_parts = vec![MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 2,
        generation: 1,
        size: 9,
        payload_crc64: 0,
        etag: vec![2; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(41).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 11,
        checksum: None,

        published_segment_cutoff: None,
    }];
    let missing_cleanup_build = BuildCompleteMultipartObjectCommandReq {
        request: &missing_cleanup_request,
        version_id,
        expected_object_parts: &expected_object_parts,
        bucket_write_reservation: &proof,
    };
    let err = client
        .validate_complete_multipart_command_response(
            &command,
            route_epoch,
            route_pg,
            &missing_cleanup_build,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate complete multipart command build response",
            ..
        })
    ));

    let mut bad_cleanup_payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(bad_cleanup) = &mut bad_cleanup_payload
    else {
        panic!("expected complete multipart command");
    };
    bad_cleanup.omitted_parts.push(part.clone());
    let bad_cleanup_command = MetadataCommandEnvelope::new(command.id(), bad_cleanup_payload);
    let err = client
        .validate_complete_multipart_command_response(
            &bad_cleanup_command,
            route_epoch,
            route_pg,
            &build,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate complete multipart command build response",
            ..
        })
    ));

    let stale_source_generation = GenerationId::new(50).unwrap();
    let mut null_request = request.clone();
    null_request.versioning = BucketVersioningState::Suspended;
    null_request.expected_stale_payload_source = Some(test_live_stored_object(
        bucket.clone(),
        key.clone(),
        stale_source_generation,
        ObjectLayout::Standard,
    ));
    let mut null_expected_object_parts = expected_object_parts.clone();
    for part in &mut null_expected_object_parts {
        part.version_id = VersionId::Null;
    }
    let null_build = BuildCompleteMultipartObjectCommandReq {
        request: &null_request,
        version_id: VersionId::Null,
        expected_object_parts: &null_expected_object_parts,
        bucket_write_reservation: &proof,
    };
    let mut stale_payload = command.payload().clone();
    let MetadataCommandPayload::CommitMultipartObject(stale_commit) = &mut stale_payload else {
        panic!("expected complete multipart command");
    };
    stale_commit.object.version_id = VersionId::Null;
    for part in &mut stale_commit.parts {
        part.version_id = VersionId::Null;
    }
    stale_commit.stale_payload = Some(test_segments_reclaim(
        bucket.clone(),
        key.clone(),
        GenerationId::new(51).unwrap(),
    ));
    let stale_command = MetadataCommandEnvelope::new(command.id(), stale_payload);
    let err = client
        .validate_complete_multipart_command_response(
            &stale_command,
            route_epoch,
            route_pg,
            &null_build,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate complete multipart command build response",
            ..
        })
    ));
}

#[test]
fn unix_object_mutation_client_rejects_malformed_abort_multipart_response() {
    let tmp = test_util::tempdir();
    let client = UnixStorageNodeClient::new(
        NodeId::new(7),
        ClusterEpoch::new(1).unwrap(),
        tmp.path().join("unused.sock"),
    );
    let bucket = crate::tests::bucket_name("abort-mpu-rpc-bucket");
    let key = crate::tests::object_key("abort-mpu-rpc-key");
    let upload_id = crate::tests::multipart_upload_id("abort-mpu-rpc-upload");
    let proof = test_bucket_write_reservation_proof(bucket.clone(), &key);
    let upload = MultipartUploadRecord {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        initiated_at: 1,
        state: UploadState::InProgress,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("owner"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_generation_id: GenerationId::new(30).unwrap(),
        initiated_object_identity: None,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let session_id = crate::SessionId::try_from("ab".repeat(16)).unwrap();
    let cleanup = crate::types::AbortMultipartUploadCleanup {
        prepared_segments: vec![(
            session_id.clone(),
            crate::types::StreamSegmentPreparation {
                segment_index: 1,
                segment_vid: GenerationId::new(32).unwrap(),
                data_pg_id: 0,
                placement_cluster_epoch: ClusterEpoch::INITIAL,
                ec: EcShape { k: 2, m: 1 },
                authority_valid_until_ms: Some(3_000),
            },
        )],
        published_segment_cutoff: Some(4_000),
        upload,
        parts: Vec::new(),
        streaming_segments: Vec::new(),
        stream_uploads: vec![crate::types::TerminalStreamCleanupRecord {
            session_id: session_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            },
            state: crate::StreamUploadState::InProgress,
            created_at: 2,
            bucket_incarnation_generation: 1,
            encryption: metadata_only_test_encryption(),
        }],
        stream_upload_segments: vec![crate::StreamUploadSegmentRecord {
            session_id,
            segment_index: 0,
            size: 3,
            segment_crc64: 4,
            payload_crc64: 4,
            segment_okh: [5; 16],
            segment_vid: GenerationId::new(31).unwrap(),
            data_pg_id: 0,
            placement_cluster_epoch: ClusterEpoch::INITIAL,
            ec_k: 2,
            ec_m: 1,
            shard_integrity: None,
        }],
    };
    let effect_deadline = Some(StorageRpcAdmittedRouteEffectDeadline {
        authority_valid_until_ms: 5_000,
        portable_wall_valid_until_ms: 4_000,
    });
    let rpc_request = StorageRpcAbortMultipartCommandBuildRequest {
        object: client.object_request(PgId::new(0), &bucket, &key),
        upload_id: upload_id.clone(),
        expected_cleanup: Some(cleanup.clone()),
        bucket_write_reservation: proof.clone(),
        effect_deadline,
    };
    let encoded =
        crate::storage_rpc::encode_abort_multipart_command_build_request(&rpc_request).unwrap();
    assert_eq!(
        crate::storage_rpc::decode_abort_multipart_command_build_request(&encoded).unwrap(),
        rpc_request
    );
    let authorized_rpc_request = StorageRpcAuthorizedAbortMultipartCommandBuildRequest {
        object: client.object_request(PgId::new(0), &bucket, &key),
        authorized_upload: cleanup.upload.clone(),
        expected_cleanup: Some(cleanup.clone()),
        bucket_write_reservation: proof.clone(),
        effect_deadline,
    };
    let encoded = crate::storage_rpc::encode_authorized_abort_multipart_command_build_request(
        &authorized_rpc_request,
    )
    .unwrap();
    assert_eq!(
        crate::storage_rpc::decode_authorized_abort_multipart_command_build_request(&encoded)
            .unwrap(),
        authorized_rpc_request
    );

    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::new(1).unwrap(),
            PgId::new(0),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
            bucket: bucket.clone(),
            key: key.clone(),
            upload_id: upload_id.clone(),
            cleanup: cleanup.clone(),
            bucket_write_reservation: proof.clone(),
        })),
    );
    client
        .validate_abort_multipart_command_response(
            &command,
            &AbortMultipartCommandValidation {
                pg_id: ObjectMetadataPgId::new_for_test(PgId::new(0)),
                cluster_epoch: ClusterEpoch::new(1).unwrap(),
                bucket: &bucket,
                key: &key,
                upload_id: &upload_id,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &proof,
            },
        )
        .unwrap();

    let mut bad_payload = command.payload().clone();
    let MetadataCommandPayload::AbortMultipartUpload(bad_abort) = &mut bad_payload else {
        panic!("expected abort multipart command");
    };
    bad_abort.upload_id = crate::tests::multipart_upload_id("abort-mpu-rpc-wrong");
    let bad_command = MetadataCommandEnvelope::new(command.id(), bad_payload);
    let err = client
        .validate_abort_multipart_command_response(
            &bad_command,
            &AbortMultipartCommandValidation {
                pg_id: ObjectMetadataPgId::new_for_test(PgId::new(0)),
                cluster_epoch: ClusterEpoch::new(1).unwrap(),
                bucket: &bucket,
                key: &key,
                upload_id: &upload_id,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate abort multipart command build response",
            ..
        })
    ));

    let mut bad_cleanup_payload = command.payload().clone();
    let MetadataCommandPayload::AbortMultipartUpload(bad_cleanup) = &mut bad_cleanup_payload else {
        panic!("expected abort multipart command");
    };
    bad_cleanup.cleanup.parts.push(MultipartPartRecord {
        upload_id: crate::tests::multipart_upload_id("abort-mpu-rpc-other"),
        part_number: 1,
        generation: 1,
        size: 12,
        payload_crc64: 0,
        etag: vec![1; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(40).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 10,
        checksum: None,

        published_segment_cutoff: None,
    });
    let bad_cleanup_command = MetadataCommandEnvelope::new(command.id(), bad_cleanup_payload);
    let err = client
        .validate_abort_multipart_command_response(
            &bad_cleanup_command,
            &AbortMultipartCommandValidation {
                pg_id: ObjectMetadataPgId::new_for_test(PgId::new(0)),
                cluster_epoch: ClusterEpoch::new(1).unwrap(),
                bucket: &bucket,
                key: &key,
                upload_id: &upload_id,
                expected_cleanup: Some(&cleanup),
                bucket_write_reservation: &proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate abort multipart command build response",
            ..
        })
    ));

    let mut expected_missing_cleanup = cleanup.clone();
    expected_missing_cleanup.parts.push(MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 1,
        size: 12,
        payload_crc64: 0,
        etag: vec![1; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(40).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 4,
        ec_m: 2,
        last_modified: 10,
        checksum: None,

        published_segment_cutoff: None,
    });
    let err = client
        .validate_abort_multipart_command_response(
            &command,
            &AbortMultipartCommandValidation {
                pg_id: ObjectMetadataPgId::new_for_test(PgId::new(0)),
                cluster_epoch: ClusterEpoch::new(1).unwrap(),
                bucket: &bucket,
                key: &key,
                upload_id: &upload_id,
                expected_cleanup: Some(&expected_missing_cleanup),
                bucket_write_reservation: &proof,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate abort multipart command build response",
            ..
        })
    ));
}

#[test]
fn object_payload_reclaim_command_build_codec_binds_full_subject() {
    let client = test_unix_storage_node_client();
    let bucket = crate::tests::bucket_name("reclaim-command-codec-bucket");
    let key = crate::tests::object_key("reclaim-command-codec-key");
    let generation_id = GenerationId::new(4).unwrap();
    let request = StorageRpcObjectPayloadReclaimCommandBuildRequest {
        object: client.object_request(PgId::new(0), &bucket, &key),
        generation_id,
        payload: ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 1,
            segments: Vec::new(),
        }),
        claim: test_object_payload_reclaim_claim(bucket, key, 0),
        effect_deadline: Some(StorageRpcAdmittedRouteEffectDeadline {
            authority_valid_until_ms: 5_000,
            portable_wall_valid_until_ms: 4_000,
        }),
    };
    let encoded =
        crate::storage_rpc::encode_object_payload_reclaim_command_build_request(&request).unwrap();
    assert_eq!(
        crate::storage_rpc::decode_object_payload_reclaim_command_build_request(&encoded).unwrap(),
        request
    );

    let mut crossed = request.clone();
    crossed.claim.key = crate::tests::object_key("crossed-reclaim-key");
    assert!(matches!(
        crate::storage_rpc::encode_object_payload_reclaim_command_build_request(&crossed),
        Err(
            crate::storage_rpc::StorageRpcPayloadError::InvalidObjectMetadataRequest(
                "object payload reclaim command build request identity mismatch"
            )
        )
    ));
}
