// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn stream_creation_uses_one_command_for_each_put_and_part_session() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0], EcShape { k: 2, m: 1 }).unwrap(),
    );
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("atomic-stream-create");
    let key = crate::tests::object_key("key");
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("atomiccreate");
    let create = crate::CreateMultipartUploadReq {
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
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_, _| Ok::<_, ()>(((), create.clone())),
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let mut generations = std::collections::BTreeSet::new();
    for (index, part) in [false, true, false, true].into_iter().enumerate() {
        let session_id = crate::tests::stream_session_id(format!("atomic-create-{index}"));
        let before = map.test_next_metadata_command_log_index(PgId::new(0));
        if part {
            cluster
                .create_upload_part_stream_session(
                    &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
                    1,
                    &session_id,
                )
                .unwrap();
        } else {
            cluster
                .create_put_object_stream_session_record(
                    &bucket,
                    &key,
                    &session_id,
                    create.encryption.clone(),
                )
                .unwrap();
        }
        assert_eq!(
            map.test_next_metadata_command_log_index(PgId::new(0)).get(),
            before.get() + 1,
            "creation must not issue a standalone generation reservation command"
        );
        let mut generation = None;
        for node_id in node_ids {
            let node = map.node(node_id).unwrap().storage_node();
            let pg = node.get_pg(0).unwrap();
            assert!(crate::PgMetadataStore::get_stream_upload(&*pg, &session_id).is_ok());
            let found = crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap();
            if let Some(expected) = generation {
                assert_eq!(found, expected);
            }
            generation = Some(found);
        }
        assert!(
            generations.insert(generation.unwrap().get()),
            "distinct sessions reused their payload generation"
        );
    }
}

#[test]
fn logical_upload_part_stream_session_count_binds_the_complete_target() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(map).unwrap();
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let crossed_bucket = crate::BucketName::try_from("crossed-bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let crossed_key = crate::ObjectKey::try_from("crossed-key".to_string()).unwrap();
    let upload_id = upload_id_from_label("counttarget");
    let crossed_upload_id = upload_id_from_label("crossedtarget");
    create_test_bucket(&cluster, &bucket);
    create_test_bucket(&cluster, &crossed_bucket);

    let sessions = [
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("01".repeat(16)).unwrap(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("02".repeat(16)).unwrap(),
            bucket: bucket.clone(),
            key: crossed_key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("03".repeat(16)).unwrap(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: crossed_upload_id.clone(),
                part_number: 1,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("04".repeat(16)).unwrap(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 2,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("05".repeat(16)).unwrap(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::PutObject,
            encryption: crate::tests::metadata_only_test_encryption(),
        },
        crate::CreateStreamUploadReq {
            session_id: crate::SessionId::try_from("06".repeat(16)).unwrap(),
            bucket: crossed_bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
    ];
    for session in &sessions {
        cluster.test_create_stream_upload(session).unwrap();
    }
    let deadline_session_id = crate::SessionId::try_from("07".repeat(16)).unwrap();
    let deadline_session = crate::CreateStreamUploadReq {
        session_id: deadline_session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: crate::StreamUploadTarget::PutObject,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    cluster
        .test_create_stream_upload(&deadline_session)
        .unwrap();
    cluster
        .test_force_stream_upload_cleanup_after(&bucket, &key, &deadline_session_id, Some(1_234))
        .unwrap();
    let second_deadline_session_id = crate::SessionId::try_from("08".repeat(16)).unwrap();
    let second_deadline_session = crate::CreateStreamUploadReq {
        session_id: second_deadline_session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: crate::StreamUploadTarget::PutObject,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    cluster
        .test_create_stream_upload(&second_deadline_session)
        .unwrap();
    cluster
        .test_force_stream_upload_cleanup_after(
            &bucket,
            &key,
            &second_deadline_session_id,
            Some(5_678),
        )
        .unwrap();

    assert_eq!(
        crate::test_support::stream_upload_session_count(&cluster).unwrap(),
        8
    );
    assert_eq!(
        crate::test_support::stream_upload_session_count_for_object(&cluster, &bucket, &key)
            .unwrap(),
        6
    );
    assert_eq!(
        crate::test_support::stream_upload_session_count_for_object(
            &cluster,
            &bucket,
            &crossed_key,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        crate::test_support::stream_upload_session_ids_for_object(&cluster, &bucket, &key).unwrap(),
        vec![
            sessions[0].session_id.clone(),
            sessions[2].session_id.clone(),
            sessions[3].session_id.clone(),
            sessions[4].session_id.clone(),
            deadline_session_id.clone(),
            second_deadline_session_id.clone(),
        ]
    );
    assert!(crate::test_support::stream_upload_session_exists(
        &cluster,
        &bucket,
        &key,
        &sessions[0].session_id,
    )
    .unwrap());
    assert!(!crate::test_support::stream_upload_session_exists(
        &cluster,
        &crossed_bucket,
        &key,
        &sessions[0].session_id,
    )
    .unwrap());
    assert!(!crate::test_support::stream_upload_session_exists(
        &cluster,
        &bucket,
        &crossed_key,
        &sessions[0].session_id,
    )
    .unwrap());
    assert!(!crate::test_support::stream_upload_session_exists(
        &cluster,
        &bucket,
        &key,
        &sessions[1].session_id,
    )
    .unwrap());
    assert_eq!(
        crate::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &bucket,
            &key,
            &deadline_session_id,
        )
        .unwrap(),
        Some(1_234)
    );
    assert_eq!(
        crate::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &bucket,
            &key,
            &second_deadline_session_id,
        )
        .unwrap(),
        Some(5_678)
    );
    assert_eq!(
        crate::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &bucket,
            &key,
            &sessions[0].session_id,
        )
        .unwrap(),
        None
    );
    assert_eq!(
        crate::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &bucket,
            &crossed_key,
            &deadline_session_id,
        )
        .unwrap(),
        None
    );
    assert_eq!(
        crate::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &crossed_bucket,
            &key,
            &deadline_session_id,
        )
        .unwrap(),
        None
    );
    assert_eq!(
        crate::test_support::stream_upload_session_count_for_object(
            &cluster,
            &crossed_bucket,
            &key,
        )
        .unwrap(),
        1
    );
    for (query_key, query_upload_id, query_part_number) in [
        (&key, &upload_id, 1),
        (&crossed_key, &upload_id, 1),
        (&key, &crossed_upload_id, 1),
        (&key, &upload_id, 2),
    ] {
        assert_eq!(
            crate::test_support::upload_part_stream_session_count(
                &cluster,
                &bucket,
                query_key,
                query_upload_id,
                query_part_number,
            )
            .unwrap(),
            1
        );
    }
    assert_eq!(
        crate::test_support::upload_part_stream_session_count(
            &cluster, &bucket, &key, &upload_id, 3,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        crate::test_support::upload_part_stream_session_count(
            &cluster,
            &crossed_bucket,
            &key,
            &upload_id,
            1,
        )
        .unwrap(),
        1
    );
}

#[test]
fn multipart_create_route_derives_the_object_subject_from_its_capability() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(map).unwrap());
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let routed_key = crate::ObjectKey::try_from("routed-key".to_string()).unwrap();
    create_test_bucket(&cluster, &bucket);

    let issued_with = Arc::new(Mutex::new(None));
    let create = crate::CreateMultipartUploadInput {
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
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&bucket, &routed_key)
        .unwrap();
    let outcome = route
        .create_multipart_upload_with_ordered_id(crate::BucketSnapshotRequest::default(), {
            let issued_with = Arc::clone(&issued_with);
            move |snapshot, existing_object| {
                assert!(existing_object.is_none());
                *issued_with.lock().unwrap() =
                    Some(snapshot.bucket.multipart_upload_id_key.clone());
                Ok::<_, ()>(((), create.clone()))
            }
        })
        .unwrap()
        .unwrap();
    let uploads = cluster
        .test_list_multipart_uploads_for_bucket(&bucket)
        .unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].bucket, bucket);
    assert_eq!(uploads[0].key, routed_key);
    assert_eq!(uploads[0].upload_id, outcome.upload_id);
    let issued_with = issued_with.lock().unwrap().clone().unwrap();
    assert!(issued_with.authenticates(&bucket, &routed_key, &outcome.upload_id));
    assert!(issued_with.was_issued_for_principal(&outcome.upload_id, "initiator"));
    assert!(
        crate::MultipartUploadIdKey::listing_position(&outcome.upload_id)
            .is_some_and(|position| position != (0, 0))
    );

    assert_eq!(
        crate::test_support::multipart_upload_count_for_bucket(&cluster, &bucket).unwrap(),
        1
    );
    let upload_ids =
        crate::test_support::multipart_upload_ids_for_object(&cluster, &bucket, &routed_key)
            .unwrap();
    assert_eq!(
        upload_ids.as_slice(),
        std::slice::from_ref(&outcome.upload_id)
    );
    assert!(crate::test_support::multipart_upload_ids_for_object(
        &cluster,
        &bucket,
        &crate::ObjectKey::try_from("unrelated-key".to_string()).unwrap(),
    )
    .unwrap()
    .is_empty());
    assert!(crate::test_support::multipart_upload_exists(
        &cluster,
        &bucket,
        &routed_key,
        &outcome.upload_id,
    )
    .unwrap());
    assert!(!crate::test_support::multipart_upload_exists(
        &cluster,
        &bucket,
        &routed_key,
        &upload_id_from_label("missingupload"),
    )
    .unwrap());
    assert_eq!(
        crate::test_support::multipart_upload_initiated_at(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
        )
        .unwrap(),
        outcome.initiated_at
    );
    assert!(crate::test_support::multipart_upload_has_owners(
        &cluster,
        &bucket,
        &routed_key,
        &outcome.upload_id,
        &crate::OwnerIdentity::from_principal("initiator"),
        &crate::OwnerIdentity::from_principal("owner"),
    )
    .unwrap());
    assert!(!crate::test_support::multipart_upload_has_owners(
        &cluster,
        &bucket,
        &routed_key,
        &outcome.upload_id,
        &crate::OwnerIdentity::from_principal("crossed-initiator"),
        &crate::OwnerIdentity::from_principal("owner"),
    )
    .unwrap());
    assert!(!crate::test_support::multipart_upload_has_owners(
        &cluster,
        &bucket,
        &routed_key,
        &outcome.upload_id,
        &crate::OwnerIdentity::from_principal("initiator"),
        &crate::OwnerIdentity::from_principal("crossed-owner"),
    )
    .unwrap());
    assert!(
        crate::test_support::multipart_upload_matches_creation_metadata(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
            None,
            &crate::SerializedMetadataBlob::default(),
            &crate::SerializedSystemMetadataBlob::default(),
        )
        .unwrap()
    );
    assert!(
        !crate::test_support::multipart_upload_matches_creation_metadata(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
            None,
            &crate::SerializedMetadataBlob::new(vec![1]),
            &crate::SerializedSystemMetadataBlob::default(),
        )
        .unwrap()
    );
    let crossed_tags = s3_types::TagSet::from_pairs(
        vec![("crossed-tag".to_string(), "value".to_string())],
        s3_types::MAX_OBJECT_TAGS,
    )
    .unwrap();
    assert!(
        !crate::test_support::multipart_upload_matches_creation_metadata(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
            Some(&crossed_tags),
            &crate::SerializedMetadataBlob::default(),
            &crate::SerializedSystemMetadataBlob::default(),
        )
        .unwrap()
    );
    assert!(
        !crate::test_support::multipart_upload_matches_creation_metadata(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
            None,
            &crate::SerializedMetadataBlob::default(),
            &crate::SerializedSystemMetadataBlob::new(vec![1]),
        )
        .unwrap()
    );
    assert_eq!(
        crate::test_support::multipart_upload_state(
            &cluster,
            &bucket,
            &routed_key,
            &outcome.upload_id,
        )
        .unwrap(),
        crate::UploadState::InProgress
    );
}

#[test]
fn multipart_create_route_retry_preserves_the_first_provisional_issuance_identity() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap());
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    create_test_bucket(&cluster, &bucket);

    let object_pg_id = cluster.object_metadata_pg(&bucket, &key).pg_id();
    let unrelated_session_id = crate::SessionId::try_from("7b".repeat(16)).unwrap();
    let unrelated_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let injected = Arc::new(AtomicBool::new(false));
    let injected_for_hook = Arc::clone(&injected);
    let map_for_hook = Arc::clone(&map);
    let bucket_for_hook = bucket.clone();
    let key_for_hook = key.clone();
    let _contention_hook = cluster.test_install_before_multipart_create_command_install_hook(
        Arc::new(move |attempt| {
            if injected_for_hook.swap(true, Ordering::SeqCst) {
                return;
            }
            let command = MetadataCommandEnvelope::new(
                attempt.id(),
                MetadataCommandPayload::CreateStreamUpload(Box::new(
                    crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation(
                        crate::CreateStreamUploadReq {
                            session_id: unrelated_session_id.clone(),
                            bucket: bucket_for_hook.clone(),
                            key: key_for_hook.clone(),
                            target: crate::StreamUploadTarget::PutObject,
                            encryption: crate::tests::metadata_only_test_encryption(),
                        },
                        123,
                        unrelated_proof.clone(),
                    ),
                )),
            );
            insert_pending_metadata_command_for_test(
                &map_for_hook,
                object_pg_id,
                &bucket_for_hook,
                &command,
            );
        }),
    );

    let prepared_ids = Arc::new(Mutex::new(Vec::new()));
    let prepared_ids_for_hook = Arc::clone(&prepared_ids);
    let _issuance_hook = cluster.test_install_after_multipart_create_upload_id_prepared_hook(
        Arc::new(move |upload_id| {
            prepared_ids_for_hook
                .lock()
                .unwrap()
                .push(upload_id.clone());
        }),
    );
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_callback = Arc::clone(&action_calls);
    let create = crate::CreateMultipartUploadInput {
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
    let route_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = route_handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap();
    let outcome = route
        .create_multipart_upload_with_ordered_id(
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                action_calls_for_callback.fetch_add(1, Ordering::SeqCst);
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();

    assert!(injected.load(Ordering::SeqCst));
    assert_eq!(action_calls.load(Ordering::SeqCst), 2);
    let prepared_ids = prepared_ids.lock().unwrap();
    assert_eq!(prepared_ids.len(), 2);
    assert_eq!(prepared_ids[1], prepared_ids[0]);
    assert_ne!(outcome.upload_id, prepared_ids[0]);
    assert!(crate::MultipartUploadIdKey::has_same_issuance_identity(
        &outcome.upload_id,
        &prepared_ids[0]
    ));
    assert!(
        crate::MultipartUploadIdKey::listing_position(&outcome.upload_id)
            .is_some_and(|position| position != (0, 0))
    );
    assert!(pending_metadata_command_for_test(&map, object_pg_id, &bucket).is_none());
}

#[test]
fn multipart_abort_route_rejects_a_crossed_object_subject_before_mutation() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(map).unwrap());
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let routed_key = crate::ObjectKey::try_from("routed-key".to_string()).unwrap();
    let crossed_key = crate::ObjectKey::try_from("crossed-key".to_string()).unwrap();
    create_test_bucket(&cluster, &bucket);

    let upload_id = upload_id_from_label("crossedabort");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: crossed_key.clone(),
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
            &crossed_key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &crossed_key, &upload_id)
        .unwrap();
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&bucket, &routed_key)
        .unwrap();
    let error = route
        .abort_authorized_multipart_upload(
            &crate::AuthorizedMultipartUploadAbort::assume_authorized(upload.clone()),
        )
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::MultipartManagementFailureKind::InternalError
    );
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
    assert_eq!(
        cluster
            .load_in_progress_multipart_upload(&bucket, &crossed_key, &upload_id)
            .unwrap(),
        upload
    );
}

#[test]
fn multipart_state_observation_rejects_crossed_same_pg_key() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0], EcShape { k: 2, m: 1 }).unwrap(),
    );
    let cluster = crate::StorageCluster::from_static_local_map(map).unwrap();
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let stored_key = crate::ObjectKey::try_from("stored-key".to_string()).unwrap();
    let crossed_key = crate::ObjectKey::try_from("crossed-key".to_string()).unwrap();
    create_test_bucket(&cluster, &bucket);

    let upload_id = upload_id_from_label("crossedstate");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: stored_key.clone(),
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
            &stored_key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();

    let error = crate::test_support::multipart_upload_state_raw_for_owner_test(
        &cluster,
        &bucket,
        &crossed_key,
        &upload_id,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
            operation: "test get multipart upload",
        })
    ));
}

#[test]
fn upload_part_stream_sessions_reserve_distinct_payload_generations_and_abort_releases_them() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], EcShape { k: 2, m: 1 })
            .unwrap(),
    );
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(topology);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("partgenerations");
    let create = crate::CreateMultipartUploadReq {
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
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing| {
                assert!(existing.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let upload = crate::AuthorizedMultipartUploadRecord::assume_authorized(upload);
    let first_session = crate::tests::stream_session_id("part-gen-1");
    let second_session = crate::tests::stream_session_id("part-gen-2");
    cluster
        .create_upload_part_stream_session(&upload, 1, &first_session)
        .unwrap();
    cluster
        .create_upload_part_stream_session(&upload, 1, &second_session)
        .unwrap();

    let first_generation = cluster
        .test_object_generation_reservation(&bucket, &key, &first_session)
        .unwrap();
    let second_generation = cluster
        .test_object_generation_reservation(&bucket, &key, &second_session)
        .unwrap();
    assert_ne!(
        first_generation, second_generation,
        "independent staging attempts for one part require distinct payload identities"
    );

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        for session_id in [&first_session, &second_session] {
            assert!(matches!(
                crate::PgMetadataStore::get_stream_upload(&*pg, session_id),
                Err(crate::MetadataError::StreamSessionNotFound { .. })
            ));
            assert!(matches!(
                crate::PgMetadataStore::get_object_generation_reservation(
                    &*pg, &bucket, &key, session_id,
                ),
                Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
            ));
        }
    }
}

#[test]
fn upload_part_segment_authority_binds_upload_generation_route_and_atomic_append_state() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], EcShape { k: 2, m: 1 })
            .unwrap(),
    );
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(topology);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let upload_id = upload_id_from_label("partsubject");
    let session_id = crate::tests::stream_session_id("partsubject");
    let first_plaintext = b"subject-bound multipart payload";
    let first_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(first_plaintext, 7, 0);
    create_test_bucket(&cluster, &bucket);
    let create = crate::CreateMultipartUploadReq {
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
        encryption: first_encrypted.encryption.clone(),
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing| {
                assert!(existing.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            7,
            &session_id,
        )
        .unwrap();

    let issuer_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let foreign_handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let issuer_admission = issuer_handle.admit_current_route().unwrap();
    let foreign_admission = foreign_handle.admit_current_route().unwrap();
    let issuer_route = issuer_admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap();
    let foreign_route = foreign_admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap();

    let crossed_route = issuer_route
        .authorize_stream_part_segment(&upload_id, &session_id, 7, 0, first_plaintext.len() as u64)
        .unwrap_or_else(|error| {
            panic!(
                "failed to authorize UploadPart segment: {:?} {:?}",
                error.kind(),
                error.invalid_request_reason()
            )
        });
    assert!(crossed_route.matches_encryption_and_geometry(
        &first_encrypted.encryption,
        0,
        first_plaintext.len() as u64,
    ));
    assert!(!crossed_route.matches_encryption_and_geometry(
        &first_encrypted.encryption,
        1,
        first_plaintext.len() as u64,
    ));
    let error = foreign_route
        .append_authorized_stream_part_segment(
            crossed_route,
            first_encrypted.payload_crc64,
            &first_encrypted.storage_bytes,
        )
        .unwrap_err();
    assert_eq!(error.kind(), crate::StreamUploadFailureKind::InvalidRequest);

    let successful = issuer_route
        .authorize_stream_part_segment(&upload_id, &session_id, 7, 0, first_plaintext.len() as u64)
        .unwrap();
    let outcome = issuer_route
        .append_authorized_stream_part_segment(
            successful,
            first_encrypted.payload_crc64,
            &first_encrypted.storage_bytes,
        )
        .unwrap();
    assert_eq!(
        outcome.target,
        crate::StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number: 7,
        }
    );
    assert_eq!(outcome.logical_size, first_plaintext.len() as u64);

    let second_plaintext = b"atomic multipart append authority";
    let second_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(second_plaintext, 7, 1);
    let stale = issuer_route
        .authorize_stream_part_segment(&upload_id, &session_id, 7, 1, second_plaintext.len() as u64)
        .unwrap();
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(object_pg))
        .unwrap();
    let primary_pg = primary.storage_node().get_pg(object_pg).unwrap();
    let before = crate::PgMetadataStore::get_stream_upload(&*primary_pg, &session_id).unwrap();
    drop(primary_pg);
    let shard_write_guard = crate::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(|_| Ok(())),
    );
    let error = issuer_route
        .test_append_authorized_stream_part_segment_with_before_prepare(
            stale,
            second_encrypted.payload_crc64,
            &second_encrypted.storage_bytes,
            || {
                let pg = primary.storage_node().get_pg(object_pg).unwrap();
                let upload =
                    crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
                pg.test_force_multipart_upload_object_generation(
                    &upload_id,
                    crate::GenerationId::new(upload.object_generation_id.get() + 1).unwrap(),
                )
                .unwrap();
            },
        )
        .unwrap_err();
    assert_eq!(error.kind(), crate::StreamUploadFailureKind::InvalidRequest);
    assert_eq!(
        error.invalid_request_reason(),
        Some(
            "stream UploadPart segment authority no longer matches the durable upload or payload generation"
        )
    );
    let pg = primary.storage_node().get_pg(object_pg).unwrap();
    let after = crate::PgMetadataStore::get_stream_upload(&*pg, &session_id).unwrap();
    assert_eq!(after.next_segment_vid, before.next_segment_vid);
    assert_eq!(
        crate::PgMetadataStore::list_stream_segments(&*pg, &session_id)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(shard_write_guard.finish().count(), 0);
}

#[test]
fn upload_part_payload_generations_do_not_recycle_after_finalize_or_abort_and_restart() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let (bucket, key, _, _) = bucket_key_with_distinct_object_and_data_pg(topology);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("partgenrestart");
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(
        b"durably unique part payload generation",
        1,
        0,
    );
    let create = crate::CreateMultipartUploadReq {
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
        encryption: encrypted.encryption.clone(),
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing| {
                assert!(existing.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let first_session = crate::tests::stream_session_id("gen-final");
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &first_session,
        )
        .unwrap();
    let first_generation = cluster
        .test_object_generation_reservation(&bucket, &key, &first_session)
        .unwrap();
    let segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &first_session,
        0,
        &encrypted,
    );
    let first_part = crate::MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 1,
        generation: 0,
        size: encrypted.logical_size,
        payload_crc64: encrypted.payload_crc64,
        etag: encrypted.payload_crc64.to_be_bytes().to_vec(),
        etag_kind: crate::EtagKind::Crc64,
        part_vid: first_generation,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
        last_modified: 123_456,
        checksum: None,

        published_segment_cutoff: None,
    };
    cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &first_session,
                1,
                first_part.size,
                first_part.payload_crc64,
            ),
            |_| Ok::<_, ()>(prepared_stream_part((), &first_part)),
        )
        .unwrap()
        .unwrap();

    drop(cluster);
    drop(map);
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let second_session = crate::tests::stream_session_id("gen-abort");
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &second_session,
        )
        .unwrap();
    let second_generation = cluster
        .test_object_generation_reservation(&bucket, &key, &second_session)
        .unwrap();
    assert!(second_generation.get() > first_generation.get());
    cluster
        .abort_stream_upload_session(&bucket, &key, &second_session)
        .unwrap();

    drop(cluster);
    drop(map);
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(map).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let third_session = crate::tests::stream_session_id("gen-after");
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &third_session,
        )
        .unwrap();
    let third_generation = cluster
        .test_object_generation_reservation(&bucket, &key, &third_session)
        .unwrap();
    assert!(third_generation.get() > second_generation.get());
}

#[test]
fn multipart_abort_fanout_rejects_live_crossed_reservation_subjects() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0], EcShape { k: 2, m: 1 }).unwrap(),
    );
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("abort-crossed-proof-bucket");
    let crossed_bucket = crate::tests::bucket_name("abort-crossed-proof-other-bucket");
    let key = crate::tests::object_key("abort-crossed-proof-key");
    let upload_id = upload_id_from_label("abortcrossedproof");
    create_test_bucket(&cluster, &bucket);
    create_test_bucket(&cluster, &crossed_bucket);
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

    let pg_id = PgId::new(0);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let cleanup = primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .prepare_abort_multipart_upload_cleanup(&bucket, &key, &upload_id)
        .unwrap()
        .expect("seeded upload must be abortable");
    let correct_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let crossed_operation_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let crossed_target_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some("abort-crossed-proof-other-key"),
    );
    let crossed_bucket_proof = acquire_test_bucket_write_proof(
        &cluster,
        &crossed_bucket,
        crate::metadata_command::ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let command = |proof| {
        MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                pg_id,
                map.test_next_metadata_command_log_index(pg_id),
            ),
            MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id: upload_id.clone(),
                cleanup: cleanup.clone(),
                bucket_write_reservation: proof,
            })),
        )
    };

    cluster
        .validate_metadata_command_bucket_write_reservation(&command(correct_proof))
        .unwrap();
    for (case, proof) in [
        ("operation", crossed_operation_proof.clone()),
        ("target", crossed_target_proof),
        ("bucket", crossed_bucket_proof),
    ] {
        let error = cluster
            .validate_metadata_command_bucket_write_reservation(&command(proof))
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::BucketSnapshotLoadError::Metadata(
                    crate::MetadataError::BucketWriteReservationConflict { .. }
                )
            ),
            "crossed multipart abort proof {case} must fail central validation: {error:?}"
        );
    }

    let reservations_before = node_ids.map(|node_id| {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        crate::PgMetadataStore::durable_bucket_write_reservations(&*pg, &bucket).unwrap()
    });
    assert!(reservations_before.iter().flatten().any(|reservation| {
        reservation.reservation_id == crossed_operation_proof.reservation_id
    }));
    let malformed = command(crossed_operation_proof.clone());
    force_insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &malformed);
    cluster
        .drain_pending_object_metadata_commands_for_bucket(pg_id, &bucket)
        .unwrap();
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for (node_id, expected_reservations) in node_ids.into_iter().zip(reservations_before) {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap(),
            cleanup.upload,
            "crossed abort recovery must preserve the upload on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*pg, &bucket).unwrap(),
            expected_reservations,
            "crossed abort recovery must not release the unrelated reservation on node {node_id:?}"
        );
    }

    let co_crossed_key = crate::tests::object_key("abort-co-crossed-proof-key");
    let co_crossed_proof = acquire_test_bucket_write_proof(
        &cluster,
        &crossed_bucket,
        crate::metadata_command::ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some(co_crossed_key.as_str()),
    );
    let co_crossed_command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id,
            map.test_next_metadata_command_log_index(pg_id),
        ),
        MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
            bucket: crossed_bucket.clone(),
            key: co_crossed_key,
            upload_id: upload_id.clone(),
            cleanup: cleanup.clone(),
            bucket_write_reservation: co_crossed_proof.clone(),
        })),
    );
    let error = cluster
        .validate_metadata_command_bucket_write_reservation(&co_crossed_command)
        .unwrap_err();
    assert!(matches!(
        error,
        crate::BucketSnapshotLoadError::Metadata(
            crate::MetadataError::BucketWriteReservationConflict { .. }
        )
    ));
    let co_crossed_reservations_before = node_ids.map(|node_id| {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        crate::PgMetadataStore::durable_bucket_write_reservations(&*pg, &crossed_bucket).unwrap()
    });
    assert!(co_crossed_reservations_before
        .iter()
        .flatten()
        .any(|reservation| reservation.reservation_id == co_crossed_proof.reservation_id));
    force_insert_pending_metadata_command_for_test(
        &map,
        pg_id,
        &crossed_bucket,
        &co_crossed_command,
    );
    cluster
        .drain_pending_object_metadata_commands_for_bucket(pg_id, &crossed_bucket)
        .unwrap();
    assert!(pending_metadata_command_for_test(&map, pg_id, &crossed_bucket).is_none());
    for (node_id, expected_reservations) in node_ids.into_iter().zip(co_crossed_reservations_before)
    {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap(),
            cleanup.upload,
            "co-crossed abort recovery must preserve the upload on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*pg,
                &crossed_bucket,
            )
            .unwrap(),
            expected_reservations,
            "co-crossed abort recovery must not release the unrelated reservation on node {node_id:?}"
        );
    }
}

#[test]
fn multipart_abort_recovery_rejects_forged_part_segment_cleanup() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("abort-forged-cleanup-bucket");
    let target_key = crate::tests::object_key("abort-forged-cleanup-target");
    let source_key = crate::tests::object_key("abort-forged-cleanup-source");
    let target_upload_id = upload_id_from_label("abortforgedtarget");
    let source_upload_id = upload_id_from_label("abortforgedsource");
    create_test_bucket(&cluster, &bucket);
    for (key, upload_id) in [
        (&target_key, &target_upload_id),
        (&source_key, &source_upload_id),
    ] {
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
                key,
                crate::BucketSnapshotRequest::default(),
                |_snapshot, existing_object| {
                    assert!(existing_object.is_none());
                    Ok::<_, ()>(((), create.clone()))
                },
            )
            .unwrap()
            .unwrap();
    }
    let (source_shard_keys, source_part, source_segment, _source_encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &source_key,
            &source_upload_id,
            1,
            [0x5a; 16],
            b"unrelated multipart payload",
        );

    let pg_id = PgId::new(0);
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let mut cleanup = primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .prepare_abort_multipart_upload_cleanup(&bucket, &target_key, &target_upload_id)
        .unwrap()
        .expect("target upload must be abortable");
    assert!(cleanup.parts.is_empty());
    assert!(cleanup.streaming_segments.is_empty());
    let mut forged_segment = source_segment.clone();
    forged_segment.key = target_key.clone();
    forged_segment.upload_id = target_upload_id.clone();
    cleanup.streaming_segments.push(forged_segment);
    let proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::ABORT_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Some(target_key.as_str()),
    );
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id,
            map.test_next_metadata_command_log_index(pg_id),
        ),
        MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
            bucket: bucket.clone(),
            key: target_key.clone(),
            upload_id: target_upload_id.clone(),
            cleanup: cleanup.clone(),
            bucket_write_reservation: proof,
        })),
    );
    cluster
        .validate_metadata_command_bucket_write_reservation(&command)
        .unwrap();
    force_insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);
    let error = cluster
        .drain_pending_object_metadata_commands_for_bucket(pg_id, &bucket)
        .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Metadata(crate::MetadataError::InvariantViolation {
            context: "abort multipart upload command (part segments mismatch)",
            ..
        })
    ));
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command),
        "malformed cleanup must remain pending rather than be certified as applied"
    );
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(pg_id.get())
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &target_upload_id).unwrap(),
            cleanup.upload
        );
        assert!(crate::PgMetadataStore::get_multipart_upload(&*pg, &source_upload_id).is_ok());
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(&*pg, &source_upload_id, 1).unwrap(),
            source_part
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*pg,
                &source_upload_id,
            )
            .unwrap(),
            vec![source_segment.clone()]
        );
    }
    for (shard_index, shard_key) in source_shard_keys.iter().enumerate() {
        assert!(
            cluster
                .test_payload_shard_file_exists(
                    source_segment.data_pg_id,
                    ec_shape,
                    &source_segment.segment_okh,
                    source_segment.segment_vid,
                    shard_index as u8,
                )
                .unwrap(),
            "forged abort cleanup must not delete unrelated shard {shard_key:?}"
        );
    }
}

#[test]
fn multipart_routes_bind_crossed_same_pg_upload_subjects() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let (routed_key, crossed_key) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        (
            key_for_object_pg(topology, &bucket, 1, "routed-key-"),
            key_for_object_pg(topology, &bucket, 1, "crossed-key-"),
        )
    };
    let map = Arc::new(map);
    let cluster = Arc::new(crate::StorageCluster::from_static_local_map(map).unwrap());
    create_test_bucket(&cluster, &bucket);

    let upload_id = upload_id_from_label("crossedlistparts");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: crossed_key.clone(),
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
            &crossed_key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &crossed_key, &upload_id)
        .unwrap();
    let authorized_list_parts =
        crate::AuthorizedMultipartUploadListParts::assume_authorized(upload.clone());
    let bucket_incarnation = cluster
        .load_bucket_snapshot(&bucket, crate::BucketSnapshotRequest::default())
        .unwrap()
        .bucket_incarnation_read_subject();
    let crossed_bucket = crate::BucketName::try_from("crossed-bucket".to_string()).unwrap();
    create_test_bucket(&cluster, &crossed_bucket);
    let crossed_bucket_incarnation = cluster
        .load_bucket_snapshot(&crossed_bucket, crate::BucketSnapshotRequest::default())
        .unwrap()
        .bucket_incarnation_read_subject();

    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&bucket, &routed_key)
        .unwrap();
    let crossed_route = admission
        .active_multipart_object_route(&bucket, &crossed_key)
        .unwrap();
    let crossed_bucket_error = crossed_route
        .authorize_multipart_upload_completion(
            crate::MultipartUploadCompletionCandidate::from_record(upload.clone()),
            &crossed_bucket_incarnation,
        )
        .unwrap_err();
    assert_eq!(
        crossed_bucket_error.kind(),
        crate::MultipartManagementFailureKind::InternalError
    );
    assert_eq!(
        crossed_bucket_error.diagnostic_cause_label(),
        "invalid_request"
    );
    let authorized_completion = crossed_route
        .authorize_multipart_upload_completion(
            crate::MultipartUploadCompletionCandidate::from_record(upload.clone()),
            &bucket_incarnation,
        )
        .unwrap()
        .0;
    assert_eq!(
        crossed_route
            .load_in_progress_multipart_upload(&upload_id)
            .unwrap()
            .upload_id,
        upload_id
    );
    assert!(matches!(
        route.load_in_progress_multipart_upload(&upload_id),
        Err(crate::ObjectPgActionError::Metadata(
            crate::MetadataError::NoSuchUpload { .. }
        ))
    ));
    let missing_part_upload = route
        .load_multipart_upload_for_part(&upload_id)
        .unwrap_err();
    assert_eq!(
        missing_part_upload.kind(),
        crate::MultipartManagementFailureKind::NoSuchUpload
    );
    let authorized_part = crossed_route
        .load_multipart_upload_for_part(&upload_id)
        .unwrap()
        .into_authorized_part(7);
    let session_id = crate::SessionId::try_from("41".repeat(16)).unwrap();
    let error = route
        .create_upload_part_stream_session(authorized_part, &session_id)
        .unwrap_err();
    assert_eq!(error.kind(), crate::StreamUploadFailureKind::InternalError);
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
    let error = route
        .list_parts_for_authorized_upload(&authorized_list_parts, None, 1_000)
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::MultipartManagementFailureKind::InternalError
    );
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
    let error = route
        .load_multipart_completion_snapshot(authorized_completion, &[])
        .unwrap_err();
    assert_eq!(
        error.kind(),
        crate::MultipartCompletionFailureKind::InternalError
    );
    assert_eq!(error.diagnostic_cause_label(), "store_topology_failure");
}

#[test]
fn multipart_upload_lookup_fails_closed_while_metadata_pg_is_peering() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map =
        Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap());
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let object_pg = cluster.object_metadata_pg_id(&bucket, &key);
    let upload_id = upload_id_from_label("peeringlookuplock");
    create_test_bucket(&cluster, &bucket);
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
    drop(cluster);

    Arc::get_mut(&mut map)
        .unwrap()
        .pg_routes
        .get_mut(&PgId::new(object_pg))
        .unwrap()
        .state = PgState::Peering;
    let cluster = crate::StorageCluster::from_static_local_map(map).unwrap();

    let err = cluster
        .load_multipart_upload(&bucket, &key, &upload_id)
        .unwrap_err();
    assert!(matches!(
        err,
        crate::BucketSnapshotLoadError::Store(StoreError::PgNotActive {
            pg_id,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Peering,
        }) if pg_id == object_pg
    ));
}

#[test]
fn multipart_create_terminal_install_conflict_reinspects_before_draining_newer_command() {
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
    let bucket = bucket_for_pg(topology, 1, "mpu-create-pending-race-");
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

    let winner_payload = b"winner before multipart create";
    let winner_reservation_id =
        crate::SessionId::try_from("77777777777777777777777777777777".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &key,
        winner_generation_id,
        0,
        &[0x96; 16],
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
            segment_okh: [0x96; 16],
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
                        crate::SessionId::try_from("79".repeat(16)).unwrap(),
                        GenerationId::new(204).unwrap(),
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

    let upload_id = upload_id_from_label("mpucreatependingrace");
    let calls_for_action = Arc::clone(&action_calls);
    let map_for_action = Arc::clone(&first_map);
    let bucket_for_action = bucket.clone();
    let newer_command_for_action = Arc::clone(&newer_command);
    let result = first_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_, existing_object| {
                let call = calls_for_action.fetch_add(1, Ordering::SeqCst);
                assert!(
                    call < 3,
                    "multipart creation must not retry after the post-drain snapshot evaluation",
                );
                if call == 1 {
                    assert!(existing_object.is_some());
                    assert_eq!(
                        pending_metadata_command_for_test(
                            &map_for_action,
                            PgId::new(2),
                            &bucket_for_action,
                        ),
                        newer_command_for_action.lock().unwrap().clone(),
                        "multipart creation must re-evaluate its snapshot while the newer command remains pending",
                    );
                }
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
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                ))
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(result.value, ());
    assert_eq!(result.upload_id, upload_id);
    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(
        action_calls.load(Ordering::SeqCst),
        3,
        "multipart creation must evaluate once initially, once before draining the newer command, and once after draining it"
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
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        assert_eq!(upload.bucket, bucket);
        assert_eq!(upload.key, key);
    }
}

#[test]
fn multipart_create_command_id_race_drains_winner_and_reruns_authorization_action() {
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
    let bucket = bucket_for_pg(topology, 1, "mpu-create-id-race-");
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

    let winner_payload = b"winner before multipart create command id";
    let winner_reservation_id =
        crate::SessionId::try_from("78787878787878787878787878787878".to_string()).unwrap();
    let winner_generation_id = second_cluster
        .reserve_put_object_generation(&bucket, &key, &winner_reservation_id)
        .unwrap();
    let winner_written = write_encrypted_direct_put_segment_payload_shards(
        &second_cluster,
        &bucket,
        &key,
        winner_generation_id,
        0,
        &[0x97; 16],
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
            segment_okh: [0x97; 16],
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

    let slot_installed = Arc::new(AtomicBool::new(false));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let install_map = Arc::clone(&second_map);
    let install_cluster = Arc::clone(&second_cluster);
    let install_bucket = bucket.clone();
    let install_req = winner_req.clone();
    let install_once = Arc::clone(&slot_installed);
    let calls_for_action = Arc::clone(&action_calls);
    let upload_id = upload_id_from_label("mpucreateidrace");
    let result = first_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_, existing_object| {
                calls_for_action.fetch_add(1, Ordering::SeqCst);
                if existing_object.is_some() {
                    return Err("object already exists");
                }
                if !install_once.swap(true, Ordering::SeqCst) {
                    let pg_id = PgId::new(2);
                    let primary = install_map
                        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
                        .unwrap();
                    let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
                    let command = install_cluster
                        .prepare_commit_direct_put_object_command(
                            pg_id,
                            &pg,
                            &install_req,
                            &winner_written.written_shards,
                            crate::VersionId::Null,
                            install_req.bucket_write_reservation.clone(),
                        )
                        .unwrap();
                    pg.try_insert_pending_metadata_command_slot(
                        primary.node_id().as_u32(),
                        &command,
                        Some(&install_bucket),
                    )
                    .unwrap();
                }
                Ok((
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
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                ))
            },
        )
        .unwrap();
    assert!(matches!(result, Err("object already exists")));
    assert!(slot_installed.load(Ordering::SeqCst));
    assert_eq!(
        action_calls.load(Ordering::SeqCst),
        2,
        "multipart create authorization must be rerun after command-id contention"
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
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
    }
    assert_clean_metadata_command_stream(&first_map, &[2]);
}
#[test]
fn multipart_create_command_applies_to_all_acting_object_pg_nodes() {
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
    let upload_id = upload_id_from_label("mpucreatecommand");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: Some(crate::SerializedTagSet::default()),
        metadata_blob: crate::SerializedMetadataBlob::new(vec![1, 2, 3]),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::new(vec![4, 5, 6]),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: true,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };

    let outcome = cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>((11_u8, create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(outcome.value, 11);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());

    let mut generation_id = None;
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        assert_eq!(upload.bucket, bucket);
        assert_eq!(upload.key, key);
        assert_eq!(upload.initiated_at, outcome.initiated_at);
        assert_eq!(upload.tags, create.tags);
        assert_eq!(upload.metadata_blob, create.metadata_blob);
        assert_eq!(upload.system_metadata_blob, create.system_metadata_blob);
        assert_eq!(upload.initiator, create.initiator);
        assert_eq!(upload.owner, create.owner);
        assert_eq!(upload.acl_grants, create.acl_grants);
        assert_eq!(upload.public_read, create.public_read);
        assert_eq!(upload.object_lock, create.object_lock);
        assert_eq!(upload.checksum, create.checksum);
        assert_eq!(upload.encryption, create.encryption);
        if let Some(generation_id) = generation_id {
            assert_eq!(upload.object_generation_id, generation_id);
        } else {
            generation_id = Some(upload.object_generation_id);
        }
    }
}

#[test]
fn multipart_create_partial_apply_retry_reuses_pending_command() {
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
    let upload_id_key = crate::MultipartUploadIdKey::from_bytes([0x5a; 32]);
    let provisional_upload_id = upload_id_key.issue(&bucket, &key, "initiator").unwrap();
    let create = crate::CreateMultipartUploadReq {
        upload_id: provisional_upload_id.clone(),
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

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = provisional_upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CreateMultipartUpload(create)
                    if crate::MultipartUploadIdKey::has_same_issuance_identity(
                        &create.upload().upload_id,
                        &hook_upload_id,
                    ) && crate::MultipartUploadIdKey::listing_position(
                        &create.upload().upload_id,
                    )
                    .is_some_and(|position| position != (0, 0))
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected multipart create metadata command apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    cluster
        .create_multipart_upload_with_ordered_id(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone(), upload_id_key.clone()))
            },
        )
        .expect("published multipart create must hand trailing convergence to recovery")
        .expect("multipart create preparation should produce an outcome");
    drop(hook_guard);

    let pending = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("partial multipart create command must remain pending");
    let pending_listing_position = (
        pending.id().cluster_epoch().get(),
        pending.id().log_index().get(),
    );
    let MetadataCommandPayload::CreateMultipartUpload(pending_create) = pending.payload() else {
        panic!("pending command should create the multipart upload");
    };
    let ordered_upload_id = pending_create.upload().upload_id.clone();
    assert_ne!(ordered_upload_id, provisional_upload_id);
    assert!(upload_id_key.authenticates(&bucket, &key, &ordered_upload_id));
    assert_eq!(
        crate::MultipartUploadIdKey::listing_position(&ordered_upload_id),
        Some(pending_listing_position)
    );
    let primary_upload = {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        crate::PgMetadataStore::get_multipart_upload(&*pg, &ordered_upload_id).unwrap()
    };
    {
        let failed_replica = map.node(NodeId::new(2)).unwrap().storage_node();
        let pg = failed_replica.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &ordered_upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
    }

    let retry = cluster
        .create_multipart_upload_with_ordered_id(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>((7_u8, create.clone(), upload_id_key.clone()))
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(retry.value, 7);
    assert_eq!(retry.upload_id, ordered_upload_id);
    assert_eq!(retry.initiated_at, primary_upload.initiated_at);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let upload =
            crate::PgMetadataStore::get_multipart_upload(&*pg, &ordered_upload_id).unwrap();
        assert_eq!(upload.bucket, bucket);
        assert_eq!(upload.key, key);
        assert_eq!(upload.initiated_at, primary_upload.initiated_at);
        assert_eq!(
            upload.object_generation_id,
            primary_upload.object_generation_id
        );
    }
}

#[test]
fn multipart_create_waits_after_transferring_unrelated_authorized_recovery() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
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
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let pg_id = PgId::new(object_pg);
    let pending = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            cluster.operation_epoch(),
            pg_id,
            map.test_next_metadata_command_log_index(pg_id),
        ),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            key.clone(),
            crate::tests::stream_session_id("mpu-wait"),
            crate::GenerationId::MIN,
            crate::clock::current_time_millis(),
        )),
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending);

    let checksum = pending.checksum_crc64();
    let inject_transfer = Arc::new(AtomicBool::new(true));
    let inject_transfer_for_hook = Arc::clone(&inject_transfer);
    let (transfer_reached_tx, transfer_reached_rx) = std::sync::mpsc::sync_channel(1);
    let _apply_hook =
        cluster.test_install_metadata_command_apply_attempt_hook(Arc::new(move |candidate| {
            if candidate.checksum_crc64() == checksum
                && inject_transfer_for_hook.swap(false, Ordering::SeqCst)
            {
                transfer_reached_tx.send(()).unwrap();
                return Err(StoreError::RouteMapExpired {
                    cluster_epoch: candidate.id().cluster_epoch(),
                    valid_until_ms: 1,
                    now_ms: 2,
                });
            }
            Ok(())
        }));

    let upload_id = upload_id_from_label("mpuauthwait");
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

    let create_result = thread::scope(|scope| {
        let (create_tx, create_rx) = std::sync::mpsc::sync_channel(1);
        let create_cluster = &cluster;
        let create_bucket = &bucket;
        let create_key = &key;
        let create_request = &create;
        scope.spawn(move || {
            create_tx
                .send(create_cluster.create_multipart_upload(
                    create_bucket,
                    create_key,
                    crate::BucketSnapshotRequest::default(),
                    |_snapshot, existing_object| {
                        assert!(existing_object.is_none());
                        Ok::<_, ()>(((), create_request.clone()))
                    },
                ))
                .unwrap();
        });

        transfer_reached_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("multipart create did not transfer the unrelated pending command");
        let handoff_deadline = Instant::now() + Duration::from_secs(5);
        while !cluster.test_metadata_command_recovery_awaiting_authorized(pg_id, &pending) {
            assert!(
                Instant::now() < handoff_deadline,
                "multipart create did not relinquish unrelated recovery authority"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            matches!(
                create_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ),
            "multipart create returned before authorized recovery advanced the command"
        );
        assert_eq!(
            cluster
                .drain_pending_metadata_command_with_authorized_recovery_route(
                    pg_id, &pending, &cluster,
                )
                .unwrap(),
            PendingMetadataCommandOutcome::Applied
        );
        create_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("multipart create did not finish after authorized recovery")
    });

    let outcome = create_result
        .expect("multipart create must wait for unrelated authorized recovery")
        .expect("multipart create action must succeed");
    assert_eq!(outcome.upload_id, upload_id);
    assert!(!inject_transfer.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
}

#[test]
fn multipart_create_partial_apply_reopens_and_converges() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).expect("open local map");
    let (bucket, key, object_pg, _data_pg, bucket_pg) = {
        let topology = map
            .nodes
            .get(&NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let (bucket, key, object_pg, data_pg) =
            bucket_key_with_distinct_object_and_data_pg(topology);
        let bucket_pg = topology.bucket_pg_for(&bucket);
        (bucket, key, object_pg, data_pg, bucket_pg)
    };
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("mpucreatereopen");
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

    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::CreateMultipartUpload(create)
                    if create.upload().upload_id == hook_upload_id
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::StorageRpc {
                        node_id: node_id.as_u32(),
                        operation: "apply metadata command",
                        failure: crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                        detail: crate::StorageNodeFailureDetail::new(
                            "injected multipart create reopen failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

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
        .expect("published multipart create must hand trailing convergence to recovery")
        .expect("multipart create preparation should produce an outcome");
    drop(hook_guard);
    assert!(!fail_once.load(Ordering::SeqCst));
    let pending = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket);
    assert!(
        pending.is_some(),
        "partial multipart create command must remain durable before reopen"
    );
    let pending = pending.unwrap();
    assert!(
        matches!(
            pending.payload(),
            MetadataCommandPayload::CreateMultipartUpload(create)
                if create.bucket_write_reservation().operation_kind == "create-multipart-upload"
        ),
        "partial multipart create command must carry the bucket write reservation proof"
    );
    {
        let bucket_primary = map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg))
            .unwrap();
        let bucket_pg_store = bucket_primary.storage_node().get_pg(bucket_pg).unwrap();
        assert_eq!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket,)
                .unwrap()
                .len(),
            1
        );
    }
    let primary_upload = {
        let primary = map.node(NodeId::new(0)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap()
    };
    drop(cluster);
    drop(map);

    let reopened = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("reopen local map with in-flight multipart create");
    let reopened = Arc::new(reopened);
    assert!(
        pending_metadata_command_for_test(&reopened, PgId::new(object_pg), &bucket).is_none(),
        "open-time recovery should converge and clear the partial create command"
    );

    for node_id in node_ids {
        let node = reopened.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        assert_eq!(upload.bucket, bucket);
        assert_eq!(upload.key, key);
        assert_eq!(upload.initiated_at, primary_upload.initiated_at);
        assert_eq!(
            upload.object_generation_id,
            primary_upload.object_generation_id
        );
    }
    {
        let bucket_primary = reopened
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(bucket_pg))
            .unwrap();
        let bucket_pg_store = bucket_primary.storage_node().get_pg(bucket_pg).unwrap();
        assert!(crate::PgMetadataStore::durable_bucket_write_reservations(
            &*bucket_pg_store,
            &bucket,
        )
        .unwrap()
        .is_empty());
    }
    assert_clean_metadata_command_stream(&reopened, &[bucket_pg, object_pg]);
}

#[test]
fn multipart_create_retry_rejects_same_request_with_mismatched_generation() {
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
    let upload_id = upload_id_from_label("mpurowmismatch");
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
    {
        let primary = map.node(NodeId::new(0)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        let mismatched_generation =
            crate::GenerationId::new(upload.object_generation_id.get() + 1).unwrap();
        pg.test_force_multipart_upload_object_generation(&upload_id, mismatched_generation)
            .unwrap();
    }

    let err = cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::BucketSnapshotLoadError::Metadata(crate::MetadataError::InvariantViolation {
                context: "create multipart upload existing upload mismatch",
                ..
            })
        ),
        "expected exact multipart upload row mismatch, got {err:?}"
    );
}

#[test]
fn multipart_abort_command_removes_upload_from_all_acting_object_pg_nodes() {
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

    let first_upload_id = upload_id_from_label("mpuabortonallnodes");
    let first_create = crate::CreateMultipartUploadReq {
        upload_id: first_upload_id.clone(),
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
                Ok::<_, ()>(((), first_create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &first_upload_id)
        .unwrap());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &first_upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &first_upload_id,
        TerminalMultipartOutcome::Aborted,
    );

    let second_upload_id = upload_id_from_label("mpuabortedfresh");
    let second_create = crate::CreateMultipartUploadReq {
        upload_id: second_upload_id.clone(),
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
                Ok::<_, ()>(((), second_create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let mut second_generation = None;
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &second_upload_id).unwrap();
        assert_eq!(upload.bucket, bucket);
        assert_eq!(upload.key, key);
        if let Some(second_generation) = second_generation {
            assert_eq!(upload.object_generation_id, second_generation);
        } else {
            second_generation = Some(upload.object_generation_id);
        }
    }
}

#[test]
fn multipart_abort_partial_apply_retry_cleans_uploaded_part_payload() {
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
    let upload_id = upload_id_from_label("mpuabandretryclean");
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

    let part_number = 1;
    let (shard_keys, _uploaded_part, uploaded_segment, _encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &key,
            &upload_id,
            part_number,
            [0xAB; 16],
            b"uploaded part payload",
        );
    let data_pg_id = uploaded_segment.data_pg_id;
    let segment_okh = uploaded_segment.segment_okh;
    let part_vid = uploaded_segment.segment_vid;

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = upload_id.clone();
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
                            "injected multipart abort metadata command apply failure".to_owned(),
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    assert!(matches!(
        cluster.abort_multipart_upload(&bucket, &key, &upload_id),
        Err(crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery)
    ));
    drop(hook_guard);

    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_some(),
        "partial multipart abort command must remain pending with cleanup refs"
    );
    {
        let replica_pg = map
            .node(NodeId::new(2))
            .unwrap()
            .storage_node()
            .get_pg(object_pg)
            .unwrap();
        let upload =
            crate::PgMetadataStore::get_multipart_upload(&*replica_pg, &upload_id).unwrap();
        assert_eq!(upload.state, crate::UploadState::InProgress);
        assert!(
            crate::PgMetadataStore::get_multipart_part(&*replica_pg, &upload_id, part_number)
                .is_ok()
        );
    }
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(cluster
            .test_payload_shard_file_exists(
                data_pg_id,
                ec_shape,
                &segment_okh,
                part_vid,
                shard_index
            )
            .unwrap());
    }

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
    }
    for (shard_index, key) in shard_keys.iter().enumerate() {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    data_pg_id,
                    ec_shape,
                    &segment_okh,
                    part_vid,
                    shard_index as u8
                )
                .unwrap(),
            "retrying pending abort should delete placed shard {key:?}"
        );
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
}

#[test]
fn multipart_abort_committed_response_loss_retry_sees_terminal_abort() {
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
    let upload_id = upload_id_from_label("mpuabrtlostresp");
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

    let part_number = 1;
    let (shard_keys, _uploaded_part, uploaded_segment, _encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &key,
            &upload_id,
            part_number,
            [0xAC; 16],
            b"uploaded part payload for committed abort retry",
        );
    let data_pg_id = uploaded_segment.data_pg_id;
    let segment_okh = uploaded_segment.segment_okh;
    let part_vid = uploaded_segment.segment_vid;

    let _serial = lock_metadata_command_apply_hook_test();
    let hook_guard =
        cluster.test_install_after_object_metadata_command_publish_hook(Arc::new(|| {
            Err(crate::ObjectPgActionError::InvalidRequest {
                reason: "injected multipart abort response loss".to_string(),
            })
        }));

    let first_err = cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap_err();
    assert!(
        matches!(
            first_err,
            crate::ObjectPgActionError::InvalidRequest { ref reason }
                if reason == "injected multipart abort response loss"
        ),
        "expected injected post-commit multipart abort response-loss error, got {first_err:?}"
    );
    drop(hook_guard);

    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    for (shard_index, key) in shard_keys.iter().enumerate() {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    data_pg_id,
                    ec_shape,
                    &segment_okh,
                    part_vid,
                    shard_index as u8
                )
                .unwrap(),
            "committed abort should delete placed shard {key:?} before response loss"
        );
    }

    let retried = cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    assert!(
        !retried,
        "storage-level retry after committed abort should observe the terminal NoSuchUpload state"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    assert_bucket_write_reservations_released(&map, &bucket);
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn multipart_abort_partial_apply_reopens_and_converges() {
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
    let upload_id = upload_id_from_label("mpuabortreopen");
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

    let (shard_keys, _uploaded_part, uploaded_segment, _encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &key,
            &upload_id,
            1,
            [0xAC; 16],
            b"uploaded part payload before abort reopen",
        );

    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::AbortMultipartUpload(abort)
                    if abort.upload_id == hook_upload_id
                        && node_id == NodeId::new(2)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::Io {
                        context: "injected multipart abort reopen failure",
                        source: std::io::Error::other("injected multipart abort reopen failure"),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    assert!(matches!(
        cluster.abort_multipart_upload(&bucket, &key, &upload_id),
        Err(crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery)
    ));
    drop(hook_guard);
    let pending = pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket)
        .expect("partial abort must leave a durable primary pending slot before reopen");
    drop(cluster);
    drop(map);

    let reopened = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("reopen local map with in-flight multipart abort");
    let reopened = Arc::new(reopened);
    let reopened_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&reopened)).unwrap();
    assert_eq!(
        pending_metadata_command_for_test(&reopened, PgId::new(object_pg), &bucket),
        Some(pending),
        "reopen must retain the exact cleanup envelope"
    );

    for node_id in node_ids {
        let node = reopened.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_part(&*pg, &upload_id, 1),
            Err(crate::MetadataError::PartNotFound { .. })
        ));
        assert!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(&*pg, &upload_id,)
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        reopened_cluster
            .drain_pending_metadata_commands_for_static_map()
            .unwrap(),
        1
    );
    for shard_key in shard_keys {
        assert!(!reopened_cluster
            .test_shard_exists(uploaded_segment.data_pg_id, &shard_key)
            .unwrap());
        assert!(!reopened_cluster
            .test_payload_shard_file_exists(
                uploaded_segment.data_pg_id,
                ec_shape,
                &uploaded_segment.segment_okh,
                uploaded_segment.segment_vid,
                shard_key.shard_index().get(),
            )
            .unwrap());
    }
    assert!(!reopened_cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(pending_metadata_command_for_test(&reopened, PgId::new(object_pg), &bucket).is_none());
    assert_terminal_multipart_upload_invariants(
        &reopened,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    assert_clean_metadata_command_stream(&reopened, &[object_pg]);
}

#[test]
fn multipart_abort_retries_after_pending_install_conflict() {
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
    let upload_id = upload_id_from_label("mpuabortinstall");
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

    let pg_id = PgId::new(object_pg);
    let unrelated_session_id = crate::SessionId::try_from("37".repeat(16)).unwrap();
    let injected = Arc::new(AtomicBool::new(false));
    let injected_for_hook = Arc::clone(&injected);
    let map_for_hook = Arc::clone(&map);
    let bucket_for_hook = bucket.clone();
    let key_for_hook = key.clone();
    let session_for_hook = unrelated_session_id.clone();
    let proof_for_hook = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let command_epoch = cluster.operation_epoch();
    let _hook_guard =
            cluster.test_install_before_abort_multipart_pending_install_hook(Arc::new(move || {
                if injected_for_hook.swap(true, Ordering::SeqCst) {
                    return;
                }
                let command = MetadataCommandEnvelope::new(
                    crate::metadata_command::MetadataCommandId::new(
                        command_epoch,
                        pg_id,
                        map_for_hook.test_next_metadata_command_log_index(pg_id),
                    ),
                    MetadataCommandPayload::CreateStreamUpload(Box::new(
                        crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                            crate::CreateStreamUploadReq {
                                session_id: session_for_hook.clone(),
                                bucket: bucket_for_hook.clone(),
                                key: key_for_hook.clone(),
                                target: crate::StreamUploadTarget::PutObject,
                                encryption: crate::tests::metadata_only_test_encryption(),
                            },
                            next_stream_generation_for_test(&map_for_hook, pg_id, &bucket_for_hook, &key_for_hook),
                            123,
                            None,
                            proof_for_hook.clone(),
                        ),
                    )),
                );
                insert_pending_metadata_command_for_test(
                    &map_for_hook,
                    pg_id,
                    &bucket_for_hook,
                    &command,
                );
            }));

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(
        injected.load(Ordering::SeqCst),
        "test hook must exercise the abort pending-install conflict window"
    );
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        let session =
            crate::PgMetadataStore::get_stream_upload(&*pg, &unrelated_session_id).unwrap();
        assert_eq!(session.bucket, bucket);
        assert_eq!(session.key, key);
        assert_eq!(session.target, crate::StreamUploadTarget::PutObject);
    }
}

fn assert_multipart_abort_matching_pending_install_race_returns_success(authorized: bool) {
    let _serial = lock_metadata_command_apply_hook_test();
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
    let upload_id = upload_id_from_label(if authorized {
        "mpuabortsameauth"
    } else {
        "mpuabortsame"
    });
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
    let authorized_upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();

    let pg_id = PgId::new(object_pg);
    let cleanup = {
        let primary = map
            .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
            .unwrap();
        let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
        pg.prepare_abort_multipart_upload_cleanup(&bucket, &key, &upload_id)
            .unwrap()
            .expect("upload is still abortable")
    };
    let bucket_write_reservation = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        "abort-multipart-upload",
        Some(key.as_str()),
    );
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id,
            map.test_next_metadata_command_log_index(pg_id),
        ),
        MetadataCommandPayload::AbortMultipartUpload(Box::new(AbortMultipartUploadCommand {
            bucket: bucket.clone(),
            key: key.clone(),
            upload_id: upload_id.clone(),
            cleanup,
            bucket_write_reservation,
        })),
    );
    let inserted = Arc::new(AtomicBool::new(false));
    let inserted_for_hook = Arc::clone(&inserted);
    let map_for_hook = Arc::clone(&map);
    let bucket_for_hook = bucket.clone();
    let command_for_hook = command.clone();
    let _hook_guard =
        cluster.test_install_before_abort_multipart_pending_install_hook(Arc::new(move || {
            if inserted_for_hook.swap(true, Ordering::SeqCst) {
                return;
            }
            insert_pending_metadata_command_for_test(
                &map_for_hook,
                pg_id,
                &bucket_for_hook,
                &command_for_hook,
            );
        }));

    let aborted = if authorized {
        cluster
            .abort_authorized_multipart_upload(
                &crate::AuthorizedMultipartUploadAbort::assume_authorized(authorized_upload),
            )
            .unwrap()
    } else {
        cluster
            .abort_multipart_upload(&bucket, &key, &upload_id)
            .unwrap()
    };

    assert!(aborted);
    assert!(inserted.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn multipart_abort_matching_pending_install_race_returns_success() {
    assert_multipart_abort_matching_pending_install_race_returns_success(false);
}

#[test]
fn authorized_multipart_abort_matching_pending_install_race_returns_success() {
    assert_multipart_abort_matching_pending_install_race_returns_success(true);
}

#[test]
fn authorized_multipart_abort_rejects_stale_upload_row() {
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
    let upload_id = upload_id_from_label("authabortstale");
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

    let authorized = crate::AuthorizedMultipartUploadAbort::assume_authorized(
        cluster
            .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
            .unwrap(),
    );
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        crate::PgMetadataStore::set_upload_state(&*pg, &upload_id, crate::UploadState::Completing)
            .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }

    assert!(
        !cluster
            .abort_authorized_multipart_upload(&authorized)
            .unwrap(),
        "authorized abort must not apply a stale authorization snapshot"
    );
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id)
                .unwrap()
                .state,
            crate::UploadState::Completing
        );
    }
}

#[test]
fn control_plane_peering_multipart_abort_old_primary_fails_closed_without_mutation() {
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
                            .join(format!("abort-node-{}.sock", node_id.as_u32()))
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
                    .join("abort-storage")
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
    let (bucket, key, object_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let bucket = bucket_for_pg(topology, 1, "multipart-abort-peering-");
        let object_pg = 2;
        let key = key_for_object_pg(topology, &bucket, object_pg, "object-");
        (bucket, key, object_pg)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let upload_id = upload_id_from_label("peeringabort");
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
    source_cluster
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
    let part_number = 1;
    let (_shard_keys, uploaded_part, uploaded_segment, _encrypted) =
        upload_streamed_test_multipart_part(
            &source_cluster,
            &bucket,
            &key,
            &upload_id,
            part_number,
            [0xa6; 16],
            b"multipart abort peering preserved part payload",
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
        .abort_multipart_upload(&bucket, &key, &upload_id)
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
        "old-primary multipart abort should fail closed after control-plane Peering transition, got {err:?}"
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
            "old-primary multipart abort must not append an object-PG command on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary multipart abort must not leave a source-epoch pending command on node {node_id:?}"
        );
        assert!(
            pg.pending_metadata_command_envelope(node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary multipart abort must not leave a current-epoch pending command on node {node_id:?}"
        );
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        assert_eq!(upload.state, crate::UploadState::InProgress);
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(&*pg, &upload_id, part_number).unwrap(),
            uploaded_part,
            "old-primary multipart abort must preserve uploaded part row on node {node_id:?}"
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(&*pg, &upload_id)
                .unwrap(),
            vec![uploaded_segment.clone()],
            "old-primary multipart abort must preserve uploaded part segment row on node {node_id:?}"
        );
    }
    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    let bucket_primary = current_map
        .metadata_pg_primary_node(current_epoch, PgId::new(bucket_pg))
        .unwrap();
    let bucket_pg_store = bucket_primary.storage_node().get_pg(bucket_pg).unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket)
            .unwrap()
            .is_empty(),
        "old-primary multipart abort must not leak a bucket write reservation"
    );
}

#[test]
fn multipart_abort_drains_pending_completion_before_aborting() {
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
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "completewinsabort");
    let pg_id = PgId::new(object_pg);
    let last_modified_millis = 987_656;
    let (pending_completion, write_sequence) = pending_multipart_completion_command_for_test(
        &map,
        &cluster,
        pg_id,
        &req,
        last_modified_millis,
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending_completion);

    assert!(
        !cluster
            .abort_multipart_upload(&bucket, &key, &req.upload_id)
            .unwrap(),
        "abort should observe that the pending completion won the upload lifecycle"
    );
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    expected_segment.version_id = crate::VersionId::Null.to_u64();
    let outcome = crate::CompleteMultipartCommitOutcome {
        version_id: crate::VersionId::Null,
        stale_payload_generation_id: None,
        live_tags: req.tags.clone(),
        live_size: req.size,
        live_last_modified: last_modified_millis,
    };
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        object_pg,
        &req,
        &expected_segment,
        &outcome,
        write_sequence,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn multipart_abort_pending_install_conflict_cleans_upload_part_stream_session_and_segments() {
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
    let upload_id = upload_id_from_label("mpuabortstream");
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

    let pg_id = PgId::new(object_pg);
    let session_id = crate::SessionId::try_from("38".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
            1,
            &session_id,
        )
        .unwrap();
    let first_payload = b"copied segment before abort pending conflict";
    let first_encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(first_payload, 1, 0);
    let first_segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &session_id,
        0,
        &first_encrypted,
    );
    let second_payload = b"second copied segment before abort pending conflict";
    let second_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(second_payload, 1, 1);
    let second_segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &session_id,
        1,
        &second_encrypted,
    );
    assert_encrypted_test_stream_segment_stored(&cluster, &first_segment, &first_encrypted);
    assert_encrypted_test_stream_segment_stored(&cluster, &second_segment, &second_encrypted);

    let raced_session_id = crate::SessionId::try_from("3a".repeat(16)).unwrap();
    let injected = Arc::new(AtomicBool::new(false));
    let injected_for_hook = Arc::clone(&injected);
    let map_for_hook = Arc::clone(&map);
    let bucket_for_hook = bucket.clone();
    let key_for_hook = key.clone();
    let upload_for_hook = upload_id.clone();
    let session_for_hook = raced_session_id.clone();
    let proof_for_hook = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let command_epoch = cluster.operation_epoch();
    let _hook_guard =
            cluster.test_install_before_abort_multipart_pending_install_hook(Arc::new(move || {
                if injected_for_hook.swap(true, Ordering::SeqCst) {
                    return;
                }
                let command = MetadataCommandEnvelope::new(
                    crate::metadata_command::MetadataCommandId::new(
                        command_epoch,
                        pg_id,
                        map_for_hook.test_next_metadata_command_log_index(pg_id),
                    ),
                    MetadataCommandPayload::CreateStreamUpload(Box::new(
                        crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                            crate::CreateStreamUploadReq {
                                session_id: session_for_hook.clone(),
                                bucket: bucket_for_hook.clone(),
                                key: key_for_hook.clone(),
                                target: crate::StreamUploadTarget::UploadPart {
                                    upload_id: upload_for_hook.clone(),
                                    part_number: 1,
                                },
                                encryption: sse_s3_multipart_test_encryption(),
                            },
                            next_stream_generation_for_test(&map_for_hook, pg_id, &bucket_for_hook, &key_for_hook),
                            123,
                            None,
                            proof_for_hook.clone(),
                        ),
                    )),
                );
                insert_pending_metadata_command_for_test(
                    &map_for_hook,
                    pg_id,
                    &bucket_for_hook,
                    &command,
                );
            }));

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(
        injected.load(Ordering::SeqCst),
        "test hook must exercise the UploadPart stream creation conflict window"
    );
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &raced_session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
    for (segment, encrypted) in [
        (&first_segment, &first_encrypted),
        (&second_segment, &second_encrypted),
    ] {
        let mut readback = Vec::new();
        let error = cluster
            .read_segment_payload_stored_bytes_into(
                encrypted_test_stream_segment_read_request(segment, encrypted),
                &mut readback,
            )
            .unwrap_err();
        assert!(
            matches!(error, StoreError::NotFound),
            "abort must clean copied UploadPart staged payload after contention: {error:?}"
        );
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn multipart_abort_pending_install_conflict_cleans_committed_stream_part() {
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
    let upload_id = upload_id_from_label("mpuabortfinpart");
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

    let session_id = crate::SessionId::try_from("3b".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
            1,
            &session_id,
        )
        .unwrap();
    let payload = b"streamed part finalized while abort waits for pending slot";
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

    let pg_id = PgId::new(object_pg);
    let injected = Arc::new(AtomicBool::new(false));
    let injected_for_hook = Arc::clone(&injected);
    let map_for_hook = Arc::clone(&map);
    let bucket_for_hook = bucket.clone();
    let key_for_hook = key.clone();
    let upload_for_hook = upload_id.clone();
    let session_for_hook = session_id.clone();
    let proof_for_hook = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let command_epoch = cluster.operation_epoch();
    let _hook_guard =
        cluster.test_install_before_abort_multipart_pending_install_hook(Arc::new(move || {
            if injected_for_hook.swap(true, Ordering::SeqCst) {
                return;
            }
            let primary = map_for_hook
                .metadata_pg_primary_node(command_epoch, pg_id)
                .unwrap();
            let pg = primary.storage_node().get_pg(pg_id.get()).unwrap();
            let upload =
                crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_for_hook).unwrap();
            let staging_segments =
                crate::PgMetadataStore::list_stream_segments(&*pg, &session_for_hook).unwrap();
            let part_generation = crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket_for_hook,
                &key_for_hook,
                &session_for_hook,
            )
            .unwrap();
            let payload_crc64 =
                staging_segments
                    .iter()
                    .fold(checksum::crc64::checksum(&[]), |crc64, segment| {
                        checksum::crc64::combine(crc64, segment.payload_crc64, segment.size)
                    });
            let part = crate::MultipartPartRecord {
                upload_id: upload_for_hook.clone(),
                part_number: 1,
                generation: 0,
                size: staging_segments.iter().map(|segment| segment.size).sum(),
                payload_crc64,
                etag: vec![0x3b; 8],
                etag_kind: crate::EtagKind::Crc64,
                part_vid: part_generation,
                placement_cluster_epoch: staging_segments[0].placement_cluster_epoch,
                ec_k: staging_segments[0].ec_k,
                ec_m: staging_segments[0].ec_m,
                last_modified: 123_456,
                checksum: None,

                published_segment_cutoff: pg
                    .load_stream_published_segment_cutoff(&session_for_hook)
                    .unwrap(),
            };
            let segments = staging_segments
                .iter()
                .map(|staged| crate::MultipartPartSegmentRecord {
                    shard_integrity: staged.shard_integrity.clone(),
                    bucket: bucket_for_hook.clone(),
                    key: key_for_hook.clone(),
                    upload_id: upload_for_hook.clone(),
                    version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
                    part_number: 1,
                    segment_index: staged.segment_index,
                    size: staged.size,
                    segment_crc64: staged.segment_crc64,
                    segment_okh: staged.segment_okh,
                    segment_vid: staged.segment_vid,
                    data_pg_id: staged.data_pg_id,
                    placement_cluster_epoch: staged.placement_cluster_epoch,
                    ec_k: staged.ec_k,
                    ec_m: staged.ec_m,
                })
                .collect::<Vec<_>>();
            let log_index = pg.max_metadata_command_log_index(command_epoch).unwrap() + 1;
            let command = MetadataCommandEnvelope::new(
                MetadataCommandId::new(
                    command_epoch,
                    pg_id,
                    MetadataCommandLogIndex::new(log_index).unwrap(),
                ),
                MetadataCommandPayload::CommitStreamPart(Box::new(CommitStreamPartCommand {
                    bucket: bucket_for_hook.clone(),
                    key: key_for_hook.clone(),
                    session_id: session_for_hook.clone(),
                    upload,
                    part,
                    segments,
                    existing_part: None,
                    displaced_segments: Vec::new(),
                    bucket_write_reservation: proof_for_hook.clone(),
                })),
            );
            pg.try_insert_pending_metadata_command_slot(
                primary.node_id().as_u32(),
                &command,
                Some(&bucket_for_hook),
            )
            .unwrap();
        }));

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(
        injected.load(Ordering::SeqCst),
        "test hook must exercise the stream-part finalize conflict window"
    );
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());

    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_part(&*pg, &upload_id, 1),
            Err(crate::MetadataError::PartNotFound { .. })
        ));
        assert!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(&*pg, &upload_id,)
                .unwrap()
                .is_empty()
        );
    }
    let mut readback = Vec::new();
    let error = cluster
        .read_segment_payload_stored_bytes_into(
            encrypted_test_stream_segment_read_request(&segment, &encrypted),
            &mut readback,
        )
        .unwrap_err();
    assert!(
        matches!(error, StoreError::NotFound),
        "abort must clean stream part payload after finalize wins the slot: {error:?}"
    );
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
    assert_clean_metadata_command_stream(&map, &[object_pg]);
}

#[test]
fn upload_part_stream_create_pending_install_race_reloads_after_abort() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut first_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("open first local map");
    let topology = first_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "upload-part-create-race-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut first_map, 1, NodeId::new(1));
    set_route_primary(&mut first_map, 2, NodeId::new(1));

    let mut second_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("open second local map");
    set_route_primary(&mut second_map, 1, NodeId::new(1));
    set_route_primary(&mut second_map, 2, NodeId::new(1));

    let first_map = Arc::new(first_map);
    let second_map = Arc::new(second_map);
    let first_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&first_map)).unwrap();
    create_test_bucket(&first_cluster, &bucket);
    let upload_id = upload_id_from_label("partcreateabort");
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
    first_cluster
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
    let upload = first_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();

    let pg_id = PgId::new(2);
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let hook_map = Arc::clone(&second_map);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_upload = upload.clone();
    let hook_upload_id = upload_id.clone();
    let hook_bucket_write_reservation = acquire_test_bucket_write_proof(
        &first_cluster,
        &bucket,
        "abort-multipart-upload",
        Some(key.as_str()),
    );
    let _hook_guard = first_cluster.test_install_before_metadata_command_pending_install_hook(
        Arc::new(move || {
            if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                return;
            }
            let command = MetadataCommandEnvelope::new(
                MetadataCommandId::new(
                    ClusterEpoch::INITIAL,
                    pg_id,
                    hook_map.test_next_metadata_command_log_index(pg_id),
                ),
                MetadataCommandPayload::AbortMultipartUpload(Box::new(
                    AbortMultipartUploadCommand {
                        bucket: hook_bucket.clone(),
                        key: hook_key.clone(),
                        upload_id: hook_upload_id.clone(),
                        cleanup: crate::AbortMultipartUploadCleanup {
                            prepared_segments: Vec::new(),
                            published_segment_cutoff: None,
                            upload: hook_upload.clone(),
                            parts: Vec::new(),
                            streaming_segments: Vec::new(),
                            stream_uploads: Vec::new(),
                            stream_upload_segments: Vec::new(),
                        },
                        bucket_write_reservation: hook_bucket_write_reservation.clone(),
                    },
                )),
            );
            insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &command);
        }),
    );

    let session_id = crate::SessionId::try_from("52".repeat(16)).unwrap();
    let err = first_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap_err();

    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Metadata(crate::MetadataError::NoSuchUpload { .. })
        ),
        "expected upload-part session create to reload after abort, got {err:?}"
    );
    assert!(hook_ran.load(Ordering::SeqCst));
    assert!(pending_metadata_command_for_test(&first_map, pg_id, &bucket).is_none());
    for node_id in node_ids {
        let node = first_map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
    assert_clean_metadata_command_stream(&first_map, &[pg_id.get()]);
}

#[test]
fn upload_part_stream_create_install_error_preserves_pending_owner_proof() {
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
    let bucket = bucket_for_pg(topology, 1, "upload-part-create-proof-owner-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    set_route_primary(&mut map, 1, NodeId::new(1));
    set_route_primary(&mut map, 2, NodeId::new(1));
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let owned_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let unowned_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let ambiguous_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let pg_id = PgId::new(2);
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            pg_id,
            map.test_next_metadata_command_log_index(pg_id),
        ),
        MetadataCommandPayload::CreateStreamUpload(Box::new(
            crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation(
                crate::CreateStreamUploadReq {
                    session_id: crate::SessionId::try_from("54".repeat(16)).unwrap(),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    target: crate::StreamUploadTarget::UploadPart {
                        upload_id: upload_id_from_label("proofowner"),
                        part_number: 1,
                    },
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                456,
                owned_proof.clone(),
            ),
        )),
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &command);

    cluster
        .test_release_upload_part_stream_create_proof_unless_pending_owner(
            pg_id,
            &bucket,
            &owned_proof,
        )
        .unwrap();
    cluster
        .test_release_upload_part_stream_create_proof_unless_pending_owner(
            pg_id,
            &bucket,
            &unowned_proof,
        )
        .unwrap();
    let object_primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    object_primary
        .storage_node()
        .get_pg(pg_id.get())
        .unwrap()
        .fail_next_pending_slot_inspection();
    let ownership_error = cluster
        .test_release_upload_part_stream_create_proof_unless_pending_owner(
            pg_id,
            &bucket,
            &ambiguous_proof,
        )
        .unwrap_err();
    assert!(matches!(
        ownership_error,
        crate::ObjectPgActionError::Store(_)
    ));

    let bucket_primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(1))
        .unwrap();
    let bucket_pg = bucket_primary.storage_node().get_pg(1).unwrap();
    let reservations =
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket).unwrap();
    let retained_ids = reservations
        .iter()
        .map(|reservation| reservation.reservation_id.as_str())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(retained_ids.len(), 2);
    assert!(retained_ids.contains(owned_proof.reservation_id.as_str()));
    assert!(retained_ids.contains(ambiguous_proof.reservation_id.as_str()));
    assert!(!retained_ids.contains(unowned_proof.reservation_id.as_str()));
}

#[test]
fn begin_upload_part_stream_pending_install_race_reruns_action() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).expect("open local map");
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "begin-upload-part-race-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("beginpartrace");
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

    let pg_id = PgId::new(2);
    let requested_session_id = crate::SessionId::try_from("54".repeat(16)).unwrap();
    let winner_session_id = crate::SessionId::try_from("55".repeat(16)).unwrap();
    let hook_ran = Arc::new(AtomicBool::new(false));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let hook_map = Arc::clone(&map);
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_upload_id = upload_id.clone();
    let hook_winner_session_id = winner_session_id.clone();
    let hook_proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let _hook_guard = cluster.test_install_before_metadata_command_pending_install_hook(
            Arc::new(move || {
                if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                    return;
                }
                let command = MetadataCommandEnvelope::new(
                    MetadataCommandId::new(
                        ClusterEpoch::INITIAL,
                        pg_id,
                        hook_map.test_next_metadata_command_log_index(pg_id),
                    ),
                    MetadataCommandPayload::CreateStreamUpload(Box::new(
                        crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                            crate::CreateStreamUploadReq {
                                session_id: hook_winner_session_id.clone(),
                                bucket: hook_bucket.clone(),
                                key: hook_key.clone(),
                                target: crate::StreamUploadTarget::UploadPart {
                                    upload_id: hook_upload_id.clone(),
                                    part_number: 2,
                                },
                                encryption: crate::tests::metadata_only_test_encryption(),
                            },
                            next_stream_generation_for_test(&hook_map, pg_id, &hook_bucket, &hook_key),
                            789,
                            None,
                            hook_proof.clone(),
                        ),
                    )),
                );
                insert_pending_metadata_command_for_test(&hook_map, pg_id, &hook_bucket, &command);
            }),
        );

    let calls_for_action = Arc::clone(&action_calls);
    let reservation = cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let proof = crate::metadata_command::BucketWriteReservationProof::from(&reservation.record);
    let value = cluster
        .begin_upload_part_stream_session(
            crate::BeginUploadPartStreamSessionReq {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id: upload_id.clone(),
                part_number: 1,
                session_id: requested_session_id.clone(),
                bucket_write_reservation: proof,
            },
            move |upload| {
                calls_for_action.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ()>((
                    crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
                    21_u8,
                ))
            },
        )
        .unwrap()
        .unwrap();

    assert_eq!(value, 21);
    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(action_calls.load(Ordering::SeqCst), 2);
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        let requested =
            crate::PgMetadataStore::get_stream_upload(&*pg, &requested_session_id).unwrap();
        assert_eq!(
            requested.target,
            crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            }
        );
        let winner = crate::PgMetadataStore::get_stream_upload(&*pg, &winner_session_id).unwrap();
        assert_eq!(
            winner.target,
            crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 2,
            }
        );
    }
    assert_clean_metadata_command_stream(&map, &[pg_id.get()]);
    let bucket_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "UploadPart stream-create command convergence must release the durable reservation"
    );
}

#[test]
fn begin_upload_part_stream_drains_pending_completion_before_create() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).expect("open local map");
    let (bucket, key) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let bucket = bucket_for_pg(topology, 1, "begin-upload-part-complete-");
        let key = key_for_object_pg(topology, &bucket, 2, "object-");
        (bucket, key)
    };

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (req, mut expected_segment) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "completewinscreate");
    let pg_id = PgId::new(2);
    let last_modified_millis = 987_654;
    let (pending_completion, write_sequence) = pending_multipart_completion_command_for_test(
        &map,
        &cluster,
        pg_id,
        &req,
        last_modified_millis,
    );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending_completion);

    let action_calls = Arc::new(AtomicUsize::new(0));
    let calls_for_action = Arc::clone(&action_calls);
    let session_id = crate::SessionId::try_from("56".repeat(16)).unwrap();
    let reservation = cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
            Some(key.as_str()),
        )
        .unwrap();
    let proof = crate::metadata_command::BucketWriteReservationProof::from(&reservation.record);
    let err = cluster
        .begin_upload_part_stream_session(
            crate::BeginUploadPartStreamSessionReq {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id: req.upload_id.clone(),
                part_number: 2,
                session_id: session_id.clone(),
                bucket_write_reservation: proof,
            },
            move |fresh_upload| {
                calls_for_action.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ()>((
                    crate::AuthorizedMultipartUploadRecord::assume_authorized(fresh_upload.clone()),
                    (),
                ))
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::BucketSnapshotLoadError::Metadata(crate::MetadataError::NoSuchUpload { .. })
        ),
        "expected pending complete to win before session create, got {err:?}"
    );
    assert_eq!(
        action_calls.load(Ordering::SeqCst),
        0,
        "session-create action must not run after completion wins the slot"
    );
    let bucket_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "failed UploadPart stream-create must release the caller's durable reservation"
    );
    drop(bucket_pg);
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    expected_segment.version_id = crate::VersionId::Null.to_u64();
    let outcome = crate::CompleteMultipartCommitOutcome {
        version_id: crate::VersionId::Null,
        stale_payload_generation_id: None,
        live_tags: req.tags.clone(),
        live_size: req.size,
        live_last_modified: last_modified_millis,
    };
    assert_streamed_multipart_completion_on_acting_nodes_with_write_sequence(
        &map,
        &node_ids,
        pg_id.get(),
        &req,
        &expected_segment,
        &outcome,
        write_sequence,
    );
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
    assert_clean_metadata_command_stream(&map, &[pg_id.get()]);
}

#[test]
fn begin_upload_part_stream_existing_session_mismatch_releases_bucket_write_proof() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "begin-upload-part-mismatch-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("beginmismatch");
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

    let session_id = crate::SessionId::try_from("57".repeat(16)).unwrap();
    let object_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    crate::PgMetadataStore::create_stream_upload(
        &*object_pg,
        &crate::CreateStreamUploadReq {
            session_id: session_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 9,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
    )
    .unwrap();
    drop(object_pg);

    let proof = acquire_test_bucket_write_proof(
        &cluster,
        &bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        Some(key.as_str()),
    );
    let err = cluster
        .begin_upload_part_stream_session(
            crate::BeginUploadPartStreamSessionReq {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id,
                part_number: 1,
                session_id,
                bucket_write_reservation: proof,
            },
            |upload| {
                Ok::<_, ()>((
                    crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
                    (),
                ))
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, crate::BucketSnapshotLoadError::Metadata(_)),
        "expected existing-session mismatch to fail before command ownership, got {err:?}"
    );

    let bucket_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn create_upload_part_stream_existing_session_mismatch_releases_bucket_write_proof() {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).unwrap();
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "create-upload-part-mismatch-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("createmismatch");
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

    let session_id = crate::SessionId::try_from("58".repeat(16)).unwrap();
    let object_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(2)
        .unwrap();
    crate::PgMetadataStore::create_stream_upload(
        &*object_pg,
        &crate::CreateStreamUploadReq {
            session_id: session_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 9,
            },
            encryption: crate::tests::metadata_only_test_encryption(),
        },
    )
    .unwrap();
    let upload = crate::PgMetadataStore::get_multipart_upload(&*object_pg, &upload_id).unwrap();
    drop(object_pg);

    let err = cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap_err();
    assert!(
        matches!(err, crate::ObjectPgActionError::Metadata(_)),
        "expected existing-session mismatch to fail before command ownership, got {err:?}"
    );

    let bucket_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn upload_part_stream_create_zero_apply_reopens_and_converges() {
    let _serial = lock_metadata_command_apply_hook_test();
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let map =
        LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape).expect("open local map");
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "upload-part-create-reopen-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");

    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("partcreatereopen");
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

    let session_id = crate::SessionId::try_from("53".repeat(16)).unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let pg_id = PgId::new(2);
    let create = crate::CreateStreamUploadReq {
        session_id: session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: crate::StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number: 1,
        },
        encryption: upload.encryption.clone(),
    };
    let part_generation = {
        let node = map.node(node_ids[0]).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        crate::PgMetadataStore::next_generation_id(&*pg, &bucket, &key).unwrap()
    };
    let pending_command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                pg_id,
                map.test_next_metadata_command_log_index(pg_id),
            ),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                    create,
                    part_generation,
                    456,
                    None,
                    crate::metadata_command::BucketWriteReservationProof::from(
                        &cluster
                            .acquire_durable_bucket_write_reservation(
                                &bucket,
                                crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
                                Some(key.as_str()),
                            )
                            .unwrap()
                            .record,
                    ),
                ),
            )),
        );
    insert_pending_metadata_command_for_test(&map, pg_id, &bucket, &pending_command);

    assert!(
        pending_metadata_command_for_test(&map, pg_id, &bucket).is_some(),
        "crash-shape UploadPart stream create should remain pending before reopen"
    );
    let expected_created_at = {
        let MetadataCommandPayload::CreateStreamUpload(create) = pending_command.payload() else {
            unreachable!("constructed command changed payload kind");
        };
        create.session.created_at
    };
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }

    let reopened = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec_shape)
        .expect("reopen local map with pending UploadPart stream create");
    let reopened = Arc::new(reopened);
    let reopened_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&reopened)).unwrap();
    let reopened_upload = reopened_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let retried_session = reopened_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(reopened_upload),
            1,
            &session_id,
        )
        .unwrap();
    assert_eq!(retried_session, session_id);
    assert!(pending_metadata_command_for_test(&reopened, pg_id, &bucket).is_none());

    for node_id in node_ids {
        let node = reopened.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(pg_id.get()).unwrap();
        let session = crate::PgMetadataStore::get_stream_upload(&*pg, &session_id).unwrap();
        assert_eq!(session.bucket, bucket);
        assert_eq!(session.key, key);
        assert_eq!(session.created_at, expected_created_at);
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap(),
            part_generation,
            "recovery must preserve the immutable UploadPart payload generation"
        );
        assert_eq!(
            session.target,
            crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: 1,
            }
        );
    }
    assert_clean_metadata_command_stream(&reopened, &[pg_id.get()]);
    let bucket_pg = reopened
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(1)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "UploadPart stream-create reopen convergence must release command-owned reservations"
    );
}

#[test]
fn multipart_abort_zero_apply_leaves_upload_in_progress_before_retry() {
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
    let upload_id = upload_id_from_label("mpuabortingblocks");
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

    let session_id = crate::SessionId::try_from("0123456789abcdef0123456789abcdef").unwrap();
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
    let staged_payload = b"staged upload part segment";
    let staged_encrypted =
        crate::tests::sse_s3_multipart_segment_test_fixture(staged_payload, 1, 0);
    let staged_segment = append_encrypted_test_multipart_stream_segment(
        &cluster,
        &bucket,
        &key,
        &session_id,
        0,
        &staged_encrypted,
    );
    assert_encrypted_test_stream_segment_stored(&cluster, &staged_segment, &staged_encrypted);

    let _serial = lock_metadata_command_apply_hook_test();
    let fail_once = Arc::new(AtomicBool::new(true));
    let hook_upload_id = upload_id.clone();
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = cluster.test_install_before_metadata_command_apply_hook(Arc::new(
        move |node_id, command| {
            match command.payload() {
                MetadataCommandPayload::AbortMultipartUpload(abort)
                    if abort.upload_id == hook_upload_id
                        && node_id == NodeId::new(0)
                        && fail_once_hook.swap(false, Ordering::SeqCst) =>
                {
                    return Err(StoreError::Io {
                        context: "injected zero-apply multipart abort failure",
                        source: std::io::Error::other(
                            "injected zero-apply multipart abort failure",
                        ),
                    });
                }
                _ => {}
            }
            Ok(())
        },
    ));

    let err = cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::Io {
                context: "injected zero-apply multipart abort failure",
                ..
            })
        ),
        "expected injected zero-apply failure, got {err:?}"
    );
    drop(hook_guard);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    {
        let primary = map.node(NodeId::new(1)).unwrap().storage_node();
        let pg = primary.get_pg(object_pg).unwrap();
        let upload = crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id).unwrap();
        assert_eq!(upload.state, crate::UploadState::InProgress);
        assert!(crate::PgMetadataStore::get_stream_upload(&*pg, &session_id).is_ok());
        assert_eq!(
            crate::PgMetadataStore::list_stream_segments(&*pg, &session_id).unwrap(),
            vec![staged_segment.clone()]
        );
    }
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(cluster
            .test_payload_shard_file_exists(
                staged_segment.data_pg_id,
                ec_shape,
                &staged_segment.segment_okh,
                staged_segment.segment_vid,
                shard_index
            )
            .unwrap());
    }

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
        assert!(matches!(
            crate::PgMetadataStore::get_stream_upload(&*pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
    }
    for shard_index in 0..ec_shape.k + ec_shape.m {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    staged_segment.data_pg_id,
                    ec_shape,
                    &staged_segment.segment_okh,
                    staged_segment.segment_vid,
                    shard_index
                )
                .unwrap(),
            "retrying abort should delete staged UploadPart stream shard {shard_index}"
        );
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
}

#[test]
fn lifecycle_multipart_abort_uses_command_and_cleans_uploaded_part_payload() {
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
    put_test_lifecycle(&cluster, &bucket);

    let upload_id = upload_id_from_label("mpulifecycleabort");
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

    let part_number = 1;
    let (shard_keys, _uploaded_part, uploaded_segment, _encrypted) =
        upload_streamed_test_multipart_part(
            &cluster,
            &bucket,
            &key,
            &upload_id,
            part_number,
            [0xBC; 16],
            b"lifecycle uploaded part payload",
        );
    let data_pg_id = uploaded_segment.data_pg_id;
    let segment_okh = uploaded_segment.segment_okh;
    let part_vid = uploaded_segment.segment_vid;

    let aborted = cluster
        .abort_multipart_upload_if_due(
            &bucket,
            &key,
            &upload_id,
            current_bucket_incarnation(&cluster, &bucket),
            |raw_lifecycle, initiated_at| {
                assert_eq!(raw_lifecycle, Some("<LifecycleConfiguration/>"));
                assert_ne!(initiated_at, 0);
                Ok::<bool, ()>(true)
            },
        )
        .unwrap()
        .unwrap();
    assert!(aborted);
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
    for node_id in node_ids {
        let node = map.node(node_id).unwrap().storage_node();
        let pg = node.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_multipart_upload(&*pg, &upload_id),
            Err(crate::MetadataError::NoSuchUpload { .. })
        ));
    }
    for (shard_index, key) in shard_keys.iter().enumerate() {
        assert!(
            !cluster
                .test_payload_shard_file_exists(
                    data_pg_id,
                    ec_shape,
                    &segment_okh,
                    part_vid,
                    shard_index as u8
                )
                .unwrap(),
            "lifecycle abort should delete placed shard {key:?}"
        );
    }
    assert_terminal_multipart_upload_invariants(
        &map,
        &node_ids,
        object_pg,
        &bucket,
        &key,
        &upload_id,
        TerminalMultipartOutcome::Aborted,
    );
}
