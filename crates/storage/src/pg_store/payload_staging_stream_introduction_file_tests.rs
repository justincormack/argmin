// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fresh request-owned introduction, real encrypted EC files/acks, replicated
//! append and successor window. No raw payload seeding or terminal fabrication.
use super::*;
use crate::node_runtime::traits::ShardStore;
use crate::types::ObjectEncryptionSubject;

fn encrypted_fixture(target: StagingTarget, tls: bool) -> RemoteInputs {
    encrypted_with_endpoints(target, std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)))
}

fn encrypted_with_endpoints<const N: usize>(
    target: StagingTarget,
    endpoints: [(u32, bool); N],
) -> RemoteInputs {
    let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let mut i = fixture_with_remotes(target.clone(), endpoints);
    let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    i.request.encryption = crypto.encryption.clone();
    // Replace only metadata-only fixture setup, before any request admission.
    // Every member receives one exact provisional MPU encryption lineage.
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        if let Some(upload) = &i.upload {
            let changed = pg.conn
                .execute(
                    "UPDATE multipart_uploads SET encryption_type = ?2, encryption_state = ?3 WHERE upload_id = ?1",
                    rusqlite::params![
                        &upload.upload_id,
                        crypto.encryption.encryption_type() as u8,
                        crypto.encryption.encode_state(),
                    ],
                )
                .unwrap();
            assert_eq!(changed, 1);
        }
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    if let Some(upload) = &i.upload {
        i.upload = Some(with_pg(&i, |pg| {
            pg.get_multipart_upload(&upload.upload_id).unwrap()
        }));
    }
    for peer in &i.f.remote {
        peer.server.test_install_window_receiver_peers(
            i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
            crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(i.f.context.id().cluster_epoch(), peer.node.as_u32()),
        );
    }
    drop(clock);
    i
}

fn owner(i: &RemoteInputs) -> StagingOwnerRecord {
    with_pg(i, |pg| {
        let snapshot = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, i.f.context.id().pg_id(), &i.request.session_id)
            .unwrap()
            .unwrap();
        snapshot.finish().unwrap();
        owner
    })
}

fn ciphertext(
    i: &RemoteInputs,
    owner: &StagingOwnerRecord,
) -> crate::tests::SseS3SegmentTestFixture {
    let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    assert_eq!(crypto.encryption, i.request.encryption);
    assert_eq!(
        crypto.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    match &owner.subject.target {
        StagingTarget::StreamPut => {
            let subject = crate::SegmentEncryptionSubject::standard_object(
                ObjectEncryptionSubject::standard_object(
                    owner.subject.bucket_incarnation,
                    &i.request.bucket,
                    &i.request.key,
                    owner.subject.payload_generation,
                    &crypto.encryption,
                ),
                0,
                4,
            );
            crypto.encrypt_standard_segment_for_subject(&subject, 0, b"data");
        }
        StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            part_number,
        } => {
            let subject = crate::SegmentEncryptionSubject::multipart_part(
                ObjectEncryptionSubject::standard_object(
                    owner.subject.bucket_incarnation,
                    &i.request.bucket,
                    &i.request.key,
                    *upload_generation,
                    &crypto.encryption,
                ),
                upload_id,
                *part_number,
                owner.subject.payload_generation,
                0,
                4,
            );
            crypto.encrypt_multipart_segment_for_subject(
                &subject,
                upload_id,
                *part_number,
                owner.subject.payload_generation,
                0,
                b"data",
            );
        }
        StagingTarget::DirectPut => unreachable!(),
    }
    crypto
}

fn shards(owner: &StagingOwnerRecord, stored: &[u8]) -> Vec<Vec<u8>> {
    let ec = owner.windows[0].geometry.ec;
    let len = stored.len().div_ceil(usize::from(ec.k));
    let mut shards = vec![vec![0; len]; usize::from(ec.k + ec.m)];
    for (shard, bytes) in shards.iter_mut().zip(stored.chunks(len)) {
        shard[..bytes.len()].copy_from_slice(bytes);
    }
    let (data, parity) = shards.split_at_mut(usize::from(ec.k));
    ec::ErasureCodec::new(ec::EcConfig::new(ec.k, ec.m).unwrap())
        .unwrap()
        .encode(
            &data.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            &mut parity.iter_mut().map(Vec::as_mut_slice).collect::<Vec<_>>(),
        )
        .unwrap();
    shards
}

fn require_payload(
    i: &RemoteInputs,
    owner: &StagingOwnerRecord,
    crypto: &crate::tests::SseS3SegmentTestFixture,
    shards: &[Vec<u8>],
) {
    let window = &owner.windows[0];
    let mut stored = Vec::new();
    for (index, expected) in shards.iter().enumerate() {
        let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
        let bytes =
            i.f.node(window.participants.files[index])
                .read_shard_file(window.participants.data_pg.get(), &key)
                .unwrap();
        assert_eq!(&bytes, expected);
        let node = i.f.node(window.participants.acknowledgement_primary);
        let pg = node.get_pg(window.participants.data_pg.get()).unwrap();
        let ack = pg.stat_shard(&key).unwrap();
        assert_eq!(ack.size, expected.len() as u64);
        assert_eq!(ack.crc64, checksum::crc64::checksum(expected));
        if index < usize::from(window.geometry.ec.k) {
            stored.extend_from_slice(&bytes);
        }
    }
    stored.truncate(crypto.storage_bytes.len());
    assert_eq!(stored, crypto.storage_bytes);
    let encryption = with_pg(i, |pg| {
        pg.get_stream_upload(&i.request.session_id)
            .unwrap()
            .encryption
    });
    assert_eq!(
        crypto.open_provisional_payload(&encryption, &stored),
        b"data"
    );
}

#[test]
fn staging_stream_introduction_files_unix_tls_through_append_and_successor() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let (after, _, expected) = introduction_prepared!(
                encrypted_fixture(target.clone(), tls),
                |i, primary, route, session, introduced, replicas, before, held, proof| {
                    let id = introduced.id();
                    let window = introduced
                        .finish_remote(&replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let first = owner(&i);
                    let crypto = ciphertext(&i, &first);
                    let shards = shards(&first, &crypto.storage_bytes);
                    let (mut request, expected) = allocation_inputs(&i);
                    request.segment_crc64 = crypto.storage_crc64;
                    request.payload_crc64 = crypto.payload_crc64;
                    let allocated = window
                        .allocate_stream(&request, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut writer = allocated
                        .into_file_dispatch()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    primary
                        .server
                        .test_require_window_primary_released(id.pg_id());
                    assert!(session
                        .borrow_complete_primary(
                            &primary.client,
                            id.pg_id(),
                            id.cluster_epoch(),
                            deadline()
                        )
                        .is_err());
                    for (index, bytes) in shards.iter().enumerate() {
                        let peer =
                            i.f.remote(first.windows[0].participants.files[index])
                                .unwrap();
                        writer
                            .write_remote(&peer.client, index as u8, bytes)
                            .unwrap();
                    }
                    writer
                        .persist_acknowledgements_remote(
                            &i.f.remote(first.windows[0].participants.acknowledgement_primary)
                                .unwrap()
                                .client,
                        )
                        .unwrap();
                    let ready = writer
                        .into_acknowledged()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    require_payload(&i, &first, &crypto, &shards);
                    let append_session =
                        ready.open_append_primary_session(&primary.client).unwrap();
                    let prepared = ready
                        .prepare_append_remote(&primary.client, &append_session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut submission = prepared.into_submission();
                    submission
                        .install_remote(&primary.client, &append_session)
                        .unwrap();
                    let mut publication = submission
                        .into_publication()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    publication
                        .publish_remote(&primary.client, &append_session)
                        .unwrap();
                    for member in [0, 4, 2, 3, 1] {
                        publication
                            .apply_remote(
                                &primary.client,
                                &append_session,
                                &i.f.remote(NodeId::new(member)).unwrap().client,
                            )
                            .unwrap();
                    }
                    let mut terminal = publication
                        .into_remote_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    terminal.retire(&primary.client, &append_session).unwrap();
                    let next = terminal
                        .into_confirmed_window(&primary.client, &append_session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        next.observation().prefix.applied_log_index,
                        id.log_index().get() + 1
                    );
                    let advanced = owner(&i);
                    assert_eq!(advanced.windows.len(), 2);
                    assert_eq!(advanced.references.len(), 1);
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                        assert_eq!(segments.len(), 1);
                        assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                        assert_eq!(segments[0].payload_crc64, crypto.payload_crc64);
                        assert_eq!(segments[0].segment_vid, first.windows[0].start);
                    }
                    require_payload(&i, &first, &crypto, &shards);
                    let state = i.f.observe();
                    let proofs = reservations(&i);
                    drop(next);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(reservations(&i), proofs);
                    assert_eq!(
                        first.resources.creation,
                        if i.upload.is_some() {
                            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                                &proof,
                                PgId::new(topology().bucket_pg_for(&proof.bucket)),
                            ))
                        } else {
                            ResourceResponsibility::Live(StagingBucketResource::capture(
                                &proof,
                                PgId::new(topology().bucket_pg_for(&proof.bucket)),
                            ))
                        }
                    );
                }
            );
            assert_eq!(after, expected, "frontend scope changed terminal custody");
        }
    }
}

#[test]
fn staging_stream_introduction_files_embedded_through_append_and_successor() {
    embedded_append(0, None);
}

#[test]
fn staging_stream_introduction_append_contender_reinspects_without_releasing_session_custody() {
    for relationship in [1, 2, 3, 4, 5] {
        embedded_append(relationship, None);
    }
}

#[test]
fn staging_stream_introduction_append_contender_retries_and_rejects_damaged_custody() {
    for fault in ["application", "retirement", "custody"] {
        embedded_append(1, Some(fault));
    }
}

fn embedded_append(relationship: u8, fault: Option<&str>) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = encrypted_with_endpoints(target, []);
        seed(&i);
        // Independent waiting upload is established before admission/capture,
        // never by mutating metadata underneath the held append section.
        let independent_upload = if relationship >= 4 {
            let request = crate::CreateMultipartUploadReq {
                upload_id: crate::tests::multipart_upload_id("independent-append-waiter"),
                bucket: i.request.bucket.clone(),
                key: i.request.key.clone(),
                tags: None,
                metadata_blob: Default::default(),
                system_metadata_blob: Default::default(),
                initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                acl_grants: Default::default(),
                public_read: false,
                object_lock: Default::default(),
                checksum: None,
                encryption: i.request.encryption.clone(),
            };
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
                pg.create_multipart_upload(&request).unwrap();
                pg.refresh_metadata_command_state_digest().unwrap();
                pg.recover_complete_command_state(
                    PgStoreRecoveryContext::for_node(NodeId::new(member)),
                    &topology(),
                )
                .unwrap();
            }
            Some(with_pg(&i, |pg| {
                pg.get_multipart_upload(&request.upload_id).unwrap()
            }))
        } else {
            None
        };
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let id = i.f.context.id();
            let route = admission
                .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let (introduced, ()) = section
                .prepare_request_stream_introduction_if(scope, Some(50_000), |snapshot| {
                    use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot;
                    match snapshot {
                        StreamIntroductionRequestSnapshot::PutObject { current } => {
                            assert!(i.upload.is_none());
                            assert!(current.is_none());
                        }
                        StreamIntroductionRequestSnapshot::UploadPart {
                            upload,
                            part_number,
                        } => {
                            assert_eq!(Some(upload), i.upload.as_ref());
                            assert_eq!(upload.encryption, i.request.encryption);
                            let crate::StreamUploadTarget::UploadPart {
                                part_number: expected,
                                ..
                            } = i.request.target
                            else {
                                panic!("target")
                            };
                            assert_eq!(part_number, expected);
                        }
                    }
                    Ok::<_, &str>(())
                })
                .unwrap()
                .unwrap();
            let window = introduced
                .finish_embedded()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let first = owner(&i);
            let crypto = ciphertext(&i, &first);
            let shards = shards(&first, &crypto.storage_bytes);
            let (mut request, expected) = allocation_inputs(&i);
            request.segment_crc64 = crypto.storage_crc64;
            request.payload_crc64 = crypto.payload_crc64;
            let allocated = window
                .allocate_stream(&request, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut writer = allocated
                .into_stream_file_writer_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            drop(section);
            assert!(i
                .f
                .map
                .runtime_state()
                .metadata_command_pg_lock(id.pg_id())
                .try_lock()
                .is_some());
            for (index, bytes) in shards.iter().enumerate() {
                writer.write_embedded(index as u8, bytes).unwrap();
            }
            writer.persist_acknowledgements_embedded().unwrap();
            let ready = writer
                .into_acknowledged()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            require_payload(&i, &first, &crypto, &shards);
            let section = route.lock_until(deadline()).unwrap();
            let prepared = ready
                .prepare_append_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut submission = prepared.into_submission();
            submission.install_embedded(&section).unwrap();
            // Eligibility inspection alone must not change accepted custody.
            let before_inspection = i.f.observe();
            let retained_owner = owner(&i);
            let retained_proofs = reservations(&i);
            with_pg(&i, |pg| {
                let changes = pg.conn.total_changes();
                let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                    id.pg_id(),
                    id.cluster_epoch(),
                    &topology(),
                )
                .unwrap()
                .read_current_slot(pg, NodeId::new(4))
                .unwrap();
                let mut independent = i.proof.clone();
                independent.reservation_id.push_str("-independent-waiter");
                pending
                    .require_stream_introduction_contender(&independent)
                    .unwrap();
                assert_eq!(pg.conn.total_changes(), changes);
            });
            assert_eq!(i.f.observe(), before_inspection);
            assert_eq!(owner(&i), retained_owner);
            assert_eq!(reservations(&i), retained_proofs);
            require_payload(&i, &first, &crypto, &shards);
            if relationship != 0 {
                let mut waiting = i.request.clone();
                if relationship != 3 {
                    waiting.session_id =
                        crate::SessionId::new("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
                } else {
                    assert_eq!(waiting.session_id, i.request.session_id);
                }
                if relationship == 2 {
                    match &mut waiting.target {
                        crate::StreamUploadTarget::PutObject => {
                            waiting.key = (0..1000)
                                .map(|n| {
                                    crate::ObjectKey::new(format!("unrelated-waiter-{n}")).unwrap()
                                })
                                .find(|key| {
                                    key != &i.request.key
                                        && topology().object_pg_for(&waiting.bucket, key)
                                            == id.pg_id().get()
                                })
                                .expect("same-PG unrelated key");
                            assert_ne!(waiting.key, i.request.key);
                        }
                        crate::StreamUploadTarget::UploadPart { part_number, .. } => {
                            *part_number = if *part_number == 1 { 2 } else { 1 };
                            assert_ne!(waiting.target, i.request.target);
                        }
                    }
                }
                let mut expected_upload = i.upload.as_ref();
                if relationship == 4 || (relationship == 5 && i.upload.is_none()) {
                    let upload = independent_upload.as_ref().unwrap();
                    waiting.target = crate::StreamUploadTarget::UploadPart {
                        upload_id: upload.upload_id.clone(), part_number: 1,
                    };
                    expected_upload = Some(upload);
                    if let Some(original) = &i.upload {
                        assert_ne!(original.upload_id, upload.upload_id);
                        assert_eq!(original.key, upload.key);
                    }
                } else if relationship == 5 {
                    waiting.target = crate::StreamUploadTarget::PutObject;
                    expected_upload = None;
                }
                assert_eq!(
                    topology().object_pg_for(&waiting.bucket, &waiting.key),
                    id.pg_id().get()
                );
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let held = reservations(&i);
                    let drain = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_drain()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let ready = if let Some(fault) = fault {
                        let point = if fault == "application" {
                            ("application", "after-commit")
                        } else { ("retirement", "before-delete") };
                        let failure = drain.test_finish(|phase, at| {
                            if (phase, at) == point {
                                Err(crate::StoreError::RouteCapabilitySubjectMismatch { operation: "injected append contender interruption" })
                            } else { Ok(()) }
                        }).err().expect("interrupted append contender");
                        assert!(failure.error().to_string().contains("injected append contender interruption"), "{}", failure.error());
                        assert_eq!(reservations(&i), held);
                        let failure = if fault == "custody" {
                            with_pg(&i, |pg| {
                                assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1 WHERE window_index = 1", []).unwrap(), 1);
                            });
                            let damaged = i.f.observe();
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("damaged retained custody must block retirement");
                            assert!(failure.error().to_string().contains("append retirement next window differs"), "{}", failure.error());
                            assert_eq!(i.f.observe(), damaged);
                            assert_eq!(reservations(&i), held);
                            with_pg(&i, |pg| {
                                assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms - 1 WHERE window_index = 1", []).unwrap(), 1);
                            });
                            failure
                        } else { failure };
                        failure.test_retry(|phase, _| {
                            assert_ne!(phase, "marker", "confirmed publication repeated");
                            assert_ne!(phase, "release", "append must not release creation authority");
                            if fault != "application" { assert_ne!(phase, "application", "confirmed cohort repeated"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()))
                    } else {
                        drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    assert_eq!(reservations(&i), held);
                    let advanced = owner(&i);
                    assert_eq!(advanced.resources, retained_owner.resources);
                    assert_eq!(advanced.windows.len(), 2);
                    assert_eq!(advanced.references.len(), 1);
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        let replica_owner = sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            replica_owner, advanced,
                            "complete retained owner on member {member}"
                        );
                        snapshot.finish().unwrap();
                        let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                        assert_eq!(segments.len(), 1);
                        assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                        assert_eq!(segments[0].segment_vid, first.windows[0].start);
                        for upload in [i.upload.as_ref(), independent_upload.as_ref()].into_iter().flatten() {
                            assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                        }
                        if relationship == 3 {
                            assert!(pg.get_stream_upload(&waiting.session_id).is_ok());
                        } else {
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        }
                    }
                    let before_capture = i.f.observe();
                    let before_proofs = reservations(&i);
                    let result = ready
                        .prepare_if(None, |snapshot| {
                            use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot;
                            match snapshot {
                                StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(current.is_none())
                                }
                                StreamIntroductionRequestSnapshot::UploadPart {
                                    upload, part_number
                                } => {
                                    assert_eq!(Some(upload), expected_upload);
                                    let crate::StreamUploadTarget::UploadPart { part_number: expected, .. } = waiting.target else { panic!("waiting part") };
                                    assert_eq!(part_number, expected);
                                },
                            }
                            if relationship == 3 {
                                Ok(())
                            } else {
                                Err("waiting request declines")
                            }
                        });
                    if relationship == 3 {
                        let error = result.err().expect("occupied session must fail storage capture");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else {
                        assert!(matches!(result.unwrap(), Err("waiting request declines")));
                    }
                    assert_eq!(i.f.observe(), before_capture);
                    assert_eq!(reservations(&i), before_proofs);
                    assert_eq!(owner(&i), advanced);
                    assert!(section
                        .inspect_request_stream_introduction_contender(scope)
                        .is_err());
                    Ok::<(), String>(())
                };
                match waiting.target {
                    crate::StreamUploadTarget::PutObject => admission
                        .active_put_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap(),
                    crate::StreamUploadTarget::UploadPart { .. } => admission
                        .active_multipart_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap(),
                }
                assert_eq!(reservations(&i), retained_proofs);
                require_payload(&i, &first, &crypto, &shards);
                return Ok(());
            }
            let mut publication = submission
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish_embedded(&section).unwrap();
            for member in [0, 4, 2, 3, 1] {
                publication
                    .apply_embedded(&section, NodeId::new(member))
                    .unwrap();
            }
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section, deadline()).unwrap();
            let next = terminal
                .into_confirmed_window_embedded(&section, deadline(), |_| {})
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(
                next.observation().prefix.applied_log_index,
                id.log_index().get() + 1
            );
            let advanced = owner(&i);
            assert_eq!(advanced.windows.len(), 2);
            assert_eq!(advanced.references.len(), 1);
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                assert_eq!(segments.len(), 1);
                assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                assert_eq!(segments[0].segment_vid, first.windows[0].start);
            }
            require_payload(&i, &first, &crypto, &shards);
            let state = i.f.observe();
            let proofs = reservations(&i);
            drop(next);
            assert_eq!(i.f.observe(), state);
            assert_eq!(reservations(&i), proofs);
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

#[test]
fn staging_stream_introduction_files_wait_for_original_primary_release() {
    use std::sync::mpsc::{sync_channel, RecvTimeoutError};
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            published!(
                target.clone(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    apply_all(&i, &mut p);
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    let id = terminal.id();
                    let window = terminal
                        .into_confirmed_window()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let (request, expected) = allocation_inputs(&i);
                    let allocated = window
                        .allocate_stream(&request, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let history = allocated.test_binding_state();
                    let state = i.f.observe();
                    let (entered_tx, entered) = sync_channel(1);
                    let (resume_tx, resume) = sync_channel(1);
                    let resume = std::sync::Mutex::new(resume);
                    primary.server.test_before_window_release(Arc::new(move || {
                        entered_tx.send(()).unwrap();
                        resume
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }));
                    std::thread::scope(|scope| {
                        let (done_tx, done) = sync_channel(1);
                        let monitor = scope.spawn(move || {
                            entered.recv_timeout(Duration::from_secs(5)).unwrap();
                            primary.server.test_require_window_primary_held(id.pg_id());
                            assert!(matches!(
                                done.recv_timeout(Duration::from_millis(50)),
                                Err(RecvTimeoutError::Timeout)
                            ));
                            resume_tx.send(()).unwrap();
                            done.recv_timeout(Duration::from_secs(5)).unwrap();
                        });
                        let writer = allocated
                            .into_file_dispatch()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        done_tx.send(()).unwrap();
                        primary
                            .server
                            .test_require_window_primary_released(id.pg_id());
                        assert_eq!(writer.test_binding_state(), history);
                        drop(writer);
                        monitor.join().unwrap();
                    });
                    assert_eq!(i.f.observe(), state);
                    assert_retained(&i, &proof);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_finish_embedded_rejects_remote_cohort_before_installation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = fixture_with_remotes(target, [(0, false)]);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let id = i.f.context.id();
            let route = admission
                .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let precondition = match &i.upload {
                Some(upload) => CreateStreamUploadPrecondition::UploadPart {
                    expected_upload: upload,
                },
                None => CreateStreamUploadPrecondition::PutObject {
                    expected_current: None,
                },
            };
            let owner = section
                .prepare_request_stream_introduction(scope, &precondition, None)
                .unwrap();
            let state = i.f.observe();
            let held = reservations(&i);
            let failed = owner
                .test_finish(|_, _| panic!("remote cohort passed embedded preflight"))
                .err()
                .expect("unreachable embedded witness");
            assert!(failed
                .error()
                .to_string()
                .contains("stream introduction installation"));
            assert_eq!(i.f.observe(), state);
            assert_eq!(reservations(&i), held);
            drop(failed);
            assert_eq!(i.f.observe(), state);
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(
            reservations(&i),
            before,
            "definitively unaccepted creation proof leaked"
        );
    }
}

#[test]
fn staging_stream_introduction_files_failed_release_or_expiry_preserves_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for failure in ["expired", "closed", "rejected release", "malformed release"] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let bounds = terminal.test_bounds();
                        let window = terminal
                            .into_confirmed_window()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let (request, expected) = allocation_inputs(&i);
                        let allocated = window
                            .allocate_stream(&request, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let id = allocated.id();
                        let history = allocated.test_binding_state();
                        let calls = Arc::new(AtomicUsize::new(0));
                        let count = Arc::clone(&calls);
                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandPgLockRelease {
                            count.fetch_add(1, Ordering::SeqCst);
                            frame.payload = if failure == "malformed release" {
                                rpc::encode_storage_rpc_success_response(b"invalid release acknowledgement")
                            } else {
                                rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                    code: rpc::StorageRpcErrorCode::MetadataCommandContention,
                                    message: "release not confirmed".into(),
                                }).unwrap()
                            };
                        }
                    }));
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        if failure == "closed" {
                            session.test_close_primary_section();
                        }
                        let _clock = (failure == "expired")
                            .then(|| crate::clock::test_time_override_guard(bounds.1));
                        let failed = allocated
                            .into_file_dispatch()
                            .err()
                            .expect("no writer after failed release");
                        assert_eq!(failed.id(), id);
                        assert_eq!(failed.test_binding_state(), history);
                        assert_eq!(
                            calls.load(Ordering::SeqCst),
                            usize::from(failure.contains("release"))
                        );
                        drop(failed);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        assert_retained(&i, &proof);
                    }
                );
            }
        }
    }
}
