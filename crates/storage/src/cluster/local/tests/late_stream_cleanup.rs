// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Clone, Copy)]
enum Target {
    PutObject,
    UploadPart,
    MultipartUpload,
    FinalizedMultipartPart,
    OmittedMultipartPart,
    ActiveMultipartPart,
}

#[derive(Clone, Copy)]
enum PauseAfter {
    Preparation,
    PublishedAppend,
    PublishedAppendCleanupFailure,
    PreparedPayloadBeforeRestart,
    PreparedPayloadBeforeNewEpoch,
    PreparedPayloadBeforeRejectedNewEpoch,
    MissingPublicationCutoff,
}

fn shard_state(
    cluster: &StorageCluster,
    segment: &crate::StreamUploadSegmentRecord,
) -> Vec<(bool, bool)> {
    let ec = EcShape {
        k: segment.ec_k,
        m: segment.ec_m,
    };
    (0..ec.k + ec.m)
        .map(|index| {
            let key = ShardKey::new(&segment.segment_okh, segment.segment_vid.get(), index);
            (
                cluster.test_shard_exists(segment.data_pg_id, &key).unwrap(),
                cluster
                    .test_payload_shard_file_exists(
                        segment.data_pg_id,
                        ec,
                        &segment.segment_okh,
                        segment.segment_vid,
                        index,
                    )
                    .unwrap(),
            )
        })
        .collect()
}

fn assert_abort_fences_delayed_stream_write(target: Target, pause_after: PauseAfter) {
    let time = matches!(
        pause_after,
        PauseAfter::PreparedPayloadBeforeRestart
            | PauseAfter::PreparedPayloadBeforeNewEpoch
            | PauseAfter::PreparedPayloadBeforeRejectedNewEpoch
    )
    .then(|| crate::clock::test_time_override_guard(1_000));
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0, 1, 2, 3],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let (bucket, key, _, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(map).unwrap();
    create_test_bucket(&cluster, &bucket);
    let session_id = crate::SessionId::try_from("a4".repeat(16)).unwrap();
    let payload = b"delayed stream payload";
    let (expected_target, encrypted, completion_request, selected_completion_segment) = match target
    {
        Target::PutObject => {
            let encrypted = crate::tests::sse_s3_segment_test_fixture(payload, 0);
            cluster
                .create_put_object_stream_session_record(
                    &bucket,
                    &key,
                    &session_id,
                    encrypted.encryption.clone(),
                )
                .unwrap();
            (crate::StreamUploadTarget::PutObject, encrypted, None, None)
        }
        Target::UploadPart
        | Target::MultipartUpload
        | Target::FinalizedMultipartPart
        | Target::OmittedMultipartPart
        | Target::ActiveMultipartPart => {
            let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(payload, 2, 0);
            let (completion, selected_segment) =
                seed_streamed_multipart_completion(&cluster, &bucket, &key, "latestreamcleanup");
            let upload = cluster
                .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
                .unwrap();
            assert_eq!(upload.encryption, encrypted.encryption);
            cluster
                .create_upload_part_stream_session(
                    &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                    2,
                    &session_id,
                )
                .unwrap();
            (
                crate::StreamUploadTarget::UploadPart {
                    upload_id: completion.upload_id.clone(),
                    part_number: 2,
                },
                encrypted,
                Some(completion),
                Some(selected_segment),
            )
        }
    };
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = crate::cluster::PutObjectMutationEffectRoute {
        bucket_pg_id: cluster.bucket_metadata_pg(&bucket),
        object_pg_id: cluster.object_metadata_pg(&bucket, &key),
        bucket: &bucket,
        key: &key,
        effect_fence: admission.effect_fence(),
    };
    let prepared = cluster
        .test_prepare_admitted_stream_append(
            route,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    assert_eq!(prepared.target, expected_target);
    let segment = &prepared.segment;
    let absent = vec![(false, false); usize::from(segment.ec_k + segment.ec_m)];
    assert_eq!(shard_state(&cluster, segment), absent);

    // Use the production placed-write phase with the original, still-live route
    // admission. Splitting the phases models a delayed request whose caller no
    // longer runs append-error compensation; no sleep or background worker races.
    let write = || {
        cluster.write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
    };
    let abort = || -> Result<(), crate::ObjectPgActionError> {
        if matches!(
            target,
            Target::OmittedMultipartPart | Target::ActiveMultipartPart
        ) {
            let mut request = completion_request.clone().unwrap();
            let upload = cluster
                .load_in_progress_multipart_upload(&bucket, &key, &request.upload_id)
                .unwrap();
            let selected = request
                .part_records
                .iter()
                .map(|part| part.part_number)
                .collect::<Vec<_>>();
            let snapshot = cluster
                .load_multipart_completion_snapshot(
                    &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                    &selected,
                )
                .unwrap();
            request.expected_cleanup = snapshot.cleanup;
            request.selected_streaming_segments = snapshot.selected_streaming_segments;
            request.expected_stale_payload_source = snapshot.stale_payload_source;
            cluster.complete_multipart_upload_commit_serialized(request)?;
        } else if matches!(
            target,
            Target::MultipartUpload | Target::FinalizedMultipartPart
        ) {
            let crate::StreamUploadTarget::UploadPart { upload_id, .. } = &expected_target else {
                unreachable!("multipart fixture has an UploadPart stream");
            };
            let upload = cluster.load_in_progress_multipart_upload(&bucket, &key, upload_id)?;
            assert!(cluster.abort_authorized_multipart_upload(
                &crate::AuthorizedMultipartUploadAbort::assume_authorized(upload)
            )?);
        } else {
            cluster.abort_stream_upload_session(&bucket, &key, &session_id)?;
        }
        Ok(())
    };
    if matches!(pause_after, PauseAfter::MissingPublicationCutoff) {
        let written = write().unwrap();
        let batch = written
            .iter()
            .map(|shard| (&shard.key, shard.ack))
            .collect::<Vec<_>>();
        let object_pg = cluster.object_metadata_pg(&bucket, &key).pg_id();
        let primary = cluster
            .local_map
            .metadata_pg_primary_node(cluster.operation_epoch(), object_pg)
            .unwrap();
        primary
            .storage_node()
            .get_pg(object_pg.get())
            .unwrap()
            .test_remove_stream_segment_preparation_cutoff(&session_id);
        let error = cluster
            .commit_stream_segment_append_with_route_validation(
                &prepared,
                encrypted.storage_bytes.len() as u64,
                &batch,
                || admission.require_valid_now_raw(),
            )
            .expect_err("an issued slot without a cutoff cannot publish");
        assert!(
            matches!(
                error,
                crate::ObjectPgActionError::Metadata(crate::MetadataError::InvariantViolation {
                    context: "append stream segment publication cutoff",
                    ..
                })
            ),
            "{error:?}"
        );
        write().unwrap();
        let unrevoked = shard_state(&cluster, segment);
        assert!(unrevoked.iter().all(|&(_, file)| file));
        for _ in 0..2 {
            let error = cluster
                .abort_stream_upload_session(&bucket, &key, &session_id)
                .expect_err("abort cannot confirm cleanup without a publication cutoff");
            assert!(
                matches!(
                    error,
                    crate::ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                        | crate::ObjectPgActionError::MetadataCommandRecoveryTransferred
                ),
                "{error:?}"
            );
            let pending = pending_metadata_command_for_test(&cluster.local_map, object_pg, &bucket)
                .expect("abort must keep custody of the slot without a cutoff");
            let MetadataCommandPayload::AbortStreamUpload(abort) = pending.payload() else {
                panic!("expected a pending abort");
            };
            assert!(abort.staged_segments.is_empty());
            let issued = abort.prepared_segment.unwrap();
            assert!(issued.matches_segment(segment));
            assert_eq!(issued.authority_valid_until_ms, None);
            assert_eq!(shard_state(&cluster, segment), unrevoked);
        }
        return;
    }
    if let Some(_time) = time {
        let written = write().unwrap();
        let batch = written
            .iter()
            .map(|shard| (&shard.key, shard.ack))
            .collect::<Vec<_>>();
        let ec = EcShape {
            k: segment.ec_k,
            m: segment.ec_m,
        };
        let witness = StorageCluster::build_payload_shard_integrity_witness(
            segment.data_pg_id,
            ec,
            &segment.segment_okh,
            segment.segment_vid,
            encrypted.storage_bytes.len() as u64,
            segment.segment_crc64,
            &batch,
        )
        .unwrap();
        cluster
            .register_fresh_payload_shard_acks(&witness, prepared.effect_fence)
            .unwrap();
        let present = vec![(true, true); absent.len()];
        assert_eq!(shard_state(&cluster, segment), present);

        let _serial = lock_payload_cleanup_hook_test();
        let failed_key = ShardKey::new(&segment.segment_okh, segment.segment_vid.get(), 0);
        let hook =
            cluster.test_install_before_placed_payload_shard_delete_hook(Arc::new(move |key| {
                if *key == failed_key {
                    return Err(StoreError::Io {
                        context: "prepared abort participant unavailable",
                        source: std::io::Error::other("injected file cleanup failure"),
                    });
                }
                Ok(())
            }));
        assert!(abort().is_err());
        drop(hook);
        let object_pg = cluster.object_metadata_pg(&bucket, &key).pg_id();
        let command = pending_metadata_command_for_test(&cluster.local_map, object_pg, &bucket)
            .expect("applied abort holds prepared payload cleanup");
        let command_node = cluster
            .local_map
            .metadata_pg_primary_node(cluster.operation_epoch(), object_pg)
            .unwrap();
        let storage_node = command_node.storage_node();
        let command_pg = storage_node.get_pg(object_pg.get()).unwrap();
        let references = command_pg
            .cluster_map_history_route_references(storage_node.pg_topology())
            .unwrap();
        assert!(references.iter().any(|reference| {
            reference
                == crate::PgClusterMapHistoryRouteReference::new(
                    crate::PgClusterMapHistoryRouteReferenceKind::MetadataCommandResource,
                    segment.placement_cluster_epoch,
                    PgId::new(segment.data_pg_id),
                )
        }));
        drop(command_pg);
        let placed = match command.payload() {
            MetadataCommandPayload::AbortStreamUpload(abort) => {
                assert!(abort.staged_segments.is_empty());
                abort.prepared_segment.unwrap()
            }
            MetadataCommandPayload::AbortMultipartUpload(abort) => {
                assert!(abort.cleanup.stream_upload_segments.is_empty());
                assert_eq!(abort.cleanup.prepared_segments.len(), 1);
                assert_eq!(abort.cleanup.prepared_segments[0].0, session_id);
                abort.cleanup.prepared_segments[0].1
            }
            MetadataCommandPayload::CommitMultipartObject(commit) => {
                assert!(commit.stream_upload_segments.is_empty());
                assert_eq!(commit.prepared_segments.len(), 1);
                assert_eq!(commit.prepared_segments[0].0, session_id);
                commit.prepared_segments[0].1
            }
            _ => panic!("expected a prepared abort"),
        };
        assert_eq!(placed.segment_index, segment.segment_index);
        assert_eq!(placed.segment_vid, segment.segment_vid);
        assert_eq!(placed.data_pg_id, segment.data_pg_id);
        assert_eq!(
            placed.placement_cluster_epoch,
            segment.placement_cluster_epoch
        );
        assert_eq!(placed.ec, ec);
        let cutoff = prepared
            .effect_fence
            .deadline()
            .unwrap()
            .authority_valid_until_ms();
        assert_eq!(placed.authority_valid_until_ms, Some(cutoff));
        let mut partial = absent.clone();
        partial[0] = (false, true);
        assert_eq!(shard_state(&cluster, segment), partial);

        if matches!(pause_after, PauseAfter::PreparedPayloadBeforeNewEpoch) {
            let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
            let pg_ids = [0, 1, 2, 3];
            let next_epoch = ClusterEpoch::new(2).unwrap();
            super::stream_commands::advance_all_metadata_pgs_for_orphan_recovery(
                &cluster.local_map,
                &node_ids,
                &pg_ids,
                next_epoch,
            );
            drop(admission);
            drop(handle);
            drop(cluster);
            let configs = node_ids.map(|id| {
                LocalNodeStoreConfig::new(id, tmp.path().join(format!("node-{:04}", id.as_u32())))
            });
            let error = LocalClusterMap::open_with_configs_and_epoch(
                NodeId::new(0),
                configs,
                &pg_ids,
                ec,
                next_epoch,
            )
            .unwrap_err();
            assert!(matches!(
                error,
                crate::error::ClusterBuildError::OpenLocalNode { failure, .. }
                    if failure.class()
                        == crate::error::StoreOperationFailureClass::MetadataCommandContention
            ));
            return;
        }

        drop(admission);
        drop(handle);
        drop(cluster);
        if matches!(
            pause_after,
            PauseAfter::PreparedPayloadBeforeRejectedNewEpoch
        ) {
            // A normal epoch attempt must fail without advancing the replicas,
            // and the retained epoch must still be able to finish cleanup.
            let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
            let pg_ids = [0, 1, 2, 3];
            let configs = node_ids.map(|id| {
                LocalNodeStoreConfig::new(id, tmp.path().join(format!("node-{:04}", id.as_u32())))
            });
            let error = LocalClusterMap::open_with_configs_and_epoch(
                NodeId::new(0),
                configs,
                &pg_ids,
                ec,
                ClusterEpoch::new(2).unwrap(),
            )
            .unwrap_err();
            assert!(
                matches!(
                    &error,
                    crate::error::ClusterBuildError::OpenLocalNode { failure, .. }
                        if failure.class()
                            == crate::error::StoreOperationFailureClass::RetryableConvergence
                ),
                "{error:?}"
            );
        }
        let map = Arc::new(
            LocalClusterMap::open(
                tmp.path(),
                &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
                &[0, 1, 2, 3],
                ec,
            )
            .unwrap(),
        );
        assert_eq!(
            pending_metadata_command_for_test(&map, object_pg, &bucket),
            Some(command)
        );
        let reopened = StorageCluster::from_static_local_map(map.clone()).unwrap();
        assert_eq!(
            reopened
                .drain_pending_metadata_commands_for_static_map()
                .unwrap(),
            1
        );
        assert!(pending_metadata_command_for_test(&map, object_pg, &bucket).is_none());
        assert_eq!(shard_state(&reopened, segment), absent);
        // Reopen again after the pending command is retired. The data
        // participants must retain revocation even with the original grant live.
        drop(reopened);
        drop(map);
        let map = Arc::new(
            LocalClusterMap::open(
                tmp.path(),
                &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
                &[0, 1, 2, 3],
                ec,
            )
            .unwrap(),
        );
        let reopened = StorageCluster::from_static_local_map(map).unwrap();
        prepared
            .effect_fence
            .require_valid_for(ClusterEpoch::INITIAL)
            .unwrap();
        assert!(reopened
            .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
                &prepared,
                &encrypted.storage_bytes,
                || Ok(()),
                &mut || Ok(())
            )
            .is_err());
        assert!(reopened
            .register_fresh_payload_shard_acks(&witness, prepared.effect_fence)
            .is_err());
        assert_eq!(shard_state(&reopened, segment), absent);
        return;
    }
    let published_witness = if matches!(
        pause_after,
        PauseAfter::PublishedAppend | PauseAfter::PublishedAppendCleanupFailure
    ) {
        let written = write().unwrap();
        let batch: Vec<_> = written
            .iter()
            .map(|shard| (&shard.key, shard.ack))
            .collect();
        for _ in 0..2 {
            cluster
                .commit_stream_segment_append_with_route_validation(
                    &prepared,
                    encrypted.storage_bytes.len() as u64,
                    &batch,
                    || admission.require_valid_now_raw(),
                )
                .unwrap();
            assert_encrypted_test_stream_segment_stored(&cluster, segment, &encrypted);
        }
        assert_encrypted_test_stream_segment_stored(&cluster, segment, &encrypted);
        assert_eq!(
            shard_state(&cluster, segment),
            vec![(true, true); absent.len()],
            "positive control must persist the exact shard files and acknowledgements"
        );
        let object_pg = cluster.object_metadata_pg(&bucket, &key).pg_id();
        let cutoff = prepared
            .effect_fence
            .deadline()
            .unwrap()
            .authority_valid_until_ms();
        for node in [NodeId::new(0), NodeId::new(1), NodeId::new(2)] {
            let pg = cluster
                .local_map
                .node(node)
                .unwrap()
                .storage_node()
                .get_pg(object_pg.get())
                .unwrap();
            assert_eq!(
                pg.load_stream_published_segment_cutoff(&session_id)
                    .unwrap(),
                Some(cutoff)
            );
            assert!(pg
                .load_stream_segment_preparation(&session_id)
                .unwrap()
                .is_none());
        }
        Some(
            StorageCluster::build_payload_shard_integrity_witness(
                segment.data_pg_id,
                EcShape {
                    k: segment.ec_k,
                    m: segment.ec_m,
                },
                &segment.segment_okh,
                segment.segment_vid,
                encrypted.storage_bytes.len() as u64,
                segment.segment_crc64,
                &batch,
            )
            .unwrap(),
        )
    } else {
        None
    };

    if matches!(
        target,
        Target::FinalizedMultipartPart | Target::OmittedMultipartPart
    ) {
        let crate::StreamUploadTarget::UploadPart {
            ref upload_id,
            part_number,
        } = expected_target
        else {
            unreachable!("finalized part fixture has an UploadPart stream");
        };
        cluster
            .finalize_upload_part_stream(
                &bucket,
                &key,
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
                        last_modified: 123_456,
                        checksum: None,
                    })
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            cluster
                .load_stream_upload_session(&bucket, &key, &session_id)
                .unwrap_err()
                .kind(),
            crate::StreamUploadFailureKind::SessionNotFound
        );
    }

    if matches!(pause_after, PauseAfter::PublishedAppendCleanupFailure) {
        let _serial = lock_payload_cleanup_hook_test();
        let failed_key = ShardKey::new(&segment.segment_okh, segment.segment_vid.get(), 0);
        let hook =
            cluster.test_install_before_placed_payload_shard_delete_hook(Arc::new(move |key| {
                if *key == failed_key {
                    return Err(StoreError::Io {
                        context: "finalized part cleanup unavailable",
                        source: std::io::Error::other("injected file cleanup failure"),
                    });
                }
                Ok(())
            }));
        assert!(abort().is_err());
        let object_pg = cluster.object_metadata_pg(&bucket, &key).pg_id();
        let command = pending_metadata_command_for_test(&cluster.local_map, object_pg, &bucket)
            .expect("failed finalized-part cleanup must remain pending");
        match command.payload() {
            MetadataCommandPayload::AbortMultipartUpload(pending) => {
                assert!(pending.cleanup.revokes_stream_shard_writes());
                assert_eq!(pending.cleanup.parts.len(), 2);
                assert!(pending.cleanup.parts.iter().any(|part| {
                    part.part_number == 2 && part.published_segment_cutoff.is_some()
                }));
            }
            MetadataCommandPayload::CommitMultipartObject(pending)
                if matches!(target, Target::OmittedMultipartPart) =>
            {
                assert_eq!(pending.omitted_parts.len(), 1);
                assert_eq!(pending.omitted_streaming_segments.len(), 1);
                assert_eq!(pending.omitted_parts[0].part_number, 2);
                assert!(pending.omitted_parts[0].published_segment_cutoff.is_some());
            }
            _ => panic!("expected a pending multipart terminal cleanup"),
        }
        drop(hook);
        assert_eq!(
            cluster
                .drain_pending_metadata_commands_for_static_map()
                .unwrap(),
            1
        );
        assert!(
            pending_metadata_command_for_test(&cluster.local_map, object_pg, &bucket).is_none()
        );
    } else {
        abort().unwrap();
    }
    assert_eq!(
        cluster
            .load_stream_upload_session(&bucket, &key, &session_id)
            .unwrap_err()
            .kind(),
        crate::StreamUploadFailureKind::SessionNotFound,
    );
    assert_eq!(
        shard_state(&cluster, segment),
        absent,
        "abort must finish cleanup first"
    );
    admission.require_valid_now_raw().unwrap();
    prepared
        .effect_fence
        .require_valid_for(cluster.operation_epoch())
        .unwrap();

    // In the published-append case this is a delayed duplicate of a known write,
    // not the separate crash window before a segment manifest is recorded.
    let late = write();
    if let Some(witness) = published_witness {
        assert!(cluster
            .register_fresh_payload_shard_acks(&witness, prepared.effect_fence)
            .is_err());
    }
    let after = shard_state(&cluster, segment);
    assert_eq!(
        after, absent,
        "completed stream cleanup must prevent late physical publication; write={late:?}; \
         shard observations are (durable acknowledgement, placed file)"
    );
    assert!(
        late.is_err(),
        "an aborted session must reject its delayed write"
    );
    if matches!(
        target,
        Target::OmittedMultipartPart | Target::ActiveMultipartPart
    ) {
        let selected = selected_completion_segment.as_ref().unwrap();
        let selected_ec = EcShape {
            k: selected.ec_k,
            m: selected.ec_m,
        };
        for index in 0..selected_ec.k + selected_ec.m {
            let key = ShardKey::new(&selected.segment_okh, selected.segment_vid.get(), index);
            assert!(cluster
                .test_shard_exists(selected.data_pg_id, &key)
                .unwrap());
            assert!(cluster
                .test_payload_shard_file_exists(
                    selected.data_pg_id,
                    selected_ec,
                    &selected.segment_okh,
                    selected.segment_vid,
                    index,
                )
                .unwrap());
        }
    }
}

#[test]
fn prepared_stream_abort_recovers_issued_slot_after_partial_revocation() {
    for target in [Target::PutObject, Target::UploadPart] {
        assert_abort_fences_delayed_stream_write(target, PauseAfter::PreparedPayloadBeforeRestart);
    }
}

#[test]
fn stream_append_rejects_missing_cutoff_and_abort_retains_the_issued_slot() {
    assert_abort_fences_delayed_stream_write(
        Target::PutObject,
        PauseAfter::MissingPublicationCutoff,
    );
}

#[test]
fn streamed_put_abort_fences_prepared_write() {
    assert_abort_fences_delayed_stream_write(Target::PutObject, PauseAfter::Preparation);
}

#[test]
fn upload_part_abort_fences_prepared_write() {
    assert_abort_fences_delayed_stream_write(Target::UploadPart, PauseAfter::Preparation);
}

#[test]
fn streamed_put_abort_fences_duplicate_of_published_append() {
    assert_abort_fences_delayed_stream_write(Target::PutObject, PauseAfter::PublishedAppend);
}

#[test]
fn upload_part_abort_fences_duplicate_of_published_append() {
    assert_abort_fences_delayed_stream_write(Target::UploadPart, PauseAfter::PublishedAppend);
}

#[test]
fn whole_multipart_abort_fences_prepared_part_write() {
    assert_abort_fences_delayed_stream_write(Target::MultipartUpload, PauseAfter::Preparation);
}

#[test]
fn whole_multipart_abort_recovers_prepared_part_cleanup_after_reopen() {
    assert_abort_fences_delayed_stream_write(
        Target::MultipartUpload,
        PauseAfter::PreparedPayloadBeforeRestart,
    );
}

#[test]
fn whole_multipart_abort_fences_duplicate_of_published_append() {
    assert_abort_fences_delayed_stream_write(Target::MultipartUpload, PauseAfter::PublishedAppend);
}

#[test]
fn whole_multipart_abort_fences_duplicate_after_part_finalization() {
    assert_abort_fences_delayed_stream_write(
        Target::FinalizedMultipartPart,
        PauseAfter::PublishedAppend,
    );
}

#[test]
fn whole_multipart_abort_retains_failed_finalized_part_cleanup() {
    assert_abort_fences_delayed_stream_write(
        Target::FinalizedMultipartPart,
        PauseAfter::PublishedAppendCleanupFailure,
    );
}

#[test]
fn completion_revokes_omitted_finalized_part_before_deleting_shards() {
    assert_abort_fences_delayed_stream_write(
        Target::OmittedMultipartPart,
        PauseAfter::PublishedAppend,
    );
}

#[test]
fn completion_retains_failed_omitted_part_cleanup() {
    assert_abort_fences_delayed_stream_write(
        Target::OmittedMultipartPart,
        PauseAfter::PublishedAppendCleanupFailure,
    );
}

#[test]
fn completion_fences_prepared_active_part_write() {
    assert_abort_fences_delayed_stream_write(Target::ActiveMultipartPart, PauseAfter::Preparation);
}

#[test]
fn completion_recovers_prepared_active_part_cleanup_after_reopen() {
    assert_abort_fences_delayed_stream_write(
        Target::ActiveMultipartPart,
        PauseAfter::PreparedPayloadBeforeRestart,
    );
}

#[test]
fn completion_with_unfinished_prepared_part_cleanup_blocks_new_epoch_startup() {
    assert_abort_fences_delayed_stream_write(
        Target::ActiveMultipartPart,
        PauseAfter::PreparedPayloadBeforeNewEpoch,
    );
}

#[test]
fn completion_recovers_prepared_part_cleanup_after_rejected_new_epoch_startup() {
    assert_abort_fences_delayed_stream_write(
        Target::ActiveMultipartPart,
        PauseAfter::PreparedPayloadBeforeRejectedNewEpoch,
    );
}

#[test]
fn completion_fences_duplicate_of_published_active_part_append() {
    assert_abort_fences_delayed_stream_write(
        Target::ActiveMultipartPart,
        PauseAfter::PublishedAppend,
    );
}

#[test]
fn completion_rejects_one_published_session_without_cutoff_even_with_another_cutoff() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0, 1, 2, 3],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let (bucket, key, _, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(map).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (mut completion, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "missingcutoff");
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = crate::cluster::PutObjectMutationEffectRoute {
        bucket_pg_id: cluster.bucket_metadata_pg(&bucket),
        object_pg_id: cluster.object_metadata_pg(&bucket, &key),
        bucket: &bucket,
        key: &key,
        effect_fence: admission.effect_fence(),
    };
    let mut published = Vec::new();
    for part_number in [2, 3] {
        let session_id =
            crate::SessionId::try_from(format!("{part_number:02x}").repeat(16)).unwrap();
        let upload = cluster
            .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
            .unwrap();
        cluster
            .create_upload_part_stream_session(
                &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                part_number,
                &session_id,
            )
            .unwrap();
        let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(
            b"live active part",
            u16::try_from(part_number).unwrap(),
            0,
        );
        let prepared = cluster
            .test_prepare_admitted_stream_append(
                route,
                &crate::PrepareStreamUploadSegmentAppendReq {
                    session_id: session_id.clone(),
                    segment_index: 0,
                    size: encrypted.logical_size,
                    segment_crc64: encrypted.storage_crc64,
                    payload_crc64: encrypted.payload_crc64,
                },
                || admission.require_valid_now_raw(),
            )
            .unwrap();
        let written = cluster
            .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
                &prepared,
                &encrypted.storage_bytes,
                || admission.require_valid_now_raw(),
                &mut || Ok(()),
            )
            .unwrap();
        let batch = written
            .iter()
            .map(|shard| (&shard.key, shard.ack))
            .collect::<Vec<_>>();
        cluster
            .commit_stream_segment_append_with_route_validation(
                &prepared,
                encrypted.storage_bytes.len() as u64,
                &batch,
                || admission.require_valid_now_raw(),
            )
            .unwrap();
        assert!(shard_state(&cluster, &prepared.segment)
            .iter()
            .all(|&state| state == (true, true)));
        published.push((session_id, prepared.segment));
    }

    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
        .unwrap();
    let selected = completion
        .part_records
        .iter()
        .map(|part| part.part_number)
        .collect::<Vec<_>>();
    let snapshot = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            &selected,
        )
        .unwrap();
    completion.expected_cleanup = snapshot.cleanup;
    completion.selected_streaming_segments = snapshot.selected_streaming_segments;
    completion.expected_stale_payload_source = snapshot.stale_payload_source;
    assert!(completion
        .expected_cleanup
        .published_segment_cutoff
        .is_some());
    assert_eq!(completion.expected_cleanup.stream_upload_segments.len(), 2);

    let object_pg = cluster.object_metadata_pg(&bucket, &key).pg_id();
    for node_id in [NodeId::new(0), NodeId::new(1), NodeId::new(2)] {
        let pg = cluster
            .local_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg.get())
            .unwrap();
        pg.test_remove_stream_published_segment_cutoff(&published[0].0);
        assert!(pg
            .load_stream_published_segment_cutoff(&published[1].0)
            .unwrap()
            .is_some());
    }
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
        .unwrap();
    let error = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            &selected,
        )
        .expect_err("completion snapshot must reject the missing per-session cutoff");
    assert!(
        matches!(
            error,
            crate::ObjectPgActionError::Metadata(crate::MetadataError::InvariantViolation {
                context: "multipart active stream publication cutoff",
                ..
            })
        ),
        "{error:?}"
    );
    assert!(cluster
        .complete_multipart_upload_commit_serialized(completion)
        .is_err());
    assert!(pending_metadata_command_for_test(&cluster.local_map, object_pg, &bucket).is_none());
    for (_, segment) in &published {
        assert!(shard_state(&cluster, segment)
            .iter()
            .all(|&state| state == (true, true)));
    }
}

fn assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
    target: Target,
    cross_epoch: bool,
    checkpoint_source: NodeId,
) {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap());
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let object_pg = PgId::new(object_pg);
    let source = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&source, &bucket);
    let session_id = crate::SessionId::try_from("e4".repeat(16)).unwrap();
    let (encrypted, upload_id, completion_request) = if matches!(
        target,
        Target::MultipartUpload | Target::ActiveMultipartPart
    ) {
        let encrypted =
            crate::tests::sse_s3_multipart_segment_test_fixture(b"lost issuer write", 2, 0);
        let (completion, _) =
            seed_streamed_multipart_completion(&source, &bucket, &key, "lostissuer");
        let upload = source
            .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
            .unwrap();
        source
            .create_upload_part_stream_session(
                &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                2,
                &session_id,
            )
            .unwrap();
        let upload_id = completion.upload_id.clone();
        (encrypted, Some(upload_id), Some(completion))
    } else {
        let encrypted = crate::tests::sse_s3_segment_test_fixture(b"lost issuer write", 0);
        source
            .create_put_object_stream_session_record(
                &bucket,
                &key,
                &session_id,
                encrypted.encryption.clone(),
            )
            .unwrap();
        (encrypted, None, None)
    };
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&source));
    let admission = handle.admit_current_route().unwrap();
    let route = crate::cluster::PutObjectMutationEffectRoute {
        bucket_pg_id: source.bucket_metadata_pg(&bucket),
        object_pg_id: source.object_metadata_pg(&bucket, &key),
        bucket: &bucket,
        key: &key,
        effect_fence: admission.effect_fence(),
    };
    let prepared = source
        .test_prepare_admitted_stream_append(
            route,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    let segment = &prepared.segment;
    let source_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(object_pg.get())
        .unwrap();
    assert!(source_pg
        .load_stream_segment_preparation(&session_id)
        .unwrap()
        .is_some());
    let successor_pg = map
        .node(NodeId::new(1))
        .unwrap()
        .storage_node()
        .get_pg(object_pg.get())
        .unwrap();
    assert!(successor_pg
        .load_stream_segment_preparation(&session_id)
        .unwrap()
        .is_none());
    if cross_epoch {
        let issued_cursor = crate::PgMetadataStore::get_stream_upload(&*source_pg, &session_id)
            .unwrap()
            .next_segment_vid
            .get();
        let replica_cursor = crate::PgMetadataStore::get_stream_upload(&*successor_pg, &session_id)
            .unwrap()
            .next_segment_vid
            .get();
        assert_eq!(issued_cursor, replica_cursor + 1);
    }
    drop(source_pg);
    drop(successor_pg);
    drop(admission);
    drop(handle);
    let delayed_cluster = cross_epoch.then(|| Arc::clone(&source));
    drop(source);
    drop(map);

    if let Some(old) = &delayed_cluster {
        let next_epoch = ClusterEpoch::new(2).unwrap();
        for pg_id in pg_ids {
            let checkpoint = old
                .local_map
                .node(checkpoint_source)
                .unwrap()
                .storage_node()
                .get_pg(pg_id)
                .unwrap()
                .metadata_command_checkpoint(checkpoint_source.as_u32(), ClusterEpoch::INITIAL)
                .unwrap();
            for node_id in node_ids {
                old.local_map
                    .node(node_id)
                    .unwrap()
                    .storage_node()
                    .get_pg(pg_id)
                    .unwrap()
                    .install_metadata_transfer_checkpoint_base(
                        node_id.as_u32(),
                        next_epoch,
                        &checkpoint,
                    )
                    .unwrap();
            }
        }
    }
    let replacement = if let Some(old) = &delayed_cluster {
        let next_epoch = ClusterEpoch::new(2).unwrap();
        let historical = pg_ids.map(|pg_id| {
            PgRouteSnapshot::reconstructed(
                ClusterEpoch::INITIAL,
                PgId::new(pg_id),
                NodeId::new(0),
                node_ids.to_vec(),
                PgState::Active,
            )
        });
        let current = pg_ids.map(|pg_id| {
            PgRouteSnapshot::reconstructed(
                next_epoch,
                PgId::new(pg_id),
                if pg_id == object_pg.get() {
                    NodeId::new(1)
                } else {
                    NodeId::new(0)
                },
                node_ids.to_vec(),
                PgState::Active,
            )
        });
        let map = old
            .local_map
            .test_clone_with_pg_routes(next_epoch, current, historical)
            .unwrap();
        StorageCluster::test_from_local_map_with_epoch(Arc::new(map), next_epoch).unwrap()
    } else {
        let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap();
        let route = map.pg_routes.get_mut(&object_pg).unwrap();
        route.primary_node_id = NodeId::new(1);
        route.acting_set = Arc::from([NodeId::new(1), NodeId::new(2)]);
        StorageCluster::from_static_local_map(Arc::new(map)).unwrap()
    };
    let absent = vec![(false, false); usize::from(ec.k + ec.m)];
    assert_eq!(shard_state(&replacement, segment), absent);
    if matches!(target, Target::ActiveMultipartPart) {
        let mut request = completion_request.unwrap();
        let upload = replacement
            .load_in_progress_multipart_upload(&bucket, &key, &request.upload_id)
            .unwrap();
        let selected = request
            .part_records
            .iter()
            .map(|part| part.part_number)
            .collect::<Vec<_>>();
        let snapshot = replacement
            .load_multipart_completion_snapshot(
                &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                &selected,
            )
            .unwrap();
        request.expected_cleanup = snapshot.cleanup;
        request.selected_streaming_segments = snapshot.selected_streaming_segments;
        request.expected_stale_payload_source = snapshot.stale_payload_source;
        replacement
            .complete_multipart_upload_commit_serialized(request)
            .unwrap();
    } else if let Some(upload_id) = upload_id {
        let upload = replacement
            .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
            .unwrap();
        assert!(replacement
            .abort_authorized_multipart_upload(
                &crate::AuthorizedMultipartUploadAbort::assume_authorized(upload),
            )
            .unwrap());
    } else {
        replacement
            .abort_stream_upload_session(&bucket, &key, &session_id)
            .unwrap();
    }
    let old = delayed_cluster.as_ref().unwrap_or(&replacement);
    prepared
        .effect_fence
        .require_valid_for(old.operation_epoch())
        .unwrap();
    let late = old.write_stream_segment_payload_shards_with_route_validation::<StoreError>(
        &prepared,
        &encrypted.storage_bytes,
        || Ok(()),
        &mut || Ok(()),
    );
    assert!(
        late.is_err(),
        "old issuer grant wrote after replacement abort: {late:?}"
    );
    assert_eq!(shard_state(&replacement, segment), absent);
}

#[test]
fn stream_abort_after_issuer_replacement_fences_unrecorded_preparation() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::PutObject,
        false,
        NodeId::new(0),
    );
}

#[test]
fn multipart_abort_after_issuer_replacement_fences_unrecorded_preparation() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::MultipartUpload,
        false,
        NodeId::new(0),
    );
}

#[test]
fn stream_abort_after_cross_epoch_issuer_replacement_fences_delayed_write() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::PutObject,
        true,
        NodeId::new(0),
    );
}

#[test]
fn multipart_abort_after_cross_epoch_issuer_replacement_fences_delayed_write() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::MultipartUpload,
        true,
        NodeId::new(0),
    );
}

#[test]
fn completion_after_cross_epoch_issuer_replacement_fences_delayed_part_write() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::ActiveMultipartPart,
        true,
        NodeId::new(1),
    );
}

#[test]
fn streamed_put_overwrite_reclaim_fences_original_append_grant() {
    assert_streamed_put_reclaim_fences_original_append_grant(ReclaimRetirement::Overwrite, false);
}

#[test]
fn streamed_put_delete_reclaim_fences_original_append_grant() {
    assert_streamed_put_reclaim_fences_original_append_grant(
        ReclaimRetirement::DeleteCurrent,
        false,
    );
}

#[test]
fn streamed_put_delete_version_reclaim_fences_original_append_grant() {
    assert_streamed_put_reclaim_fences_original_append_grant(
        ReclaimRetirement::DeleteVersion,
        false,
    );
}

#[test]
fn streamed_put_reclaim_after_route_replacement_fences_original_append_grant() {
    assert_streamed_put_reclaim_fences_original_append_grant(
        ReclaimRetirement::DeleteCurrent,
        true,
    );
}

#[derive(Clone, Copy)]
enum ReclaimRetirement {
    Overwrite,
    DeleteCurrent,
    DeleteVersion,
}

fn assert_streamed_put_reclaim_fences_original_append_grant(
    retirement: ReclaimRetirement,
    replace_route: bool,
) {
    let _time = crate::clock::test_time_override_guard(1_000);
    let tmp = test_util::tempdir();
    let node_ids = if replace_route {
        vec![
            NodeId::new(0),
            NodeId::new(1),
            NodeId::new(2),
            NodeId::new(3),
        ]
    } else {
        vec![NodeId::new(0), NodeId::new(1), NodeId::new(2)]
    };
    let map = Arc::new(
        LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1, 2, 3], EcShape { k: 2, m: 1 })
            .unwrap(),
    );
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let session_id = crate::SessionId::try_from("b4".repeat(16)).unwrap();
    let encrypted = crate::tests::sse_s3_segment_test_fixture(b"old streamed payload", 0);
    cluster
        .create_put_object_stream_session_record(
            &bucket,
            &key,
            &session_id,
            encrypted.encryption.clone(),
        )
        .unwrap();
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = crate::cluster::PutObjectMutationEffectRoute {
        bucket_pg_id: cluster.bucket_metadata_pg(&bucket),
        object_pg_id: cluster.object_metadata_pg(&bucket, &key),
        bucket: &bucket,
        key: &key,
        effect_fence: admission.effect_fence(),
    };
    let prepared = cluster
        .test_prepare_admitted_stream_append(
            route,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    let written = cluster
        .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
        .unwrap();
    let batch = written
        .iter()
        .map(|shard| (&shard.key, shard.ack))
        .collect::<Vec<_>>();
    let witness = StorageCluster::build_payload_shard_integrity_witness(
        prepared.segment.data_pg_id,
        EcShape {
            k: prepared.segment.ec_k,
            m: prepared.segment.ec_m,
        },
        &prepared.segment.segment_okh,
        prepared.segment.segment_vid,
        encrypted.storage_bytes.len() as u64,
        prepared.segment.segment_crc64,
        &batch,
    )
    .unwrap();
    cluster
        .commit_stream_segment_append_with_route_validation(
            &prepared,
            encrypted.storage_bytes.len() as u64,
            &batch,
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    let committed_encryption =
        committed_stream_test_encryption(&cluster, &bucket, &key, &session_id, &encrypted);
    cluster
        .finalize_put_object_stream(&bucket, &key, &session_id, encrypted.logical_size, |_| {
            Ok::<_, ()>(crate::PreparedStreamPutCommit {
                value: (),
                versioning: if matches!(retirement, ReclaimRetirement::DeleteVersion) {
                    crate::BucketVersioningState::Enabled
                } else {
                    crate::BucketVersioningState::Disabled
                },
                owner: crate::OwnerIdentity::from_principal("owner"),
                acl_grants: crate::AclGrants::default(),
                public_read: false,
                etag_crc64: encrypted.payload_crc64,
                tags: None,
                metadata_blob: crate::SerializedMetadataBlob::default(),
                system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
                object_lock: crate::ObjectLockState::default(),
                encryption: committed_encryption.clone(),
            })
        })
        .unwrap()
        .unwrap();
    let object_pg = PgId::new(object_pg);
    let primary = map
        .metadata_pg_primary_node(cluster.operation_epoch(), object_pg)
        .unwrap();
    let pg = primary.storage_node().get_pg(object_pg.get()).unwrap();
    let stored = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key).unwrap();
    let old = stored.as_live().unwrap();
    let old_generation = old.generation_id;
    let old_version = old.version_id;
    drop(pg);
    match retirement {
        ReclaimRetirement::Overwrite => {
            let _new = write_committed_direct_segment_for_with_versioning(
                &cluster,
                &bucket,
                &key,
                crate::BucketVersioningState::Disabled,
                [0xb5; 16],
                [0xb6; 16],
                b"replacement payload",
            );
        }
        ReclaimRetirement::DeleteCurrent => {
            cluster
                .delete_current_object_if(&bucket, &key, |_| Ok::<(), ()>(()))
                .unwrap()
                .unwrap();
        }
        ReclaimRetirement::DeleteVersion => {
            assert!(!old_version.is_null());
            let _new = write_committed_direct_segment_for_with_versioning(
                &cluster,
                &bucket,
                &key,
                crate::BucketVersioningState::Enabled,
                [0xb8; 16],
                [0xb9; 16],
                b"newer version",
            );
            cluster
                .delete_specific_object_version_if(&bucket, &key, old_version, |_| Ok::<(), ()>(()))
                .unwrap()
                .unwrap();
        }
    }
    assert!(cluster
        .payload_reclaim_exists(&bucket, &key, old_generation)
        .unwrap());
    let reclaim_cluster = if replace_route {
        let next_epoch = ClusterEpoch::new(2).unwrap();
        for pg_id in 0..4 {
            let checkpoint = map
                .node(node_ids[0])
                .unwrap()
                .storage_node()
                .get_pg(pg_id)
                .unwrap()
                .metadata_command_checkpoint(node_ids[0].as_u32(), ClusterEpoch::INITIAL)
                .unwrap();
            for node_id in &node_ids {
                map.node(*node_id)
                    .unwrap()
                    .storage_node()
                    .get_pg(pg_id)
                    .unwrap()
                    .install_metadata_transfer_checkpoint_base(
                        node_id.as_u32(),
                        next_epoch,
                        &checkpoint,
                    )
                    .unwrap();
            }
        }
        let historical = (0..4).map(|pg_id| {
            PgRouteSnapshot::reconstructed(
                ClusterEpoch::INITIAL,
                PgId::new(pg_id),
                node_ids[0],
                node_ids.clone(),
                PgState::Active,
            )
        });
        let current = (0..4).map(|pg_id| {
            let replaced = pg_id == prepared.segment.data_pg_id;
            PgRouteSnapshot::reconstructed(
                next_epoch,
                PgId::new(pg_id),
                if replaced { node_ids[1] } else { node_ids[0] },
                if replaced {
                    node_ids[1..].to_vec()
                } else {
                    node_ids.clone()
                },
                PgState::Active,
            )
        });
        let replacement_map = map
            .test_clone_with_pg_routes(next_epoch, current, historical)
            .unwrap();
        StorageCluster::test_from_local_map_with_epoch(Arc::new(replacement_map), next_epoch)
            .unwrap()
    } else {
        Arc::clone(&cluster)
    };
    assert!(reclaim_cluster
        .reclaim_object_payload_if_unleased(&bucket, &key, old_generation)
        .unwrap());
    assert!(!reclaim_cluster
        .payload_reclaim_exists(&bucket, &key, old_generation)
        .unwrap());
    let absent = vec![(false, false); usize::from(prepared.segment.ec_k + prepared.segment.ec_m)];
    assert_eq!(shard_state(&cluster, &prepared.segment), absent);
    prepared
        .effect_fence
        .require_valid_for(cluster.operation_epoch())
        .unwrap();
    assert!(cluster
        .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
        .is_err());
    assert!(cluster
        .register_fresh_payload_shard_acks(&witness, prepared.effect_fence)
        .is_err());
    assert_eq!(shard_state(&cluster, &prepared.segment), absent);
}

#[test]
fn completed_multipart_delete_reclaim_fences_original_part_append_grant() {
    let _time = crate::clock::test_time_override_guard(1_000);
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0, 1, 2, 3],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (mut completion, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "reclaimmpu");
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
        .unwrap();
    let session_id = crate::SessionId::try_from("b7".repeat(16)).unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(b"selected part", 2, 0);
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = crate::cluster::PutObjectMutationEffectRoute {
        bucket_pg_id: cluster.bucket_metadata_pg(&bucket),
        object_pg_id: cluster.object_metadata_pg(&bucket, &key),
        bucket: &bucket,
        key: &key,
        effect_fence: admission.effect_fence(),
    };
    let prepared = cluster
        .test_prepare_admitted_stream_append(
            route,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64: encrypted.payload_crc64,
            },
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    let written = cluster
        .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
        .unwrap();
    let batch = written
        .iter()
        .map(|shard| (&shard.key, shard.ack))
        .collect::<Vec<_>>();
    let witness = StorageCluster::build_payload_shard_integrity_witness(
        prepared.segment.data_pg_id,
        EcShape {
            k: prepared.segment.ec_k,
            m: prepared.segment.ec_m,
        },
        &prepared.segment.segment_okh,
        prepared.segment.segment_vid,
        encrypted.storage_bytes.len() as u64,
        prepared.segment.segment_crc64,
        &batch,
    )
    .unwrap();
    cluster
        .commit_stream_segment_append_with_route_validation(
            &prepared,
            encrypted.storage_bytes.len() as u64,
            &batch,
            || admission.require_valid_now_raw(),
        )
        .unwrap();
    cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &completion.upload_id,
                &session_id,
                2,
                encrypted.logical_size,
                encrypted.payload_crc64,
            ),
            |_| {
                Ok::<_, ()>(crate::PreparedStreamPartCommit {
                    value: (),
                    last_modified: 1_000,
                    checksum: None,
                })
            },
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
        .unwrap();
    let snapshot = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            &[2],
        )
        .unwrap();
    completion.size = snapshot.part_records.iter().map(|part| part.size).sum();
    completion.part_records = snapshot.part_records;
    completion.selected_streaming_segments = snapshot.selected_streaming_segments;
    completion.expected_cleanup = snapshot.cleanup;
    completion.expected_stale_payload_source = snapshot.stale_payload_source;
    cluster
        .complete_multipart_upload_commit_serialized(completion)
        .unwrap();
    let object_pg = PgId::new(object_pg);
    let primary = map
        .metadata_pg_primary_node(cluster.operation_epoch(), object_pg)
        .unwrap();
    let pg = primary.storage_node().get_pg(object_pg.get()).unwrap();
    let generation = crate::PgMetadataStore::get_object_meta(&*pg, &bucket, &key)
        .unwrap()
        .as_live()
        .unwrap()
        .generation_id;
    drop(pg);
    cluster
        .delete_current_object_if(&bucket, &key, |_| Ok::<(), ()>(()))
        .unwrap()
        .unwrap();
    assert!(cluster
        .payload_reclaim_exists(&bucket, &key, generation)
        .unwrap());
    assert!(cluster
        .reclaim_object_payload_if_unleased(&bucket, &key, generation)
        .unwrap());
    let absent = vec![(false, false); usize::from(prepared.segment.ec_k + prepared.segment.ec_m)];
    assert_eq!(shard_state(&cluster, &prepared.segment), absent);
    prepared
        .effect_fence
        .require_valid_for(cluster.operation_epoch())
        .unwrap();
    assert!(cluster
        .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
        .is_err());
    assert!(cluster
        .register_fresh_payload_shard_acks(&witness, prepared.effect_fence)
        .is_err());
    assert_eq!(shard_state(&cluster, &prepared.segment), absent);
}

#[test]
fn stream_abort_after_cross_epoch_replica_checkpoint_fences_delayed_write() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::PutObject,
        true,
        NodeId::new(1),
    );
}

#[test]
fn multipart_abort_after_cross_epoch_replica_checkpoint_fences_delayed_write() {
    assert_abort_after_issuer_replacement_fences_unrecorded_preparation(
        Target::MultipartUpload,
        true,
        NodeId::new(1),
    );
}

#[test]
fn replacement_abort_overlaps_old_issuer_preparation_and_checkpoint_handoff() {
    assert_replacement_abort_overlaps_old_issuer_preparation(Target::PutObject);
}

#[test]
fn whole_multipart_abort_overlaps_old_issuer_part_preparation_and_checkpoint_handoff() {
    assert_replacement_abort_overlaps_old_issuer_preparation(Target::MultipartUpload);
}

fn assert_replacement_abort_overlaps_old_issuer_preparation(target: Target) {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap());
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let object_pg = PgId::new(object_pg);
    let old = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&old, &bucket);
    let session_id = crate::SessionId::try_from("d5".repeat(16)).unwrap();
    let (encrypted, upload_id) = if matches!(target, Target::MultipartUpload) {
        let encrypted =
            crate::tests::sse_s3_multipart_segment_test_fixture(b"concurrent issuer", 2, 0);
        let (completion, _) =
            seed_streamed_multipart_completion(&old, &bucket, &key, "concurrentissuer");
        let upload = old
            .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
            .unwrap();
        old.create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();
        (encrypted, Some(completion.upload_id))
    } else {
        let encrypted = crate::tests::sse_s3_segment_test_fixture(b"concurrent issuer", 0);
        old.create_put_object_stream_session_record(
            &bucket,
            &key,
            &session_id,
            encrypted.encryption.clone(),
        )
        .unwrap();
        (encrypted, None)
    };
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
    let preparing = Arc::clone(&old);
    let prepare_bucket = bucket.clone();
    let prepare_key = key.clone();
    let prepare_session = session_id.clone();
    let size = encrypted.logical_size;
    let segment_crc64 = encrypted.storage_crc64;
    let payload_crc64 = encrypted.payload_crc64;
    let prepare_thread = std::thread::spawn(move || {
        let handle =
            crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&preparing));
        let admission = handle.admit_current_route().unwrap();
        let route = crate::cluster::PutObjectMutationEffectRoute {
            bucket_pg_id: preparing.bucket_metadata_pg(&prepare_bucket),
            object_pg_id: preparing.object_metadata_pg(&prepare_bucket, &prepare_key),
            bucket: &prepare_bucket,
            key: &prepare_key,
            effect_fence: admission.effect_fence(),
        };
        crate::PgStore::test_with_before_stream_segment_allocation_effect_hook(
            move |in_write_transaction| {
                assert!(in_write_transaction);
                entered_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            },
            || {
                let prepared = preparing
                    .test_prepare_admitted_stream_append(
                        route,
                        &crate::PrepareStreamUploadSegmentAppendReq {
                            session_id: prepare_session,
                            segment_index: 0,
                            size,
                            segment_crc64,
                            payload_crc64,
                        },
                        || admission.require_valid_now_raw(),
                    )
                    .unwrap();
                (prepared.segment.clone(), prepared.effect_fence)
            },
        )
    });
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();

    let next_epoch = ClusterEpoch::new(2).unwrap();
    let replica = NodeId::new(1);
    for pg_id in pg_ids {
        let checkpoint = map
            .node(replica)
            .unwrap()
            .storage_node()
            .get_pg(pg_id)
            .unwrap()
            .metadata_command_checkpoint(replica.as_u32(), ClusterEpoch::INITIAL)
            .unwrap();
        for node_id in node_ids {
            if pg_id == object_pg.get() && node_id == NodeId::new(0) {
                continue;
            }
            map.node(node_id)
                .unwrap()
                .storage_node()
                .get_pg(pg_id)
                .unwrap()
                .install_metadata_transfer_checkpoint_base(
                    node_id.as_u32(),
                    next_epoch,
                    &checkpoint,
                )
                .unwrap();
        }
    }
    let historical = pg_ids.map(|pg_id| {
        PgRouteSnapshot::reconstructed(
            ClusterEpoch::INITIAL,
            PgId::new(pg_id),
            NodeId::new(0),
            node_ids.to_vec(),
            PgState::Active,
        )
    });
    let current = pg_ids.map(|pg_id| {
        PgRouteSnapshot::reconstructed(
            next_epoch,
            PgId::new(pg_id),
            if pg_id == object_pg.get() {
                replica
            } else {
                NodeId::new(0)
            },
            if pg_id == object_pg.get() {
                vec![replica, NodeId::new(2)]
            } else {
                node_ids.to_vec()
            },
            PgState::Active,
        )
    });
    let replacement_map = map
        .test_clone_with_pg_routes(next_epoch, current, historical)
        .unwrap();
    let replacement =
        StorageCluster::test_from_local_map_with_epoch(Arc::new(replacement_map), next_epoch)
            .unwrap();
    let aborting = Arc::clone(&replacement);
    let abort_bucket = bucket.clone();
    let abort_key = key.clone();
    let abort_session = session_id.clone();
    let abort_upload_id = upload_id.clone();
    let (snapshot_tx, snapshot_rx) = std::sync::mpsc::sync_channel(1);
    let (resume_abort_tx, resume_abort_rx) = std::sync::mpsc::sync_channel(1);
    let resume_abort_rx = std::sync::Mutex::new(resume_abort_rx);
    let snapshot_hook_ran = std::sync::atomic::AtomicBool::new(false);
    let snapshot_hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        if !snapshot_hook_ran.swap(true, std::sync::atomic::Ordering::SeqCst) {
            snapshot_tx.send(()).unwrap();
            resume_abort_rx.lock().unwrap().recv().unwrap();
        }
    });
    let _put_abort_hook = matches!(target, Target::PutObject).then(|| {
        replacement.test_install_before_stream_abort_storage_hook(Arc::clone(&snapshot_hook))
    });
    let _multipart_abort_hook = matches!(target, Target::MultipartUpload).then(|| {
        replacement.test_install_before_abort_multipart_pending_install_hook(snapshot_hook)
    });
    let abort_thread = std::thread::spawn(move || {
        if let Some(upload_id) = abort_upload_id {
            assert!(aborting
                .abort_multipart_upload(&abort_bucket, &abort_key, &upload_id)
                .unwrap());
        } else {
            aborting
                .abort_stream_upload_session(&abort_bucket, &abort_key, &abort_session)
                .unwrap();
        }
    });
    snapshot_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    resume_tx.send(()).unwrap();
    let (segment, effect_fence) = prepare_thread.join().unwrap();
    resume_abort_tx.send(()).unwrap();
    abort_thread.join().unwrap();
    effect_fence
        .require_valid_for(old.operation_epoch())
        .unwrap();
    let late = old.write_stream_segment_payload_shards_with_route_validation::<StoreError>(
        &crate::cluster::PreparedStreamSegmentAppend {
            route: crate::cluster::PutObjectMutationEffectRoute {
                bucket_pg_id: old.bucket_metadata_pg(&bucket),
                object_pg_id: old.object_metadata_pg(&bucket, &key),
                bucket: &bucket,
                key: &key,
                effect_fence,
            },
            target: if let Some(upload_id) = upload_id {
                crate::StreamUploadTarget::UploadPart {
                    upload_id,
                    part_number: 2,
                }
            } else {
                crate::StreamUploadTarget::PutObject
            },
            segment: segment.clone(),
            effect_fence,
        },
        &encrypted.storage_bytes,
        || Ok(()),
        &mut || Ok(()),
    );
    assert!(
        late.is_err(),
        "old issuer wrote after replacement abort: {late:?}"
    );
    assert_eq!(shard_state(&replacement, &segment), vec![(false, false); 3]);
}

fn assert_abort_after_issuer_replacement_at_stream_limit(target: Target) {
    let tmp = test_util::tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec = EcShape { k: 2, m: 1 };
    let map = Arc::new(LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap());
    let (bucket, key, object_pg, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let object_pg = PgId::new(object_pg);
    let source = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&source, &bucket);
    let session_id = crate::SessionId::try_from("e5".repeat(16)).unwrap();
    let upload_id = if matches!(target, Target::MultipartUpload) {
        let (completion, _) =
            seed_streamed_multipart_completion(&source, &bucket, &key, "limitabort");
        let upload = source
            .load_in_progress_multipart_upload(&bucket, &key, &completion.upload_id)
            .unwrap();
        source
            .create_upload_part_stream_session(
                &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
                2,
                &session_id,
            )
            .unwrap();
        Some(completion.upload_id)
    } else {
        source
            .create_put_object_stream_session_record(
                &bucket,
                &key,
                &session_id,
                crate::tests::metadata_only_test_encryption(),
            )
            .unwrap();
        None
    };
    let source_pg = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .get_pg(object_pg.get())
        .unwrap();
    let first_vid = crate::PgMetadataStore::get_stream_upload(&*source_pg, &session_id)
        .unwrap()
        .next_segment_vid
        .get();
    let put_generation = if upload_id.is_none() {
        Some(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*source_pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap(),
        )
    } else {
        None
    };
    drop(source_pg);
    let generation = if let Some(upload_id) = &upload_id {
        source
            .load_in_progress_multipart_upload(&bucket, &key, upload_id)
            .unwrap()
            .object_generation_id
    } else {
        put_generation.unwrap()
    };
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let segments = (0..crate::payload_limits::MAX_STREAM_SEGMENTS)
        .map(|index| crate::StreamUploadSegmentRecord {
            session_id: session_id.clone(),
            segment_index: index,
            size: crate::payload_limits::INTERNAL_SEGMENT_SIZE as u64,
            segment_crc64: 0,
            payload_crc64: 0,
            segment_okh: [0; 16],
            segment_vid: GenerationId::new(first_vid + u64::from(index)).unwrap(),
            data_pg_id: if upload_id.is_some() {
                topology
                    .object_generation_multipart_part_segment_data_pg(
                        &bucket, &key, generation, 2, index,
                    )
                    .get()
            } else {
                topology
                    .object_generation_segment_data_pg(&bucket, &key, generation, index)
                    .get()
            },
            placement_cluster_epoch: ClusterEpoch::INITIAL,
            ec_k: ec.k,
            ec_m: ec.m,
            shard_integrity: None,
        })
        .collect::<Vec<_>>();
    assert_eq!(segments.last().unwrap().segment_index, 639);
    assert_eq!(
        segments.iter().map(|segment| segment.size).sum::<u64>(),
        crate::payload_limits::MAX_SINGLE_WRITE_SIZE
    );
    let publication_cutoff = crate::clock::current_time_millis()
        + crate::cluster::STREAM_SEGMENT_EFFECT_MAX_AGE_MS
        + crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS;
    for node_id in node_ids {
        let pg = map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(object_pg.get())
            .unwrap();
        pg.test_seed_stream_upload_manifest(&session_id, &segments, publication_cutoff)
            .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    drop(source);
    drop(map);

    let mut replacement_map = LocalClusterMap::open(tmp.path(), &node_ids, &pg_ids, ec).unwrap();
    let route = replacement_map.pg_routes.get_mut(&object_pg).unwrap();
    route.primary_node_id = NodeId::new(1);
    route.acting_set = Arc::from([NodeId::new(1), NodeId::new(2), NodeId::new(0)]);
    let replacement = StorageCluster::from_static_local_map(Arc::new(replacement_map)).unwrap();
    if let Some(upload_id) = upload_id {
        let upload = replacement
            .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
            .unwrap();
        assert!(replacement
            .abort_authorized_multipart_upload(
                &crate::AuthorizedMultipartUploadAbort::assume_authorized(upload),
            )
            .unwrap());
    } else {
        replacement
            .abort_stream_upload_session(&bucket, &key, &session_id)
            .unwrap();
    }
    assert!(replacement
        .list_stream_upload_sessions_best_effort()
        .iter()
        .all(|session| session.session_id != session_id));
}

#[test]
fn stream_abort_after_issuer_replacement_accepts_terminal_segment_limit() {
    assert_abort_after_issuer_replacement_at_stream_limit(Target::PutObject);
}

#[test]
fn multipart_abort_after_issuer_replacement_accepts_terminal_segment_limit() {
    assert_abort_after_issuer_replacement_at_stream_limit(Target::MultipartUpload);
}

#[test]
fn whole_multipart_abort_retries_when_preparation_races_pending_install() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0, 1, 2, 3],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let (bucket, key, _, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(map).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (completion, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "racedmultipartabort");
    let upload_id = completion.upload_id;
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::SessionId::try_from("cd".repeat(16)).unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(b"raced part", 2, 0);
    let logical_size = encrypted.logical_size;
    let storage_crc64 = encrypted.storage_crc64;
    let payload_crc64 = encrypted.payload_crc64;
    let captured = Arc::new(std::sync::Mutex::new(None));
    let captured_for_hook = Arc::clone(&captured);
    let invoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let invoked_for_hook = Arc::clone(&invoked);
    let cluster_for_hook = Arc::clone(&cluster);
    let bucket_for_hook = bucket.clone();
    let key_for_hook = key.clone();
    let session_for_hook = session_id.clone();
    let _hook =
        cluster.test_install_before_abort_multipart_pending_install_hook(Arc::new(move || {
            if invoked_for_hook.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(
                &cluster_for_hook,
            ));
            let admission = handle.admit_current_route().unwrap();
            let route = crate::cluster::PutObjectMutationEffectRoute {
                bucket_pg_id: cluster_for_hook.bucket_metadata_pg(&bucket_for_hook),
                object_pg_id: cluster_for_hook.object_metadata_pg(&bucket_for_hook, &key_for_hook),
                bucket: &bucket_for_hook,
                key: &key_for_hook,
                effect_fence: admission.effect_fence(),
            };
            let prepared = cluster_for_hook
                .test_prepare_admitted_stream_append(
                    route,
                    &crate::PrepareStreamUploadSegmentAppendReq {
                        session_id: session_for_hook.clone(),
                        segment_index: 0,
                        size: logical_size,
                        segment_crc64: storage_crc64,
                        payload_crc64,
                    },
                    || admission.require_valid_now_raw(),
                )
                .unwrap();
            *captured_for_hook.lock().unwrap() =
                Some((prepared.segment.clone(), prepared.effect_fence));
        }));

    assert!(cluster
        .abort_multipart_upload(&bucket, &key, &upload_id)
        .unwrap());
    assert!(invoked.load(std::sync::atomic::Ordering::SeqCst));
    let (segment, issued_fence) = captured.lock().unwrap().take().unwrap();
    issued_fence
        .require_valid_for(cluster.operation_epoch())
        .unwrap();
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let prepared = crate::cluster::PreparedStreamSegmentAppend {
        route: crate::cluster::PutObjectMutationEffectRoute {
            bucket_pg_id: cluster.bucket_metadata_pg(&bucket),
            object_pg_id: cluster.object_metadata_pg(&bucket, &key),
            bucket: &bucket,
            key: &key,
            effect_fence: admission.effect_fence(),
        },
        target: crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number: 2,
        },
        segment: segment.clone(),
        effect_fence: issued_fence,
    };
    assert!(cluster
        .write_stream_segment_payload_shards_with_route_validation::<StoreError>(
            &prepared,
            &encrypted.storage_bytes,
            || admission.require_valid_now_raw(),
            &mut || Ok(()),
        )
        .is_err());
    assert_eq!(shard_state(&cluster, &segment), vec![(false, false); 3]);
}

#[test]
fn upload_part_preparation_after_completion_install_is_rejected() {
    let tmp = test_util::tempdir();
    let map = Arc::new(
        LocalClusterMap::open(
            tmp.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0, 1, 2, 3],
            EcShape { k: 2, m: 1 },
        )
        .unwrap(),
    );
    let (bucket, key, _, _) = bucket_key_with_distinct_object_and_data_pg(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    let cluster = StorageCluster::from_static_local_map(map).unwrap();
    create_test_bucket(&cluster, &bucket);
    let (completion, _) =
        seed_streamed_multipart_completion(&cluster, &bucket, &key, "racedmultipartabort");
    let upload_id = completion.upload_id.clone();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::SessionId::try_from("cd".repeat(16)).unwrap();
    cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(b"raced part", 2, 0);
    let logical_size = encrypted.logical_size;
    let storage_crc64 = encrypted.storage_crc64;
    let payload_crc64 = encrypted.payload_crc64;

    let mut request = completion;
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let selected = request
        .part_records
        .iter()
        .map(|part| part.part_number)
        .collect::<Vec<_>>();
    let snapshot = cluster
        .load_multipart_completion_snapshot(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            &selected,
        )
        .unwrap();
    request.expected_cleanup = snapshot.cleanup;
    request.selected_streaming_segments = snapshot.selected_streaming_segments;
    request.expected_stale_payload_source = snapshot.stale_payload_source;
    let (observed_tx, observed_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let (issued_tx, issued_rx) = std::sync::mpsc::channel();
    let issued_rx = std::sync::Mutex::new(issued_rx);
    let other = Arc::clone(&cluster);
    let timeout = std::time::Duration::from_secs(10);
    let prepare = std::thread::spawn(move || {
        let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&other));
        let admission = handle.admit_current_route().unwrap();
        let route = crate::cluster::PutObjectMutationEffectRoute {
            bucket_pg_id: other.bucket_metadata_pg(&bucket),
            object_pg_id: other.object_metadata_pg(&bucket, &key),
            bucket: &bucket,
            key: &key,
            effect_fence: admission.effect_fence(),
        };
        let mut checks = 0;
        let res = other.test_prepare_admitted_stream_append(
            route,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id,
                segment_index: 0,
                size: logical_size,
                segment_crc64: storage_crc64,
                payload_crc64,
            },
            || {
                checks += 1;
                if checks == 2 {
                    observed_tx.send(()).unwrap();
                    resume_rx.recv_timeout(timeout).unwrap();
                }
                admission.require_valid_now_raw()
            },
        );
        issued_tx.send(res.is_ok()).unwrap();
        res.is_ok()
    });
    observed_rx.recv_timeout(timeout).unwrap();
    let ran = std::sync::atomic::AtomicBool::new(false);
    let _hook = cluster.test_install_before_metadata_command_apply_hook(Arc::new(move |_, cmd| {
        if matches!(
            cmd.payload(),
            MetadataCommandPayload::CommitMultipartObject(_)
        ) && !ran.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            resume_tx.send(()).unwrap();
            let _ = issued_rx.lock().unwrap().recv_timeout(timeout).unwrap();
        }
        Ok(())
    }));
    let result = cluster.complete_multipart_upload_commit_serialized(request);
    assert!(
        !prepare.join().unwrap(),
        "pending completion allowed preparation"
    );
    result.unwrap();
}
