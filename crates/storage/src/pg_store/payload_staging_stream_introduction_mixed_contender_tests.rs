// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Covered mixed creation, metadata, append and non-displacing stream publication.
//! Other payload-changing families remain gated.
use super::*;

#[path = "payload_staging_stream_introduction_mixed_version_tests.rs"]
mod version;

#[path = "payload_staging_stream_introduction_mixed_initiation_tests.rs"]
mod initiation;

#[path = "payload_staging_stream_introduction_mixed_append_tests.rs"]
mod append_contender;

#[path = "payload_staging_stream_introduction_mixed_publication_tests.rs"]
mod publication_contender;

fn matching_metadata_command(i: &RemoteInputs) -> MetadataCommandEnvelope {
    metadata_command(i, i.request.bucket.clone(), i.request.key.clone())
}

fn metadata_command(
    i: &RemoteInputs,
    bucket: crate::BucketName,
    key: crate::ObjectKey,
) -> MetadataCommandEnvelope {
    metadata_command_at_version(i, bucket, key, crate::VersionId::Null)
}

fn metadata_command_at_version(
    i: &RemoteInputs,
    bucket: crate::BucketName,
    key: crate::ObjectKey,
    version_id: crate::VersionId,
) -> MetadataCommandEnvelope {
    // Null-version insertion stamps last_modified locally. The fixture must
    // start with the identical preimage on every member, like replica apply.
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let request = crate::PutLiveObjectReq {
        bucket: bucket.clone(),
        key: key.clone(),
        version_id,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: Default::default(),
        public_read: false,
        generation_id: GenerationId::new(7).unwrap(),
        size: 0,
        etag: crate::ObjectEtag::single_part(42),
        ec: fresh_capture::template(StagingTarget::StreamPut).windows[0]
            .geometry
            .ec,
        layout: crate::ObjectLayout::Standard,
        tags: None,
        metadata_blob: None,
        system_metadata_blob: None,
        object_lock: Default::default(),
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        pg.put_object_with_segments(&request, &[]).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    let mut proof = i.proof.clone();
    proof.bucket = bucket.clone();
    proof.target_context = Some(key.as_str().into());
    proof.operation_kind =
        crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND.into();
    let stored = with_pg(i, |pg| pg.get_object_meta(&bucket, &key).unwrap());
    let crate::StoredObject::Live(stored) = stored else {
        panic!("live fixture")
    };
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.get_object_meta(&bucket, &key).unwrap(),
            crate::StoredObject::Live(stored.clone())
        );
    }
    MetadataCommandEnvelope::new(
        i.f.context.id(),
        MetadataCommandPayload::PutObjectMetadata(Box::new(
            crate::metadata_command::PutObjectMetadataCommand::from_live_object_and_mutation(
                stored,
                crate::metadata_command::PutObjectMetadataMutation::PutAcl {
                    acl_grants: Default::default(),
                    public_read: true,
                },
                proof,
            ),
        )),
    )
}

#[test]
fn staging_stream_introduction_metadata_rejects_crossed_placement_before_apply() {
    for cross_bucket in [false, true] {
        let i = fixture_with_remotes(StagingTarget::StreamPut, [(0, false)]);
        seed(&i);
        let pg_id = i.f.context.id().pg_id();
        let (bucket, key) = if cross_bucket {
            let bucket = (0..1000)
                .map(|n| crate::BucketName::new(format!("crossed-metadata-{n}")).unwrap())
                .find(|bucket| topology().object_pg_for(bucket, &i.request.key) != pg_id.get())
                .unwrap();
            (bucket, i.request.key.clone())
        } else {
            let key = (0..1000)
                .map(|n| crate::ObjectKey::new(format!("crossed-metadata-{n}")).unwrap())
                .find(|key| topology().object_pg_for(&i.request.bucket, key) != pg_id.get())
                .unwrap();
            (i.request.bucket.clone(), key)
        };
        assert_ne!(topology().object_pg_for(&bucket, &key), pg_id.get());
        // Deliberately put the crossed row in this store. Rejection must be
        // placement validation, not an accidental missing-object error.
        let command = metadata_command(&i, bucket, key);
        let MetadataCommandPayload::PutObjectMetadata(update) = command.payload() else {
            unreachable!()
        };
        assert!(command.bucket_write_reservation_subject_matches(&update.bucket_write_reservation));
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        let encoded = context.encode_command().unwrap();
        let decoded = ContextualCommand::decode_command(
            encoded.bytes(),
            encoded.checksum_crc64(),
            &topology(),
        )
        .unwrap();
        let mut waiting = i.proof.clone();
        waiting.owner_token.push_str("-independent");
        assert!(!decoded.permits_stream_introduction_contender(&waiting));
        assert!(!decoded.permits_remote_stream_introduction_contender(&waiting));
        let before = i.f.observe();
        with_pg(&i, |pg| {
            let error = pg
                .apply_complete_metadata_command_and_record(
                    4,
                    &decoded.encode_command().unwrap(),
                    &topology(),
                )
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("object metadata key does not map to the command PG"),
                "{error}"
            );
            assert!(pg.conn.is_autocommit());
        });
        assert_eq!(i.f.observe(), before);

        // A matching command at the rejected position still applies. This
        // checks the real SQL path independently of mixed transport coverage.
        let command = matching_metadata_command(&i);
        let MetadataCommandPayload::PutObjectMetadata(update) = command.payload() else {
            unreachable!()
        };
        let expected = update.object.clone();
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        assert!(context.permits_stream_introduction_contender(&waiting));
        assert!(context.has_mixed_stream_introduction_contender_shape(&waiting));
        with_pg(&i, |pg| {
            pg.apply_complete_metadata_command_and_record(
                4,
                &context.encode_command().unwrap(),
                &topology(),
            )
            .unwrap();
            assert_eq!(
                pg.get_object_meta(&expected.bucket, &expected.key).unwrap(),
                crate::StoredObject::Live(expected)
            );
        });
    }
}

#[test]
fn staging_stream_introduction_mixed_numbered_marker_rejects_multipart_displacement_before_effects()
{
    reject_marker_before_effects(false);
}

#[test]
fn staging_stream_introduction_mixed_numbered_marker_rejects_displaced_payload_before_effects() {
    reject_marker_before_effects(true);
}

fn reject_marker_before_effects(standard_payload: bool) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture_with_remotes(target.clone(), [(0, tls)]);
            seed(&i);
            let mut proof = i.proof.clone();
            proof.operation_kind =
                crate::metadata_command::INSERT_DELETE_MARKER_BUCKET_WRITE_OPERATION_KIND.into();
            proof.target_context = Some(i.request.key.as_str().into());
            let command = MetadataCommandEnvelope::new(
                i.f.context.id(),
                MetadataCommandPayload::InsertDeleteMarker(
                    crate::metadata_command::InsertDeleteMarkerCommand {
                        bucket_write_reservation: proof,
                        bucket: i.request.bucket.clone(),
                        key: i.request.key.clone(),
                        version_id: crate::VersionId::from_u64(42),
                        owner: crate::OwnerIdentity::from_principal("marker-owner"),
                        write_sequence: 1,
                        last_modified_millis: crate::clock::current_time_millis(),
                        stale_payload: Some(if standard_payload {
                            crate::metadata_command::ObjectPayloadReclaimCommand::Segments(
                                crate::ObjectSegmentsReclaimRecord {
                                    bucket: i.request.bucket.clone(),
                                    key: i.request.key.clone(),
                                    generation_id: GenerationId::new(7).unwrap(),
                                    created_at: crate::clock::current_time_millis(),
                                    segments: Vec::new(),
                                },
                            )
                        } else {
                            crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(
                                crate::types::MultipartReclaimRecord {
                                    bucket: i.request.bucket.clone(),
                                    key: i.request.key.clone(),
                                    generation_id: GenerationId::new(7).unwrap(),
                                    created_at: crate::clock::current_time_millis(),
                                    parts: Vec::new(),
                                },
                            )
                        }),
                    },
                ),
            );
            let MetadataCommandPayload::InsertDeleteMarker(marker) = command.payload() else {
                unreachable!()
            };
            let mut admitted = marker.clone();
            admitted.stale_payload = None;
            let admitted = ContextualCommand::decode_field(
                MetadataCommandEnvelope::new(
                    command.id(),
                    MetadataCommandPayload::InsertDeleteMarker(admitted),
                ),
                &[1, 0, 0],
                &topology(),
            )
            .unwrap();
            let context =
                ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
            let mut independent = i.proof.clone();
            independent.owner_token.push_str("-independent");
            assert!(admitted.has_mixed_stream_introduction_contender_shape(&independent));
            assert!(admitted.permits_remote_stream_introduction_contender(&independent));
            assert!(context.permits_stream_introduction_contender(&independent));
            assert!(!context.has_mixed_stream_introduction_contender_shape(&independent));
            assert!(!context.permits_remote_stream_introduction_contender(&independent));
            with_pg(&i, |pg| {
                complete_pending::install(&mut context.into_submission(), pg).unwrap()
            });
            // No peer server is started: rejection must precede transport.
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let id = i.f.context.id();
                let route = admission
                    .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                    .unwrap();
                let section = route.lock_until(deadline()).unwrap();
                let replicas = [i.f.remote(NodeId::new(0)).unwrap().client.as_ref()];
                let before = i.f.observe();
                let held = reservations(&i);
                let shadows = i.f.shadows();
                for _ in 0..2 {
                    let failure = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_mixed_drain(&replicas)
                        .err()
                        .expect("uncovered mixed family");
                    assert!(failure.error().to_string().contains(
                        "mixed stream introduction contender requires a covered command family"
                    ));
                    drop(failure);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(i.f.shadows(), shadows);
                    assert_eq!(reservations(&i), held);
                    assert_eq!(slot_count(&i), 1);
                }
                Ok(())
            })
            .unwrap()
            .unwrap();
        }
    }
}

fn scenario(target: StagingTarget, tls: bool, first: u32, fault: &str) {
    let mut i = fixture_with_remotes(target, [(first, tls), (first + 1, !tls)]);
    seed(&i);
    let encoded = i.f.context.encode_command().unwrap();
    let context =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    with_pg(&i, |pg| {
        complete_pending::install(&mut context.into_submission(), pg).unwrap()
    });
    let old = i.request.session_id.clone();
    i.request.session_id = crate::SessionId::new("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
    let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
    let shadows = i.f.shadows();
    let admission = i.f.handle.admit_current_route().unwrap();
    with_scope(&i, &admission, |scope| {
        let id = i.f.context.id();
        let route = admission.embedded_publication_route(
            NodeId::new(4), id.pg_id(), id.cluster_epoch(),
        ).unwrap();
        let section = route.lock_until(deadline()).unwrap();
        let waiting = scope.introduction_subject(&section).unwrap().1.clone();
        let cutoff = scope.contender_bounds().1.portable_wall_valid_until_ms;
        let held = reservations(&i);
        let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
        // Reject missing/duplicate clients before claiming the waiting scope or
        // recording publication. No local shadow may substitute for a peer.
        for invalid in [vec![], vec![replicas[0]], vec![replicas[0], replicas[0]]] {
            let before = i.f.observe();
            let error = section.inspect_request_stream_introduction_contender(scope).unwrap()
                .into_mixed_drain(&invalid).err().expect("invalid client set");
            assert!(error.error().to_string().contains("exactly its remote replica clients"));
            drop(error);
            assert_eq!(i.f.observe(), before);
            assert_eq!(reservations(&i), held);
        }
        let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
            .into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
        if fault == "expiry" {
            // Leave both RPC endpoints on real time until the confirmed reply;
            // a frozen sender clock would also alter authentication freshness.
            let mut clock = None;
            let failure = drain.test_finish_mixed(&replicas, |phase, point| {
                if (phase, point) == ("remote application", "after") {
                    clock = Some(crate::clock::test_time_override_guard(cutoff + 1));
                    return Err(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "injected mixed contender interruption",
                    });
                }
                Ok(())
            }).err().expect("interrupted after confirmed remote apply");
            assert!(failure.error().to_string().contains("injected mixed contender interruption"), "{}", failure.error());
            assert_eq!(index(&i, first), id.log_index().get());
            assert_eq!(index(&i, first + 1), id.log_index().get() - 1);
            assert_eq!(slot_count(&i), 1);
            let before = i.f.observe();
            let failure = failure.retry_mixed(&replicas).err().expect("immutable cutoff");
            assert!(failure.error().to_string().contains("original cutoff"), "{}", failure.error());
            assert_eq!(i.f.observe(), before);
            assert_eq!(reservations(&i), held);
            assert_eq!(i.f.shadows(), shadows);
            drop(failure);
            drop(clock);
            assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
            return Ok(());
        }
        let calls = if fault == "lost-reply" {
            Some(fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true))
        } else { None };
        let ready = if let Some(calls) = calls {
            let failure = drain.finish_mixed(&replicas).err().expect("lost apply reply");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(index(&i, first), id.log_index().get());
            assert_eq!(index(&i, 4), if first == 0 { id.log_index().get() - 1 } else { id.log_index().get() });
            assert_eq!(index(&i, first + 1), id.log_index().get() - 1);
            assert_eq!(slot_count(&i), 1);
            assert_eq!(reservations(&i), held);
            let before = i.f.observe();
            let failure = failure.retry_mixed(&[]).err().expect("retry must retain exact clients");
            assert_eq!(i.f.observe(), before);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let ready = failure.retry_mixed(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(calls.load(Ordering::SeqCst), 2, "exactly one unconfirmed apply retry");
            ready
        } else {
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            for peer in &i.f.remote {
                let events = Arc::clone(&events);
                let primary = i.f.node(NodeId::new(4));
                let node = peer.node;
                peer.server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::MetadataCommandApplyAndRecord {
                        let pg = primary.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index,
                            if node == NodeId::new(0) { id.log_index().get() - 1 } else { id.log_index().get() });
                        events.lock().unwrap().push(node);
                    }
                }));
            }
            let ready = drain.test_finish_mixed(&replicas, |_, _| Ok(()))
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(*events.lock().unwrap(), vec![NodeId::new(first), NodeId::new(first + 1)]);
            ready
        };
        assert_eq!(slot_count(&i), 0);
        assert_eq!(i.f.shadows(), shadows);
        let mut expected_owner = None;
        for member in 0..5 {
            assert_eq!(index(&i, member), id.log_index().get());
            let node = i.f.node(NodeId::new(member));
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            let owner = sql::load(&pg.conn, id.pg_id(), &old).unwrap().unwrap();
            let session = pg.get_stream_upload(&old).unwrap();
            assert_eq!(owner.lifecycle, StagingLifecycle::Active);
            assert_eq!(owner.windows.len(), 1);
            assert!(owner.references.is_empty());
            let resource = StagingBucketResource::capture(&i.proof, PgId::new(topology().bucket_pg_for(&i.proof.bucket)));
            assert_eq!(owner.resources.creation, if i.upload.is_some() {
                ResourceResponsibility::ReleaseDue(resource)
            } else { ResourceResponsibility::Live(resource) });
            assert_eq!(session.encryption, i.request.encryption);
            assert_eq!(session.target, i.request.target);
            assert_eq!(session.state, crate::StreamUploadState::InProgress);
            if let Some(expected) = &expected_owner { assert_eq!(&owner, expected); }
            else { expected_owner = Some(owner); }
            snapshot.finish().unwrap();
        }
        assert_eq!(reservations(&i), held.into_iter().filter(|r|
            i.upload.is_none() || !i.proof.matches_record(r)).collect::<Vec<_>>());
        assert!(reservations(&i).iter().any(|r| waiting.matches_record(r)));
        let before = i.f.observe();
        let mut decisions = 0;
        let result = ready.prepare_if(None, |snapshot| {
            decisions += 1;
            match snapshot {
                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert!(current.is_none()),
                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, .. } => assert_eq!(Some(upload), i.upload.as_ref()),
            }
            Err::<(), _>("fresh decision declines")
        }).unwrap();
        assert!(matches!(result, Err("fresh decision declines")));
        assert_eq!(decisions, 1);
        assert_eq!(i.f.observe(), before);
        assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
        Ok(())
    }).unwrap().unwrap();
}

#[test]
fn staging_stream_introduction_mixed_contender_orders_original_cohort_and_reinspects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                scenario(target.clone(), tls, first, "none");
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_contender_retries_only_unconfirmed_remote_apply() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                scenario(target.clone(), tls, first, "lost-reply");
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_contender_expiry_preserves_partial_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                scenario(target.clone(), tls, first, "expiry");
            }
        }
    }
}
