// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Abandoned finalizer custody after completion and object displacement.
use super::*;

#[test]
fn staging_stream_introduction_finalizer_preserves_completed_object() {
    completed_finalizer(false);
}

#[test]
fn staging_stream_introduction_finalizer_preserves_completed_reclaim() {
    completed_finalizer(true);
}

fn completed_finalizer(displaced: bool) {
    for count in [0, 2] {
        for wait_part in [false, true] {
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_evidence = physical_evidence(&f, &original, 1);
                let baseline = reservations(&f, &original.subject.bucket);
                let old = prepare_completion(&f, count);
                let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
                publish(&f, &context);
                assert_completed(&f, &old);
                let old_commit = completion::payload(&old.command);
                let mut expected_owners = old.owners.iter().map(|owner| load_owner(&f, owner)).collect::<Vec<_>>();
                let replacement = displaced.then(|| {
                    let id = crate::tests::multipart_upload_id("finalizer-new-object");
                    seed_upload(&f, Some(&id));
                    let new = prepare_completion_for_upload(&f, 2, Some(&old.command), Some(&id));
                    let context = ContextualCommand::decode_field(new.command.clone(), &[1, 0, 0], &topology()).unwrap();
                    publish(&f, &context);
                    assert_completed(&f, &new);
                    assert_ne!(completion::payload(&new.command).object.generation_id, old_commit.object.generation_id);
                    new
                });
                if displaced {
                    for owner in &mut expected_owners {
                        if owner.lifecycle == StagingLifecycle::Published {
                            owner.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                            for reference in &mut owner.references {
                                let StagingDestination::Object { generation, part_number } = reference.destination else { panic!("completed object reference") };
                                assert_eq!(generation, old_commit.object.generation_id);
                                reference.destination = StagingDestination::Reclaim { generation, part_number };
                            }
                        }
                    }
                }
                let selected = &old.selected[0];
                assert_eq!(selected.owner.subject.id, old.owners[0].subject.id);
                let MetadataCommandPayload::CommitStreamPart(published) = selected.command.payload() else { unreachable!() };
                let mut duplicate = published.clone();
                duplicate.bucket_write_reservation.reservation_id.push_str("-duplicate");
                duplicate.bucket_write_reservation.owner_token.push_str("-duplicate");
                let proof = duplicate.bucket_write_reservation.clone();
                assert!(!proof.has_same_stable_identity(&published.bucket_write_reservation));
                acquire(&f, &proof);
                let source = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    let command = MetadataCommandEnvelope::new(next_id(&pg), MetadataCommandPayload::CommitStreamPart(duplicate));
                    let context = abandonment::source_context(&command);
                    complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                    command
                };
                assert_ne!(source.id(), selected.command.id());
                let winner = replacement.as_ref().unwrap_or(&old);
                let winner_command = completion::payload(&winner.command);
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("fin-object-wait"),
                    bucket: original.subject.bucket.clone(), key: original.subject.key.clone(),
                    target: if wait_part { crate::StreamUploadTarget::UploadPart { upload_id: old_commit.upload_id.clone(), part_number: published.part.part_number } } else { crate::StreamUploadTarget::PutObject },
                    encryption: published.upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    // Verify the exact pre-cleanup owner destination on every member.
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        for (owner, expected) in old.owners.iter().zip(&expected_owners) {
                            assert_eq!(&append::load(&pg, owner), expected);
                        }
                        snapshot.finish().unwrap();
                    }
                    let cleanup_id = finalizer::install_cleanup_command(&f, &admission, &section, &source);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(cleanup_id.pg_id().get()).unwrap();
                        let writes = pg.conn.total_changes();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                            cleanup_id.pg_id(), cleanup_id.cluster_epoch(), &topology(),
                        ).unwrap().read(&pg, 4).unwrap();
                        let mut independent = proof.clone();
                        independent.owner_token.push_str("-mixed-independent");
                        pending.require_stream_introduction_contender(&independent).unwrap();
                        pending.require_mixed_stream_introduction_contender(&independent).unwrap();
                        assert_eq!(pg.conn.total_changes(), writes);
                    }
                    let held = reservations(&f, &waiting.bucket);
                    let expected_proofs = held.iter().filter(|record| !BucketWriteReservationProof::from(*record).has_same_stable_identity(&proof)).cloned().collect::<Vec<_>>();
                    assert_eq!(expected_proofs.len() + 1, held.len());
                    let next = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut retained = expected_owners.clone();
                    retained[0].resources.abandoned_finalizations.push(StagingBucketResource::capture(&proof, PgId::new(topology().bucket_pg_for(&proof.bucket))));
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        for (owner, expected) in old.owners.iter().zip(&retained) {
                            assert_eq!(&append::load(&pg, owner), expected);
                        }
                        let StoredObject::Live(current) = pg.get_object_meta(&waiting.bucket, &waiting.key).unwrap() else { panic!("current completed object") };
                        assert_eq!(current.generation_id, winner_command.object.generation_id);
                        assert_eq!(current.encryption, winner_command.object.encryption);
                        assert_eq!(current.etag, winner_command.object.etag);
                        assert_eq!(current.size, winner_command.object.size);
                        assert_eq!(current.layout, winner_command.object.layout);
                        assert_eq!(pg.get_object_parts(&waiting.bucket, &waiting.key, winner_command.object.version_id).unwrap(), winner_command.parts);
                        let mut manifest = Vec::new();
                        for part in &winner_command.parts {
                            manifest.extend(pg.get_multipart_part_segments(&waiting.bucket, &waiting.key, winner_command.object.version_id, part.part_number).unwrap());
                        }
                        assert_eq!(manifest, winner_command.selected_streaming_segments);
                        assert!(matches!(pg.get_multipart_upload(&old_commit.upload_id), Err(crate::MetadataError::NoSuchUpload { .. })));
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index, cleanup_id.log_index().get());
                        if let Some(new) = &replacement {
                            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) = &completion::payload(&new.command).stale_payload else { panic!("multipart reclaim") };
                            assert_eq!(root.generation_id, old_commit.object.generation_id);
                            assert_eq!(root.parts.iter().map(|p| p.part_number).collect::<Vec<_>>(), [3, 11]);
                            assert_eq!(pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id).unwrap().as_ref(), Some(root));
                        }
                        snapshot.finish().unwrap();
                    }
                    if let Some(new) = &replacement { assert_completed(&f, new); }
                    else { assert_completed_payload(&f, &old); }
                    for (owner, evidence) in old.owners.iter().zip(&old.physical) {
                        assert_eq!(&physical_evidence(&f, owner, owner.windows.len() - 1), evidence);
                    }
                    assert_eq!(files::load_owner(&f), original);
                    assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                    assert_eq!(reservations(&f, &waiting.bucket), expected_proofs);
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        let crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current: Some(StoredObject::Live(object)) } = snapshot else { panic!("completed upload must not reach decision") };
                        assert!(!wait_part);
                        assert_eq!(object.generation_id, winner_command.object.generation_id);
                        assert_eq!(object.etag, winner_command.object.etag);
                        assert_eq!(object.size, winner_command.object.size);
                        Err::<(), _>("waiting decision after completed finalizer cleanup")
                    });
                    if wait_part {
                        assert_eq!(calls.get(), 0);
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { ref upload_id })) if upload_id == &old_commit.upload_id.to_string()));
                    } else {
                        assert_eq!(calls.get(), 1);
                        assert!(matches!(result, Ok(Err("waiting decision after completed finalizer cleanup"))));
                    }
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), expected_proofs);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok::<(), String>(())
                };
                if wait_part {
                    admission.active_multipart_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                } else {
                    admission.active_put_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                }
                assert_eq!(reservations(&f, &waiting.bucket), baseline);
                drop(ready); drop(fixture);
            });
        }
    }
}
