// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Encrypted multipart deletion transfers only selected object responsibilities.
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, ObjectPayloadReclaimCommand,
};

#[derive(Clone, Copy)]
enum Operation {
    Current,
    SpecificNull,
    NullMarker,
    NumberedMarker,
    RemoveNullMarker,
    RemoveNumberedMarker,
    SpecificNumbered,
    SpecificNumberedBelowMarker,
}

#[test]
fn staging_stream_introduction_multipart_deletion_retains_all_payload_custody() {
    deletion_cases(&[
        Operation::Current,
        Operation::SpecificNull,
        Operation::NullMarker,
        Operation::NumberedMarker,
    ]);
}

#[test]
fn staging_stream_introduction_multipart_marker_removal_preserves_exact_custody() {
    deletion_cases(&[Operation::RemoveNullMarker, Operation::RemoveNumberedMarker]);
}

#[test]
fn staging_stream_introduction_multipart_numbered_deletion_preserves_exact_custody() {
    deletion_cases(&[
        Operation::SpecificNumbered,
        Operation::SpecificNumberedBelowMarker,
    ]);
}

fn deletion_cases(operations: &[Operation]) {
    deletion_cases_with_interruption(operations, None);
}

#[test]
fn staging_stream_introduction_multipart_deletion_retries_terminal_interruptions() {
    interrupted_deletion(Operation::Current);
}

#[test]
fn staging_stream_introduction_multipart_null_marker_retries_terminal_interruptions() {
    interrupted_deletion(Operation::NullMarker);
}

#[test]
fn staging_stream_introduction_multipart_numbered_marker_retries_terminal_interruptions() {
    interrupted_deletion(Operation::NumberedMarker);
}

#[test]
fn staging_stream_introduction_multipart_numbered_marker_removal_retries_terminal_interruptions() {
    interrupted_deletion(Operation::RemoveNumberedMarker);
}

#[test]
fn staging_stream_introduction_multipart_null_marker_removal_retries_terminal_interruptions() {
    interrupted_deletion(Operation::RemoveNullMarker);
}

fn interrupted_deletion(operation: Operation) {
    for point in [
        ("release", "before"),
        ("release", "after"),
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
    ] {
        deletion_cases_with_interruption(&[operation], Some(point));
    }
}

fn deletion_cases_with_interruption(operations: &[Operation], interruption: Option<(&str, &str)>) {
    deletion_cases_with_fault(operations, interruption, None);
}

#[test]
fn staging_stream_introduction_multipart_deletion_damaged_custody_blocks_retirement() {
    damaged_deletion(Operation::Current);
}

#[test]
fn staging_stream_introduction_multipart_null_marker_damaged_custody_blocks_retirement() {
    damaged_deletion(Operation::NullMarker);
}

fn damaged_deletion(operation: Operation) {
    for (damage, owner_index) in [
        (DisplacementDamage::CreationResource, 0),
        (DisplacementDamage::CreationResource, 2),
        (DisplacementDamage::ReclaimTimestamp, 0),
    ] {
        deletion_cases_with_fault(
            &[operation],
            Some(("retirement", "before-delete")),
            Some((damage, owner_index)),
        );
    }
}

fn deletion_cases_with_fault(
    operations: &[Operation],
    interruption: Option<(&str, &str)>,
    damage: Option<(DisplacementDamage, usize)>,
) {
    deletion_cases_with_schedule(operations, interruption, damage, 1, false);
}

#[test]
fn staging_stream_introduction_multipart_deletion_retries_partial_publication() {
    partial_deletion(Operation::Current);
}

#[test]
fn staging_stream_introduction_multipart_null_marker_retries_partial_publication() {
    partial_deletion(Operation::NullMarker);
}

fn partial_deletion(operation: Operation) {
    for (phase, occurrence) in [("marker", 1), ("application", 1), ("application", 2)] {
        deletion_cases_with_schedule(
            &[operation],
            Some((phase, "after-commit")),
            None,
            occurrence,
            false,
        );
    }
}

#[test]
fn staging_stream_introduction_multipart_deletion_reconfirms_lost_release() {
    deletion_cases_with_schedule(
        &[Operation::Current, Operation::NullMarker],
        Some(("release", "lost-reply")),
        None,
        1,
        true,
    );
}

#[test]
fn staging_stream_introduction_multipart_deletion_retries_only_reinspection() {
    deletion_cases_with_interruption(
        &[Operation::Current, Operation::NullMarker],
        Some(("reinspection", "before")),
    );
}

#[test]
fn staging_stream_introduction_multipart_deletion_absent_slot_rejects_damaged_custody() {
    absent_slot_damage(Operation::Current);
}

#[test]
fn staging_stream_introduction_multipart_null_marker_absent_slot_rejects_damaged_custody() {
    absent_slot_damage(Operation::NullMarker);
}

fn absent_slot_damage(operation: Operation) {
    for damage in [
        (DisplacementDamage::CreationResource, 0),
        (DisplacementDamage::CreationResource, 2),
        (DisplacementDamage::ReclaimTimestamp, 0),
    ] {
        deletion_cases_with_fault(
            &[operation],
            Some(("retirement", "after-commit")),
            Some(damage),
        );
    }
}

fn deletion_cases_with_schedule(
    operations: &[Operation],
    interruption: Option<(&str, &str)>,
    damage: Option<(DisplacementDamage, usize)>,
    occurrence: usize,
    lost_release: bool,
) {
    for count in [0, 2] {
        for &operation in operations {
            for wait_part in [false, true] {
                with_ready!(@setup seed, |f, ready, fixture, admission| {
                    let original = files::load_owner(&f);
                    let original_evidence = physical_evidence(&f, &original, 1);
                    let baseline = reservations(&f, &original.subject.bucket);
                    let waiting_id = crate::tests::multipart_upload_id("multipart-delete-wait");
                    if wait_part { seed_upload(&f, Some(&waiting_id)); }
                    let old_version = if matches!(operation, Operation::SpecificNumbered | Operation::SpecificNumberedBelowMarker) { crate::VersionId::from_u64(42) } else { crate::VersionId::Null };
                    let old = prepare_completion_for_version(&f, count, None, None, old_version);
                    let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
                    publish(&f, &context);
                    assert_completed(&f, &old);
                    let old_commit = completion::payload(&old.command);
                    let owners = old.owners.iter().map(|owner| load_owner(&f, owner)).collect::<Vec<_>>();
                    let old_object = {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        pg.get_object_meta(&original.subject.bucket, &original.subject.key).unwrap()
                    };
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let current = pg.get_object_meta(&original.subject.bucket, &original.subject.key).unwrap();
                        assert_eq!(current, old_object);
                        assert_eq!(current, pg.get_object_version(&original.subject.bucket, &original.subject.key, old_version).unwrap());
                        assert!(matches!(current, StoredObject::Live(object) if object.generation_id == old_commit.object.generation_id && object.etag == old_commit.object.etag));
                    }
                    let mut prior_reclaim = None;
                    let mut retained_marker = None;
                    if matches!(operation, Operation::RemoveNullMarker | Operation::RemoveNumberedMarker | Operation::SpecificNumberedBelowMarker) {
                        let marker = {
                            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let draft = marker::command(&pg, &old.owners[0],
                                if matches!(operation, Operation::RemoveNullMarker) { crate::VersionId::Null } else { crate::VersionId::from_u64(99) });
                            let id = next_id(&pg);
                            let mut payload = draft.payload().clone();
                            let MetadataCommandPayload::InsertDeleteMarker(c) = &mut payload else { unreachable!() };
                            c.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
                            assert_eq!(c.stale_payload.is_some(), matches!(operation, Operation::RemoveNullMarker));
                            prior_reclaim = c.stale_payload.clone();
                            MetadataCommandEnvelope::new(id, payload)
                        };
                        acquire(&f, marker.payload().primary_bucket_write_reservation_proof().unwrap());
                        let context = ContextualCommand::decode_field(marker.clone(), &[1, 0, 0], &topology()).unwrap();
                        publish(&f, &context);
                        let MetadataCommandPayload::InsertDeleteMarker(c) = marker.payload() else { unreachable!() };
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            assert!(matches!(pg.get_object_meta(&c.bucket, &c.key).unwrap(), StoredObject::DeleteMarker(m) if m.version_id == c.version_id && m.owner == c.owner && m.last_modified == c.last_modified_millis));
                            let current_marker = pg.get_object_meta(&c.bucket, &c.key).unwrap();
                            if let Some(expected) = &retained_marker { assert_eq!(&current_marker, expected); }
                            retained_marker = Some(current_marker);
                            if let Some(ObjectPayloadReclaimCommand::Multipart(root)) = &prior_reclaim {
                                assert_eq!(pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id).unwrap().as_ref(), Some(root));
                            } else {
                                let mut expected = old_object.clone();
                                let StoredObject::Live(live) = &mut expected else { unreachable!() };
                                assert!(live.became_noncurrent_at.is_none());
                                live.became_noncurrent_at = Some(c.last_modified_millis);
                                assert_eq!(pg.get_object_version(&c.bucket, &c.key, old_version).unwrap(), expected);
                            }
                        }
                    }
                    let (command, waiting_upload) = {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let waiting_upload = wait_part.then(|| pg.get_multipart_upload(&waiting_id).unwrap());
                        let draft = match operation {
                            Operation::SpecificNumbered | Operation::SpecificNumberedBelowMarker => delete::command(&pg, &old.owners[0], old_version, DeleteObjectVersionMode::Specific),
                            Operation::RemoveNullMarker | Operation::RemoveNumberedMarker => delete::command(&pg, &old.owners[0],
                                if matches!(operation, Operation::RemoveNullMarker) { crate::VersionId::Null } else { crate::VersionId::from_u64(99) }, DeleteObjectVersionMode::Specific),
                            Operation::Current | Operation::SpecificNull => delete::command(&pg, &old.owners[0], crate::VersionId::Null,
                                if matches!(operation, Operation::Current) { DeleteObjectVersionMode::Current } else { DeleteObjectVersionMode::Specific }),
                            Operation::NullMarker | Operation::NumberedMarker => marker::command(&pg, &old.owners[0],
                                if matches!(operation, Operation::NullMarker) { crate::VersionId::Null } else { crate::VersionId::from_u64(99) }),
                        };
                        let id = next_id(&pg);
                        let mut payload = draft.payload().clone();
                        match &mut payload {
                            MetadataCommandPayload::DeleteObjectVersion(c) => c.bucket_write_reservation.cluster_epoch = id.cluster_epoch(),
                            MetadataCommandPayload::InsertDeleteMarker(c) => c.bucket_write_reservation.cluster_epoch = id.cluster_epoch(),
                            _ => unreachable!(),
                        }
                        (MetadataCommandEnvelope::new(id, payload), waiting_upload)
                    };
                    let proof = command.payload().primary_bucket_write_reservation_proof().unwrap();
                    let reclaim = match command.payload() {
                        MetadataCommandPayload::DeleteObjectVersion(c) => {
                            if matches!(operation, Operation::RemoveNullMarker | Operation::RemoveNumberedMarker) {
                                assert!(matches!(c.target, DeleteObjectVersionTarget::DeleteMarker { .. }));
                                None
                            } else {
                            let DeleteObjectVersionTarget::Live { payload, .. } = &c.target else { unreachable!() };
                            Some(payload)
                            }
                        }
                        MetadataCommandPayload::InsertDeleteMarker(c) => c.stale_payload.as_ref(),
                        _ => unreachable!(),
                    };
                    assert_eq!(reclaim.is_none(), matches!(operation, Operation::NumberedMarker | Operation::RemoveNullMarker | Operation::RemoveNumberedMarker));
                    let root = reclaim.or(prior_reclaim.as_ref()).map(|payload| {
                        let ObjectPayloadReclaimCommand::Multipart(root) = payload else { panic!("multipart reclaim") };
                        assert_eq!(root.parts.iter().map(|p| p.part_number).collect::<Vec<_>>(), [3, 11]);
                        assert!(root.parts.iter().all(|p| p.segments.len() == count));
                        assert_eq!(root.generation_id, old_commit.object.generation_id);
                        root
                    });
                    assert_eq!(root.is_none(), matches!(operation, Operation::NumberedMarker | Operation::RemoveNumberedMarker));
                    acquire(&f, proof);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let context = ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
                        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                    }
                    let waiting = crate::CreateStreamUploadReq {
                        session_id: crate::tests::stream_session_id("mpu-delete-wait"),
                        bucket: original.subject.bucket.clone(), key: original.subject.key.clone(),
                        target: if wait_part { crate::StreamUploadTarget::UploadPart { upload_id: waiting_id.clone(), part_number: 3 } } else { crate::StreamUploadTarget::PutObject },
                        encryption: crate::tests::sse_s3_segment_test_fixture(b"data", 0).encryption,
                    };
                    let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                        let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                        let section = route.lock_until(deadline()).unwrap();
                        let held = reservations(&f, &waiting.bucket);
                        let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
                            .into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = if let Some(point) = interruption {
                            let mut hits = 0;
                            let failure = if lost_release {
                                crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded()).err().expect("release reply must be lost")
                            } else { drain.test_finish(|phase, at| {
                                if (phase, at) == point {
                                    hits += 1;
                                    if hits != occurrence { return Ok(()); }
                                    Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected multipart deletion interruption" })
                                } else { Ok(()) }
                            }).err().expect("multipart deletion interrupted") };
                            if !lost_release {
                                assert!(failure.error().to_string().contains("injected multipart deletion interruption"), "{}", failure.error());
                                assert_eq!(hits, occurrence);
                            }
                            let partial = matches!(point.0, "marker" | "application");
                            let before_release = partial || point == ("release", "before");
                            let expected: Vec<_> = held.iter().filter(|r| before_release || !BucketWriteReservationProof::from(*r).has_same_stable_identity(proof)).cloned().collect();
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let slots: u64 = pg.conn.query_row("SELECT COUNT(*) FROM metadata_command_pending_slot", [], |r| r.get(0)).unwrap();
                                assert_eq!(slots, u64::from(!matches!(point, ("retirement", "after-commit") | ("reinspection", "before"))));
                            }
                            for (owner, evidence) in old.owners.iter().zip(&old.physical) {
                                assert_eq!(&physical_evidence(&f, owner, owner.windows.len() - 1), evidence);
                            }
                            assert_eq!(files::load_owner(&f), original);
                            assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                            let failure = if let Some((damage, index)) = damage {
                                let owner = &old.owners[index];
                                let part_number = if index == 0 { 3 } else { 11 };
                                assert!(matches!(owner.subject.target, StagingTarget::UploadPart { part_number: n, .. } if n == part_number));
                                assert!(old_commit.parts.iter().any(|p| p.part_number == part_number));
                                let reclaim = reclaim.expect("multipart deletion transfers reclaim custody");
                                change_displaced_custody(&f, owner, reclaim, damage, false);
                                let damaged = members(&f);
                                let failure = failure.test_retry(|phase, _| {
                                    assert!(!matches!(phase, "marker" | "application" | "release"), "confirmed work repeated");
                                    Ok(())
                                }).err().expect("damaged multipart deletion custody must block retirement");
                                assert_eq!(members(&f), damaged);
                                assert_eq!(reservations(&f, &waiting.bucket), expected);
                                for (owner, evidence) in old.owners.iter().zip(&old.physical) {
                                    assert_eq!(&physical_evidence(&f, owner, owner.windows.len() - 1), evidence);
                                }
                                assert_eq!(files::load_owner(&f), original);
                                assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                                change_displaced_custody(&f, owner, reclaim, damage, true);
                                failure
                            } else { failure };
                            let before_retry = members(&f);
                            let mut release_retried = false;
                            let mut marker_retries = 0;
                            let mut applied_retries = 0;
                            let mut reinspection_retries = 0;
                            let next = failure.test_retry(|phase, at| {
                                if phase == "marker" { marker_retries += 1; }
                                if phase == "reinspection" { reinspection_retries += 1; }
                                if phase == "application" && at == "after-commit" { applied_retries += 1; }
                                if phase == "release" { release_retried = true; }
                                if !partial { assert!(!matches!(phase, "marker" | "application"), "confirmed cohort repeated"); }
                                if point.0 == "application" { assert_ne!(phase, "marker"); }
                                if point.0 == "reinspection" { assert_eq!(phase, "reinspection"); }
                                if lost_release && phase == "retirement" { assert!(release_retried, "retirement before release reconfirmation"); }
                                if !before_release && !lost_release { assert_ne!(phase, "release", "confirmed release repeated"); }
                                Ok(())
                            }).unwrap_or_else(|e| panic!("{}", e.error()));
                            if point.0 == "marker" { assert!(marker_retries > 0); assert_eq!(applied_retries, 5); }
                            if point.0 == "application" { assert_eq!(applied_retries, 6 - occurrence); }
                            if point.0 == "reinspection" { assert_eq!(reinspection_retries, 1); }
                            if lost_release { assert!(release_retried); }
                            if matches!(point, ("retirement", "after-commit") | ("reinspection", "before")) {
                                assert_eq!(members(&f), before_retry, "lost retirement reply must converge without mutation");
                            }
                            next
                        } else {
                            drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()))
                        };
                        let expected: Vec<_> = held.into_iter().filter(|r| !BucketWriteReservationProof::from(r).has_same_stable_identity(proof)).collect();
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            assert_eq!(pg.get_multipart_reclaim(&original.subject.bucket, &original.subject.key, old_commit.object.generation_id).unwrap().as_ref(), root);
                            match command.payload() {
                                MetadataCommandPayload::DeleteObjectVersion(c) => assert!(matches!(pg.get_object_version(&c.bucket, &c.key, c.version_id), Err(crate::MetadataError::ObjectNotFound))),
                                MetadataCommandPayload::InsertDeleteMarker(c) => assert!(matches!(pg.get_object_version(&c.bucket, &c.key, c.version_id).unwrap(), StoredObject::DeleteMarker(m) if m.owner == c.owner && m.last_modified == c.last_modified_millis)),
                                _ => unreachable!(),
                            }
                            if matches!(operation, Operation::RemoveNumberedMarker) {
                                assert_eq!(pg.get_object_meta(&original.subject.bucket, &original.subject.key).unwrap(), old_object);
                                assert_eq!(pg.get_object_version(&original.subject.bucket, &original.subject.key, crate::VersionId::Null).unwrap(), old_object);
                            } else if matches!(operation, Operation::RemoveNullMarker) {
                                assert!(matches!(pg.get_object_meta(&original.subject.bucket, &original.subject.key), Err(crate::MetadataError::ObjectNotFound)));
                            }
                            if matches!(operation, Operation::SpecificNumberedBelowMarker) {
                                assert_eq!(pg.get_object_meta(&original.subject.bucket, &original.subject.key).unwrap(), *retained_marker.as_ref().unwrap());
                                assert_eq!(pg.get_object_version(&original.subject.bucket, &original.subject.key, crate::VersionId::from_u64(99)).unwrap(), *retained_marker.as_ref().unwrap());
                            } else if matches!(operation, Operation::SpecificNumbered) {
                                assert!(matches!(pg.get_object_meta(&original.subject.bucket, &original.subject.key), Err(crate::MetadataError::ObjectNotFound)));
                            }
                            if matches!(operation, Operation::SpecificNumbered | Operation::SpecificNumberedBelowMarker) {
                                assert!(pg.get_object_parts(&original.subject.bucket, &original.subject.key, old_version).unwrap().is_empty(), "replica {member} retained deleted version's parts");
                                let segments: u64 = pg.conn.query_row(
                                    "SELECT COUNT(*) FROM multipart_part_segments WHERE bucket = ?1 AND key = ?2 AND version_id = ?3",
                                    rusqlite::params![original.subject.bucket, original.subject.key, old_version.to_u64()],
                                    |row| row.get(0),
                                ).unwrap();
                                assert_eq!(segments, 0, "replica {member} retained deleted version's segments");
                            }
                            if root.is_none() {
                                assert_eq!(pg.get_object_parts(&original.subject.bucket, &original.subject.key, crate::VersionId::Null).unwrap(), old_commit.parts);
                                let retained = pg.get_object_version(&original.subject.bucket, &original.subject.key, crate::VersionId::Null).unwrap();
                                assert!(matches!(retained, StoredObject::Live(object) if object.generation_id == old_commit.object.generation_id && object.encryption == old_commit.object.encryption));
                            }
                            let snapshot = pg.command_build_snapshot().unwrap();
                            for owner in &owners {
                                let mut expected = owner.clone();
                                if root.is_some() && owner.lifecycle == StagingLifecycle::Published {
                                    expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                                    for reference in &mut expected.references {
                                        let StagingDestination::Object { generation, part_number } = reference.destination else { unreachable!() };
                                        reference.destination = StagingDestination::Reclaim { generation, part_number };
                                    }
                                }
                                assert_eq!(append::load(&pg, owner), expected);
                            }
                            snapshot.finish().unwrap();
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                            if let Some(upload) = &waiting_upload { assert_eq!(&pg.get_multipart_upload(&waiting_id).unwrap(), upload); }
                        }
                        if root.is_none() { assert_completed(&f, &old); }
                        for (owner, evidence) in old.owners.iter().zip(&old.physical) {
                            assert_eq!(&physical_evidence(&f, owner, owner.windows.len() - 1), evidence);
                        }
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                        let before = members(&f);
                        let calls = std::cell::Cell::new(0);
                        let result = next.prepare_if(None, |snapshot| {
                            calls.set(calls.get() + 1);
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(!wait_part);
                                    if let MetadataCommandPayload::InsertDeleteMarker(c) = command.payload() {
                                        assert!(matches!(current, Some(StoredObject::DeleteMarker(m)) if m.version_id == c.version_id && m.owner == c.owner && m.last_modified == c.last_modified_millis));
                                    } else if matches!(operation, Operation::RemoveNumberedMarker) {
                                        assert_eq!(current, Some(&old_object));
                                    } else if matches!(operation, Operation::SpecificNumberedBelowMarker) {
                                        assert_eq!(current, retained_marker.as_ref());
                                    } else { assert!(current.is_none()); }
                                }
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), waiting_upload.as_ref()); assert_eq!(part_number, 3);
                                }
                            }
                            Err::<(), _>("waiting decision")
                        }).unwrap();
                        assert!(matches!(result, Err("waiting decision"))); assert_eq!(calls.get(), 1);
                        assert_eq!(members(&f), before);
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
}
