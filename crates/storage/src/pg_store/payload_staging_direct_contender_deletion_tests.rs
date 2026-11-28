// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Introduction waiters observe deletion only after exact reclaim handoff.
use super::completion_payload::{change_displaced_custody, DisplacementDamage};
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, ObjectPayloadReclaimCommand,
};

#[test]
fn staging_stream_introduction_deletion_retains_standard_reclaim_and_waiting_subject() {
    deletion_cases(&[Operation::Current, Operation::SpecificNull]);
}

#[test]
fn staging_stream_introduction_marker_distinguishes_displacement_from_retained_version() {
    deletion_cases(&[Operation::NullMarker, Operation::NumberedMarker]);
}

#[test]
fn staging_stream_introduction_marker_removal_reveals_retained_version() {
    deletion_cases(&[Operation::RemoveNumberedMarker]);
}

#[test]
fn staging_stream_introduction_null_marker_removal_preserves_existing_reclaim() {
    deletion_cases(&[Operation::RemoveNullMarker]);
}

#[test]
fn staging_stream_introduction_numbered_version_deletion_preserves_current_marker() {
    deletion_cases(&[
        Operation::SpecificNumbered,
        Operation::SpecificNumberedBelowMarker,
    ]);
}

#[derive(Clone, Copy)]
enum Operation {
    Current,
    SpecificNull,
    NullMarker,
    NumberedMarker,
    RemoveNumberedMarker,
    RemoveNullMarker,
    SpecificNumbered,
    SpecificNumberedBelowMarker,
}

fn deletion_cases(operations: &[Operation]) {
    deletion_cases_with_interruption(operations, None);
}

#[test]
fn staging_stream_introduction_deletion_retries_terminal_interruptions() {
    interrupted_deletion(&[Operation::Current, Operation::NullMarker]);
}

#[test]
fn staging_stream_introduction_numbered_marker_retries_terminal_interruptions() {
    interrupted_deletion(&[Operation::NumberedMarker]);
}

#[test]
fn staging_stream_introduction_numbered_marker_removal_retries_terminal_interruptions() {
    interrupted_deletion(&[Operation::RemoveNumberedMarker]);
}

#[test]
fn staging_stream_introduction_null_marker_removal_retries_terminal_interruptions() {
    interrupted_deletion(&[Operation::RemoveNullMarker]);
}

fn interrupted_deletion(operations: &[Operation]) {
    for point in [
        ("release", "before"),
        ("release", "after"),
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
    ] {
        deletion_cases_with_interruption(operations, Some(point));
    }
}

fn deletion_cases_with_interruption(operations: &[Operation], interruption: Option<(&str, &str)>) {
    deletion_cases_with_fault(operations, interruption, None);
}

#[test]
fn staging_stream_introduction_deletion_damaged_custody_blocks_retirement() {
    for damage in [
        DisplacementDamage::CreationResource,
        DisplacementDamage::ReclaimTimestamp,
    ] {
        deletion_cases_with_fault(
            &[Operation::Current, Operation::NullMarker],
            Some(("retirement", "before-delete")),
            Some(damage),
        );
    }
}

fn deletion_cases_with_fault(
    operations: &[Operation],
    interruption: Option<(&str, &str)>,
    damage: Option<DisplacementDamage>,
) {
    deletion_cases_with_schedule(operations, interruption, damage, 1, false);
}

#[test]
fn staging_stream_introduction_deletion_retries_partial_publication() {
    for (phase, occurrence) in [("marker", 1), ("application", 1), ("application", 2)] {
        deletion_cases_with_schedule(
            &[Operation::Current, Operation::NullMarker],
            Some((phase, "after-commit")),
            None,
            occurrence,
            false,
        );
    }
}

#[test]
fn staging_stream_introduction_deletion_reconfirms_lost_release() {
    deletion_cases_with_schedule(
        &[Operation::Current, Operation::NullMarker],
        Some(("release", "lost-reply")),
        None,
        1,
        true,
    );
}

#[test]
fn staging_stream_introduction_deletion_retries_only_reinspection() {
    deletion_cases_with_interruption(
        &[Operation::Current, Operation::NullMarker],
        Some(("reinspection", "before")),
    );
}

#[test]
fn staging_stream_introduction_deletion_absent_slot_rejects_damaged_custody() {
    for damage in [
        DisplacementDamage::CreationResource,
        DisplacementDamage::ReclaimTimestamp,
    ] {
        deletion_cases_with_fault(
            &[Operation::Current, Operation::NullMarker],
            Some(("retirement", "after-commit")),
            Some(damage),
        );
    }
}

fn deletion_cases_with_schedule(
    operations: &[Operation],
    interruption: Option<(&str, &str)>,
    damage: Option<DisplacementDamage>,
    occurrence: usize,
    lost_release: bool,
) {
    for &operation in operations {
        for same_key in [false, true] {
            if interruption.is_some() && !same_key {
                continue;
            }
            for wait_part in [false, true] {
                with_ready!(|f, ready, fixture, admission| {
                    let original = files::load_owner(&f);
                    let original_evidence = physical_evidence(&f, &original, 1);
                    let baseline = reservations(&f, &original.subject.bucket);
                    let waiting_key = if same_key {
                        original.subject.key.clone()
                    } else {
                        (0..1000)
                            .map(|n| crate::tests::object_key(format!("delete-waiter-{n}")))
                            .find(|key| {
                                key != &original.subject.key
                                    && topology().object_pg_for(&original.subject.bucket, key)
                                        == original.subject.object_pg.get()
                            })
                            .unwrap()
                    };
                    assert_eq!(waiting_key == original.subject.key, same_key);
                    assert_eq!(
                        topology().object_pg_for(&original.subject.bucket, &waiting_key),
                        original.subject.object_pg.get()
                    );
                    let waiting_encryption =
                        crate::tests::sse_s3_segment_test_fixture(b"waiting", 0).encryption;
                    let waiting_upload = if wait_part {
                        let request = crate::CreateMultipartUploadReq {
                            upload_id: crate::tests::multipart_upload_id("delete-independent"),
                            bucket: original.subject.bucket.clone(),
                            key: waiting_key.clone(),
                            tags: None,
                            metadata_blob: Default::default(),
                            system_metadata_blob: Default::default(),
                            initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                            owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                            acl_grants: Default::default(),
                            public_read: false,
                            object_lock: Default::default(),
                            checksum: None,
                            encryption: waiting_encryption.clone(),
                        };
                        let mut expected = None;
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            pg.create_multipart_upload(&request).unwrap();
                            let upload = pg.get_multipart_upload(&request.upload_id).unwrap();
                            if let Some(expected) = &expected {
                                assert_eq!(&upload, expected);
                            }
                            expected = Some(upload);
                            pg.refresh_metadata_command_state_digest().unwrap();
                            pg.recover_complete_command_state(
                                PgStoreRecoveryContext::for_node(NodeId::new(member)),
                                &topology(),
                            )
                            .unwrap();
                        }
                        expected
                    } else {
                        None
                    };
                    let old_version = if matches!(
                        operation,
                        Operation::SpecificNumbered | Operation::SpecificNumberedBelowMarker
                    ) {
                        crate::VersionId::from_u64(42)
                    } else {
                        crate::VersionId::Null
                    };
                    let old = super::super::super::publication::put_version(
                        &f,
                        &original.subject.key,
                        "delete-old",
                        0x59,
                        true,
                        old_version,
                    );
                    assert_eq!(object::payload(&old.command).object.version_id, old_version);
                    let old_evidence = physical_evidence(&f, &old.owner, 1);
                    let old_object = {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        pg.get_object_version(
                            &old.owner.subject.bucket,
                            &old.owner.subject.key,
                            old_version,
                        )
                        .unwrap()
                    };
                    if matches!(operation, Operation::SpecificNumbered) {
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            assert_eq!(
                                pg.get_object_meta(&old.owner.subject.bucket, &old.owner.subject.key).unwrap(),
                                old_object,
                                "numbered deletion must start from the current live version on every replica"
                            );
                        }
                    }
                    let mut prior_reclaim = None;
                    let mut preceding_marker = None;
                    if matches!(
                        operation,
                        Operation::RemoveNumberedMarker
                            | Operation::RemoveNullMarker
                            | Operation::SpecificNumberedBelowMarker
                    ) {
                        let marker = {
                            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let draft = marker::command(
                                &pg,
                                &old.owner,
                                if matches!(operation, Operation::RemoveNullMarker) {
                                    crate::VersionId::Null
                                } else {
                                    crate::VersionId::from_u64(99)
                                },
                            );
                            let id = next_id(&pg);
                            let mut payload = draft.payload().clone();
                            let MetadataCommandPayload::InsertDeleteMarker(c) = &mut payload else {
                                unreachable!()
                            };
                            c.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
                            assert_eq!(
                                c.stale_payload.is_some(),
                                matches!(operation, Operation::RemoveNullMarker)
                            );
                            prior_reclaim = c.stale_payload.clone();
                            MetadataCommandEnvelope::new(id, payload)
                        };
                        acquire(
                            &f,
                            marker
                                .payload()
                                .primary_bucket_write_reservation_proof()
                                .unwrap(),
                        );
                        let context = ContextualCommand::decode_field(
                            marker.clone(),
                            &[1, 0, 0],
                            &topology(),
                        )
                        .unwrap();
                        publish(&f, &context);
                        let MetadataCommandPayload::InsertDeleteMarker(c) = marker.payload() else {
                            unreachable!()
                        };
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let current = pg.get_object_meta(&c.bucket, &c.key).unwrap();
                            assert!(
                                matches!(&current, StoredObject::DeleteMarker(m) if m.version_id == c.version_id)
                            );
                            if let Some(expected) = &preceding_marker {
                                assert_eq!(&current, expected);
                            }
                            preceding_marker = Some(current);
                            if let Some(ObjectPayloadReclaimCommand::Segments(root)) =
                                &prior_reclaim
                            {
                                assert_eq!(
                                    pg.get_object_segments_reclaim(
                                        &root.bucket,
                                        &root.key,
                                        root.generation_id
                                    )
                                    .unwrap()
                                    .as_ref(),
                                    Some(root)
                                );
                            } else {
                                let mut expected = old_object.clone();
                                let StoredObject::Live(live) = &mut expected else {
                                    unreachable!()
                                };
                                assert!(live.became_noncurrent_at.is_none());
                                live.became_noncurrent_at = Some(c.last_modified_millis);
                                assert_eq!(
                                    pg.get_object_version(&c.bucket, &c.key, old_version)
                                        .unwrap(),
                                    expected
                                );
                            }
                        }
                    }
                    let command = {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let draft = match operation {
                            Operation::SpecificNumbered
                            | Operation::SpecificNumberedBelowMarker => delete::command(
                                &pg,
                                &old.owner,
                                old_version,
                                DeleteObjectVersionMode::Specific,
                            ),
                            Operation::RemoveNullMarker => delete::command(
                                &pg,
                                &old.owner,
                                crate::VersionId::Null,
                                DeleteObjectVersionMode::Specific,
                            ),
                            Operation::RemoveNumberedMarker => delete::command(
                                &pg,
                                &old.owner,
                                crate::VersionId::from_u64(99),
                                DeleteObjectVersionMode::Specific,
                            ),
                            Operation::Current | Operation::SpecificNull => delete::command(
                                &pg,
                                &old.owner,
                                crate::VersionId::Null,
                                if matches!(operation, Operation::Current) {
                                    DeleteObjectVersionMode::Current
                                } else {
                                    DeleteObjectVersionMode::Specific
                                },
                            ),
                            Operation::NullMarker | Operation::NumberedMarker => marker::command(
                                &pg,
                                &old.owner,
                                if matches!(operation, Operation::NullMarker) {
                                    crate::VersionId::Null
                                } else {
                                    crate::VersionId::from_u64(99)
                                },
                            ),
                        };
                        let id = next_id(&pg);
                        let mut payload = draft.payload().clone();
                        match &mut payload {
                            MetadataCommandPayload::DeleteObjectVersion(c) => {
                                c.bucket_write_reservation.cluster_epoch = id.cluster_epoch()
                            }
                            MetadataCommandPayload::InsertDeleteMarker(c) => {
                                c.bucket_write_reservation.cluster_epoch = id.cluster_epoch()
                            }
                            _ => unreachable!(),
                        }
                        MetadataCommandEnvelope::new(id, payload)
                    };
                    let proof = command
                        .payload()
                        .primary_bucket_write_reservation_proof()
                        .unwrap();
                    let reclaim = match command.payload() {
                        MetadataCommandPayload::DeleteObjectVersion(c) => {
                            if matches!(
                                operation,
                                Operation::RemoveNumberedMarker | Operation::RemoveNullMarker
                            ) {
                                assert!(matches!(
                                    c.target,
                                    DeleteObjectVersionTarget::DeleteMarker { .. }
                                ));
                                None
                            } else {
                                let DeleteObjectVersionTarget::Live { payload, .. } = &c.target
                                else {
                                    panic!("live deletion")
                                };
                                Some(payload)
                            }
                        }
                        MetadataCommandPayload::InsertDeleteMarker(c) => c.stale_payload.as_ref(),
                        _ => unreachable!(),
                    };
                    let root = reclaim.map(|payload| {
                        let ObjectPayloadReclaimCommand::Segments(root) = payload else {
                            panic!("standard reclaim")
                        };
                        root
                    });
                    assert_eq!(
                        root.is_none(),
                        matches!(
                            operation,
                            Operation::NumberedMarker
                                | Operation::RemoveNumberedMarker
                                | Operation::RemoveNullMarker
                        )
                    );
                    // Marker removal carries no new reclaim. A null marker's
                    // already-established payload handoff must survive intact.
                    let root = root.or_else(|| {
                        prior_reclaim.as_ref().map(|payload| {
                            let ObjectPayloadReclaimCommand::Segments(root) = payload else {
                                panic!("prior standard reclaim")
                            };
                            root
                        })
                    });
                    acquire(&f, proof);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let context = ContextualCommand::decode_field(
                            command.clone(),
                            &[1, 0, 0],
                            &topology(),
                        )
                        .unwrap();
                        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                    }
                    let waiting = crate::CreateStreamUploadReq {
                        session_id: crate::tests::stream_session_id("delete-wait"),
                        bucket: original.subject.bucket.clone(),
                        key: waiting_key.clone(),
                        target: waiting_upload.as_ref().map_or(
                            crate::StreamUploadTarget::PutObject,
                            |upload| crate::StreamUploadTarget::UploadPart {
                                upload_id: upload.upload_id.clone(),
                                part_number: 3,
                            },
                        ),
                        encryption: waiting_encryption,
                    };
                    let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                        let route = admission
                            .embedded_publication_route(
                                NodeId::new(4),
                                original.subject.object_pg,
                                original.subject.originating_epoch,
                            )
                            .unwrap();
                        let section = route.lock_until(deadline()).unwrap();
                        let held = reservations(&f, &waiting.bucket);
                        let before = members(&f);
                        {
                            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let pending =
                                crate::node_runtime::pg_store::CompletePendingRequest::new(
                                    original.subject.object_pg,
                                    original.subject.originating_epoch,
                                    &topology(),
                                )
                                .unwrap()
                                .read_current_slot(&pg, NodeId::new(4))
                                .unwrap();
                            pending
                                .require_stream_introduction_contender(
                                    scope.introduction_subject(&section).unwrap().1,
                                )
                                .unwrap();
                            assert!(pending
                                .require_stream_introduction_contender(proof)
                                .is_err());
                            let mut renewed = proof.clone();
                            renewed.lease_deadline += 1;
                            assert!(pending
                                .require_stream_introduction_contender(&renewed)
                                .is_err());
                        }
                        assert_eq!(members(&f), before);
                        assert_eq!(reservations(&f, &waiting.bucket), held);
                        let drain = section
                            .inspect_request_stream_introduction_contender(scope)
                            .unwrap()
                            .into_drain()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = if let Some(point) = interruption {
                            let mut hits = 0;
                            let failure = if lost_release {
                                crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded())
                                    .err().expect("release reply must be lost")
                            } else {
                                drain
                                    .test_finish(|phase, at| {
                                        if (phase, at) == point {
                                            hits += 1;
                                            if hits != occurrence {
                                                return Ok(());
                                            }
                                            Err(StoreError::RouteCapabilitySubjectMismatch {
                                                operation: "injected deletion interruption",
                                            })
                                        } else {
                                            Ok(())
                                        }
                                    })
                                    .err()
                                    .expect("deletion terminal work interrupted")
                            };
                            if !lost_release {
                                assert!(
                                    failure
                                        .error()
                                        .to_string()
                                        .contains("injected deletion interruption"),
                                    "{}",
                                    failure.error()
                                );
                                assert_eq!(hits, occurrence);
                            }
                            let partial = matches!(point.0, "marker" | "application");
                            let before_release = partial || point == ("release", "before");
                            let expected: Vec<_> = held
                                .iter()
                                .filter(|r| {
                                    before_release
                                        || !BucketWriteReservationProof::from(*r)
                                            .has_same_stable_identity(proof)
                                })
                                .cloned()
                                .collect();
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            assert_eq!(physical_evidence(&f, &old.owner, 1), old_evidence);
                            assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let slots: u64 = pg
                                    .conn
                                    .query_row(
                                        "SELECT COUNT(*) FROM metadata_command_pending_slot",
                                        [],
                                        |r| r.get(0),
                                    )
                                    .unwrap();
                                assert_eq!(
                                    slots,
                                    u64::from(!matches!(
                                        point,
                                        ("retirement", "after-commit") | ("reinspection", "before")
                                    ))
                                );
                            }
                            let failure = if let Some(damage) = damage {
                                let reclaim =
                                    reclaim.expect("deletion transfers exact reclaim custody");
                                change_displaced_custody(&f, &old.owner, reclaim, damage, false);
                                let damaged = members(&f);
                                let failed = failure
                                    .test_retry(|phase, _| {
                                        assert!(
                                            !matches!(phase, "marker" | "application" | "release"),
                                            "confirmed work repeated"
                                        );
                                        Ok(())
                                    })
                                    .err()
                                    .expect("damaged deletion custody must block retirement");
                                assert_eq!(members(&f), damaged);
                                assert_eq!(reservations(&f, &waiting.bucket), expected);
                                assert_eq!(physical_evidence(&f, &old.owner, 1), old_evidence);
                                assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                                change_displaced_custody(&f, &old.owner, reclaim, damage, true);
                                failed
                            } else {
                                failure
                            };
                            let before_retry = members(&f);
                            let mut release_retried = false;
                            let mut applied_retries = 0;
                            let mut marker_retries = 0;
                            let mut reinspection_retries = 0;
                            let next = failure
                                .test_retry(|phase, at| {
                                    if phase == "marker" {
                                        marker_retries += 1;
                                    }
                                    if phase == "reinspection" {
                                        reinspection_retries += 1;
                                    }
                                    if !partial {
                                        assert!(
                                            !matches!(phase, "marker" | "application"),
                                            "confirmed cohort repeated"
                                        );
                                    }
                                    if phase == "application" && at == "after-commit" {
                                        applied_retries += 1;
                                    }
                                    if point.0 == "application" {
                                        assert_ne!(phase, "marker");
                                    }
                                    if point.0 == "reinspection" {
                                        assert_eq!(phase, "reinspection");
                                    }
                                    if phase == "release" {
                                        release_retried = true;
                                    }
                                    if lost_release && phase == "retirement" {
                                        assert!(
                                            release_retried,
                                            "retirement before release reconfirmation"
                                        );
                                    }
                                    if !before_release && !lost_release {
                                        assert_ne!(phase, "release", "confirmed release repeated");
                                    }
                                    Ok(())
                                })
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            if point.0 == "application" {
                                assert_eq!(
                                    applied_retries,
                                    6 - occurrence,
                                    "confirmed members must not reapply"
                                );
                            }
                            if point.0 == "marker" {
                                assert!(
                                    marker_retries > 0,
                                    "lost marker reply must be reconfirmed"
                                );
                                assert_eq!(applied_retries, 5);
                            }
                            if point.0 == "reinspection" {
                                assert_eq!(
                                    reinspection_retries, 1,
                                    "failed reinspection must run again exactly once"
                                );
                            }
                            if lost_release {
                                assert!(release_retried);
                            }
                            if matches!(
                                point,
                                ("retirement", "after-commit") | ("reinspection", "before")
                            ) {
                                assert_eq!(
                                    members(&f),
                                    before_retry,
                                    "lost retirement reply must converge without mutation"
                                );
                            }
                            next
                        } else {
                            drain
                                .finish_embedded()
                                .unwrap_or_else(|e| panic!("{}", e.error()))
                        };
                        let expected: Vec<_> = held
                            .into_iter()
                            .filter(|r| {
                                !BucketWriteReservationProof::from(r)
                                    .has_same_stable_identity(proof)
                            })
                            .collect();
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        let mut expected_owner = object::expected(&old.owner, &old.command);
                        if let Some(root) = root {
                            expected_owner.lifecycle =
                                StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                            for reference in &mut expected_owner.references {
                                reference.destination = StagingDestination::Reclaim {
                                    generation: old.owner.subject.payload_generation,
                                    part_number: None,
                                };
                            }
                            assert_eq!(root.generation_id, old.owner.subject.payload_generation);
                        }
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            match command.payload() {
                                MetadataCommandPayload::DeleteObjectVersion(c) => {
                                    assert!(matches!(
                                        pg.get_object_version(&c.bucket, &c.key, c.version_id),
                                        Err(crate::MetadataError::ObjectNotFound)
                                    ));
                                    if matches!(operation, Operation::RemoveNumberedMarker) {
                                        assert_eq!(
                                            pg.get_object_meta(&c.bucket, &c.key).unwrap(),
                                            old_object
                                        );
                                        assert_eq!(
                                            pg.get_object_version(
                                                &c.bucket,
                                                &c.key,
                                                crate::VersionId::Null
                                            )
                                            .unwrap(),
                                            old_object
                                        );
                                    } else if matches!(operation, Operation::RemoveNullMarker) {
                                        assert!(matches!(
                                            pg.get_object_meta(&c.bucket, &c.key),
                                            Err(crate::MetadataError::ObjectNotFound)
                                        ));
                                    } else if matches!(
                                        operation,
                                        Operation::SpecificNumberedBelowMarker
                                    ) {
                                        assert_eq!(
                                            Some(pg.get_object_meta(&c.bucket, &c.key).unwrap()),
                                            preceding_marker
                                        );
                                        assert_eq!(
                                            Some(
                                                pg.get_object_version(
                                                    &c.bucket,
                                                    &c.key,
                                                    crate::VersionId::from_u64(99)
                                                )
                                                .unwrap()
                                            ),
                                            preceding_marker
                                        );
                                    } else if matches!(operation, Operation::SpecificNumbered) {
                                        assert!(matches!(
                                            pg.get_object_meta(&c.bucket, &c.key),
                                            Err(crate::MetadataError::ObjectNotFound)
                                        ));
                                    }
                                }
                                MetadataCommandPayload::InsertDeleteMarker(c) => {
                                    assert!(
                                        matches!(pg.get_object_version(&c.bucket, &c.key, c.version_id).unwrap(), StoredObject::DeleteMarker(m) if m.last_modified == c.last_modified_millis && m.owner == c.owner && m.version_id == c.version_id)
                                    );
                                    if matches!(operation, Operation::NumberedMarker) {
                                        let mut expected = old_object.clone();
                                        let StoredObject::Live(live) = &mut expected else {
                                            unreachable!()
                                        };
                                        assert!(live.became_noncurrent_at.is_none());
                                        live.became_noncurrent_at = Some(c.last_modified_millis);
                                        assert_eq!(
                                            pg.get_object_version(
                                                &c.bucket,
                                                &c.key,
                                                crate::VersionId::Null
                                            )
                                            .unwrap(),
                                            expected
                                        );
                                    }
                                }
                                _ => unreachable!(),
                            }
                            if let Some(root) = root {
                                assert_eq!(
                                    pg.get_object_segments_reclaim(
                                        &root.bucket,
                                        &root.key,
                                        root.generation_id
                                    )
                                    .unwrap()
                                    .as_ref(),
                                    Some(root)
                                );
                            } else {
                                assert!(pg
                                    .get_object_segments_reclaim(
                                        &old.owner.subject.bucket,
                                        &old.owner.subject.key,
                                        old.owner.subject.payload_generation
                                    )
                                    .unwrap()
                                    .is_none());
                            }
                            let snapshot = pg.command_build_snapshot().unwrap();
                            assert_eq!(append::load(&pg, &old.owner), expected_owner);
                            snapshot.finish().unwrap();
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                            if let Some(upload) = &waiting_upload {
                                assert_eq!(
                                    &pg.get_multipart_upload(&upload.upload_id).unwrap(),
                                    upload
                                );
                            }
                        }
                        assert_eq!(physical_evidence(&f, &old.owner, 1), old_evidence);
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                        let before = members(&f);
                        let calls = std::cell::Cell::new(0);
                        let result = next.prepare_if(None, |snapshot| {
                            calls.set(calls.get() + 1);
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(!wait_part);
                                    if same_key && matches!(operation, Operation::NullMarker | Operation::NumberedMarker) {
                                        let Some(StoredObject::DeleteMarker(m)) = current else { panic!("fresh marker decision") };
                                        let MetadataCommandPayload::InsertDeleteMarker(c) = command.payload() else { unreachable!() };
                                        assert_eq!(m.version_id, c.version_id);
                                        assert_eq!(m.owner, c.owner);
                                        assert_eq!(m.last_modified, c.last_modified_millis);
                                    } else if same_key && matches!(operation, Operation::SpecificNumberedBelowMarker) {
                                        assert_eq!(current, preceding_marker.as_ref());
                                    } else if same_key && matches!(operation, Operation::RemoveNumberedMarker) {
                                        assert_eq!(current, Some(&old_object));
                                    } else { assert!(current.is_none()); }
                                }
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), waiting_upload.as_ref()); assert_eq!(part_number, 3);
                                }
                            }
                            Err::<(), _>("waiting decision")
                        }).unwrap();
                        assert!(matches!(result, Err("waiting decision")));
                        assert_eq!(calls.get(), 1);
                        assert_eq!(members(&f), before);
                        assert!(section
                            .inspect_request_stream_introduction_contender(scope)
                            .is_err());
                        Ok::<(), String>(())
                    };
                    if wait_part {
                        admission
                            .active_multipart_object_route(&waiting.bucket, &waiting.key)
                            .unwrap()
                            .with_stream_introduction_scope(&waiting, action)
                            .unwrap()
                            .unwrap();
                    } else {
                        admission
                            .active_put_object_route(&waiting.bucket, &waiting.key)
                            .unwrap()
                            .with_stream_introduction_scope(&waiting, action)
                            .unwrap()
                            .unwrap();
                    }
                    assert_eq!(reservations(&f, &waiting.bucket), baseline);
                    drop(ready);
                    drop(fixture);
                });
            }
        }
    }
}
