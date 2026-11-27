// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only contenders beside a real, independently held UploadPart finalizer.
use super::*;
use crate::metadata_command::{
    CreateMultipartUploadCommand, MetadataCommandEnvelope, PutObjectMetadataCommand,
    PutObjectMetadataMutation, CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
    PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::traits::DurableBucketWriteReservationAcquire;

fn fixture_for(multipart: bool) -> (Setup, StagingOwnerRecord) {
    let (f, owner) = setup();
    if !multipart {
        stream_put_terminal::seed_standard_predecessor_for(&f, &owner);
    }
    (f, owner)
}

fn install(f: &Setup, owner: &StagingOwnerRecord, multipart: bool) -> ContextualCommand {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let mut proof = proof(
        &owner.subject,
        if multipart {
            CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND
        } else {
            PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND
        },
    );
    proof.reservation_id = "independent-contender".into();
    let payload = if multipart {
        MetadataCommandPayload::CreateMultipartUpload(Box::new(
            CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                crate::CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("independent-contender"),
                    bucket: owner.subject.bucket.clone(),
                    key: owner.subject.key.clone(),
                    tags: None,
                    metadata_blob: Default::default(),
                    system_metadata_blob: Default::default(),
                    initiator: crate::OwnerIdentity::from_principal("owner"),
                    owner: crate::OwnerIdentity::from_principal("owner"),
                    acl_grants: Default::default(),
                    public_read: false,
                    object_lock: Default::default(),
                    checksum: None,
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                pg.next_generation_id(&owner.subject.bucket, &owner.subject.key)
                    .unwrap(),
                None,
                1_000,
                proof.clone(),
            ),
        ))
    } else {
        let crate::StoredObject::Live(stored) = pg
            .get_object_version(
                &owner.subject.bucket,
                &owner.subject.key,
                crate::VersionId::Null,
            )
            .unwrap()
        else {
            unreachable!()
        };
        MetadataCommandPayload::PutObjectMetadata(Box::new(
            PutObjectMetadataCommand::from_live_object_and_mutation(
                stored,
                PutObjectMetadataMutation::PutAcl {
                    acl_grants: Default::default(),
                    public_read: true,
                },
                proof.clone(),
            ),
        ))
    };
    drop(pg);
    seed_proof(f, owner, &proof);
    let context = ContextualCommand::decode_field(
        MetadataCommandEnvelope::new(id, payload),
        &[1, 0, 0],
        &topology(),
    )
    .unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ReservationOnly
    );
    complete_node_startup::install(&node.get_pg(id.pg_id().get()).unwrap(), &context);
    context
}

pub(super) fn seed_proof(
    f: &Setup,
    owner: &StagingOwnerRecord,
    proof: &BucketWriteReservationProof,
) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, owner.subject.object_pg.get());
    let pg = node.get_pg(bucket_pg).unwrap();
    let acquired = pg
        .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
            name: &proof.bucket,
            reservation_id: &proof.reservation_id,
            owner_token: &proof.owner_token,
            cluster_epoch: proof.cluster_epoch,
            operation_kind: &proof.operation_kind,
            created_at: proof.created_at,
            lease_deadline: proof.lease_deadline,
            target_context: proof.target_context.as_deref(),
        })
        .unwrap();
    assert!(proof.matches_record(&acquired));
    pg.refresh_metadata_command_state_digest().unwrap();
}

pub(super) fn bucket_changes(f: &Setup, owner: &StagingOwnerRecord) -> u64 {
    f.map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
        .unwrap()
        .conn
        .total_changes()
}

fn assert_visible(f: &Setup, owner: &StagingOwnerRecord, multipart: bool) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        if multipart {
            let upload = pg
                .get_multipart_upload(&crate::tests::multipart_upload_id("independent-contender"))
                .unwrap();
            assert_eq!(upload.bucket, owner.subject.bucket);
            assert_eq!(upload.key, owner.subject.key);
        } else {
            assert!(
                matches!(pg.get_object_version(&owner.subject.bucket, &owner.subject.key, crate::VersionId::Null).unwrap(), crate::StoredObject::Live(o) if o.public_read)
            );
        }
    }
}

#[test]
fn staging_stream_part_contender_reservation_release_preserves_waiting_finalizer_and_retries() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for fault in ["none", "release", "lost-reply", "retirement"] {
            let (f, owner) = fixture_for(multipart);
            let baseline = reservations(&f, &owner);
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let finalizer = part::payload(&terminal.test_command())
                        .bucket_write_reservation
                        .clone();
                    let waiting = reservations(&f, &owner);
                    assert!(waiting.iter().any(|r| finalizer.matches_record(r)));
                    let owners = drain::retained(&f, &owner);
                    let context = install(&f, &owner, multipart);
                    let before = reservations(&f, &owner);
                    assert_eq!(before.len(), waiting.len() + 1);
                    let captured = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if fault == "release" {
                        f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(topology().bucket_pg_for(&owner.subject.bucket)).unwrap().conn.execute_batch(
                        "CREATE TEMP TRIGGER reject_part_contender_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'part contender release fault'); END"
                    ).unwrap();
                    }
                    let result = if fault == "lost-reply" {
                        captured.test_finish_losing_release_reply(&section)
                    } else {
                        captured.test_finish(&section, |stage, point| {
                            if fault == "retirement"
                                && (stage, point) == ("retirement", "before-delete")
                            {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "part contender retirement fault",
                                });
                            }
                            Ok(())
                        })
                    };
                    let after = if fault == "none" {
                        result.unwrap_or_else(|e| panic!("{}", e.error()))
                    } else {
                        let failure = result.err().expect("injected failure");
                        assert_eq!(
                            failure.test_binding_state(),
                            (bounds.0, bounds.1, finalizer.clone())
                        );
                        assert_eq!(
                            failure.test_reservation(),
                            if fault == "retirement" {
                                Reservation::Released
                            } else {
                                Reservation::Unconfirmed
                            }
                        );
                        if fault == "release" {
                            let cause = std::error::Error::source(failure.error())
                                .unwrap()
                                .downcast_ref::<crate::BucketSnapshotLoadError>()
                                .unwrap();
                            let crate::BucketSnapshotLoadError::Metadata(cause) = cause else {
                                panic!("expected SQL release cause")
                            };
                            assert!(cause.to_string().contains("part contender release fault"));
                            assert_eq!(reservations(&f, &owner), before);
                            f.map
                                .node(NodeId::new(4))
                                .unwrap()
                                .test_node()
                                .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
                                .unwrap()
                                .conn
                                .execute_batch("DROP TRIGGER reject_part_contender_release")
                                .unwrap();
                        } else {
                            assert_eq!(reservations(&f, &owner), waiting);
                        }
                        assert_visible(&f, &owner, multipart);
                        assert!(f
                            .map
                            .node(NodeId::new(4))
                            .unwrap()
                            .test_node()
                            .get_pg(owner.subject.object_pg.get())
                            .unwrap()
                            .pending_metadata_command_route_references(4)
                            .unwrap()
                            .is_some());
                        let changes = bucket_changes(&f, &owner);
                        let after = failure
                            .retry_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if fault != "release" {
                            assert_eq!(bucket_changes(&f, &owner), changes);
                        }
                        after
                    };
                    assert_visible(&f, &owner, multipart);
                    drain::assert_applied(&f, &context);
                    assert_eq!(drain::retained(&f, &owner), owners);
                    assert_eq!(reservations(&f, &owner), waiting);
                    let fresh = after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt = fresh
                        .prepare_terminal_embedded(&section, &input(&owner), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        part::payload(&rebuilt.test_command()).bucket_write_reservation,
                        finalizer
                    );
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                }
            );
            assert_eq!(reservations(&f, &owner), baseline);
        }
    }
}

#[test]
fn staging_stream_part_contender_partial_apply_does_not_release_or_retry_on_drop() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        let (f, owner) = fixture_for(multipart);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let context = install(&f, &owner, multipart);
                let before = (reservations(&f, &owner), bucket_changes(&f, &owner));
                let captured = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let failure = captured
                    .test_finish(&section, |stage, point| {
                        assert_ne!(stage, "release");
                        if (stage, point) == ("application", "after-commit") {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "part contender witness reply lost",
                            });
                        }
                        Ok(())
                    })
                    .err()
                    .expect("witness failure");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("part contender witness reply lost"));
                let applied = (0..5)
                    .filter(|member| {
                        f.map
                            .node(NodeId::new(*member))
                            .unwrap()
                            .test_node()
                            .get_pg(owner.subject.object_pg.get())
                            .unwrap()
                            .metadata_command_replica_state()
                            .unwrap()
                            .applied_log_index
                            == context.id().log_index().get()
                    })
                    .count();
                assert_eq!(applied, 1);
                assert_eq!(
                    (reservations(&f, &owner), bucket_changes(&f, &owner)),
                    before
                );
                let snapshot = observe(&f);
                drop(failure);
                assert_eq!(observe(&f), snapshot);
                assert_eq!(
                    (reservations(&f, &owner), bucket_changes(&f, &owner)),
                    before
                );
            }
        );
    }
}

#[test]
fn staging_stream_part_contender_release_rechecks_short_cutoff_after_apply() {
    let now = crate::clock::current_time_millis();
    let clock = crate::clock::test_time_override_guard(now);
    for multipart in [false, true] {
        let (f, owner) = fixture_for(multipart);
        scoped!(
            f,
            owner,
            Duration::from_secs(2),
            |scope, section, window| {
                let original = scope.bind(&section, &input(&owner)).unwrap().fence();
                let terminal = prepared!(f, owner, scope, &section, window);
                let context = install(&f, &owner, multipart);
                let before = (reservations(&f, &owner), bucket_changes(&f, &owner));
                let captured = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut reached = false;
                let failure = captured
                    .test_finish(&section, |stage, point| {
                        if (stage, point) == ("release", "before-dispatch") {
                            reached = true;
                            clock.set(now + 4_000);
                            original
                                .require_valid_for(original.cluster_epoch())
                                .unwrap();
                            section.require_effect().unwrap();
                        }
                        Ok(())
                    })
                    .err()
                    .expect("short cutoff");
                assert!(reached);
                assert_eq!(failure.test_reservation(), Reservation::NoAttemptObserved);
                let cause = std::error::Error::source(failure.error())
                    .unwrap()
                    .downcast_ref::<crate::BucketSnapshotLoadError>()
                    .unwrap();
                let crate::BucketSnapshotLoadError::Store(cause) = cause else {
                    panic!("expected cutoff failure")
                };
                assert!(cause.to_string().contains("cutoff"), "{cause}");
                assert_eq!(
                    (reservations(&f, &owner), bucket_changes(&f, &owner)),
                    before
                );
                // Deterministic clock restoration is test-only, not renewed authority.
                clock.set(now);
                let after = failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                drain::assert_applied(&f, &context);
                drop(
                    after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error())),
                );
            }
        );
    }
}
