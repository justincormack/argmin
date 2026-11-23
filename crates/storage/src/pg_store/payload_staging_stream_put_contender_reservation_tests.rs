// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only contenders; no payload readback or physical cleanup is claimed.
use super::*;
use crate::metadata_command::{
    CreateMultipartUploadCommand, MetadataCommandEnvelope, PutObjectMetadataCommand,
    PutObjectMetadataMutation, CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
    PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

fn setup(multipart: bool) -> Setup {
    let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
    if !multipart {
        let (old, segment) = overwrite::predecessor(false);
        overwrite::seed(&f, &old, &segment);
    }
    f
}

pub(super) fn command(
    f: &Setup,
    owner: &StagingOwnerRecord,
    multipart: bool,
) -> MetadataCommandEnvelope {
    let id = next(f).id();
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(id.pg_id().get()).unwrap();
    let proof = proof(
        &owner.subject,
        if multipart {
            CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND
        } else {
            PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND
        },
    );
    let payload = if multipart {
        // Distinct from the historical multipart-object predecessor fixture.
        let upload_id = crate::tests::multipart_upload_id("contender-mpu");
        MetadataCommandPayload::CreateMultipartUpload(Box::new(
            CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                crate::CreateMultipartUploadReq {
                    upload_id,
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
                proof,
            ),
        ))
    } else {
        let crate::StoredObject::Live(stored) = pg
            .get_object_version(&owner.subject.bucket, &owner.subject.key, VersionId::Null)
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
                proof,
            ),
        ))
    };
    MetadataCommandEnvelope::new(id, payload)
}

fn bucket_pg(f: &Setup, command: &MetadataCommandEnvelope) -> u32 {
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    let pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    assert_ne!(pg, command.id().pg_id());
    assert_eq!(
        f.map.pg_route(pg).unwrap().primary_node_id(),
        NodeId::new(4)
    );
    pg.get()
}

pub(super) fn seed(f: &Setup, owner: &StagingOwnerRecord, command: &MetadataCommandEnvelope) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let waiting = node
        .get_pg(owner.subject.object_pg.get())
        .unwrap()
        .get_stream_upload(&owner.subject.id.attempt)
        .unwrap()
        .bucket_write_reservation
        .unwrap();
    let pg = node.get_pg(bucket_pg(f, command)).unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap(),
        Some(&waiting),
    );
    pg.refresh_metadata_command_state_digest().unwrap();
}

pub(super) fn reservations(
    f: &Setup,
    command: &MetadataCommandEnvelope,
) -> (u64, Vec<crate::BucketWriteReservationRecord>) {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(bucket_pg(f, command))
        .unwrap();
    (
        pg.conn.total_changes(),
        pg.durable_bucket_write_reservations(
            &command
                .payload()
                .primary_bucket_write_reservation_proof()
                .unwrap()
                .bucket,
        )
        .unwrap(),
    )
}

fn install_command(f: &Setup, command: &MetadataCommandEnvelope) -> ContextualCommand {
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ReservationOnly
    );
    install(f, &context);
    context
}

#[test]
fn staging_stream_put_contender_reservation_release_is_exact_and_retryable() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for fault in ["none", "release", "lost-reply", "retirement"] {
            let f = setup(multipart);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let command = command(&f, &owner, multipart);
                seed(&f, &owner, &command);
                let before = reservations(&f, &command).1;
                assert_eq!(
                    before.len(),
                    3,
                    "contender, waiting stream and independent canary"
                );
                let proof = command
                    .payload()
                    .primary_bucket_write_reservation_proof()
                    .unwrap();
                let retained: Vec<_> = before
                    .iter()
                    .filter(|r| !proof.matches_record(r))
                    .cloned()
                    .collect();
                assert_eq!(retained.len(), 2);
                let context = install_command(&f, &command);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                if fault == "release" {
                    f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(bucket_pg(&f, &command)).unwrap().conn.execute_batch(
                        "CREATE TEMP TRIGGER reject_contender_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'stream contender release fault'); END"
                    ).unwrap();
                }
                let result = if fault == "lost-reply" {
                    captured.test_finish_losing_release_reply(section)
                } else {
                    captured.test_finish(section, |stage, point| {
                        if fault == "retirement"
                            && (stage, point) == ("retirement", "before-delete")
                        {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "contender retirement fault",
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
                        failure.test_reservation(),
                        if fault == "retirement" {
                            Reservation::Released
                        } else {
                            Reservation::Unconfirmed
                        }
                    );
                    // Do not erase the typed release cause behind redacted Display.
                    if fault == "release" {
                        let cause = std::error::Error::source(failure.error())
                            .unwrap()
                            .downcast_ref::<crate::BucketSnapshotLoadError>()
                            .unwrap();
                        let crate::BucketSnapshotLoadError::Metadata(cause) = cause else {
                            panic!("expected SQL cause: {cause:?}")
                        };
                        assert!(cause.to_string().contains("stream contender release fault"));
                        assert_eq!(reservations(&f, &command).1, before);
                        f.map
                            .node(NodeId::new(4))
                            .unwrap()
                            .test_node()
                            .get_pg(bucket_pg(&f, &command))
                            .unwrap()
                            .conn
                            .execute_batch("DROP TRIGGER reject_contender_release")
                            .unwrap();
                    } else {
                        assert_eq!(reservations(&f, &command).1, retained);
                    }
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    assert_eq!(
                        pg.conn
                            .query_row(
                                "SELECT count(*) FROM metadata_command_pending_slot",
                                [],
                                |r| r.get::<_, u64>(0)
                            )
                            .unwrap(),
                        1
                    );
                    drop(pg);
                    let bucket_before_retry = reservations(&f, &command).0;
                    let after = failure
                        .retry_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if fault != "release" {
                        assert_eq!(reservations(&f, &command).0, bucket_before_retry);
                    }
                    after
                };
                assert_eq!(reservations(&f, &command).1, retained);
                assert_applied(&f, &context, &owner);
                for member in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(member))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    match command.payload() {
                        MetadataCommandPayload::CreateMultipartUpload(c) => assert_eq!(
                            pg.get_multipart_upload(&c.upload().upload_id).unwrap(),
                            *c.upload()
                        ),
                        MetadataCommandPayload::PutObjectMetadata(_) => assert!(
                            matches!(pg.get_object_version(&owner.subject.bucket, &owner.subject.key, VersionId::Null).unwrap(), crate::StoredObject::Live(o) if o.public_read)
                        ),
                        _ => unreachable!(),
                    }
                }
                let fresh = after
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.existing_etag().is_some(), !multipart);
            });
        }
    }
}

#[test]
fn staging_stream_put_contender_partial_apply_never_releases_and_drop_does_not_retry() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        let f = setup(multipart);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let command = command(&f, &owner, multipart);
            seed(&f, &owner, &command);
            install_command(&f, &command);
            let before = reservations(&f, &command);
            let captured = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let failure = captured
                .test_finish(section, |stage, point| {
                    if (stage, point) == ("application", "after-commit") {
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "first witness reply lost",
                        });
                    }
                    assert_ne!(stage, "release");
                    Ok(())
                })
                .err()
                .expect("witness failure");
            assert!(failure
                .error()
                .to_string()
                .contains("first witness reply lost"));
            assert_eq!(reservations(&f, &command), before);
            let snapshot = observe(&f);
            drop(failure);
            assert_eq!(observe(&f), snapshot);
            assert_eq!(reservations(&f, &command), before);
        });
    }
}

#[test]
fn staging_stream_put_contender_release_rechecks_original_cutoff_after_apply() {
    let now = crate::clock::current_time_millis();
    let clock = crate::clock::test_time_override_guard(now);
    for multipart in [false, true] {
        let f = setup(multipart);
        allocation::with_confirmed_duration(
            &f,
            "installed",
            1,
            Duration::from_secs(2),
            |section, mut windows| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = windows
                    .pop()
                    .unwrap()
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let command = command(&f, &owner, multipart);
                seed(&f, &owner, &command);
                let context = install_command(&f, &command);
                let before = reservations(&f, &command);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut reached = false;
                let failure = captured
                    .test_finish(section, |stage, point| {
                        if (stage, point) == ("release", "before-dispatch") {
                            reached = true;
                            clock.set(now + 4_000);
                            assert!(owner.maximum_cutoff_ms > now + 4_000);
                            section.require_effect().unwrap();
                        }
                        Ok(())
                    })
                    .err()
                    .expect("original cutoff must reach proof release");
                assert!(reached);
                assert_eq!(failure.test_reservation(), Reservation::NoAttemptObserved);
                let cause = std::error::Error::source(failure.error())
                    .unwrap()
                    .downcast_ref::<crate::BucketSnapshotLoadError>()
                    .unwrap();
                let crate::BucketSnapshotLoadError::Store(cause) = cause else {
                    panic!("expected original-cutoff failure")
                };
                assert!(cause.to_string().contains("cutoff"), "{cause}");
                assert_applied(&f, &context, &owner);
                assert_eq!(reservations(&f, &command), before);
                // Only this deterministic test restores time; production retry
                // cannot replace or renew the captured cutoff.
                clock.set(now);
                let after = failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let fresh = after
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.existing_etag().is_some(), !multipart);
            },
        );
    }
}
