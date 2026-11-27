// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only session creation beside an independently held UploadPart finalizer.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::payload_staging::capture::StagingCapture;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::traits::DurableBucketWriteReservationAcquire;
use crate::types::AdmittedRouteEffectFence;

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    same_part: bool,
) -> (
    StagingOwnerRecord,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let mut owner = waiting.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id("part-create");
    let StagingTarget::UploadPart {
        upload_id,
        upload_generation,
        part_number,
    } = &mut owner.subject.target
    else {
        unreachable!()
    };
    if !same_part {
        *part_number += 1;
    }
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let upload = pg.get_multipart_upload(upload_id).unwrap();
    *upload_generation = upload.object_generation_id;
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    owner.subject.id.introduction =
        complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    owner.subject.payload_generation = pg
        .next_generation_id(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    assert_ne!(
        owner.subject.payload_generation,
        pg.get_object_generation_reservation(
            &waiting.subject.bucket,
            &waiting.subject.key,
            &waiting.subject.id.attempt
        )
        .unwrap()
    );
    owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
    let raw = introduction::command(&owner);
    let MetadataCommandPayload::CreateStreamUpload(mut create) = raw.payload().clone() else {
        unreachable!()
    };
    create.session.encryption = upload.encryption;
    create.bucket_write_reservation.reservation_id = "independent-part-creation".into();
    create.bucket_write_reservation.owner_token = "independent-part-creation-owner".into();
    let proof = create.bucket_write_reservation.clone();
    let command =
        MetadataCommandEnvelope::new(raw.id(), MetadataCommandPayload::CreateStreamUpload(create));
    let config = capture::config(&owner);
    let read = pg.command_build_snapshot().unwrap();
    let described = StagingCapture {
        topology: &topology(),
        placement: PayloadPlacementInput::from_server_config(&config),
        effect_fence: AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
    }
    .introduction_candidate(&pg, config.node_id, command.clone(), &proof)
    .unwrap();
    read.finish().unwrap();
    let context = ContextualCommand::from_described(described);
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::UploadPartCreation
    );
    drop(pg);
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, owner.subject.object_pg.get());
    let pg = node.get_pg(bucket_pg).unwrap();
    let record = pg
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
    assert!(proof.matches_record(&record));
    pg.refresh_metadata_command_state_digest().unwrap();
    drop(pg);
    complete_node_startup::install(
        &node.get_pg(owner.subject.object_pg.get()).unwrap(),
        &context,
    );
    (owner, command, context)
}

fn assert_created(f: &Setup, template: &StagingOwnerRecord, command: &MetadataCommandEnvelope) {
    let MetadataCommandPayload::CreateStreamUpload(create) = command.payload() else {
        unreachable!()
    };
    let owners = drain::retained(f, template);
    let owner = &owners[0];
    assert!(owners.iter().all(|other| other == owner));
    assert_eq!(owner.subject, template.subject);
    assert_eq!(owner.lifecycle, StagingLifecycle::Active);
    assert_eq!(owner.windows.len(), 1);
    assert!(owner.references.is_empty());
    assert_eq!(
        owner.resources.creation,
        ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
            &create.bucket_write_reservation,
            PgId::new(topology().bucket_pg_for(&owner.subject.bucket))
        ))
    );
    assert_eq!(
        owner.resources.generation,
        ResourceResponsibility::Live(StagingGenerationResource {
            reservation_id: owner.subject.id.attempt.clone(),
            generation: owner.subject.payload_generation,
        })
    );
    assert_eq!(
        owner.resources.finalization,
        ResourceResponsibility::NoResource
    );
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
        assert_eq!(
            crate::StreamUploadCommandRecord::from(&session),
            create.session
        );
        assert_eq!(session.state, crate::StreamUploadState::InProgress);
        assert!(session.bucket_write_reservation.is_none());
        assert_eq!(session.next_segment_vid, create.initial_next_segment_vid);
        assert_eq!(session.cleanup_after, create.cleanup_after);
        assert_eq!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            )
            .unwrap(),
            owner.subject.payload_generation
        );
    }
}

#[test]
fn staging_stream_part_contender_creation_preserves_both_attempts_and_retries_exact_release() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for same_part in [false, true] {
        for fault in ["none", "partial", "release", "lost-release", "retirement"] {
            let (f, owner) = setup();
            let baseline = reservations(&f, &owner);
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let proof = part::payload(&terminal.test_command())
                        .bucket_write_reservation
                        .clone();
                    let waiting_reservations = reservations(&f, &owner);
                    assert!(waiting_reservations.iter().any(|r| proof.matches_record(r)));
                    let waiting_owners = drain::retained(&f, &owner);
                    let (created, command, context) = prepare(&f, &owner, same_part);
                    let before = reservations(&f, &owner);
                    assert_eq!(before.len(), waiting_reservations.len() + 1);
                    let captured = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if fault == "release" {
                        f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(topology().bucket_pg_for(&owner.subject.bucket)).unwrap().conn.execute_batch(
                        "CREATE TEMP TRIGGER reject_creation_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'UploadPart creation release fault'); END"
                    ).unwrap();
                    }
                    let mut applications = 0;
                    let result = if fault == "lost-release" {
                        captured.test_finish_losing_release_reply(&section)
                    } else {
                        captured.test_finish(&section, |stage, point| {
                            if (stage, point) == ("application", "before-commit") {
                                applications += 1;
                                if fault == "partial" && applications == 2 {
                                    return Err(StoreError::OperationDeadlineExceeded {
                                        context: "UploadPart creation partial apply",
                                    });
                                }
                            }
                            if fault == "retirement"
                                && (stage, point) == ("retirement", "before-delete")
                            {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "UploadPart creation before retirement",
                                });
                            }
                            Ok(())
                        })
                    };
                    let after = if fault == "none" {
                        result.unwrap_or_else(|e| panic!("{}", e.error()))
                    } else {
                        let failure = result.err().expect("injected creation failure");
                        assert_eq!(
                            failure.test_binding_state(),
                            (bounds.0, bounds.1, proof.clone())
                        );
                        if fault == "partial" {
                            assert_eq!(applications, 2);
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
                            assert_eq!(applied, 1, "witness only; no release");
                            assert_eq!(reservations(&f, &owner), before);
                        } else {
                            assert_created(&f, &created, &command);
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
                                assert!(cause
                                    .to_string()
                                    .contains("UploadPart creation release fault"));
                                assert_eq!(reservations(&f, &owner), before);
                                f.map
                                    .node(NodeId::new(4))
                                    .unwrap()
                                    .test_node()
                                    .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
                                    .unwrap()
                                    .conn
                                    .execute_batch("DROP TRIGGER reject_creation_release")
                                    .unwrap();
                            } else {
                                assert_eq!(reservations(&f, &owner), waiting_reservations);
                            }
                        }
                        assert_eq!(drain::retained(&f, &owner), waiting_owners);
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
                        let changes = reservation::bucket_changes(&f, &owner);
                        let after = failure
                            .retry_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if matches!(fault, "lost-release" | "retirement") {
                            assert_eq!(
                                reservation::bucket_changes(&f, &owner),
                                changes,
                                "confirmed release not duplicated"
                            );
                        }
                        after
                    };
                    assert_created(&f, &created, &command);
                    drain::assert_applied(&f, &context);
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
                    let fresh = after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt = fresh
                        .prepare_terminal_embedded(&section, &input(&owner), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        part::payload(&rebuilt.test_command()).bucket_write_reservation,
                        proof
                    );
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_created(&f, &created, &command);
                }
            );
            assert_eq!(reservations(&f, &owner), baseline);
        }
    }
}

#[test]
fn staging_stream_part_contender_creation_retirement_requires_exact_retained_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in [
        "owner",
        "window",
        "creation-proof",
        "generation-responsibility",
        "high-water",
    ] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let bounds = terminal.test_binding_state();
                let proof = part::payload(&terminal.test_command())
                    .bucket_write_reservation
                    .clone();
                let waiting_reservations = reservations(&f, &owner);
                let waiting_owners = drain::retained(&f, &owner);
                let (created, command, _) = prepare(&f, &owner, true);
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        if (stage, point) == ("retirement", "before-delete") {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "creation custody inspection boundary",
                            });
                        }
                        Ok(())
                    })
                    .err()
                    .expect("stopped before retirement");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                assert_created(&f, &created, &command);
                assert_eq!(reservations(&f, &owner), waiting_reservations);
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(owner.subject.object_pg.get())
                    .unwrap();
                let sql = match damage {
                "owner" => "DELETE FROM payload_staging_owners WHERE attempt = ?1",
                "window" => "DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0",
                "creation-proof" => "UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE attempt = ?1 AND role = 0",
                "generation-responsibility" => "UPDATE payload_staging_owners SET generation_state = 3 - generation_state WHERE attempt = ?1",
                "high-water" => "UPDATE object_write_counters SET max_committed_generation = 1 WHERE (bucket, key) IN (SELECT bucket, key FROM payload_staging_owners WHERE attempt = ?1)",
                _ => unreachable!(),
            };
                assert_eq!(
                    pg.conn
                        .execute(sql, [created.subject.id.attempt.as_str()])
                        .unwrap(),
                    1
                );
                drop(pg);
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .unwrap_or_else(|| panic!("damaged creation custody accepted: {damage}"));
                assert_eq!(failure.test_reservation(), Reservation::Released);
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                drop(failure);
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), waiting_reservations);
                assert_eq!(drain::retained(&f, &owner), waiting_owners);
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
            }
        );
    }
}
