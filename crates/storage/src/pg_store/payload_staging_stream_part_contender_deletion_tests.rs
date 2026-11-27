// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only deletion/reclaim handoffs beside an independent MPU finalizer.
//! These fixtures do not claim physical deletion or payload decryption.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use stream_put_terminal::DeletionOperation as Operation;

fn setup_deletion(multipart: bool) -> (Setup, StagingOwnerRecord, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_with_floor(multipart_target(), 1, Some(10));
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    let (old, _) = stream_put_terminal::seed_predecessor_for(&f, &owner, multipart);
    if multipart {
        let StagingTarget::UploadPart {
            upload_id: old_upload,
            ..
        } = &old.subject.target
        else {
            unreachable!()
        };
        let StagingTarget::UploadPart {
            upload_id: waiting_upload,
            ..
        } = &owner.subject.target
        else {
            unreachable!()
        };
        assert_ne!(old_upload, waiting_upload);
    }
    assert_ne!(old.subject.id.attempt, owner.subject.id.attempt);
    (f, owner, old)
}

fn install(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    old: &StagingOwnerRecord,
    operation: Operation,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let command = stream_put_terminal::deletion_contender_command(f, old, operation);
    reservation::seed_proof(
        f,
        waiting,
        command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap(),
    );
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ObjectDeletion
    );
    complete_node_startup::install(
        &f.map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(waiting.subject.object_pg.get())
            .unwrap(),
        &context,
    );
    (command, context)
}

#[test]
fn staging_stream_part_contender_deletion_preserves_reclaim_and_waiting_mpu_finalizer() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for operation in [
            Operation::Current,
            Operation::SpecificNull,
            Operation::NullMarker,
            Operation::NumberedMarker,
        ] {
            for lost_reply in [false, true] {
                let (f, owner, old) = setup_deletion(multipart);
                let baseline = reservations(&f, &owner);
                scoped!(
                    f,
                    owner,
                    Duration::from_secs(10),
                    |scope, section, window| {
                        let terminal = prepared!(f, owner, scope, &section, window);
                        let original = terminal.test_command();
                        let proof = part::payload(&original).bucket_write_reservation.clone();
                        let bounds = terminal.test_binding_state();
                        let waiting_owners = drain::retained(&f, &owner);
                        let waiting_reservations = reservations(&f, &owner);
                        assert!(waiting_reservations.iter().any(|r| proof.matches_record(r)));
                        let (command, context) = install(&f, &owner, &old, operation);
                        assert_eq!(
                            reservations(&f, &owner).len(),
                            waiting_reservations.len() + 1
                        );
                        let captured = terminal
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let after = if lost_reply {
                            let failure = captured
                                .test_finish_losing_release_reply(&section)
                                .err()
                                .expect("lost deletion release reply");
                            assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                            assert_eq!(
                                failure.test_binding_state(),
                                (bounds.0, bounds.1, proof.clone())
                            );
                            stream_put_terminal::assert_deletion_contender(&f, &old, &command);
                            assert_eq!(drain::retained(&f, &owner), waiting_owners);
                            assert_eq!(reservations(&f, &owner), waiting_reservations);
                            let changes = reservation::bucket_changes(&f, &owner);
                            let after = failure
                                .retry_embedded(&section)
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                            after
                        } else {
                            captured
                                .finish_embedded(&section)
                                .unwrap_or_else(|e| panic!("{}", e.error()))
                        };
                        stream_put_terminal::assert_deletion_contender(&f, &old, &command);
                        drain::assert_applied(&f, &context);
                        let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                        let fresh = after
                            .reinspect_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let rebuilt = fresh
                            .prepare_terminal_embedded(&section, &input(&owner), None)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(part::payload(&rebuilt.test_command()), part::payload(&original), "object deletion must not change the independent MPU/session or part snapshot");
                        assert_eq!(
                            rebuilt.id().log_index().get(),
                            context.id().log_index().get() + 1
                        );
                        assert_eq!(
                            (observe(&f), reservation::bucket_changes(&f, &owner)),
                            before
                        );
                        assert_eq!(drain::retained(&f, &owner), waiting_owners);
                        assert_eq!(reservations(&f, &owner), waiting_reservations);
                    }
                );
                assert_eq!(reservations(&f, &owner), baseline);
            }
        }
    }
}

#[test]
fn staging_stream_part_contender_deletion_retirement_requires_reclaim_and_owner_after_release() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for operation in [Operation::Current, Operation::NullMarker] {
            for damage in ["root", "owner-reference"] {
                let (f, owner, old) = setup_deletion(multipart);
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
                        let waiting_owners = drain::retained(&f, &owner);
                        let waiting_reservations = reservations(&f, &owner);
                        let (command, _) = install(&f, &owner, &old, operation);
                        let failure = terminal
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .test_finish(&section, |stage, point| {
                                if (stage, point) == ("retirement", "before-delete") {
                                    Err(StoreError::OperationDeadlineExceeded {
                                        context: "deletion custody boundary",
                                    })
                                } else {
                                    Ok(())
                                }
                            })
                            .err()
                            .expect("stop after release");
                        assert_eq!(failure.test_reservation(), Reservation::Released);
                        stream_put_terminal::assert_deletion_contender(&f, &old, &command);
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        {
                            let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                            if damage == "root" {
                                let table = if multipart {
                                    "multipart_reclaims"
                                } else {
                                    "object_segments_reclaims"
                                };
                                assert_eq!(pg.conn.execute(&format!("DELETE FROM {table} WHERE bucket = ?1 AND key = ?2 AND generation_id = ?3"), rusqlite::params![old.subject.bucket, old.subject.key, old.subject.published_generation().get()]).unwrap(), 1);
                            } else {
                                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_references WHERE attempt = ?1", [old.subject.id.attempt.as_str()]).unwrap(), 1);
                            }
                        }
                        let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                        let failure = failure
                            .retry_embedded(&section)
                            .err()
                            .expect("damaged deletion custody");
                        assert_eq!(failure.test_reservation(), Reservation::Released);
                        assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                        assert_eq!(
                            (observe(&f), reservation::bucket_changes(&f, &owner)),
                            before
                        );
                        drop(failure);
                        assert_eq!(
                            (observe(&f), reservation::bucket_changes(&f, &owner)),
                            before
                        );
                        assert_eq!(drain::retained(&f, &owner), waiting_owners);
                        assert_eq!(reservations(&f, &owner), waiting_reservations);
                        assert!(node
                            .get_pg(owner.subject.object_pg.get())
                            .unwrap()
                            .pending_metadata_command_route_references(4)
                            .unwrap()
                            .is_some());
                    }
                );
            }
        }
    }
}
