// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only object publication beside an independent UploadPart finalizer.
//! No payload encryption/readback or physical deletion is claimed.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, ObjectPayloadReclaimCommand};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

fn setup_object() -> (Setup, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_with_floor(multipart_target(), 1, Some(10));
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    (f, owner)
}

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    target: StagingTarget,
    count: usize,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> (
    StagingOwnerRecord,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let mut template = waiting.clone();
    template.subject.id.attempt = crate::tests::stream_session_id("object-winner");
    template.subject.target = target.clone();
    let owner = stream_put_terminal::stage_object_contender(f, template, count);
    let waiting_owner = drain::retained(f, waiting).remove(0);
    assert_ne!(owner.subject.id.attempt, waiting_owner.subject.id.attempt);
    assert_ne!(
        owner.subject.payload_generation,
        waiting_owner.subject.payload_generation
    );
    assert_eq!(owner.subject.bucket, waiting_owner.subject.bucket);
    assert_eq!(owner.subject.key, waiting_owner.subject.key);
    assert_eq!(owner.subject.object_pg, waiting_owner.subject.object_pg);
    let command = stream_put_terminal::object_contender_command(f, &owner, stale);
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
        if target == StagingTarget::DirectPut {
            TerminalSlotWork::DirectPutPublication
        } else {
            TerminalSlotWork::StreamPutPublication
        }
    );
    complete_node_startup::install(
        &f.map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap(),
        &context,
    );
    (owner, command, context)
}

#[test]
fn staging_stream_part_contender_object_publication_preserves_finalizer_and_displaced_reclaim() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, count) in [
        (StagingTarget::DirectPut, 1),
        (StagingTarget::StreamPut, 0),
        (StagingTarget::StreamPut, 2),
    ] {
        for overwrite in [None, Some(false), Some(true)] {
            let (f, owner) = setup_object();
            let previous = overwrite
                .map(|multipart| stream_put_terminal::seed_predecessor_for(&f, &owner, multipart));
            let baseline = reservations(&f, &owner);
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let waiting_command = terminal.test_command();
                    let proof = part::payload(&waiting_command)
                        .bucket_write_reservation
                        .clone();
                    let waiting_reservations = reservations(&f, &owner);
                    assert!(waiting_reservations.iter().any(|r| proof.matches_record(r)));
                    let waiting_owners = drain::retained(&f, &owner);
                    let (winner, command, context) = prepare(
                        &f,
                        &owner,
                        target.clone(),
                        count,
                        previous.as_ref().map(|(_, root)| root),
                    );
                    assert_eq!(
                        reservations(&f, &owner).len(),
                        waiting_reservations.len() + 1
                    );
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish_losing_release_reply(&section)
                        .err()
                        .expect("lost release reply");
                    assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                    assert_eq!(
                        failure.test_binding_state(),
                        (bounds.0, bounds.1, proof.clone())
                    );
                    stream_put_terminal::assert_object_contender(
                        &f,
                        &winner,
                        &command,
                        previous.as_ref().map(|(old, _)| old),
                    );
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
                    let changes = reservation::bucket_changes(&f, &owner);
                    let after = failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                    drain::assert_applied(&f, &context);
                    let fresh = after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt = fresh
                        .prepare_terminal_embedded(&section, &input(&owner), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt_command = rebuilt.test_command();
                    assert_eq!(
                        part::payload(&rebuilt_command),
                        part::payload(&waiting_command),
                        "object publication must not change this MPU's pending part"
                    );
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(
                        part::payload(&rebuilt_command).bucket_write_reservation,
                        proof
                    );
                    stream_put_terminal::assert_object_contender(
                        &f,
                        &winner,
                        &command,
                        previous.as_ref().map(|(old, _)| old),
                    );
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
                }
            );
            assert_eq!(reservations(&f, &owner), baseline);
        }
    }
}

#[test]
fn staging_stream_part_contender_object_retirement_rejects_damaged_selected_and_displaced_custody()
{
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
        for damage in ["selected", "displaced-owner", "displaced-root"] {
            let (f, owner) = setup_object();
            let (old, root) = stream_put_terminal::seed_predecessor_for(&f, &owner, true);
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
                    let (winner, command, _) = prepare(&f, &owner, target.clone(), 1, Some(&root));
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(&section, |stage, point| {
                            if (stage, point) == ("retirement", "before-delete") {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "object contender custody boundary",
                                });
                            }
                            Ok(())
                        })
                        .err()
                        .expect("stopped before retirement");
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    stream_put_terminal::assert_object_contender(&f, &winner, &command, Some(&old));
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(owner.subject.object_pg.get())
                        .unwrap();
                    match damage {
                        "selected" => assert_eq!(
                            pg.conn
                                .execute(
                                    "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                    [winner.subject.id.attempt.as_str()]
                                )
                                .unwrap(),
                            1
                        ),
                        "displaced-owner" => assert_eq!(
                            pg.conn
                                .execute(
                                    "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                    [old.subject.id.attempt.as_str()]
                                )
                                .unwrap(),
                            1
                        ),
                        "displaced-root" => assert_eq!(
                            pg.conn
                                .execute(
                                    "DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2",
                                    rusqlite::params![old.subject.bucket, old.subject.key]
                                )
                                .unwrap(),
                            1
                        ),
                        _ => unreachable!(),
                    }
                    drop(pg);
                    let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                    let failure = failure
                        .retry_embedded(&section)
                        .err()
                        .unwrap_or_else(|| panic!("retirement accepted damaged {damage}"));
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                    drop(failure);
                    assert_eq!(
                        (observe(&f), reservation::bucket_changes(&f, &owner)),
                        before
                    );
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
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
}

#[test]
fn staging_stream_part_contender_object_partial_apply_keeps_both_proofs_and_drop_does_not_retry() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
        let (f, owner) = setup_object();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let waiting_owners = drain::retained(&f, &owner);
                let (_, _, context) = prepare(&f, &owner, target.clone(), 1, None);
                let before = (
                    reservations(&f, &owner),
                    reservation::bucket_changes(&f, &owner),
                );
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        assert_ne!(stage, "release");
                        if (stage, point) == ("application", "after-commit") {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "object contender witness reply lost",
                            });
                        }
                        Ok(())
                    })
                    .err()
                    .expect("witness failure");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("object contender witness reply lost"));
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
                    (
                        reservations(&f, &owner),
                        reservation::bucket_changes(&f, &owner)
                    ),
                    before
                );
                let state = observe(&f);
                drop(failure);
                assert_eq!(observe(&f), state);
                assert_eq!(
                    (
                        reservations(&f, &owner),
                        reservation::bucket_changes(&f, &owner)
                    ),
                    before
                );
                assert_eq!(drain::retained(&f, &owner), waiting_owners);
            }
        );
    }
}
