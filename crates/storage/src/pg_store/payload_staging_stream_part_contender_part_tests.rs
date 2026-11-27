// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only part publication beside a retained UploadPart finalizer.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

pub(super) fn stage(
    f: &Setup,
    template: &StagingOwnerRecord,
    count: usize,
    name: &str,
) -> StagingOwnerRecord {
    let mut owner = template.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id(name);
    stream_put_terminal::stage_object_contender(f, owner, count)
}

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

fn previous(f: &Setup, template: &StagingOwnerRecord, count: usize) -> StagingOwnerRecord {
    let owner = stage(f, template, count, "previous-part");
    let command = context(&stream_put_terminal::part_contender_command(f, &owner));
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        apply(
            &node.get_pg(owner.subject.object_pg.get()).unwrap(),
            &command,
        );
    }
    drain::retained(f, &owner).remove(0)
}

pub(super) fn install(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    winner: &StagingOwnerRecord,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let command = stream_put_terminal::part_contender_command(f, winner);
    assert_eq!(
        part::payload(&command).upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    reservation::seed_proof(
        f,
        waiting,
        &part::payload(&command).bucket_write_reservation,
    );
    let context = context(&command);
    complete_node_startup::install(
        &f.map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(winner.subject.object_pg.get())
            .unwrap(),
        &context,
    );
    (command, context)
}

#[test]
fn staging_stream_part_contender_part_publication_reinspects_selected_part_and_retains_all_owners()
{
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for same_part in [true, false] {
        for (old_count, count) in [
            (None, 0),
            (None, 2),
            (Some(0), 2),
            (Some(2), 0),
            (Some(2), 2),
        ] {
            let (f, owner) = setup();
            let baseline = reservations(&f, &owner);
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let original = terminal.test_command();
                    let proof = part::payload(&original).bucket_write_reservation.clone();
                    let waiting_reservations = reservations(&f, &owner);
                    let waiting_owners = drain::retained(&f, &owner);
                    let mut template = waiting_owners[0].clone();
                    if !same_part {
                        let StagingTarget::UploadPart { part_number, .. } =
                            &mut template.subject.target
                        else {
                            unreachable!()
                        };
                        *part_number += 1;
                    }
                    let old = old_count.map(|n| previous(&f, &template, n));
                    let winner = stage(&f, &template, count, "winning-part");
                    assert_ne!(
                        winner.subject.payload_generation,
                        waiting_owners[0].subject.payload_generation
                    );
                    if let Some(old) = &old {
                        assert_ne!(
                            winner.subject.payload_generation,
                            old.subject.payload_generation
                        );
                    }
                    let (command, context) = install(&f, &owner, &winner);
                    assert_eq!(
                        context.terminal_slot_work(),
                        if old.is_some() {
                            TerminalSlotWork::PartReplacementPublication
                        } else {
                            TerminalSlotWork::FirstPartPublication
                        }
                    );
                    assert_eq!(part::payload(&command).segments.len(), count);
                    assert_eq!(
                        part::payload(&command).displaced_segments.len(),
                        old_count.unwrap_or(0)
                    );
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish_losing_release_reply(&section)
                        .err()
                        .expect("lost contender finalizer reply");
                    assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                    assert_eq!(
                        failure.test_binding_state(),
                        (bounds.0, bounds.1, proof.clone())
                    );
                    stream_put_terminal::assert_part_contender(&f, &winner, &command, old.as_ref());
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
                    let rebuilt_part = part::payload(&rebuilt_command);
                    if same_part {
                        assert_eq!(
                            rebuilt_part.existing_part.as_ref(),
                            Some(&part::payload(&command).part)
                        );
                        assert_eq!(
                            rebuilt_part.displaced_segments,
                            part::payload(&command).segments
                        );
                        assert_eq!(
                            rebuilt_part.part.generation,
                            part::payload(&command).part.generation + 1
                        );
                    } else {
                        assert_eq!(rebuilt_part, part::payload(&original));
                    }
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(rebuilt_part.bucket_write_reservation, proof);
                    stream_put_terminal::assert_part_contender(&f, &winner, &command, old.as_ref());
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
                }
            );
            assert_eq!(reservations(&f, &owner), baseline);
        }
    }
}

#[test]
fn staging_stream_part_contender_part_retirement_rejects_damaged_selected_or_displaced_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["selected", "empty-displaced", "displaced"] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let waiting_owners = drain::retained(&f, &owner);
                let waiting_reservations = reservations(&f, &owner);
                let old = previous(
                    &f,
                    &waiting_owners[0],
                    usize::from(damage != "empty-displaced"),
                );
                let winner = stage(&f, &waiting_owners[0], 1, "winning-part");
                let (command, _) = install(&f, &owner, &winner);
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "part contender custody boundary",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .err()
                    .expect("stop before retirement");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                stream_put_terminal::assert_part_contender(&f, &winner, &command, Some(&old));
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                {
                    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                    let (sql, attempt) = if damage == "selected" {
                        (
                            "DELETE FROM payload_staging_references WHERE attempt = ?1",
                            &winner.subject.id.attempt,
                        )
                    } else {
                        ("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", &old.subject.id.attempt)
                    };
                    assert_eq!(pg.conn.execute(sql, [attempt.as_str()]).unwrap(), 1);
                }
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("damaged part custody");
                assert_eq!(failure.test_reservation(), Reservation::Released);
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
