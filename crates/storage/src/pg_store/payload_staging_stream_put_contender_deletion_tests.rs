// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only deletion-to-reclaim custody, not physical payload cleanup.
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, MetadataCommandEnvelope,
    ObjectPayloadReclaimCommand,
};
use crate::node_runtime::pg_store::TerminalReservationObservation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super::super::super) enum Operation {
    Current,
    SpecificNull,
    NullMarker,
    NumberedMarker,
}

fn setup(multipart: bool) -> (Setup, StagingOwnerRecord) {
    let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
    let (old, segment) = overwrite::predecessor(multipart);
    overwrite::seed(&f, &old, &segment);
    (f, old)
}

pub(in super::super::super) fn command(
    f: &Setup,
    old: &StagingOwnerRecord,
    operation: Operation,
) -> MetadataCommandEnvelope {
    let id = next(f).id();
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(id.pg_id().get())
        .unwrap();
    let draft = match operation {
        Operation::Current | Operation::SpecificNull => delete::command(
            &pg,
            old,
            VersionId::Null,
            if operation == Operation::Current {
                DeleteObjectVersionMode::Current
            } else {
                DeleteObjectVersionMode::Specific
            },
        ),
        Operation::NullMarker | Operation::NumberedMarker => marker::command(
            &pg,
            old,
            if operation == Operation::NullMarker {
                VersionId::Null
            } else {
                VersionId::from_u64(99)
            },
        ),
    };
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
}

fn install_command(f: &Setup, command: &MetadataCommandEnvelope) -> ContextualCommand {
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ObjectDeletion
    );
    install(f, &context);
    context
}

fn reclaim(command: &MetadataCommandEnvelope) -> Option<&ObjectPayloadReclaimCommand> {
    match command.payload() {
        MetadataCommandPayload::DeleteObjectVersion(c) => match &c.target {
            DeleteObjectVersionTarget::Live { payload, .. } => Some(payload),
            _ => unreachable!(),
        },
        MetadataCommandPayload::InsertDeleteMarker(c) => c.stale_payload.as_ref(),
        _ => unreachable!(),
    }
}

pub(in super::super::super) fn assert_handoff(
    f: &Setup,
    old: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
) {
    let mut expected = old.clone();
    if reclaim(command).is_some() {
        expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
        for reference in &mut expected.references {
            let StagingDestination::Object {
                generation,
                part_number,
            } = reference.destination
            else {
                unreachable!()
            };
            reference.destination = StagingDestination::Reclaim {
                generation,
                part_number,
            };
        }
    }
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, old), expected);
        match reclaim(command) {
            Some(ObjectPayloadReclaimCommand::Segments(root)) => assert_eq!(
                pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap(),
                Some(root.clone())
            ),
            Some(ObjectPayloadReclaimCommand::Multipart(root)) => assert_eq!(
                pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap(),
                Some(root.clone())
            ),
            None => {
                assert!(pg
                    .get_object_segments_reclaim(
                        &old.subject.bucket,
                        &old.subject.key,
                        old.subject.published_generation()
                    )
                    .unwrap()
                    .is_none());
                assert!(pg
                    .get_multipart_reclaim(
                        &old.subject.bucket,
                        &old.subject.key,
                        old.subject.published_generation()
                    )
                    .unwrap()
                    .is_none());
                assert!(matches!(
                    pg.get_object_version(&old.subject.bucket, &old.subject.key, VersionId::Null)
                        .unwrap(),
                    crate::StoredObject::Live(_)
                ));
            }
        }
        match command.payload() {
            MetadataCommandPayload::DeleteObjectVersion(c) => assert!(matches!(
                pg.get_object_version(&c.bucket, &c.key, c.version_id),
                Err(crate::MetadataError::ObjectNotFound)
            )),
            MetadataCommandPayload::InsertDeleteMarker(c) => assert!(
                matches!(pg.get_object_version(&c.bucket, &c.key, c.version_id).unwrap(), crate::StoredObject::DeleteMarker(m) if m.last_modified == c.last_modified_millis && m.owner == c.owner)
            ),
            _ => unreachable!(),
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_contender_deletion_preserves_exact_reclaim_and_waiting_owner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for operation in [
            Operation::Current,
            Operation::SpecificNull,
            Operation::NullMarker,
            Operation::NumberedMarker,
        ] {
            for lost_reply in [false, true] {
                let (f, old) = setup(multipart);
                allocation::with_confirmed(&f, "installed", |section, window| {
                    let (waiting_owner, _, expected) =
                        allocation::inputs(&f, StagingTarget::StreamPut);
                    let waiting = window
                        .prepare_stream_put_embedded(section, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .into_reinspection();
                    let command = command(&f, &old, operation);
                    reservation::seed(&f, &waiting_owner, &command);
                    let proof = command
                        .payload()
                        .primary_bucket_write_reservation_proof()
                        .unwrap();
                    let reservations = reservation::reservations(&f, &command).1;
                    let retained: Vec<_> = reservations
                        .iter()
                        .filter(|r| !proof.matches_record(r))
                        .cloned()
                        .collect();
                    assert_eq!(retained.len(), 2);
                    let context = install_command(&f, &command);
                    let captured = waiting
                        .inspect_contender_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let after = if lost_reply {
                        let failure = captured
                            .test_finish_losing_release_reply(section)
                            .err()
                            .expect("lost release reply");
                        assert_eq!(
                            failure.test_reservation(),
                            TerminalReservationObservation::Unconfirmed
                        );
                        assert_handoff(&f, &old, &command);
                        let changes = reservation::reservations(&f, &command).0;
                        let after = failure
                            .retry_embedded(section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(reservation::reservations(&f, &command).0, changes);
                        after
                    } else {
                        captured
                            .finish_embedded(section)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    assert_handoff(&f, &old, &command);
                    assert_applied(&f, &context, &waiting_owner);
                    assert_eq!(reservation::reservations(&f, &command).1, retained);
                    let before = observe(&f);
                    let fresh = after
                        .reinspect_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(fresh.existing_etag(), None);
                    assert_eq!(observe(&f), before);
                });
            }
        }
    }
}

#[test]
fn staging_stream_put_contender_deletion_refuses_damaged_retirement_custody_after_release() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        for marker in [false, true] {
            for damage in ["root", "owner-reference"] {
                let (f, old) = setup(multipart);
                allocation::with_confirmed(&f, "installed", |section, window| {
                    let (waiting_owner, _, expected) =
                        allocation::inputs(&f, StagingTarget::StreamPut);
                    let waiting = window
                        .prepare_stream_put_embedded(section, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .into_reinspection();
                    let command = command(
                        &f,
                        &old,
                        if marker {
                            Operation::NullMarker
                        } else {
                            Operation::Current
                        },
                    );
                    reservation::seed(&f, &waiting_owner, &command);
                    install_command(&f, &command);
                    let failure = waiting
                        .inspect_contender_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(section, |stage, point| {
                            if (stage, point) == ("retirement", "before-delete") {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "pause before retirement",
                                });
                            }
                            Ok(())
                        })
                        .err()
                        .expect("stopped after release");
                    assert_eq!(
                        failure.test_reservation(),
                        TerminalReservationObservation::Released
                    );
                    assert_handoff(&f, &old, &command);
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    if damage == "root" {
                        pg.conn.execute_batch("DELETE FROM object_segments_reclaims; DELETE FROM multipart_reclaims").unwrap();
                    } else {
                        assert_ne!(old.subject.id.attempt, waiting_owner.subject.id.attempt);
                        assert_eq!(
                            pg.conn
                                .execute(
                                    "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                    [old.subject.id.attempt.as_str()]
                                )
                                .unwrap(),
                            1
                        );
                    }
                    drop(pg);
                    let before = (observe(&f), reservation::reservations(&f, &command));
                    let failure = failure
                        .retry_embedded(section)
                        .err()
                        .expect("damaged exact custody cannot retire");
                    assert_eq!(
                        failure.test_reservation(),
                        TerminalReservationObservation::Released
                    );
                    assert_eq!(
                        (observe(&f), reservation::reservations(&f, &command)),
                        before
                    );
                    drop(failure);
                    assert_eq!(
                        (observe(&f), reservation::reservations(&f, &command)),
                        before
                    );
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
                    let read = pg.command_build_snapshot().unwrap();
                    assert_eq!(append::load(&pg, &waiting_owner), waiting_owner);
                    read.finish().unwrap();
                });
            }
        }
    }
}
