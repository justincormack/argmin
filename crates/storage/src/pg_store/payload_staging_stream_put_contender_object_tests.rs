// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only competing publication, not payload encryption/readback evidence.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, ObjectPayloadReclaimCommand};
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::payload_staging::capture::StagingCapture;
use crate::node_runtime::pg_store::TerminalReservationObservation;
use crate::types::AdmittedRouteEffectFence;

pub(super) fn apply_all(f: &Setup, context: &ContextualCommand) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(context.id().pg_id().get())
            .unwrap();
        apply(&pg, context);
    }
}

pub(super) fn load(f: &Setup, template: &StagingOwnerRecord) -> StagingOwnerRecord {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(template.subject.object_pg.get())
        .unwrap();
    let read = pg.command_build_snapshot().unwrap();
    let owner = append::load(&pg, template);
    read.finish().unwrap();
    owner
}

// Establish an independent attempt using real complete introduction/append
// application before installing the contender. No physical writes are seeded.
pub(super) fn competitor(f: &Setup, target: StagingTarget, count: usize) -> StagingOwnerRecord {
    let mut owner = fresh_capture::template(target);
    owner.subject.id.attempt = crate::tests::stream_session_id("competing-object");
    stage(f, owner, count)
}

// The caller establishes any enclosing MPU first. The waiting stream and
// independent contenders all use this exact same object subject/PG.
pub(in super::super::super) fn stage(
    f: &Setup,
    mut owner: StagingOwnerRecord,
    count: usize,
) -> StagingOwnerRecord {
    let (_, context) = prepare_introduction(f, &mut owner);
    apply_all(f, &context);
    owner = load(f, &owner);
    if owner.subject.target != StagingTarget::DirectPut {
        for _ in 0..count {
            let context = {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(owner.subject.object_pg.get())
                    .unwrap();
                fresh_append_capture::prepare(&pg, &owner);
                ContextualCommand::from_described(candidate::capture(
                    &pg,
                    &owner,
                    append::command(&owner),
                    true,
                ))
            };
            apply_all(f, &context);
            owner = load(f, &owner);
        }
    }
    owner
}

pub(super) fn prepare_introduction(
    f: &Setup,
    owner: &mut StagingOwnerRecord,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    owner.subject.id.introduction = next(f).id();
    {
        let pg = f
            .map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        owner.subject.payload_generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
        let raw = introduction::command(owner);
        let mut payload = raw.payload().clone();
        let mut creation = proof(&owner.subject, owner.subject.creation_operation());
        creation
            .reservation_id
            .push_str(owner.subject.id.attempt.as_str());
        creation
            .owner_token
            .push_str(owner.subject.id.attempt.as_str());
        if let MetadataCommandPayload::CreateStreamUpload(create) = &mut payload {
            create.bucket_write_reservation = creation.clone();
        }
        let command = MetadataCommandEnvelope::new(raw.id(), payload);
        let config = capture::config(owner);
        let read = pg.command_build_snapshot().unwrap();
        let described = StagingCapture {
            topology: &topology(),
            placement: PayloadPlacementInput::from_server_config(&config),
            effect_fence: AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
        }
        .introduction_candidate(&pg, config.node_id, command.clone(), &creation)
        .unwrap();
        read.finish().unwrap();
        (command, ContextualCommand::from_described(described))
    }
}

pub(in super::super::super) fn command(
    f: &Setup,
    owner: &StagingOwnerRecord,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> MetadataCommandEnvelope {
    let id = next(f).id();
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(id.pg_id().get())
        .unwrap();
    let raw = object::command(&pg, owner, VersionId::Null);
    let MetadataCommandPayload::CommitDirectPutObject(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    commit.stale_payload = stale.cloned().map(|mut root| {
        match &mut root {
            ObjectPayloadReclaimCommand::Segments(r) => r.created_at = commit.last_modified_millis,
            ObjectPayloadReclaimCommand::Multipart(r) => r.created_at = commit.last_modified_millis,
        }
        root
    });
    MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitDirectPutObject(commit))
}

pub(in super::super::super) fn assert_winner(
    f: &Setup,
    contender: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    let commit = object::payload(command);
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, contender),
            object::expected(contender, command)
        );
        assert!(
            matches!(pg.get_object_version(&commit.object.bucket, &commit.object.key, VersionId::Null).unwrap(), crate::StoredObject::Live(o) if o.generation_id == contender.subject.payload_generation && o.etag == commit.object.etag && o.encryption == commit.object.encryption && o.size == commit.object.size)
        );
        assert_eq!(
            pg.get_object_segments(&commit.object.bucket, &commit.object.key, VersionId::Null)
                .unwrap(),
            commit.segments
        );
        if let Some(old) = old {
            let mut retained = old.clone();
            retained.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
            for reference in &mut retained.references {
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
            assert_eq!(append::load(&pg, old), retained);
            match commit.stale_payload.as_ref().unwrap() {
                ObjectPayloadReclaimCommand::Segments(root) => assert_eq!(
                    pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                        .unwrap(),
                    Some(root.clone())
                ),
                ObjectPayloadReclaimCommand::Multipart(root) => assert_eq!(
                    pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                        .unwrap(),
                    Some(root.clone())
                ),
            }
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_contender_object_publication_reinspects_winner_without_losing_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, count) in [
        (StagingTarget::DirectPut, 1),
        (StagingTarget::StreamPut, 0),
        (StagingTarget::StreamPut, 2),
    ] {
        for overwrite_kind in [None, Some(false), Some(true)] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            let previous = overwrite_kind.map(|multipart| {
                let (old, segment) = overwrite::predecessor(multipart);
                let root = overwrite::seed(&f, &old, &segment);
                (old, root)
            });
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let winner = competitor(&f, target.clone(), count);
                assert_ne!(winner.subject.id.attempt, waiting_owner.subject.id.attempt);
                assert_ne!(
                    winner.subject.payload_generation,
                    waiting_owner.subject.payload_generation
                );
                assert_eq!(winner.subject.key, waiting_owner.subject.key);
                let command = command(&f, &winner, previous.as_ref().map(|(_, root)| root));
                reservation::seed(&f, &waiting_owner, &command);
                let proof = command
                    .payload()
                    .primary_bucket_write_reservation_proof()
                    .unwrap();
                let retained: Vec<_> = reservation::reservations(&f, &command)
                    .1
                    .into_iter()
                    .filter(|r| !proof.matches_record(r))
                    .collect();
                assert_eq!(retained.len(), 2);
                let context =
                    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
                        .unwrap();
                assert_eq!(
                    context.terminal_slot_work(),
                    if target == StagingTarget::DirectPut {
                        TerminalSlotWork::DirectPutPublication
                    } else {
                        TerminalSlotWork::StreamPutPublication
                    }
                );
                install(&f, &context);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let failure = captured
                    .test_finish_losing_release_reply(section)
                    .err()
                    .expect("release reply lost");
                assert_eq!(
                    failure.test_reservation(),
                    TerminalReservationObservation::Unconfirmed
                );
                assert_winner(&f, &winner, &command, previous.as_ref().map(|(old, _)| old));
                let bucket_changes = reservation::reservations(&f, &command).0;
                let after = failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(
                    reservation::reservations(&f, &command),
                    (bucket_changes, retained)
                );
                assert_applied(&f, &context, &waiting_owner);
                let fresh = after
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(
                    fresh.existing_etag(),
                    Some(object::payload(&command).object.etag.format().as_str())
                );
                let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                let input = input(fresh.test_snapshot(), &committed);
                let prepared = fresh
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let next = prepared.test_command();
                let Some(ObjectPayloadReclaimCommand::Segments(root)) =
                    &object::payload(&next).stale_payload
                else {
                    panic!("winner must be the next displaced standard object")
                };
                assert_eq!(root.generation_id, winner.subject.payload_generation);
                assert_winner(&f, &winner, &command, previous.as_ref().map(|(old, _)| old));
            });
        }
    }
}

#[test]
fn staging_stream_put_contender_object_publication_requires_selected_and_displaced_retirement_custody(
) {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
        for damage in ["selected", "displaced"] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            let (old, segment) = overwrite::predecessor(true);
            let root = overwrite::seed(&f, &old, &segment);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let winner = competitor(&f, target.clone(), 1);
                let command = command(&f, &winner, Some(&root));
                reservation::seed(&f, &waiting_owner, &command);
                let context =
                    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
                        .unwrap();
                install(&f, &context);
                let failure = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(section, |stage, point| {
                        if (stage, point) == ("retirement", "before-delete") {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "before retirement",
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
                assert_winner(&f, &winner, &command, Some(&old));
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                if damage == "selected" {
                    assert_eq!(
                        pg.conn
                            .execute(
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                [winner.subject.id.attempt.as_str()]
                            )
                            .unwrap(),
                        1
                    );
                } else {
                    assert_eq!(
                        pg.conn
                            .execute(
                                "DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2",
                                rusqlite::params![old.subject.bucket, old.subject.key]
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
                    .expect("exact custody required after release");
                assert_eq!(
                    failure.test_reservation(),
                    TerminalReservationObservation::Released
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
