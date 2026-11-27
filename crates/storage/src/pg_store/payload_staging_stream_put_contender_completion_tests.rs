// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only whole-MPU completion beside a waiting streamed PUT.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, ObjectPayloadReclaimCommand};
use crate::node_runtime::pg_store::TerminalReservationObservation;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

pub(super) fn stage_attempts(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    count: usize,
) -> Vec<StagingOwnerRecord> {
    let template = part_publication::seed_upload(f, waiting);
    stage_attempts_for(f, waiting, &template, count)
}

pub(in super::super::super) fn template(
    f: &Setup,
    waiting: &StagingOwnerRecord,
) -> StagingOwnerRecord {
    part_publication::seed_upload(f, waiting)
}

pub(in super::super::super) fn stage_attempts_for(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    template: &StagingOwnerRecord,
    count: usize,
) -> Vec<StagingOwnerRecord> {
    let mut owners = Vec::new();
    // Selected 3/11, omitted 7; active replacement 3, empty active 15,
    // and an already-closed 20. Every attempt has an independent generation.
    for (number, state, segments, attempt) in [
        (3, "published", count, "selected-3"),
        (7, "published", count, "omitted-7"),
        (11, "published", count, "selected-11"),
        (3, "active", count, "active-3"),
        (15, "active", 0, "active-15"),
        (20, "closed", count, "closed-20"),
    ] {
        let mut owner = template.clone();
        let StagingTarget::UploadPart { part_number, .. } = &mut owner.subject.target else {
            unreachable!()
        };
        *part_number = number;
        owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
        owner = object_publication::stage(f, owner, segments);
        if state == "published" {
            object_publication::apply_all(f, &context(&part_publication::command(f, &owner)));
        } else if state == "closed" {
            let id = next(f).id();
            let raw = {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(id.pg_id().get())
                    .unwrap();
                close::command(&pg, &owner)
            };
            object_publication::apply_all(
                f,
                &context(&MetadataCommandEnvelope::new(id, raw.payload().clone())),
            );
        }
        owners.push(object_publication::load(f, &owner));
    }
    for (index, owner) in owners.iter().enumerate() {
        assert_ne!(
            owner.subject.payload_generation,
            waiting.subject.payload_generation
        );
        for other in &owners[..index] {
            assert_ne!(
                owner.subject.payload_generation,
                other.subject.payload_generation
            );
        }
    }
    owners
}

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    count: usize,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> (Vec<StagingOwnerRecord>, MetadataCommandEnvelope) {
    let owners = stage_attempts(f, waiting, count);
    let command = command_for(f, &owners[0], stale);
    let commit = completion::payload(&command);
    assert_eq!(commit.stream_uploads.len(), 2);
    assert_eq!(commit.selected_streaming_segments.len(), count * 2);
    assert_eq!(commit.omitted_streaming_segments.len(), count);
    assert_eq!(commit.stream_upload_segments.len(), count);
    (owners, command)
}

pub(in super::super::super) fn command_for(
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
    let raw = completion::command(&pg, owner, VersionId::Null);
    let MetadataCommandPayload::CommitMultipartObject(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
    commit.stale_payload = stale.cloned().map(|mut root| {
        match &mut root {
            ObjectPayloadReclaimCommand::Segments(r) => r.created_at = commit.last_modified_millis,
            ObjectPayloadReclaimCommand::Multipart(r) => r.created_at = commit.last_modified_millis,
        }
        root
    });
    assert_eq!(
        commit
            .parts
            .iter()
            .map(|p| p.part_number)
            .collect::<Vec<_>>(),
        [3, 11]
    );
    assert_eq!(commit.omitted_parts.len(), 1);
    assert_eq!(commit.omitted_parts[0].part_number, 7);
    MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitMultipartObject(commit))
}

pub(in super::super::super) fn assert_complete(
    f: &Setup,
    command: &MetadataCommandEnvelope,
    owners: &[StagingOwnerRecord],
    old: Option<&StagingOwnerRecord>,
) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        completion::assert_complete(&pg, command, owners);
        if let Some(old) = old {
            let mut expected = old.clone();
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
            assert_eq!(append::load(&pg, old), expected);
            match completion::payload(command).stale_payload.as_ref().unwrap() {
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
fn staging_stream_put_contender_completion_preserves_all_owner_classes_and_reinspects_winner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for displaced in [None, Some(false), Some(true)] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            let previous = displaced.map(|multipart| {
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
                let (owners, command) = prepare(
                    &f,
                    &waiting_owner,
                    count,
                    previous.as_ref().map(|(_, root)| root),
                );
                reservation::seed(&f, &waiting_owner, &command);
                let proof = &completion::payload(&command).bucket_write_reservation;
                let retained: Vec<_> = reservation::reservations(&f, &command)
                    .1
                    .into_iter()
                    .filter(|r| !proof.matches_record(r))
                    .collect();
                assert_eq!(retained.len(), 2);
                let context = context(&command);
                assert_eq!(
                    context.terminal_slot_work(),
                    TerminalSlotWork::MultipartCompletion
                );
                install(&f, &context);
                let failure = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish_losing_release_reply(section)
                    .err()
                    .expect("lost completion release reply");
                assert_eq!(
                    failure.test_reservation(),
                    TerminalReservationObservation::Unconfirmed
                );
                assert_complete(&f, &command, &owners, previous.as_ref().map(|(old, _)| old));
                let changes = reservation::reservations(&f, &command).0;
                let after = failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(reservation::reservations(&f, &command), (changes, retained));
                assert_applied(&f, &context, &waiting_owner);
                let fresh = after
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let completed = completion::payload(&command);
                assert_eq!(
                    fresh.existing_etag(),
                    Some(completed.object.etag.format().as_str())
                );
                let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                let input = input(fresh.test_snapshot(), &committed);
                let prepared = fresh
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let put = prepared.test_command();
                let Some(ObjectPayloadReclaimCommand::Multipart(root)) =
                    &object::payload(&put).stale_payload
                else {
                    panic!("waiting PUT must displace completed MPU")
                };
                assert_eq!(
                    *root,
                    crate::types::MultipartReclaimRecord::from_object_parts(
                        &completed.object.bucket,
                        &completed.object.key,
                        completed.object.generation_id,
                        root.created_at,
                        &completed.parts,
                        &completed.selected_streaming_segments
                    )
                );
                assert_complete(&f, &command, &owners, previous.as_ref().map(|(old, _)| old));
            });
        }
    }
}

#[test]
fn staging_stream_put_contender_completion_retirement_requires_every_retained_owner_class() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["selected", "omitted", "active", "displaced"] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        let (old, segment) = overwrite::predecessor(false);
        let root = overwrite::seed(&f, &old, &segment);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owners, command) = prepare(&f, &waiting_owner, 1, Some(&root));
            reservation::seed(&f, &waiting_owner, &command);
            let context = context(&command);
            install(&f, &context);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish(section, |stage, point| {
                    if (stage, point) == ("retirement", "before-delete") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "completion before retirement",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("stop after completion proof release");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            assert_complete(&f, &command, &owners, Some(&old));
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            let changed = match damage {
                "selected" => pg
                    .conn
                    .execute(
                        "DELETE FROM payload_staging_references WHERE attempt = ?1",
                        [owners[0].subject.id.attempt.as_str()],
                    )
                    .unwrap(),
                "omitted" | "active" => {
                    let owner = &owners[if damage == "omitted" { 1 } else { 3 }];
                    pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", [owner.subject.id.attempt.as_str()]).unwrap()
                }
                "displaced" => pg
                    .conn
                    .execute(
                        "DELETE FROM object_segments_reclaims WHERE bucket = ?1 AND key = ?2",
                        rusqlite::params![old.subject.bucket, old.subject.key],
                    )
                    .unwrap(),
                _ => unreachable!(),
            };
            assert_eq!(changed, 1);
            drop(pg);
            let before = (observe(&f), reservation::reservations(&f, &command));
            let failure = failure
                .retry_embedded(section)
                .err()
                .expect("missing completion custody");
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
