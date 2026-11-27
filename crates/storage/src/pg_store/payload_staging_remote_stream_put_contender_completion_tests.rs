// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only whole-MPU completion beside a waiting remote streamed PUT.
//! This proves retained custody, not physical cleanup or ciphertext readback.
use super::super::super::super::stream_put_terminal::{evidence, input};
use super::object_publication::{apply_all, load, stage_attempt, with_prepared_scene};
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;
use crate::VersionId;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

pub(super) fn stage_attempts(f: &mut Mixed, count: usize) -> Vec<StagingOwnerRecord> {
    // Complete fixture setup before opening the primary session. Rebuild the
    // waiting stream's next append as the final handoff command afterward, so
    // confirmation still comes from a real publication/retirement chain.
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
    let template = part_publication::seed_upload(f);
    let owners = stage_owner_set(f, &template, count);
    for (index, owner) in owners.iter().enumerate() {
        assert_eq!(owner.subject.bucket, waiting.subject.bucket);
        assert_eq!(owner.subject.key, waiting.subject.key);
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
    object_publication::prepare_next_waiting_append(f, &waiting);
    owners
}

pub(in super::super::super) fn stage_owner_set(
    f: &Mixed,
    template: &StagingOwnerRecord,
    count: usize,
) -> Vec<StagingOwnerRecord> {
    let mut owners = Vec::new();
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
        owner = stage_attempt(f, owner, segments);
        if state == "published" {
            apply_all(f, &context(&part_publication::command(f, &owner)));
        } else if state == "closed" {
            let node = f.node(NodeId::new(4));
            let command = {
                let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
                let raw = close::command(&pg, &owner);
                MetadataCommandEnvelope::new(id, raw.payload().clone())
            };
            apply_all(f, &context(&command));
        }
        owners.push(load(f, &owner));
    }
    owners
}

fn prepare(
    f: &Mixed,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
    count: usize,
    owners: &[StagingOwnerRecord],
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let command = {
        let pg = node.get_pg(owners[0].subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = completion::command(&pg, &owners[0], VersionId::Null);
        let MetadataCommandPayload::CommitMultipartObject(mut commit) = raw.payload().clone()
        else {
            unreachable!()
        };
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        commit.stale_payload = waiting.stale_payload.clone().map(|mut root| {
            match &mut root {
                ObjectPayloadReclaimCommand::Segments(r) => {
                    r.created_at = commit.last_modified_millis
                }
                ObjectPayloadReclaimCommand::Multipart(r) => {
                    r.created_at = commit.last_modified_millis
                }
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
        assert_eq!(commit.stream_uploads.len(), 2);
        assert_eq!(commit.selected_streaming_segments.len(), count * 2);
        assert_eq!(commit.omitted_streaming_segments.len(), count);
        assert_eq!(commit.stream_upload_segments.len(), count);
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitMultipartObject(commit))
    };
    let context = context(&command);
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartCompletion
    );
    complete_pending::install(
        &mut self::context(&command).into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let proof = &completion::payload(&command).bucket_write_reservation;
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, command.id().pg_id().get());
    let pg = node.get_pg(bucket_pg).unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        proof,
        waiting.session.bucket_write_reservation.as_ref(),
    );
    pg.refresh_metadata_command_state_digest().unwrap();
    (command, context)
}

pub(in super::super::super) fn assert_complete(
    f: &Mixed,
    command: &MetadataCommandEnvelope,
    owners: &[StagingOwnerRecord],
    old: Option<&StagingOwnerRecord>,
) {
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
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
fn staging_remote_stream_put_contender_completion_preserves_all_owner_classes_and_reinspects_winner(
) {
    for tls in [false, true] {
        for count in [0, 2] {
            for displaced in [None, Some(false), Some(true)] {
                with_prepared_scene(
                    tls,
                    displaced,
                    |f| stage_attempts(f, count),
                    |f, client, session, window, expected, old, owners| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let waiting_owners = deletion::waiting_owners(f);
                        let (command, context) = prepare(f, &waiting, count, &owners);
                        let retained = part_publication::retained_reservations(f, &command);
                        let shadows = f.shadows();
                        let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                        let after = snapshot
                            .into_reinspection()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| {
                                panic!(
                                    "tls={tls}, count={count}, displaced={displaced:?}: {}",
                                    object_publication::diagnostic(e.error())
                                )
                            })
                            .finish_remote(
                                client,
                                session,
                                &[&f.remote(NodeId::new(0)).unwrap().client],
                            )
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_complete(f, &command, &owners, old.as_ref());
                        assert_settled(f, &context, &waiting);
                        assert_eq!(deletion::waiting_owners(f), waiting_owners);
                        assert_eq!(creation::reservations(f, &command), retained);
                        assert_eq!(
                            *events.lock().unwrap(),
                            vec![
                                (NodeId::new(4), PUBLISH),
                                (NodeId::new(0), APPLY),
                                (NodeId::new(4), APPLY),
                                (NodeId::new(4), RELEASE),
                                (NodeId::new(4), RETIRE)
                            ]
                        );
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let completed = completion::payload(&command);
                        assert_eq!(
                            fresh.existing_etag(),
                            Some(completed.object.etag.format().as_str())
                        );
                        assert_eq!(fresh.test_snapshot().session, waiting.session);
                        assert_eq!(fresh.test_snapshot().generation_id, waiting.generation_id);
                        assert_eq!(
                            fresh.test_snapshot().staging_segments,
                            waiting.staging_segments
                        );
                        assert_eq!(fresh.encryption_subject().canonical_bytes(), subject);
                        assert!(fresh
                            .encryption_subject()
                            .matches_encryption(&waiting.session.encryption));
                        let refreshed = fresh.test_reinspection_evidence();
                        assert_eq!(
                            refreshed.0.applied_log_index,
                            context.id().log_index().get()
                        );
                        assert_eq!(
                            (&refreshed.1, refreshed.2, refreshed.3),
                            (&bounds.1, bounds.2, bounds.3)
                        );
                        let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                        let commit = input(fresh.test_snapshot(), &committed);
                        let prepared = fresh
                            .prepare_terminal_remote(client, session, &commit, &committed)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = prepared.test_command();
                        let Some(ObjectPayloadReclaimCommand::Multipart(root)) =
                            &object::payload(&next).stale_payload
                        else {
                            panic!("completed MPU reclaim")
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
                        assert_complete(f, &command, &owners, old.as_ref());
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_completion_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_prepared_scene(
                tls,
                Some(true),
                |f| stage_attempts(f, 1),
                |f, client, session, window, expected, old, owners| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let waiting_owners = deletion::waiting_owners(f);
                    let (command, context) = prepare(f, &waiting, 1, &owners);
                    let before = creation::reservations(f, &command);
                    let retained = part_publication::retained_reservations(f, &command);
                    let point = (NodeId::new(point.0), point.1);
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some(point), &enabled);
                    let shadows = f.shadows();
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let failure = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost confirmation");
                    let observed = failure.test_remote_observations(point.0);
                    if point.1 == APPLY {
                        assert_eq!(observed.2, Applied::Unconfirmed);
                        assert_eq!(creation::reservations(f, &command), before);
                        let applied: Vec<_> = (0..5)
                            .filter(|n| {
                                f.node(NodeId::new(*n))
                                    .get_pg(context.id().pg_id().get())
                                    .unwrap()
                                    .metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index
                                    == context.id().log_index().get()
                            })
                            .collect();
                        assert_eq!(
                            applied,
                            if point.0 == NodeId::new(0) {
                                vec![0]
                            } else {
                                vec![0, 4]
                            }
                        );
                    } else {
                        assert_complete(f, &command, &owners, old.as_ref());
                        assert_eq!(creation::reservations(f, &command), retained);
                        assert_eq!(
                            observed.3,
                            Some(if point.1 == RELEASE {
                                Reservation::Unconfirmed
                            } else {
                                Reservation::Released
                            })
                        );
                        assert_eq!(
                            observed.4,
                            Some(if point.1 == RELEASE {
                                Retirement::NoAttemptObserved
                            } else {
                                Retirement::Unconfirmed
                            })
                        );
                    }
                    assert_eq!(deletion::waiting_owners(f), waiting_owners);
                    let unchanged = (f.observe(), events.lock().unwrap().clone());
                    let failure = crate::clock::with_time_override(bounds.3, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("original cutoff");
                    assert_eq!(failure.test_remote_observations(point.0), observed);
                    assert_eq!(failure.test_remote_evidence(), bounds);
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), unchanged);
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_complete(f, &command, &owners, old.as_ref());
                    assert_settled(f, &context, &waiting);
                    assert_eq!(creation::reservations(f, &command), retained);
                    assert_eq!(deletion::waiting_owners(f), waiting_owners);
                    let mut sequence = Vec::new();
                    for event in [
                        (NodeId::new(4), PUBLISH),
                        (NodeId::new(0), APPLY),
                        (NodeId::new(4), APPLY),
                        (NodeId::new(4), RELEASE),
                        (NodeId::new(4), RETIRE),
                    ] {
                        sequence.push(event);
                        if event == point {
                            sequence.push(event);
                        }
                    }
                    assert_eq!(*events.lock().unwrap(), sequence);
                    let fresh = after
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        fresh.existing_etag(),
                        Some(completion::payload(&command).object.etag.format().as_str())
                    );
                    assert_eq!(fresh.test_snapshot().session, waiting.session);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_completion_retirement_requires_every_retained_owner_class() {
    for tls in [false, true] {
        for damage in [
            "selected",
            "omitted",
            "active",
            "empty-active",
            "displaced-standard",
            "displaced-multipart",
        ] {
            with_prepared_scene(
                tls,
                Some(damage == "displaced-multipart"),
                |f| stage_attempts(f, 1),
                |f, client, session, window, expected, old, owners| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let waiting_owners = deletion::waiting_owners(f);
                    let (command, context) = prepare(f, &waiting, 1, &owners);
                    let retained = part_publication::retained_reservations(f, &command);
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let failure = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost release confirmation");
                    assert_complete(f, &command, &owners, old.as_ref());
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    let changed = match damage {
                    "selected" => pg.conn.execute("DELETE FROM payload_staging_references WHERE attempt = ?1", [owners[0].subject.id.attempt.as_str()]).unwrap(),
                    "omitted" | "active" | "empty-active" => {
                        let index = match damage { "omitted" => 1, "active" => 3, _ => 4 };
                        pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", [owners[index].subject.id.attempt.as_str()]).unwrap()
                    }
                    "displaced-standard" => pg.conn.execute("DELETE FROM object_segments_reclaims WHERE bucket = ?1 AND key = ?2", rusqlite::params![waiting.session.bucket, waiting.session.key]).unwrap(),
                    "displaced-multipart" => pg.conn.execute("DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2", rusqlite::params![waiting.session.bucket, waiting.session.key]).unwrap(),
                    _ => unreachable!(),
                };
                    assert_eq!(changed, 1);
                    drop(pg);
                    enabled.store(false, Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("missing completion custody");
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .starts_with("stream contender retirement:"),
                        "{}",
                        failure.error()
                    );
                    let observed = failure.test_remote_observations(NodeId::new(4));
                    assert_eq!(observed.3, Some(Reservation::Released));
                    assert_eq!(observed.4, Some(Retirement::Unconfirmed));
                    assert_eq!(creation::reservations(f, &command), retained);
                    assert_eq!(deletion::waiting_owners(f), waiting_owners);
                    let before = (f.observe(), events.lock().unwrap().clone());
                    drop(failure);
                    assert_eq!(
                        (f.observe(), events.lock().unwrap().clone()),
                        before,
                        "no hidden Drop retry"
                    );
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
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
                },
            );
        }
    }
}
