// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only first/replacement part custody. No payload readback claim.
use super::super::super::super::stream_put_terminal::{evidence, input};
use super::object_publication::{apply_all, load, stage_attempt, with_scene};
use super::*;
use crate::metadata_command::CommitStreamPartCommand;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

pub(super) fn seed_upload(f: &Mixed) -> StagingOwnerRecord {
    let upload = draft(f, true);
    apply_all(f, &upload);
    let mut owner = fresh_capture::template(StagingTarget::StreamPut);
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let upload = pg
        .get_multipart_upload(&crate::tests::multipart_upload_id("remote-contender"))
        .unwrap();
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    let StagingTarget::UploadPart { part_number, .. } = multipart_target() else {
        unreachable!()
    };
    owner.subject.target = StagingTarget::UploadPart {
        upload_id: upload.upload_id,
        upload_generation: upload.object_generation_id,
        part_number,
    };
    owner
}

fn stage(
    f: &Mixed,
    template: &StagingOwnerRecord,
    count: usize,
    attempt: &str,
) -> StagingOwnerRecord {
    let mut owner = template.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
    stage_attempt(f, owner, count)
}

pub(in super::super::super) fn command(
    f: &Mixed,
    owner: &StagingOwnerRecord,
) -> MetadataCommandEnvelope {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let raw = part::command(&pg, owner);
    let MetadataCommandPayload::CommitStreamPart(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    // The component fixture uses epoch 6; use this admitted cohort's epoch.
    commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
    if commit.segments.is_empty() {
        commit.part.placement_cluster_epoch = id.cluster_epoch();
    }
    MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitStreamPart(commit))
}

fn payload(command: &MetadataCommandEnvelope) -> &CommitStreamPartCommand {
    let MetadataCommandPayload::CommitStreamPart(part) = command.payload() else {
        unreachable!()
    };
    part
}

fn prepare(
    f: &Mixed,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
    old_count: Option<usize>,
    count: usize,
) -> (
    StagingOwnerRecord,
    Option<StagingOwnerRecord>,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let template = seed_upload(f);
    let old = old_count.map(|count| {
        let old = stage(f, &template, count, "previous-part");
        apply_all(f, &context(&command(f, &old)));
        load(f, &old)
    });
    let owner = stage(f, &template, count, "winner-part");
    assert_eq!(owner.subject.bucket, waiting.session.bucket);
    assert_eq!(owner.subject.key, waiting.session.key);
    assert_ne!(owner.subject.payload_generation, waiting.generation_id);
    let command = command(f, &owner);
    assert_eq!(payload(&command).segments.len(), count);
    assert_eq!(
        payload(&command).displaced_segments.len(),
        old_count.unwrap_or(0)
    );
    assert_eq!(
        payload(&command).existing_part.as_ref().map(|p| p.part_vid),
        old.as_ref().map(|o| o.subject.payload_generation)
    );
    if let Some(old) = &old {
        assert_ne!(
            owner.subject.payload_generation,
            old.subject.payload_generation
        );
    }
    let context = context(&command);
    assert_eq!(
        context.terminal_slot_work(),
        if old.is_some() {
            TerminalSlotWork::PartReplacementPublication
        } else {
            TerminalSlotWork::FirstPartPublication
        }
    );
    let node = f.node(NodeId::new(4));
    complete_pending::install(
        &mut self::context(&command).into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let proof = &payload(&command).bucket_write_reservation;
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, command.id().pg_id().get());
    let pg = node.get_pg(bucket_pg).unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        proof,
        waiting.session.bucket_write_reservation.as_ref(),
    );
    pg.refresh_metadata_command_state_digest().unwrap();
    (owner, old, command, context)
}

pub(in super::super::super) fn assert_publication(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        part::assert_part(&pg, command);
        assert_eq!(
            pg.get_multipart_upload(&payload(command).upload.upload_id)
                .unwrap(),
            payload(command).upload
        );
        assert_eq!(
            payload(command).upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        assert_eq!(
            append::load(&pg, owner),
            part::expected_publication(owner, command)
        );
        if let Some(old) = old {
            let mut retired = old.clone();
            retired.lifecycle =
                StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            retired.references.clear();
            assert_eq!(
                append::load(&pg, old),
                retired,
                "all displaced windows/resources survive, including empty parts"
            );
        }
        assert!(matches!(
            pg.get_stream_upload(&owner.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(matches!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        read.finish().unwrap();
    }
}

pub(super) fn retained_reservations(
    f: &Mixed,
    command: &MetadataCommandEnvelope,
) -> Vec<crate::BucketWriteReservationRecord> {
    let before = creation::reservations(f, command);
    assert_eq!(before.len(), 3);
    let retained: Vec<_> = before
        .into_iter()
        .filter(|r| {
            !command
                .payload()
                .primary_bucket_write_reservation_proof()
                .unwrap()
                .matches_record(r)
        })
        .collect();
    assert_eq!(retained.len(), 2);
    retained
}

#[test]
fn staging_remote_stream_put_contender_part_retains_selected_displaced_and_waiting_owners() {
    for tls in [false, true] {
        for (old_count, count) in [
            (None, 0),
            (None, 2),
            (Some(0), 2),
            (Some(2), 0),
            (Some(2), 2),
        ] {
            with_scene(
                tls,
                Some(false),
                |f, client, session, window, expected, current| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                    let owners = deletion::waiting_owners(f);
                    let (owner, old, command, context) = prepare(f, &waiting, old_count, count);
                    let retained = retained_reservations(f, &command);
                    let shadows = f.shadows();
                    let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                    let after = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(
                            client,
                            session,
                            &[&f.remote(NodeId::new(0)).unwrap().client],
                        )
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_publication(f, &owner, &command, old.as_ref());
                    assert_settled(f, &context, &waiting);
                    assert_eq!(deletion::waiting_owners(f), owners);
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
                    assert_eq!(
                        fresh.test_snapshot(),
                        &waiting,
                        "part publication must not replace the current object or waiting stream"
                    );
                    assert_eq!(fresh.encryption_subject().canonical_bytes(), subject);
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
                    let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
                        &object::payload(&next).stale_payload
                    else {
                        panic!("original object reclaim")
                    };
                    assert_eq!(
                        root.generation_id,
                        current.unwrap().subject.payload_generation
                    );
                    assert_publication(f, &owner, &command, old.as_ref());
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_part_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for old_count in [None, Some(2)] {
            for point in [(0, APPLY), (4, RELEASE), (4, RETIRE)] {
                with_scene(tls, None, |f, client, session, window, expected, _| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let owners = deletion::waiting_owners(f);
                    let (owner, old, command, context) = prepare(f, &waiting, old_count, 1);
                    let before = creation::reservations(f, &command);
                    let retained = retained_reservations(f, &command);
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
                        assert_eq!(applied, vec![0]);
                    } else {
                        assert_publication(f, &owner, &command, old.as_ref());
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
                    assert_eq!(deletion::waiting_owners(f), owners);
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
                    assert_publication(f, &owner, &command, old.as_ref());
                    assert_settled(f, &context, &waiting);
                    assert_eq!(creation::reservations(f, &command), retained);
                    assert_eq!(deletion::waiting_owners(f), owners);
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
                    assert_eq!(fresh.test_snapshot(), &waiting);
                    assert_eq!(f.shadows(), shadows);
                });
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_part_rejects_missing_selected_or_displaced_custody() {
    for tls in [false, true] {
        for damage in ["selected", "empty-displaced", "displaced"] {
            with_scene(tls, None, |f, client, session, window, expected, _| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = snapshot.test_snapshot().clone();
                let owners = deletion::waiting_owners(f);
                let (owner, old, command, context) = prepare(
                    f,
                    &waiting,
                    Some(usize::from(damage != "empty-displaced")),
                    1,
                );
                let retained = retained_reservations(f, &command);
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
                assert_publication(f, &owner, &command, old.as_ref());
                let node = f.node(NodeId::new(4));
                let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                let (sql, attempt) = if damage == "selected" {
                    (
                        "DELETE FROM payload_staging_references WHERE attempt = ?1",
                        &owner.subject.id.attempt,
                    )
                } else {
                    ("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", &old.as_ref().unwrap().subject.id.attempt)
                };
                assert_eq!(pg.conn.execute(sql, [attempt.as_str()]).unwrap(), 1);
                drop(pg);
                enabled.store(false, Ordering::SeqCst);
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("custody missing");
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
                assert_eq!(deletion::waiting_owners(f), owners);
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
            });
        }
    }
}
