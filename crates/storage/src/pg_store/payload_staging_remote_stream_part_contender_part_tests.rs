// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only first/replacement part publication beside an exclusive finalizer.
//! Physical deletion and payload readback are deliberately not claimed here.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
    object_publication::{apply_all, load, stage_attempt},
    part_publication::{assert_publication, command},
};
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

fn stage(f: &Mixed, template: &StagingOwnerRecord, count: usize, name: &str) -> StagingOwnerRecord {
    let mut owner = template.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id(name);
    stage_attempt(f, owner, count)
}

fn install(f: &Mixed, command: &MetadataCommandEnvelope, acquire: bool) -> ContextualCommand {
    let context = context(command);
    let node = f.node(NodeId::new(4));
    complete_pending::install(
        &mut self::context(command).into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    if acquire {
        let proof = &part::payload(command).bucket_write_reservation;
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        assert_ne!(pg.pg_id(), command.id().pg_id().get());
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
    }
    context
}

fn prepare(
    f: &Mixed,
    waiting: &StagingOwnerRecord,
    same_part: bool,
    old_count: Option<usize>,
    count: usize,
) -> (
    StagingOwnerRecord,
    Option<StagingOwnerRecord>,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let mut template = waiting.clone();
    if !same_part {
        let StagingTarget::UploadPart { part_number, .. } = &mut template.subject.target else {
            unreachable!()
        };
        *part_number += 1;
    }
    let old = old_count.map(|n| {
        let old = stage(f, &template, n, "previous-part");
        apply_all(f, &context(&command(f, &old)));
        load(f, &old)
    });
    let winner = stage(f, &template, count, "winning-part");
    assert_eq!(
        (
            &winner.subject.bucket,
            &winner.subject.key,
            winner.subject.object_pg
        ),
        (
            &waiting.subject.bucket,
            &waiting.subject.key,
            waiting.subject.object_pg
        )
    );
    assert_ne!(winner.subject.id.attempt, waiting.subject.id.attempt);
    assert_ne!(
        winner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    let command = command(f, &winner);
    assert_eq!(
        part::payload(&command).upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    assert_eq!(part::payload(&command).segments.len(), count);
    assert_eq!(
        part::payload(&command).displaced_segments.len(),
        old_count.unwrap_or(0)
    );
    assert_eq!(
        part::payload(&command)
            .existing_part
            .as_ref()
            .map(|p| p.part_vid),
        old.as_ref().map(|o| o.subject.payload_generation)
    );
    let context = install(f, &command, true);
    assert_eq!(
        context.terminal_slot_work(),
        if old.is_some() {
            TerminalSlotWork::PartReplacementPublication
        } else {
            TerminalSlotWork::FirstPartPublication
        }
    );
    (winner, old, command, context)
}

fn success_matrix(tls: bool) {
    for same_part in [false, true] {
        for (old_count, count) in [
            (None, 0),
            (None, 2),
            (Some(0), 2),
            (Some(2), 0),
            (Some(2), 2),
        ] {
            with_submission!(
                tls,
                true,
                if old_count.is_some() {
                    "uncertain"
                } else {
                    "inspected"
                },
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    let (winner, old, command, context) =
                        prepare(f, &waiting[0].0, same_part, old_count, count);
                    assert_eq!(creation::reservations(f).len(), held.len() + 1);
                    let shadows = f.shadows();
                    let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let after = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_publication(f, &winner, &command, old.as_ref());
                    assert_settled(f, &context, false);
                    assert_eq!(retained(f), waiting);
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(*events.lock().unwrap(), expected_events(true));
                    let ready = after
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        ready.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    let snapshot = ready.test_snapshot().clone();
                    let rebuilt = ready
                        .bind_remote_terminal(
                            &super::super::super::reinspection::input(&snapshot),
                            Some(&crate::ChecksumBytes::new([8; 8]).unwrap()),
                        )
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = rebuilt.test_command();
                    let next_part = part::payload(&next);
                    let mut expected = part::payload(&original).clone();
                    assert!(next_part.part.last_modified >= expected.part.last_modified);
                    expected.part.last_modified = next_part.part.last_modified;
                    if same_part {
                        expected.existing_part = Some(part::payload(&command).part.clone());
                        expected.displaced_segments = part::payload(&command).segments.clone();
                        expected.part.generation = part::payload(&command).part.generation + 1;
                    }
                    assert_eq!(next_part, &expected);
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(rebuilt.test_binding_state(), bounds);
                    assert_publication(f, &winner, &command, old.as_ref());
                    assert_eq!(retained(f), waiting);
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(f.shadows(), shadows);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_part_unix_reinspects_winner_and_retains_all_owners() {
    success_matrix(false);
}

#[test]
fn staging_remote_stream_part_contender_part_tls_reinspects_winner_and_retains_all_owners() {
    success_matrix(true);
}

#[test]
fn staging_remote_stream_part_contender_part_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for old_count in [None, Some(2)] {
            for point in [
                (NodeId::new(0), APPLY),
                (NodeId::new(4), RELEASE),
                (NodeId::new(4), RETIRE),
            ] {
                with_submission!(
                    tls,
                    true,
                    "uncertain",
                    false,
                    |f, client, session, submission| {
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let waiting = retained(f);
                        let held = creation::reservations(f);
                        let (winner, old, command, context) =
                            prepare(f, &waiting[0].0, true, old_count, 1);
                        let before_release = creation::reservations(f);
                        let enabled = Arc::new(AtomicBool::new(true));
                        let events = observe(f, Some(point), &enabled);
                        let shadows = f.shadows();
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let failure = submission
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .finish_remote(client, session, &replicas)
                            .err()
                            .expect("lost confirmation");
                        let observed = failure.test_remote_observations(point.0);
                        if point.1 == APPLY {
                            assert_eq!(observed.2, Applied::Unconfirmed);
                            assert_eq!(creation::reservations(f), before_release);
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
                            assert_publication(f, &winner, &command, old.as_ref());
                            assert_eq!(creation::reservations(f), held);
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
                        assert_eq!(retained(f), waiting);
                        let before = (f.observe(), events.lock().unwrap().clone());
                        let failure = crate::clock::with_time_override(u64::MAX, || {
                            failure.retry_remote(client, session, &replicas)
                        })
                        .err()
                        .expect("original authority expired");
                        assert_eq!(failure.test_remote_observations(point.0), observed);
                        assert_eq!(
                            failure.test_binding_state(),
                            (
                                bounds.0,
                                bounds.1,
                                part::payload(&original).bucket_write_reservation.clone()
                            )
                        );
                        assert_eq!((f.observe(), events.lock().unwrap().clone()), before);
                        enabled.store(false, Ordering::SeqCst);
                        let after = failure
                            .retry_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_publication(f, &winner, &command, old.as_ref());
                        assert_settled(f, &context, false);
                        assert_eq!(retained(f), waiting);
                        assert_eq!(creation::reservations(f), held);
                        let sequence: Vec<_> = expected_events(true)
                            .into_iter()
                            .flat_map(|p| if p == point { vec![p, p] } else { vec![p] })
                            .collect();
                        assert_eq!(*events.lock().unwrap(), sequence);
                        let ready = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(
                            ready.test_snapshot().existing_part.as_ref(),
                            Some(&part::payload(&command).part)
                        );
                        assert_eq!(
                            ready.test_snapshot().displaced_segments,
                            part::payload(&command).segments
                        );
                        assert_eq!(
                            ready.test_binding_state(),
                            (
                                bounds.0,
                                bounds.1,
                                part::payload(&original).bucket_write_reservation.clone()
                            )
                        );
                        assert_eq!(f.shadows(), shadows);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_part_requires_selected_and_displaced_custody() {
    for tls in [false, true] {
        for damage in ["selected", "empty-displaced", "displaced"] {
            with_submission!(
                tls,
                true,
                "installed",
                false,
                |f, client, session, submission| {
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    let (winner, old, command, context) = prepare(
                        f,
                        &waiting[0].0,
                        true,
                        Some(usize::from(damage != "empty-displaced")),
                        1,
                    );
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let failure = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost release confirmation");
                    assert_publication(f, &winner, &command, old.as_ref());
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                        let (sql, attempt) = if damage == "selected" {
                            (
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                &winner.subject.id.attempt,
                            )
                        } else {
                            ("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", &old.as_ref().unwrap().subject.id.attempt)
                        };
                        assert_eq!(pg.conn.execute(sql, [attempt.as_str()]).unwrap(), 1);
                    }
                    enabled.store(false, Ordering::SeqCst);
                    let before = (f.observe(), f.shadows(), creation::reservations(f));
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damaged custody cannot retire");
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .starts_with("UploadPart contender retirement:"),
                        "{}",
                        failure.error()
                    );
                    assert_eq!(
                        failure.test_remote_observations(NodeId::new(4)).3,
                        Some(Reservation::Released)
                    );
                    assert_eq!(
                        failure.test_remote_observations(NodeId::new(4)).4,
                        Some(Retirement::Unconfirmed)
                    );
                    let count = events.lock().unwrap().len();
                    drop(failure);
                    assert_eq!(events.lock().unwrap().len(), count, "Drop cannot retry");
                    assert_eq!(
                        (f.observe(), f.shadows(), creation::reservations(f)),
                        before
                    );
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(retained(f), waiting);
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
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_part_cannot_release_waiting_finalizer() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "installed",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let waiting = retained(f);
                // The same target makes this an otherwise valid proof; its exclusive
                // request ownership, not a crossed subject, must cause rejection.
                let winner = stage(f, &waiting[0].0, 1, "winning-part");
                let raw = command(f, &winner);
                let MetadataCommandPayload::CommitStreamPart(mut payload) = raw.payload().clone()
                else {
                    unreachable!()
                };
                payload.bucket_write_reservation =
                    part::payload(&original).bucket_write_reservation.clone();
                let command = MetadataCommandEnvelope::new(
                    raw.id(),
                    MetadataCommandPayload::CommitStreamPart(payload),
                );
                install(f, &command, false);
                let before = (f.observe(), f.shadows(), creation::reservations(f));
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let failure = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .finish_remote(
                        client,
                        session,
                        &[&*f.remote(NodeId::new(0)).unwrap().client],
                    )
                    .err()
                    .expect("cannot release waiting proof");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("cannot release the waiting finalizer"),
                    "{}",
                    failure.error()
                );
                drop(failure);
                assert!(events.lock().unwrap().is_empty());
                assert_eq!(
                    (f.observe(), f.shadows(), creation::reservations(f)),
                    before
                );
                assert_eq!(retained(f), waiting);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_part_same_session_requires_reinspection_failure() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "uncertain",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let waiting = retained(f);
                let held = creation::reservations(f);
                let winner = &waiting[0].0;
                let command = command(f, winner);
                assert_ne!(
                    part::payload(&command).bucket_write_reservation,
                    part::payload(&original).bucket_write_reservation
                );
                let context = install(f, &command, true);
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let after = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .finish_remote(
                        client,
                        session,
                        &[&*f.remote(NodeId::new(0)).unwrap().client],
                    )
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_publication(f, winner, &command, None);
                assert_settled(f, &context, false);
                assert_eq!(creation::reservations(f), held);
                assert_eq!(*events.lock().unwrap(), expected_events(true));
                let before = (f.observe(), f.shadows(), creation::reservations(f));
                let failure = after
                    .reinspect_remote(client, session)
                    .err()
                    .expect("published session cannot be revived");
                let failure = failure
                    .retry_remote(client, session)
                    .err()
                    .expect("only reinspection is available");
                drop(failure);
                assert_eq!(
                    (f.observe(), f.shadows(), creation::reservations(f)),
                    before
                );
                assert_eq!(*events.lock().unwrap(), expected_events(true));
            }
        );
    }
}
