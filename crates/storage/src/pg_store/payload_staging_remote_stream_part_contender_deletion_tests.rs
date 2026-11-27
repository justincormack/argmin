// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only deletion/reclaim handoffs beside an independent UploadPart.
//! No physical shard cleanup or payload-read evidence is claimed here.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::deletion::{
    assert_handoff, command, reclaim, Operation,
};
use super::object_publication::with_scene;
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn install(
    f: &Mixed,
    old: &StagingOwnerRecord,
    operation: Operation,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let command = command(f, old, operation);
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ObjectDeletion
    );
    let node = f.node(NodeId::new(4));
    complete_pending::install(
        &mut ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
            .unwrap()
            .into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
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
    (command, context)
}

fn success_matrix(tls: bool) {
    for multipart in [false, true] {
        for operation in [
            Operation::Current,
            Operation::SpecificNull,
            Operation::NullMarker,
            Operation::NumberedMarker,
        ] {
            with_scene(
                tls,
                Some(multipart),
                |f, client, session, preparation, old| {
                    let old = old.unwrap().0;
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    assert_eq!(
                        (&old.subject.bucket, &old.subject.key, old.subject.object_pg),
                        (
                            &waiting[0].0.subject.bucket,
                            &waiting[0].0.subject.key,
                            waiting[0].0.subject.object_pg
                        )
                    );
                    assert_ne!(
                        old.subject.payload_generation,
                        waiting[0].0.subject.payload_generation
                    );
                    let (command, context) = install(f, &old, operation);
                    assert_eq!(
                        reclaim(&command).is_none(),
                        operation == Operation::NumberedMarker
                    );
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
                    assert_handoff(f, &old, &command);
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
                    let mut expected = part::payload(&original).clone();
                    assert!(part::payload(&next).part.last_modified >= expected.part.last_modified);
                    expected.part.last_modified = part::payload(&next).part.last_modified;
                    assert_eq!(
                        part::payload(&next),
                        &expected,
                        "object deletion must not change the waiting multipart publication"
                    );
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(rebuilt.test_binding_state(), bounds);
                    assert_handoff(f, &old, &command);
                    assert_eq!(retained(f), waiting);
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_deletion_unix_preserves_exact_reclaim_and_waiting_part() {
    success_matrix(false);
}

#[test]
fn staging_remote_stream_part_contender_deletion_tls_preserves_exact_reclaim_and_waiting_part() {
    success_matrix(true);
}

#[test]
fn staging_remote_stream_part_contender_deletion_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for multipart in [false, true] {
            for point in [
                (NodeId::new(0), APPLY),
                (NodeId::new(4), RELEASE),
                (NodeId::new(4), RETIRE),
            ] {
                with_scene(
                    tls,
                    Some(multipart),
                    |f, client, session, preparation, old| {
                        let old = old.unwrap().0;
                        let submission = preparation
                            .prepare(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let waiting = retained(f);
                        let held = creation::reservations(f);
                        let (command, context) = install(f, &old, Operation::Current);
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
                            assert_eq!(
                                creation::reservations(f),
                                before_release,
                                "release waits for every replica"
                            );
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
                            assert_handoff(f, &old, &command);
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
                        assert_handoff(f, &old, &command);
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
                            ready.test_binding_state(),
                            (
                                bounds.0,
                                bounds.1,
                                part::payload(&original).bucket_write_reservation.clone()
                            )
                        );
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_deletion_damaged_reclaim_prevents_retirement() {
    for tls in [false, true] {
        for multipart in [false, true] {
            for damage in ["root", "reference"] {
                with_scene(
                    tls,
                    Some(multipart),
                    |f, client, session, preparation, old| {
                        let old = old.unwrap().0;
                        let submission = preparation
                            .prepare(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = retained(f);
                        let held = creation::reservations(f);
                        let (command, context) = install(f, &old, Operation::NullMarker);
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
                        assert_handoff(f, &old, &command);
                        let node = f.node(NodeId::new(4));
                        {
                            let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                            let changed = if damage == "root" {
                                let table = if multipart {
                                    "multipart_reclaims"
                                } else {
                                    "object_segments_reclaims"
                                };
                                pg.conn.execute(
                                    &format!("DELETE FROM {table} WHERE bucket = ?1 AND key = ?2"),
                                    rusqlite::params![old.subject.bucket, old.subject.key],
                                )
                            } else {
                                assert_ne!(old.subject.id.attempt, waiting[0].0.subject.id.attempt);
                                pg.conn.execute(
                                    "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                    [old.subject.id.attempt.as_str()],
                                )
                            }
                            .unwrap();
                            assert_eq!(changed, 1);
                        }
                        enabled.store(false, Ordering::SeqCst);
                        let before = (f.observe(), f.shadows(), creation::reservations(f));
                        let failure = failure
                            .retry_remote(client, session, &replicas)
                            .err()
                            .expect("damaged reclaim cannot retire");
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
                    },
                );
            }
        }
    }
}
