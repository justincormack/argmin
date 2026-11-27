// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Already-pending authenticated abandonment beside a remote UploadPart.
//! Metadata custody only: no physical cleanup or payload readback is inferred.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
    abandoned_finalizer::{assert_custody, capture, expected, install_context, source, Cleanup},
    object_publication::{apply_all, prepare_next_waiting_append, stage_attempt},
};
use super::multipart_completion::{assert_closed_error, seed_upload};
use super::object_publication::with_prepared_scene_and_proofs as with_prepared_scene;
use super::*;

fn stage(
    f: &mut Mixed,
    same_upload: bool,
    count: usize,
    published: bool,
) -> (Cleanup, Vec<BucketWriteReservationProof>) {
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, multipart_target());
    let mut template = if same_upload {
        waiting.clone()
    } else {
        seed_upload(f, &waiting)
    };
    template.subject.id.attempt = crate::tests::stream_session_id("lost-finalizer");
    let StagingTarget::UploadPart { part_number, .. } = &mut template.subject.target else {
        unreachable!()
    };
    *part_number = 17;
    let owner = stage_attempt(f, template, count);
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    let cleanup = capture(f, &owner, published);
    prepare_next_waiting_append(f, &waiting);
    let proofs = cleanup.published_proof.iter().cloned().collect();
    (cleanup, proofs)
}

fn install(f: &Mixed, cleanup: &Cleanup) -> ContextualCommand {
    let context = install_context(f, cleanup);
    let node = f.node(NodeId::new(4));
    let proof = &source(cleanup).bucket_write_reservation;
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    assert_ne!(pg.pg_id(), context.id().pg_id().get());
    // The published proof is an independent baseline canary. Introduce only the
    // abandoned source here, without replacing the request scope's held proof.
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
    context
}

fn kept(
    f: &Mixed,
    cleanup: &Cleanup,
    held: &[crate::BucketWriteReservationRecord],
) -> Vec<crate::BucketWriteReservationRecord> {
    let records = creation::reservations(f);
    assert_eq!(records.len(), held.len() + 1);
    for record in held {
        assert!(records.contains(record));
    }
    let proof = &source(cleanup).bucket_write_reservation;
    assert!(records.iter().any(|r| proof.matches_record(r)));
    records
        .into_iter()
        .filter(|r| !proof.matches_record(r))
        .collect()
}

fn success_matrix(tls: bool) {
    for same_upload in [false, true] {
        for published in [false, true] {
            for count in [0, 2] {
                with_prepared_scene(
                    tls,
                    None,
                    |f| stage(f, same_upload, count, published),
                    |f, client, session, preparation, _, cleanup| {
                        let submission = preparation
                            .prepare(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let waiting = retained(f);
                        let held = creation::reservations(f);
                        let context = install(f, &cleanup);
                        let kept = kept(f, &cleanup, &held);
                        let shadows = f.shadows();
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
                        assert_custody(f, &cleanup);
                        assert_settled(f, &context, false);
                        assert_eq!(creation::reservations(f), kept);
                        assert_eq!(*events.lock().unwrap(), expected_events(true));
                        let before = f.observe();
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
                        assert!(
                            part::payload(&next).part.last_modified >= expected.part.last_modified
                        );
                        expected.part.last_modified = part::payload(&next).part.last_modified;
                        assert_eq!(part::payload(&next), &expected);
                        assert_eq!(
                            next.id().log_index().get(),
                            context.id().log_index().get() + 1
                        );
                        assert_eq!(rebuilt.test_binding_state(), bounds);
                        assert_eq!(retained(f), waiting);
                        assert_custody(f, &cleanup);
                        assert_eq!(creation::reservations(f), kept);
                        assert_eq!(f.observe(), before);
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_finalizer_unix_preserves_custody() {
    success_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_finalizer_tls_preserves_custody() {
    success_matrix(true);
}

fn retry_matrix(tls: bool) {
    // Published same-MPU part and the waiting attempt itself have different
    // terminal ownership: keep the former selected; close only the latter.
    for own_waiting in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_prepared_scene(
                tls,
                None,
                |f| {
                    if own_waiting {
                        (None, Vec::new())
                    } else {
                        let (cleanup, proofs) = stage(f, true, 2, true);
                        (Some(cleanup), proofs)
                    }
                },
                |f, client, session, preparation, _, cleanup| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let cleanup = cleanup.unwrap_or_else(|| capture(f, &waiting[0].0, false));
                    assert_ne!(
                        source(&cleanup).bucket_write_reservation.reservation_id,
                        part::payload(&original)
                            .bucket_write_reservation
                            .reservation_id
                    );
                    let held = creation::reservations(f);
                    let context = install(f, &cleanup);
                    let kept = kept(f, &cleanup, &held);
                    let before_release = creation::reservations(f);
                    let point = (NodeId::new(point.0), point.1);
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
                        assert_eq!(
                            applied,
                            if point.0 == NodeId::new(0) {
                                vec![0]
                            } else {
                                vec![0, 4]
                            }
                        );
                        for member in 0..5 {
                            let node = f.node(NodeId::new(member));
                            let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            assert_eq!(
                                append::load(&pg, &cleanup.before),
                                if applied.contains(&member) {
                                    expected(&cleanup)
                                } else {
                                    cleanup.before.clone()
                                }
                            );
                            read.finish().unwrap();
                        }
                    } else {
                        assert_custody(f, &cleanup);
                        assert_eq!(creation::reservations(f), kept);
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
                    let before = (f.observe(), events.lock().unwrap().clone());
                    let failure = crate::clock::with_time_override(u64::MAX, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("original cutoff");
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
                    assert_custody(f, &cleanup);
                    assert_settled(f, &context, false);
                    assert_eq!(creation::reservations(f), kept);
                    let sequence: Vec<_> = expected_events(true)
                        .into_iter()
                        .flat_map(|p| if p == point { vec![p, p] } else { vec![p] })
                        .collect();
                    assert_eq!(*events.lock().unwrap(), sequence);
                    if own_waiting {
                        let failure = after
                            .reinspect_remote(client, session)
                            .err()
                            .expect("closed waiting attempt");
                        assert_closed_error(failure.error());
                        let failure = failure
                            .retry_remote(client, session)
                            .err()
                            .expect("cannot resurrect waiting attempt");
                        assert_closed_error(failure.error());
                    } else {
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
                        assert_eq!(retained(f), waiting);
                    }
                    assert_eq!(creation::reservations(f), kept);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_finalizer_unix_retries_and_closes_waiting_attempt() {
    retry_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_finalizer_tls_retries_and_closes_waiting_attempt() {
    retry_matrix(true);
}

fn damage_matrix(tls: bool) {
    for published in [false, true] {
        for (count, damage) in [(0, "window"), (2, "window"), (2, "proof"), (2, "identity")] {
            with_prepared_scene(
                tls,
                None,
                |f| stage(f, true, count, published),
                |f, client, session, preparation, _, cleanup| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    let context = install(f, &cleanup);
                    let kept = kept(f, &cleanup, &held);
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let shadows = f.shadows();
                    let failure = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost release confirmation");
                    assert_custody(f, &cleanup);
                    assert_eq!(
                        failure.test_remote_observations(NodeId::new(4)).3,
                        Some(Reservation::Unconfirmed)
                    );
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    let attempt = &cleanup.before.subject.id.attempt;
                    match damage {
                        "window" => assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![attempt, count]).unwrap(), 1),
                        "proof" => assert_eq!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1 AND reservation_id = ?2", rusqlite::params![attempt, source(&cleanup).bucket_write_reservation.reservation_id]).unwrap(), 1),
                        "identity" => {
                            assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE attempt = ?1 AND window_index = 0", [attempt]).unwrap(), 1);
                            if published { assert_eq!(pg.conn.execute("UPDATE payload_staging_references SET segment_hash = zeroblob(16) WHERE attempt = ?1 AND window_index = 0", [attempt]).unwrap(), 1); }
                        }
                        _ => unreachable!(),
                    }
                    drop(pg);
                    enabled.store(false, Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damaged custody");
                    let observed = failure.test_remote_observations(NodeId::new(4));
                    assert_eq!(observed.3, Some(Reservation::Released));
                    assert_eq!(observed.4, Some(Retirement::Unconfirmed));
                    let before = (f.observe(), creation::reservations(f));
                    events.lock().unwrap().clear();
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("still damaged");
                    assert_eq!(failure.test_remote_observations(NodeId::new(4)), observed);
                    assert_eq!(*events.lock().unwrap(), vec![(NodeId::new(4), RETIRE)]);
                    drop(failure);
                    assert_eq!(
                        *events.lock().unwrap(),
                        vec![(NodeId::new(4), RETIRE)],
                        "Drop cannot retry"
                    );
                    assert_eq!((f.observe(), creation::reservations(f)), before);
                    assert_eq!(creation::reservations(f), kept);
                    assert_eq!(retained(f), waiting);
                    assert_eq!(f.shadows(), shadows);
                    assert_eq!(
                        node.get_pg(context.id().pg_id().get())
                            .unwrap()
                            .conn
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

#[test]
fn staging_remote_stream_part_contender_finalizer_unix_retains_damaged_custody() {
    damage_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_finalizer_tls_retains_damaged_custody() {
    damage_matrix(true);
}
