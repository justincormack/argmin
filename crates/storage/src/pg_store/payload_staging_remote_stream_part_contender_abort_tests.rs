// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Ordinary stream-abort metadata custody, not physical deletion/readback or
//! source-bound abandonment. The waiting UploadPart finalizer remains independent.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
    object_publication::{apply_all, prepare_next_waiting_append, stage_attempt},
    stream_abort::{assert_closed, assert_closed_pg},
};
use super::multipart_completion::{assert_closed_error, seed_upload};
use super::object_publication::with_prepared_scene;
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Put,
    IndependentUpload,
    SameUpload,
    WaitingSession,
}

fn cases() -> [(Target, usize); 7] {
    [
        (Target::Put, 0),
        (Target::Put, 2),
        (Target::IndependentUpload, 0),
        (Target::IndependentUpload, 2),
        (Target::SameUpload, 0),
        (Target::SameUpload, 2),
        (Target::WaitingSession, 1),
    ]
}

fn stage(f: &mut Mixed, target: Target, count: usize) -> Option<StagingOwnerRecord> {
    if target == Target::WaitingSession {
        assert_eq!(count, 1);
        return None; // The live handoff below applies this waiting append.
    }
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, multipart_target());
    let mut template = if target == Target::IndependentUpload {
        seed_upload(f, &waiting)
    } else {
        waiting.clone()
    };
    if target == Target::Put {
        template.subject.target = StagingTarget::StreamPut;
    }
    template.subject.id.attempt = crate::tests::stream_session_id("aborted-attempt");
    let owner = stage_attempt(f, template, count);
    assert_eq!(
        (
            &owner.subject.bucket,
            &owner.subject.key,
            owner.subject.object_pg
        ),
        (
            &waiting.subject.bucket,
            &waiting.subject.key,
            waiting.subject.object_pg
        )
    );
    assert_ne!(owner.subject.id.attempt, waiting.subject.id.attempt);
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    if let StagingTarget::UploadPart { upload_id, .. } = &owner.subject.target {
        let StagingTarget::UploadPart {
            upload_id: waiting_upload,
            ..
        } = &waiting.subject.target
        else {
            unreachable!()
        };
        assert_eq!(upload_id == waiting_upload, target == Target::SameUpload);
    }
    prepare_next_waiting_append(f, &waiting);
    Some(owner)
}

fn install(f: &Mixed, owner: &StagingOwnerRecord) -> ContextualCommand {
    let node = f.node(NodeId::new(4));
    let (command, release) = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = close::command(&pg, owner);
        let MetadataCommandPayload::AbortStreamUpload(abort) = raw.payload() else {
            unreachable!()
        };
        assert_eq!(
            abort.stream_create_bucket_write_reservation.is_some(),
            owner.subject.target == StagingTarget::StreamPut
        );
        (
            MetadataCommandEnvelope::new(id, raw.payload().clone()),
            abort.stream_create_bucket_write_reservation.clone(),
        )
    };
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(context.terminal_slot_work(), TerminalSlotWork::StreamAbort);
    complete_pending::install(
        &mut ContextualCommand::decode_field(command, &[1, 0, 0], &topology())
            .unwrap()
            .into_submission(),
        &node.get_pg(context.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    if let Some(proof) = release {
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        assert_ne!(pg.pg_id(), context.id().pg_id().get());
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

fn bucket_changes(f: &Mixed, owner: &StagingOwnerRecord) -> u64 {
    let node = f.node(NodeId::new(4));
    let pg = node
        .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
        .unwrap();
    pg.conn.total_changes()
}

fn events_for(target: Target) -> Vec<(NodeId, Kind)> {
    expected_events(true)
        .into_iter()
        .filter(|(_, kind)| target == Target::Put || *kind != RELEASE)
        .collect()
}

fn success_matrix(tls: bool) {
    for (target, count) in cases() {
        with_prepared_scene(
            tls,
            None,
            |f| stage(f, target, count),
            |f, client, session, preparation, _, owner| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = submission.test_command();
                let bounds = submission.test_binding_state();
                let waiting = retained(f);
                let owner = owner.unwrap_or_else(|| waiting[0].0.clone());
                assert_eq!(owner.references.len(), count);
                let held = creation::reservations(f);
                let context = install(f, &owner);
                assert_eq!(
                    creation::reservations(f).len(),
                    held.len() + usize::from(target == Target::Put)
                );
                let bucket_before = bucket_changes(f, &owner);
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
                assert_closed(f, &owner);
                assert_settled(f, &context, false);
                assert_eq!(creation::reservations(f), held);
                assert_eq!(*events.lock().unwrap(), events_for(target));
                if target != Target::Put {
                    assert_eq!(bucket_changes(f, &owner), bucket_before);
                }
                let before = (f.observe(), bucket_changes(f, &owner));
                if target == Target::WaitingSession {
                    let failure = after
                        .reinspect_remote(client, session)
                        .err()
                        .expect("aborted session cannot reopen");
                    assert_closed_error(failure.error());
                    let failure = failure
                        .retry_remote(client, session)
                        .err()
                        .expect("no stale-session revival");
                    assert_closed_error(failure.error());
                    drop(failure);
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
                    assert_eq!(part::payload(&next), &expected);
                    assert_eq!(
                        next.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(rebuilt.test_binding_state(), bounds);
                    assert_eq!(retained(f), waiting);
                }
                assert_eq!((f.observe(), bucket_changes(f, &owner)), before);
                assert_closed(f, &owner);
                assert_eq!(creation::reservations(f), held);
                assert_eq!(f.shadows(), shadows);
            },
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_abort_unix_preserves_cleanup_and_waiting_finalizer() {
    success_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_abort_tls_preserves_cleanup_and_waiting_finalizer() {
    success_matrix(true);
}

fn retry_matrix(tls: bool) {
    for target in [
        Target::Put,
        Target::IndependentUpload,
        Target::SameUpload,
        Target::WaitingSession,
    ] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            if point.1 == RELEASE && target != Target::Put {
                continue;
            }
            with_prepared_scene(
                tls,
                None,
                |f| stage(f, target, 1),
                |f, client, session, preparation, _, owner| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let owner = owner.unwrap_or_else(|| waiting[0].0.clone());
                    let held = creation::reservations(f);
                    let context = install(f, &owner);
                    let before_release = creation::reservations(f);
                    let bucket_before = bucket_changes(f, &owner);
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
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                            if applied.contains(&n) {
                                assert_closed_pg(&pg, &owner);
                            } else {
                                let read = pg.command_build_snapshot().unwrap();
                                assert_eq!(append::load(&pg, &owner), owner);
                                assert_eq!(
                                    pg.get_stream_upload(&owner.subject.id.attempt)
                                        .unwrap()
                                        .state,
                                    crate::StreamUploadState::InProgress
                                );
                                read.finish().unwrap();
                            }
                        }
                    } else {
                        assert_closed(f, &owner);
                        assert_eq!(creation::reservations(f), held);
                        assert_eq!(
                            observed.3,
                            Some(if target != Target::Put {
                                Reservation::NotRequired
                            } else if point.1 == RELEASE {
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
                    if target != Target::WaitingSession {
                        assert_eq!(retained(f), waiting);
                    }
                    let before = (
                        f.observe(),
                        events.lock().unwrap().clone(),
                        bucket_changes(f, &owner),
                    );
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
                    assert_eq!(
                        (
                            f.observe(),
                            events.lock().unwrap().clone(),
                            bucket_changes(f, &owner)
                        ),
                        before
                    );
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_closed(f, &owner);
                    assert_settled(f, &context, false);
                    assert_eq!(creation::reservations(f), held);
                    if target != Target::Put {
                        assert_eq!(bucket_changes(f, &owner), bucket_before);
                    }
                    let expected: Vec<_> = events_for(target)
                        .into_iter()
                        .flat_map(|p| if p == point { vec![p, p] } else { vec![p] })
                        .collect();
                    assert_eq!(*events.lock().unwrap(), expected);
                    if target == Target::WaitingSession {
                        let failure = after
                            .reinspect_remote(client, session)
                            .err()
                            .expect("closed session");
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
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_abort_unix_retries_only_unconfirmed_work() {
    retry_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_abort_tls_retries_only_unconfirmed_work() {
    retry_matrix(true);
}

fn damage_matrix(tls: bool) {
    for (target, count) in cases() {
        with_prepared_scene(
            tls,
            None,
            |f| stage(f, target, count),
            |f, client, session, preparation, _, owner| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = retained(f);
                let owner = owner.unwrap_or_else(|| waiting[0].0.clone());
                let held = creation::reservations(f);
                let context = install(f, &owner);
                let bucket_before = bucket_changes(f, &owner);
                let damaged = Arc::new(AtomicBool::new(false));
                let changed = Arc::clone(&damaged);
                let primary = Arc::downgrade(&f.remote(NodeId::new(4)).unwrap().server);
                let node = Arc::downgrade(&f.node(NodeId::new(4)));
                let retained_owner = owner.clone();
                // Corrupt after the primary's apply guard is released, before the
                // driver reaches retirement. Proofless abort must not invent a
                // release phase to manufacture this interval.
                f.remote(NodeId::new(4)).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind != APPLY { return; }
                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                primary.upgrade().unwrap().test_require_window_primary_held(retained_owner.subject.object_pg);
                assert!(!changed.swap(true, Ordering::SeqCst));
                let node = node.upgrade().unwrap();
                let pg = node.get_pg(retained_owner.subject.object_pg.get()).unwrap();
                assert_closed_pg(&pg, &retained_owner);
                assert_eq!(retained_owner.windows.len(), count + 1);
                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![retained_owner.subject.id.attempt, count]).unwrap(), 1);
            }));
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let failure = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .finish_remote(client, session, &replicas)
                    .err()
                    .expect("unused window missing");
                assert!(damaged.load(Ordering::SeqCst));
                assert!(
                    failure
                        .error()
                        .to_string()
                        .starts_with("UploadPart contender retirement:"),
                    "{}",
                    failure.error()
                );
                let observed = failure.test_remote_observations(NodeId::new(4));
                assert_eq!(
                    observed.3,
                    Some(if target == Target::Put {
                        Reservation::Released
                    } else {
                        Reservation::NotRequired
                    })
                );
                assert_eq!(observed.4, Some(Retirement::Unconfirmed));
                for n in 0..4 {
                    assert_closed_pg(
                        &f.node(NodeId::new(n))
                            .get_pg(owner.subject.object_pg.get())
                            .unwrap(),
                        &owner,
                    );
                }
                if target != Target::WaitingSession {
                    assert_eq!(retained(f), waiting);
                }
                assert_eq!(creation::reservations(f), held);
                if target != Target::Put {
                    assert_eq!(bucket_changes(f, &owner), bucket_before);
                }
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let before = (
                    f.observe(),
                    f.shadows(),
                    creation::reservations(f),
                    bucket_changes(f, &owner),
                );
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("damaged custody cannot retire");
                assert_eq!(failure.test_remote_observations(NodeId::new(4)), observed);
                assert_eq!(*events.lock().unwrap(), vec![(NodeId::new(4), RETIRE)]);
                assert_eq!(
                    (
                        f.observe(),
                        f.shadows(),
                        creation::reservations(f),
                        bucket_changes(f, &owner)
                    ),
                    before
                );
                drop(failure);
                assert_eq!(
                    *events.lock().unwrap(),
                    vec![(NodeId::new(4), RETIRE)],
                    "no hidden Drop retry"
                );
                assert_eq!(
                    (
                        f.observe(),
                        f.shadows(),
                        creation::reservations(f),
                        bucket_changes(f, &owner)
                    ),
                    before
                );
                let node = f.node(NodeId::new(4));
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

#[test]
fn staging_remote_stream_part_contender_abort_unix_requires_unused_window() {
    damage_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_abort_tls_requires_unused_window() {
    damage_matrix(true);
}
