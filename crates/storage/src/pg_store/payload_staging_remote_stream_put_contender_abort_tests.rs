// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only ordinary stream aborts. No physical deletion or source-bearing
//! abandonment authority is granted by this contender path.
use super::super::super::super::stream_put_terminal::{evidence, input};
use super::object_publication::{
    apply_all, prepare_next_waiting_append, stage_attempt, with_prepared_scene, with_scene,
};
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn stage(f: &mut Mixed, part: bool, count: usize) -> StagingOwnerRecord {
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
    let mut owner = if part {
        part_publication::seed_upload(f)
    } else {
        fresh_capture::template(StagingTarget::StreamPut)
    };
    owner.subject.id.attempt = crate::tests::stream_session_id("abort-contender");
    let owner = stage_attempt(f, owner, count);
    assert_ne!(owner.subject.id.attempt, waiting.subject.id.attempt);
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    prepare_next_waiting_append(f, &waiting);
    owner
}

fn install_abort(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
) -> (ContextualCommand, BucketWriteReservationProof) {
    let node = f.node(NodeId::new(4));
    let context = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = close::command(&pg, owner);
        ContextualCommand::decode_field(
            MetadataCommandEnvelope::new(id, raw.payload().clone()),
            &[1, 0, 0],
            &topology(),
        )
        .unwrap()
    };
    assert_eq!(context.terminal_slot_work(), TerminalSlotWork::StreamAbort);
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(
        &mut copy.into_submission(),
        &node.get_pg(context.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let abort_proof = pg
        .get_stream_upload(&owner.subject.id.attempt)
        .unwrap()
        .bucket_write_reservation;
    drop(pg);
    // UploadPart abort has no command proof. Its independent canary must not be
    // released merely because it shares the upload's bucket/key or generation.
    let canary = abort_proof.unwrap_or_else(|| {
        proof(
            &owner.subject,
            CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        )
    });
    let bucket_pg = topology().bucket_pg_for(&canary.bucket);
    assert_ne!(bucket_pg, owner.subject.object_pg.get());
    let pg = node.get_pg(bucket_pg).unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        &canary,
        waiting.session.bucket_write_reservation.as_ref(),
    );
    pg.refresh_metadata_command_state_digest().unwrap();
    (context, canary)
}

fn reservations(
    f: &Mixed,
    proof: &BucketWriteReservationProof,
) -> (u64, Vec<crate::BucketWriteReservationRecord>) {
    let node = f.node(NodeId::new(4));
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    (
        pg.conn.total_changes(),
        pg.durable_bucket_write_reservations(&proof.bucket).unwrap(),
    )
}

fn retained(
    before: &[crate::BucketWriteReservationRecord],
    proof: &BucketWriteReservationProof,
    part: bool,
) -> Vec<crate::BucketWriteReservationRecord> {
    let records: Vec<_> = before
        .iter()
        .filter(|record| part || !proof.matches_record(record))
        .cloned()
        .collect();
    assert_eq!(records.len(), if part { 3 } else { 2 });
    records
}

pub(in super::super::super) fn assert_closed_pg(pg: &PgStore, owner: &StagingOwnerRecord) {
    let read = pg.command_build_snapshot().unwrap();
    assert_eq!(append::load(pg, owner), close::expected_closed(owner));
    assert!(matches!(
        pg.get_stream_upload(&owner.subject.id.attempt),
        Err(crate::MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(pg
        .list_stream_segments(&owner.subject.id.attempt)
        .unwrap()
        .is_empty());
    assert!(matches!(
        pg.get_object_generation_reservation(
            &owner.subject.bucket,
            &owner.subject.key,
            &owner.subject.id.attempt
        ),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    if let StagingTarget::UploadPart {
        upload_id,
        upload_generation,
        ..
    } = &owner.subject.target
    {
        let upload = pg.get_multipart_upload(upload_id).unwrap();
        assert_eq!(upload.object_generation_id, *upload_generation);
        assert_eq!(upload.state, crate::UploadState::InProgress);
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
    }
    read.finish().unwrap();
}

pub(in super::super::super) fn assert_closed(f: &Mixed, owner: &StagingOwnerRecord) {
    for n in 0..5 {
        assert_closed_pg(
            &f.node(NodeId::new(n))
                .get_pg(owner.subject.object_pg.get())
                .unwrap(),
            owner,
        );
    }
}

fn sequence(part: bool) -> Vec<(NodeId, Kind)> {
    let mut events = vec![
        (NodeId::new(4), PUBLISH),
        (NodeId::new(0), APPLY),
        (NodeId::new(4), APPLY),
    ];
    if !part {
        events.push((NodeId::new(4), RELEASE));
    }
    events.push((NodeId::new(4), RETIRE));
    events
}

#[test]
fn staging_remote_stream_put_contender_abort_preserves_closed_and_waiting_owners() {
    for tls in [false, true] {
        for part in [false, true] {
            for count in [0, 2] {
                with_prepared_scene(
                    tls,
                    Some(false),
                    |f| stage(f, part, count),
                    |f, client, session, window, expected, current, owner| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let owners = deletion::waiting_owners(f);
                        let (context, canary) = install_abort(f, &owner, &waiting);
                        let before = reservations(f, &canary);
                        assert_eq!(before.1.len(), 3);
                        let kept = retained(&before.1, &canary, part);
                        let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                        let shadows = f.shadows();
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
                        assert_closed(f, &owner);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(deletion::waiting_owners(f), owners);
                        assert_eq!(reservations(f, &canary).1, kept);
                        if part {
                            assert_eq!(
                                reservations(f, &canary),
                                before,
                                "no bucket mutation for proofless abort"
                            );
                        }
                        assert_eq!(*events.lock().unwrap(), sequence(part));
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(fresh.test_snapshot(), &waiting);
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
                        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(
                            root,
                        )) = &object::payload(&next).stale_payload
                        else {
                            panic!("original object reclaim")
                        };
                        assert_eq!(
                            root.generation_id,
                            current.unwrap().subject.payload_generation
                        );
                        assert_closed(f, &owner);
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_abort_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for part in [false, true] {
            let points = if part {
                vec![(0, APPLY), (4, APPLY), (4, RETIRE)]
            } else {
                vec![(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)]
            };
            for point in points {
                with_prepared_scene(
                    tls,
                    None,
                    |f| stage(f, part, 1),
                    |f, client, session, window, expected, _, owner| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let owners = deletion::waiting_owners(f);
                        let (context, canary) = install_abort(f, &owner, &waiting);
                        let before = reservations(f, &canary);
                        let kept = retained(&before.1, &canary, part);
                        let point = (NodeId::new(point.0), point.1);
                        let enabled = Arc::new(AtomicBool::new(true));
                        let events = observe(f, Some(point), &enabled);
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let shadows = f.shadows();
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
                            assert_eq!(reservations(f, &canary), before);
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
                            assert_closed(f, &owner);
                            assert_eq!(
                                observed.3,
                                Some(if part {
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
                            assert_eq!(reservations(f, &canary).1, kept);
                        }
                        assert_eq!(deletion::waiting_owners(f), owners);
                        let unchanged = (
                            f.observe(),
                            events.lock().unwrap().clone(),
                            reservations(f, &canary),
                        );
                        let failure = crate::clock::with_time_override(bounds.3, || {
                            failure.retry_remote(client, session, &replicas)
                        })
                        .err()
                        .expect("original cutoff");
                        assert_eq!(failure.test_remote_observations(point.0), observed);
                        assert_eq!(failure.test_remote_evidence(), bounds);
                        assert_eq!(
                            (
                                f.observe(),
                                events.lock().unwrap().clone(),
                                reservations(f, &canary)
                            ),
                            unchanged
                        );
                        enabled.store(false, Ordering::SeqCst);
                        let after = failure
                            .retry_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_closed(f, &owner);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(reservations(f, &canary).1, kept);
                        if part {
                            assert_eq!(reservations(f, &canary), before);
                        }
                        assert_eq!(deletion::waiting_owners(f), owners);
                        let mut expected = Vec::new();
                        for event in sequence(part) {
                            expected.push(event);
                            if event == point {
                                expected.push(event);
                            }
                        }
                        assert_eq!(*events.lock().unwrap(), expected);
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(fresh.test_snapshot(), &waiting);
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_abort_retirement_requires_unused_window() {
    for tls in [false, true] {
        for part in [false, true] {
            for count in [0, 2] {
                with_prepared_scene(
                    tls,
                    None,
                    |f| stage(f, part, count),
                    |f, client, session, window, expected, _, owner| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let owners = deletion::waiting_owners(f);
                        let (context, canary) = install_abort(f, &owner, &waiting);
                        let before = reservations(f, &canary);
                        let kept = retained(&before.1, &canary, part);
                        let damaged = Arc::new(AtomicBool::new(false));
                        let changed = Arc::clone(&damaged);
                        let node = Arc::downgrade(&f.node(NodeId::new(4)));
                        let retained_owner = owner.clone();
                        // The authenticated primary apply response runs after its
                        // PG guard is released. Corrupt only then, before the finite
                        // driver reaches retirement; proofless abort needs no fake
                        // release or already-retired slot to create this interval.
                        f.remote(NodeId::new(4)).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != APPLY { return; }
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                        assert!(!changed.swap(true, Ordering::SeqCst));
                        let node = node.upgrade().unwrap();
                        let pg = node.get_pg(retained_owner.subject.object_pg.get()).unwrap();
                        assert_closed_pg(&pg, &retained_owner);
                        assert_eq!(retained_owner.windows.len(), count + 1);
                        assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![retained_owner.subject.id.attempt, count]).unwrap(), 1);
                    }));
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let failure = snapshot
                            .into_reinspection()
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
                                .starts_with("stream contender retirement:"),
                            "{}",
                            failure.error()
                        );
                        let observed = failure.test_remote_observations(NodeId::new(4));
                        assert_eq!(
                            observed.3,
                            Some(if part {
                                Reservation::NotRequired
                            } else {
                                Reservation::Released
                            })
                        );
                        assert_eq!(observed.4, Some(Retirement::Unconfirmed));
                        for n in 0..4 {
                            assert_closed_pg(
                                &f.node(NodeId::new(n))
                                    .get_pg(context.id().pg_id().get())
                                    .unwrap(),
                                &owner,
                            );
                        }
                        assert_eq!(deletion::waiting_owners(f), owners);
                        assert_eq!(reservations(f, &canary).1, kept);
                        if part {
                            assert_eq!(reservations(f, &canary), before);
                        }
                        let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                        let unchanged = (f.observe(), reservations(f, &canary));
                        let failure = failure
                            .retry_remote(client, session, &replicas)
                            .err()
                            .expect("damaged custody cannot retire");
                        assert_eq!(failure.test_remote_observations(NodeId::new(4)), observed);
                        assert_eq!(*events.lock().unwrap(), vec![(NodeId::new(4), RETIRE)]);
                        assert_eq!((f.observe(), reservations(f, &canary)), unchanged);
                        drop(failure);
                        assert_eq!((f.observe(), reservations(f, &canary)), unchanged);
                        assert_eq!(
                            *events.lock().unwrap(),
                            vec![(NodeId::new(4), RETIRE)],
                            "no hidden Drop retry"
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
    }
}

#[test]
fn staging_remote_stream_put_contender_own_abort_cannot_revive_waiting_session() {
    for tls in [false, true] {
        with_scene(tls, None, |f, client, session, window, expected, _| {
            let snapshot = window
                .prepare_stream_put_remote(client, session, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let waiting = snapshot.test_snapshot().clone();
            let (owner, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
            let (context, proof) = install_abort(f, &owner, &waiting);
            let original = reservations(f, &proof).1;
            assert_eq!(original.len(), 2);
            let retained: Vec<_> = original
                .into_iter()
                .filter(|r| !proof.matches_record(r))
                .collect();
            assert_eq!(retained.len(), 1);
            let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
            let shadows = f.shadows();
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
            assert_closed(f, &owner);
            assert_eq!(reservations(f, &proof).1, retained);
            assert_eq!(*events.lock().unwrap(), sequence(false));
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
                0
            );
            drop(pg);
            let unchanged = (
                f.observe(),
                reservations(f, &proof),
                events.lock().unwrap().clone(),
            );
            let failure = after
                .reinspect_remote(client, session)
                .err()
                .expect("aborted waiting session");
            let failure = failure
                .retry_remote(client, session)
                .err()
                .expect("retry cannot revive session");
            drop(failure);
            assert_eq!(
                (
                    f.observe(),
                    reservations(f, &proof),
                    events.lock().unwrap().clone()
                ),
                unchanged
            );
            assert_closed(f, &owner);
            assert_eq!(f.shadows(), shadows);
        });
    }
}
