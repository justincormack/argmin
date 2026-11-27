// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only object publication beside a waiting UploadPart. These tests
//! establish custody, not physical payload readback or deletion.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::object_publication as shared_object;
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;
use crate::VersionId;

pub(super) fn with_scene(
    tls: bool,
    overwrite: Option<bool>,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
        Option<(StagingOwnerRecord, ObjectPayloadReclaimCommand)>,
    ),
) {
    with_prepared_scene(
        tls,
        overwrite,
        |_| (),
        |f, client, session, preparation, old, ()| {
            action(f, client, session, preparation, old);
        },
    );
}

pub(super) fn with_prepared_scene<T>(
    tls: bool,
    overwrite: Option<bool>,
    prepare: impl FnOnce(&mut Mixed) -> T,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
        Option<(StagingOwnerRecord, ObjectPayloadReclaimCommand)>,
        T,
    ),
) {
    with_prepared_scene_and_proofs(tls, overwrite, |f| (prepare(f), Vec::new()), action);
}

pub(super) fn with_prepared_scene_and_proofs<T>(
    tls: bool,
    overwrite: Option<bool>,
    prepare: impl FnOnce(&mut Mixed) -> (T, Vec<crate::BucketWriteReservationProof>),
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
        Option<(StagingOwnerRecord, ObjectPayloadReclaimCommand)>,
        T,
    ),
) {
    let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let setup = super::super::super::super::super::super::super::allocation::setup_live_with_floor(
        multipart_target(),
        false,
        Some(10),
    );
    let waiting = fresh_capture::template(multipart_target());
    let old = overwrite.map(|multipart| {
        super::super::super::super::super::super::super::stream_put_terminal::seed_predecessor_for(
            &setup, &waiting, multipart,
        )
    });
    let (_dir, mut f, proof) =
        allocation_remote::from_setup(setup, multipart_target(), true, [(4, tls), (0, !tls)]);
    drop(clock);
    // Bulk metadata-only setup is not RPC traffic and must precede the held
    // primary section rather than consuming its idle timeout.
    let (prepared, additional) = prepare(&mut f);
    with_fixture_scope_and_proofs(
        &f,
        proof.as_ref(),
        true,
        match overwrite {
            None => "installed",
            Some(false) => "inspected",
            Some(true) => "uncertain",
        },
        ScopeProofOutcome::Unaccepted,
        &additional,
        |f, client, session, preparation| action(f, client, session, preparation, old, prepared),
    );
}

fn install(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let raw = object::command(&pg, owner, VersionId::Null);
    let MetadataCommandPayload::CommitDirectPutObject(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    commit.stale_payload = stale.cloned().map(|mut root| {
        match &mut root {
            ObjectPayloadReclaimCommand::Segments(root) => {
                root.created_at = commit.last_modified_millis
            }
            ObjectPayloadReclaimCommand::Multipart(root) => {
                root.created_at = commit.last_modified_millis
            }
        }
        root
    });
    let command =
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitDirectPutObject(commit));
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    complete_pending::install(
        &mut ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
            .unwrap()
            .into_submission(),
        &pg,
    )
    .unwrap();
    drop(pg);
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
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

fn stage(f: &Mixed, target: StagingTarget, count: usize) -> StagingOwnerRecord {
    let mut owner = fresh_capture::template(multipart_target());
    owner.subject.target = target;
    owner.subject.id.attempt = crate::tests::stream_session_id("object-winner");
    shared_object::stage_attempt(f, owner, count)
}

fn success_matrix(tls: bool) {
    for (target, count) in [
        (StagingTarget::DirectPut, 1),
        (StagingTarget::StreamPut, 0),
        (StagingTarget::StreamPut, 2),
    ] {
        for overwrite in [None, Some(false), Some(true)] {
            with_scene(tls, overwrite, |f, client, session, preparation, old| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = submission.test_command();
                let bounds = submission.test_binding_state();
                let waiting = retained(f);
                let held = creation::reservations(f);
                let winner = stage(f, target.clone(), count);
                assert_eq!(
                    (
                        &winner.subject.bucket,
                        &winner.subject.key,
                        winner.subject.object_pg
                    ),
                    (
                        &waiting[0].0.subject.bucket,
                        &waiting[0].0.subject.key,
                        waiting[0].0.subject.object_pg
                    )
                );
                assert_ne!(
                    winner.subject.payload_generation,
                    waiting[0].0.subject.payload_generation
                );
                let (command, context) = install(f, &winner, old.as_ref().map(|(_, root)| root));
                assert_eq!(object::payload(&command).segments.len(), count);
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
                shared_object::assert_winner(
                    f,
                    &winner,
                    &command,
                    old.as_ref().map(|(owner, _)| owner),
                );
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
                assert_eq!(
                    rebuilt.id().log_index().get(),
                    context.id().log_index().get() + 1
                );
                assert_eq!(rebuilt.test_binding_state(), bounds);
                let next = rebuilt.test_command();
                let mut expected = part::payload(&original).clone();
                assert!(part::payload(&next).part.last_modified >= expected.part.last_modified);
                // Only storage's fresh timestamp and the envelope log position
                // change; an unrelated object winner cannot alter this part.
                expected.part.last_modified = part::payload(&next).part.last_modified;
                assert_eq!(part::payload(&next), &expected);
                assert_eq!(f.shadows(), shadows);
            });
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_object_unix_preserves_waiting_and_displaced_custody() {
    success_matrix(false);
}

#[test]
fn staging_remote_stream_part_contender_object_tls_preserves_waiting_and_displaced_custody() {
    success_matrix(true);
}

#[test]
fn staging_remote_stream_part_contender_object_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
            for point in [
                (NodeId::new(0), APPLY),
                (NodeId::new(4), RELEASE),
                (NodeId::new(4), RETIRE),
            ] {
                with_scene(tls, Some(true), |f, client, session, preparation, old| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    let winner = stage(f, target.clone(), 1);
                    let (command, context) =
                        install(f, &winner, old.as_ref().map(|(_, root)| root));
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
                        shared_object::assert_winner(
                            f,
                            &winner,
                            &command,
                            old.as_ref().map(|(owner, _)| owner),
                        );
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
                    .expect("original deadline");
                    assert_eq!(failure.test_remote_observations(point.0), observed);
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), before);
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    shared_object::assert_winner(
                        f,
                        &winner,
                        &command,
                        old.as_ref().map(|(owner, _)| owner),
                    );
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
                });
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_object_requires_exact_custody_before_retirement() {
    for tls in [false, true] {
        for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
            for damage in ["selected", "displaced-owner", "displaced-root"] {
                with_scene(tls, Some(true), |f, client, session, preparation, old| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    let winner = stage(f, target.clone(), 1);
                    let (command, context) =
                        install(f, &winner, old.as_ref().map(|(_, root)| root));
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
                    shared_object::assert_winner(
                        f,
                        &winner,
                        &command,
                        old.as_ref().map(|(owner, _)| owner),
                    );
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                        let changed = match damage {
                            "selected" => pg.conn.execute(
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                [winner.subject.id.attempt.as_str()],
                            ),
                            "displaced-owner" => pg.conn.execute(
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                [old.as_ref().unwrap().0.subject.id.attempt.as_str()],
                            ),
                            "displaced-root" => pg.conn.execute(
                                "DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2",
                                rusqlite::params![winner.subject.bucket, winner.subject.key],
                            ),
                            _ => unreachable!(),
                        }
                        .unwrap();
                        assert_eq!(changed, 1);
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
                });
            }
        }
    }
}
