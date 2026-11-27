// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only publication/reclaim handoffs, not payload readback evidence.
use super::super::super::super::stream_put_terminal::{evidence, input, seed_predecessor};
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::payload_staging::{capture::StagingCapture, TerminalSlotWork};
use crate::types::AdmittedRouteEffectFence;
use crate::VersionId;

pub(super) fn diagnostic(
    error: &crate::node_runtime::pg_store::StagingWindowConfirmationError,
) -> String {
    match error {
        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
            StoreError::StorageRpc { detail, .. },
        ) => detail.as_str().to_owned(),
        _ => error.to_string(),
    }
}

pub(super) fn with_scene(
    tls: bool,
    overwrite: Option<bool>,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        ConfirmedStagingWindow<'_>,
        ExpectedStreamAppendState,
        Option<StagingOwnerRecord>,
    ),
) {
    with_prepared_scene(
        tls,
        overwrite,
        |_| (),
        |f, client, session, window, expected, old, ()| {
            action(f, client, session, window, expected, old);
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
        ConfirmedStagingWindow<'_>,
        ExpectedStreamAppendState,
        Option<StagingOwnerRecord>,
        T,
    ),
) {
    let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let setup = super::super::super::super::allocation::setup_live_with_floor(
        StagingTarget::StreamPut,
        false,
        Some(10),
    );
    let old = overwrite.map(|multipart| seed_predecessor(&setup, multipart));
    let (_dir, mut f, proof) =
        allocation_remote::from_setup(setup, StagingTarget::StreamPut, true, [(4, tls), (0, !tls)]);
    drop(clock);
    // Bulk owner-local fixture construction must precede primary acquisition:
    // it is not RPC traffic and must not consume a held session's idle timeout.
    let prepared = prepare(&mut f);
    let origin = match overwrite {
        None => "installed",
        Some(false) => "inspected",
        Some(true) => "uncertain",
    };
    run_terminal(&f, proof.as_ref(), origin, |f, primary, mut terminal| {
        primary.retire(&mut terminal);
        let window = primary
            .confirm(terminal, deadline(), |_| {})
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let Primary::Remote(client, session) = primary else {
            unreachable!()
        };
        let (_, _, expected) = allocation_remote::inputs(f, StagingTarget::StreamPut);
        action(f, client, session, window, expected, old, prepared);
    });
}

pub(in super::super::super) fn apply_all(f: &Mixed, context: &ContextualCommand) {
    for n in 0..5 {
        apply(
            &f.node(NodeId::new(n))
                .get_pg(context.id().pg_id().get())
                .unwrap(),
            context,
        );
    }
}

// After bulk pre-session fixture setup, make the waiting stream's next append
// the final command used by the real remote publication/retirement handoff.
pub(in super::super::super) fn prepare_next_waiting_append(
    f: &mut Mixed,
    waiting: &StagingOwnerRecord,
) {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
    fresh_append_capture::prepare(&pg, waiting);
    pg.recover_complete_command_state(
        PgStoreRecoveryContext::for_node(NodeId::new(4)),
        &topology(),
    )
    .unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let raw = append::command(waiting);
    f.context = ContextualCommand::from_described(candidate::capture(
        &pg,
        waiting,
        MetadataCommandEnvelope::new(id, raw.payload().clone()),
        true,
    ));
}

pub(in super::super::super) fn load(f: &Mixed, owner: &StagingOwnerRecord) -> StagingOwnerRecord {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let read = pg.command_build_snapshot().unwrap();
    let owner = append::load(&pg, owner);
    read.finish().unwrap();
    owner
}

fn stage(f: &Mixed, target: StagingTarget, count: usize) -> StagingOwnerRecord {
    let mut owner = fresh_capture::template(target);
    owner.subject.id.attempt = crate::tests::stream_session_id("winner-object");
    stage_attempt(f, owner, count)
}

pub(in super::super::super) fn stage_attempt(
    f: &Mixed,
    mut owner: StagingOwnerRecord,
    count: usize,
) -> StagingOwnerRecord {
    let node = f.node(NodeId::new(4));
    let context = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        owner.subject.id.introduction =
            complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        owner.subject.payload_generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
        let raw = introduction::command(&owner);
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
        let config = capture::config(&owner);
        let read = pg.command_build_snapshot().unwrap();
        let described = StagingCapture {
            topology: &topology(),
            placement: PayloadPlacementInput::from_server_config(&config),
            effect_fence: AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
        }
        .introduction_candidate(&pg, config.node_id, command, &creation)
        .unwrap();
        read.finish().unwrap();
        ContextualCommand::from_described(described)
    };
    apply_all(f, &context);
    owner = load(f, &owner);
    if owner.subject.target != StagingTarget::DirectPut {
        for _ in 0..count {
            let context = {
                let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                fresh_append_capture::prepare(&pg, &owner);
                // This component fixture allocates with raw SQL. Revalidate
                // that setup explicitly before continuing the command chain;
                // remote reinspection must never repair invalidated evidence.
                pg.recover_complete_command_state(
                    PgStoreRecoveryContext::for_node(NodeId::new(4)),
                    &topology(),
                )
                .unwrap();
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

pub(super) fn install_publication(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let raw = object::command(&pg, owner, VersionId::Null);
    let MetadataCommandPayload::CommitDirectPutObject(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    commit.stale_payload = waiting.stale_payload.clone().map(|mut root| {
        match &mut root {
            ObjectPayloadReclaimCommand::Segments(r) => r.created_at = commit.last_modified_millis,
            ObjectPayloadReclaimCommand::Multipart(r) => r.created_at = commit.last_modified_millis,
        }
        root
    });
    let command =
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitDirectPutObject(commit));
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        if owner.subject.target == StagingTarget::DirectPut {
            TerminalSlotWork::DirectPutPublication
        } else {
            TerminalSlotWork::StreamPutPublication
        }
    );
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
    assert_ne!(
        proof.reservation_id,
        waiting
            .session
            .bucket_write_reservation
            .as_ref()
            .unwrap()
            .reservation_id
    );
    assert_ne!(
        topology().bucket_pg_for(&proof.bucket),
        owner.subject.object_pg.get()
    );
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        proof,
        waiting.session.bucket_write_reservation.as_ref(),
    );
    pg.refresh_metadata_command_state_digest().unwrap();
    (command, context)
}

pub(in super::super::super) fn assert_winner(
    f: &Mixed,
    winner: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    let commit = object::payload(command);
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, winner), object::expected(winner, command));
        assert!(
            matches!(pg.get_object_meta(&commit.object.bucket, &commit.object.key).unwrap(), crate::StoredObject::Live(o) if o.generation_id == winner.subject.payload_generation && o.etag == commit.object.etag && o.encryption == commit.object.encryption && o.size == commit.object.size)
        );
        assert_eq!(
            pg.get_object_segments(&commit.object.bucket, &commit.object.key, VersionId::Null)
                .unwrap(),
            commit.segments
        );
        assert!(matches!(
            pg.get_object_generation_reservation(
                &winner.subject.bucket,
                &winner.subject.key,
                &winner.subject.id.attempt
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        assert!(matches!(
            pg.get_stream_upload(&winner.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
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
        } else {
            assert!(commit.stale_payload.is_none());
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_remote_stream_put_contender_object_reinspects_winner_and_retains_displacement() {
    for tls in [false, true] {
        for (target, count) in [
            (StagingTarget::DirectPut, 1),
            (StagingTarget::StreamPut, 0),
            (StagingTarget::StreamPut, 2),
        ] {
            for overwrite in [None, Some(false), Some(true)] {
                with_scene(
                    tls,
                    overwrite,
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let owners = deletion::waiting_owners(f);
                        let winner = stage(f, target.clone(), count);
                        assert_ne!(winner.subject.payload_generation, waiting.generation_id);
                        let (command, context) = install_publication(f, &winner, &waiting);
                        assert_eq!(object::payload(&command).segments.len(), count);
                        let before = creation::reservations(f, &command);
                        let proof = command
                            .payload()
                            .primary_bucket_write_reservation_proof()
                            .unwrap();
                        let retained: Vec<_> = before
                            .iter()
                            .filter(|r| !proof.matches_record(r))
                            .cloned()
                            .collect();
                        assert_eq!((before.len(), retained.len()), (3, 2));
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
                        assert_winner(f, &winner, &command, old.as_ref());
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
                        let fresh = after.reinspect_remote(client, session).unwrap_or_else(|e| {
                            panic!(
                                "{target:?}, {count}, {overwrite:?}: {}",
                                diagnostic(e.error())
                            )
                        });
                        assert_eq!(
                            fresh.existing_etag(),
                            Some(object::payload(&command).object.etag.format().as_str())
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
                        // The next terminal preparation must displace this winner,
                        // not the earlier comparison snapshot or predecessor.
                        let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                        let commit = input(fresh.test_snapshot(), &committed);
                        let prepared = fresh
                            .prepare_terminal_remote(client, session, &commit, &committed)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = prepared.test_command();
                        let Some(ObjectPayloadReclaimCommand::Segments(root)) =
                            &object::payload(&next).stale_payload
                        else {
                            panic!("winner reclaim")
                        };
                        assert_eq!(root.generation_id, winner.subject.payload_generation);
                        assert_eq!(root.segments.len(), count);
                        assert_winner(f, &winner, &command, old.as_ref());
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_object_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
            for point in [(0, APPLY), (4, RELEASE), (4, RETIRE)] {
                with_scene(
                    tls,
                    Some(true),
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let owners = deletion::waiting_owners(f);
                        let winner = stage(f, target.clone(), 1);
                        let (command, context) = install_publication(f, &winner, &waiting);
                        let before = creation::reservations(f, &command);
                        let proof = command
                            .payload()
                            .primary_bucket_write_reservation_proof()
                            .unwrap();
                        let retained: Vec<_> = before
                            .iter()
                            .filter(|r| !proof.matches_record(r))
                            .cloned()
                            .collect();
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
                        let observation = failure.test_remote_observations(point.0);
                        if point.1 == APPLY {
                            assert_eq!(observation.2, Applied::Unconfirmed);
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
                            assert_winner(f, &winner, &command, old.as_ref());
                            assert_eq!(creation::reservations(f, &command), retained);
                            assert_eq!(
                                observation.3,
                                Some(if point.1 == RELEASE {
                                    Reservation::Unconfirmed
                                } else {
                                    Reservation::Released
                                })
                            );
                            assert_eq!(
                                observation.4,
                                Some(if point.1 == RELEASE {
                                    Retirement::NoAttemptObserved
                                } else {
                                    Retirement::Unconfirmed
                                })
                            );
                        }
                        assert_eq!(deletion::waiting_owners(f), owners);
                        let before = (f.observe(), events.lock().unwrap().clone());
                        let failure = crate::clock::with_time_override(bounds.3, || {
                            failure.retry_remote(client, session, &replicas)
                        })
                        .err()
                        .expect("original cutoff");
                        assert_eq!(failure.test_remote_observations(point.0), observation);
                        assert_eq!(failure.test_remote_evidence(), bounds);
                        assert_eq!((f.observe(), events.lock().unwrap().clone()), before);
                        enabled.store(false, Ordering::SeqCst);
                        let after = failure
                            .retry_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_winner(f, &winner, &command, old.as_ref());
                        assert_settled(f, &context, &waiting);
                        assert_eq!(deletion::waiting_owners(f), owners);
                        assert_eq!(creation::reservations(f, &command), retained);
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
                        let fresh = after.reinspect_remote(client, session).unwrap_or_else(|e| {
                            panic!("{target:?}, {point:?}: {}", diagnostic(e.error()))
                        });
                        assert_eq!(
                            fresh.existing_etag(),
                            Some(object::payload(&command).object.etag.format().as_str())
                        );
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_object_requires_selected_and_displaced_custody() {
    for tls in [false, true] {
        for target in [StagingTarget::DirectPut, StagingTarget::StreamPut] {
            for damage in ["selected", "displaced"] {
                with_scene(
                    tls,
                    Some(true),
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let owners = deletion::waiting_owners(f);
                        let winner = stage(f, target.clone(), 1);
                        let (command, context) = install_publication(f, &winner, &waiting);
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
                        assert_winner(f, &winner, &command, old.as_ref());
                        let node = f.node(NodeId::new(4));
                        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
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
                            assert_eq!(pg.conn.execute("DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2", rusqlite::params![winner.subject.bucket, winner.subject.key]).unwrap(), 1);
                        }
                        drop(pg);
                        enabled.store(false, Ordering::SeqCst);
                        let before = (
                            f.observe(),
                            f.shadows(),
                            creation::reservations(f, &command),
                        );
                        let failure = failure
                            .retry_remote(client, session, &replicas)
                            .err()
                            .expect("damaged exact custody cannot retire");
                        assert!(
                            failure
                                .error()
                                .to_string()
                                .starts_with("stream contender retirement:"),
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
                            (
                                f.observe(),
                                f.shadows(),
                                creation::reservations(f, &command)
                            ),
                            before
                        );
                        assert_eq!(deletion::waiting_owners(f), owners);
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
                        assert_eq!(
                            pg.get_stream_upload(&waiting.session.session_id).unwrap(),
                            waiting.session
                        );
                    },
                );
            }
        }
    }
}
