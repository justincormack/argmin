// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only deletion-to-reclaim custody. No physical deletion claim.
use super::super::super::super::stream_put_terminal::seed_predecessor;
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, ObjectPayloadReclaimCommand,
};
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;
use crate::VersionId;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in super::super::super) enum Operation {
    Current,
    SpecificNull,
    NullMarker,
    NumberedMarker,
}

fn with_predecessor(
    tls: bool,
    multipart: bool,
    operation: Operation,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        ConfirmedStagingWindow<'_>,
        ExpectedStreamAppendState,
        StagingOwnerRecord,
    ),
) {
    let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let setup = super::super::super::super::allocation::setup_live_with_floor(
        StagingTarget::StreamPut,
        false,
        Some(10),
    );
    let old = seed_predecessor(&setup, multipart);
    let (_dir, f, proof) =
        allocation_remote::from_setup(setup, StagingTarget::StreamPut, true, [(4, tls), (0, !tls)]);
    // Authentication uses live client/server clocks; freeze only fixture setup.
    drop(clock);
    let origin = match operation {
        Operation::Current => "installed",
        Operation::SpecificNull => "inspected",
        _ => "uncertain",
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
        action(f, client, session, window, expected, old);
    });
}

pub(in super::super::super) fn command(
    f: &Mixed,
    old: &StagingOwnerRecord,
    operation: Operation,
) -> MetadataCommandEnvelope {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(old.subject.object_pg.get()).unwrap();
    let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    let draft = match operation {
        Operation::Current | Operation::SpecificNull => delete::command(
            &pg,
            old,
            VersionId::Null,
            if operation == Operation::Current {
                DeleteObjectVersionMode::Current
            } else {
                DeleteObjectVersionMode::Specific
            },
        ),
        Operation::NullMarker | Operation::NumberedMarker => marker::command(
            &pg,
            old,
            if operation == Operation::NullMarker {
                VersionId::Null
            } else {
                VersionId::from_u64(99)
            },
        ),
    };
    let mut payload = draft.payload().clone();
    match &mut payload {
        MetadataCommandPayload::DeleteObjectVersion(c) => {
            c.bucket_write_reservation.cluster_epoch = id.cluster_epoch()
        }
        MetadataCommandPayload::InsertDeleteMarker(c) => {
            c.bucket_write_reservation.cluster_epoch = id.cluster_epoch()
        }
        _ => unreachable!(),
    }
    MetadataCommandEnvelope::new(id, payload)
}

fn install_deletion(
    f: &Mixed,
    old: &StagingOwnerRecord,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
    operation: Operation,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let command = command(f, old, operation);
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(old.subject.object_pg.get()).unwrap();
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::ObjectDeletion
    );
    let copy = ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
    drop(pg);
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    assert_ne!(
        topology().bucket_pg_for(&proof.bucket),
        old.subject.object_pg.get()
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

pub(in super::super::super) fn reclaim(
    command: &MetadataCommandEnvelope,
) -> Option<&ObjectPayloadReclaimCommand> {
    match command.payload() {
        MetadataCommandPayload::DeleteObjectVersion(c) => match &c.target {
            DeleteObjectVersionTarget::Live { payload, .. } => Some(payload),
            _ => unreachable!(),
        },
        MetadataCommandPayload::InsertDeleteMarker(c) => c.stale_payload.as_ref(),
        _ => unreachable!(),
    }
}

pub(super) fn waiting_owners(f: &Mixed) -> Vec<StagingOwnerRecord> {
    (0..5)
        .map(|n| {
            let node = f.node(NodeId::new(n));
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let read = pg.command_build_snapshot().unwrap();
            let owner = append::load(&pg, &fresh_capture::template(StagingTarget::StreamPut));
            read.finish().unwrap();
            owner
        })
        .collect()
}

pub(in super::super::super) fn assert_handoff(
    f: &Mixed,
    old: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
) {
    let mut retained = old.clone();
    if reclaim(command).is_some() {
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
    }
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, old),
            retained,
            "member {n}: exact windows and resource obligations survive"
        );
        match reclaim(command) {
            Some(ObjectPayloadReclaimCommand::Segments(root)) => assert_eq!(
                pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap(),
                Some(root.clone())
            ),
            Some(ObjectPayloadReclaimCommand::Multipart(root)) => assert_eq!(
                pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap(),
                Some(root.clone())
            ),
            None => {
                assert!(pg
                    .get_object_segments_reclaim(
                        &old.subject.bucket,
                        &old.subject.key,
                        old.subject.published_generation()
                    )
                    .unwrap()
                    .is_none());
                assert!(pg
                    .get_multipart_reclaim(
                        &old.subject.bucket,
                        &old.subject.key,
                        old.subject.published_generation()
                    )
                    .unwrap()
                    .is_none());
                assert!(matches!(
                    pg.get_object_version(&old.subject.bucket, &old.subject.key, VersionId::Null)
                        .unwrap(),
                    crate::StoredObject::Live(_)
                ));
            }
        }
        match command.payload() {
            MetadataCommandPayload::DeleteObjectVersion(c) => {
                assert!(matches!(
                    pg.get_object_version(&c.bucket, &c.key, c.version_id),
                    Err(crate::MetadataError::ObjectNotFound)
                ));
                assert!(matches!(
                    pg.get_object_meta(&c.bucket, &c.key),
                    Err(crate::MetadataError::ObjectNotFound)
                ));
            }
            MetadataCommandPayload::InsertDeleteMarker(c) => {
                assert!(
                    matches!(pg.get_object_version(&c.bucket, &c.key, c.version_id).unwrap(), crate::StoredObject::DeleteMarker(m) if m.last_modified == c.last_modified_millis && m.owner == c.owner)
                );
                assert_eq!(
                    pg.get_object_meta(&c.bucket, &c.key).unwrap().version_id(),
                    c.version_id
                );
            }
            _ => unreachable!(),
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_remote_stream_put_contender_deletion_reinspects_current_and_preserves_exact_reclaim() {
    for tls in [false, true] {
        for multipart in [false, true] {
            for operation in [
                Operation::Current,
                Operation::SpecificNull,
                Operation::NullMarker,
                Operation::NumberedMarker,
            ] {
                with_predecessor(
                    tls,
                    multipart,
                    operation,
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert!(snapshot.existing_etag().is_some());
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let owners = waiting_owners(f);
                        let (command, context) = install_deletion(f, &old, &waiting, operation);
                        assert_eq!(
                            reclaim(&command).is_none(),
                            operation == Operation::NumberedMarker
                        );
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
                        assert_eq!(before.len(), 3);
                        assert_eq!(retained.len(), 2);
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
                        assert_handoff(f, &old, &command);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(waiting_owners(f), owners);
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
                            fresh.existing_etag(),
                            None,
                            "conditions must observe deletion, not the pre-drain object"
                        );
                        assert_eq!(fresh.test_snapshot().session, waiting.session);
                        assert_eq!(fresh.encryption_subject().canonical_bytes(), subject);
                        assert!(fresh
                            .encryption_subject()
                            .matches_encryption(&waiting.session.encryption));
                        assert_eq!(fresh.test_snapshot().generation_id, waiting.generation_id);
                        assert_eq!(
                            fresh.test_snapshot().staging_segments,
                            waiting.staging_segments
                        );
                        let refreshed = fresh.test_reinspection_evidence();
                        assert_eq!(
                            refreshed.0.applied_log_index,
                            context.id().log_index().get()
                        );
                        assert_eq!(
                            (&refreshed.1, refreshed.2, refreshed.3),
                            (&bounds.1, bounds.2, bounds.3)
                        );
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_deletion_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for multipart in [false, true] {
            for point in [(0, APPLY), (4, RELEASE), (4, RETIRE)] {
                with_predecessor(
                    tls,
                    multipart,
                    Operation::Current,
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let owners = waiting_owners(f);
                        let (command, context) =
                            install_deletion(f, &old, &waiting, Operation::Current);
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
                            assert_eq!(
                                creation::reservations(f, &command),
                                before,
                                "no release before all-member convergence"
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
                        assert_eq!(waiting_owners(f), owners);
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
                        assert_handoff(f, &old, &command);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(waiting_owners(f), owners);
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
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(fresh.existing_etag(), None);
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_deletion_refuses_retirement_after_reclaim_custody_damage() {
    for tls in [false, true] {
        for multipart in [false, true] {
            for damage in ["root", "reference"] {
                with_predecessor(
                    tls,
                    multipart,
                    Operation::NullMarker,
                    |f, client, session, window, expected, old| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let owners = waiting_owners(f);
                        let (command, context) =
                            install_deletion(f, &old, &waiting, Operation::NullMarker);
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
                        assert_handoff(f, &old, &command);
                        let node = f.node(NodeId::new(4));
                        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                        if damage == "root" {
                            let table = if multipart {
                                "multipart_reclaims"
                            } else {
                                "object_segments_reclaims"
                            };
                            assert_eq!(
                                pg.conn
                                    .execute(&format!("DELETE FROM {table}"), [])
                                    .unwrap(),
                                1
                            );
                        } else {
                            assert_ne!(old.subject.id.attempt, waiting.session.session_id);
                            assert_eq!(
                                pg.conn
                                    .execute(
                                        "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                        [old.subject.id.attempt.as_str()]
                                    )
                                    .unwrap(),
                                1
                            );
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
                            .expect("damaged reclaim cannot retire");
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
                        assert_eq!(waiting_owners(f), owners);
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
