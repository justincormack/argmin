// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only whole-MPU abort beside a waiting remote streamed PUT.
//! Retirement preserves cleanup owners; it is not physical deletion authority.
use super::super::super::super::stream_put_terminal::{evidence, input};
use super::object_publication::{apply_all, with_prepared_scene};
use super::*;
use crate::metadata_command::AbortMultipartUploadCommand;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn payload(command: &MetadataCommandEnvelope) -> &AbortMultipartUploadCommand {
    let MetadataCommandPayload::AbortMultipartUpload(body) = command.payload() else {
        unreachable!()
    };
    body
}

fn stage(f: &mut Mixed, count: Option<usize>) -> (StagingOwnerRecord, Vec<StagingOwnerRecord>) {
    if let Some(count) = count {
        let owners = multipart_completion::stage_attempts(f, count);
        (owners[0].clone(), owners)
    } else {
        apply_all(f, &f.context);
        let (waiting, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
        let template = part_publication::seed_upload(f);
        object_publication::prepare_next_waiting_append(f, &waiting);
        (template, Vec::new())
    }
}

fn prepare(
    f: &Mixed,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
    template: &StagingOwnerRecord,
    count: Option<usize>,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let command = {
        let pg = node.get_pg(template.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = abort::command(&pg, template);
        let MetadataCommandPayload::AbortMultipartUpload(mut body) = raw.payload().clone() else {
            unreachable!()
        };
        body.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        assert_eq!(
            body.cleanup.parts.len(),
            if count.is_some() { 3 } else { 0 }
        );
        assert_eq!(
            body.cleanup.streaming_segments.len(),
            count.unwrap_or(0) * 3
        );
        assert_eq!(
            body.cleanup.stream_uploads.len(),
            if count.is_some() { 2 } else { 0 }
        );
        assert_eq!(
            body.cleanup.stream_upload_segments.len(),
            count.unwrap_or(0)
        );
        assert_eq!(
            body.cleanup.upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::AbortMultipartUpload(body))
    };
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartAbort
    );
    let copy = ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    complete_pending::install(
        &mut copy.into_submission(),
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
    (command, context)
}

pub(in super::super::super) fn assert_aborted(
    f: &Mixed,
    command: &MetadataCommandEnvelope,
    owners: &[StagingOwnerRecord],
    current: Option<&StagingOwnerRecord>,
) {
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        abort::assert_aborted(&pg, command, owners);
        if let Some(current) = current {
            assert_eq!(
                append::load(&pg, current),
                *current,
                "abort cannot displace the current object's owner"
            );
        } else {
            assert!(
                matches!(
                    pg.get_object_version(
                        &payload(command).bucket,
                        &payload(command).key,
                        crate::VersionId::Null
                    ),
                    Err(crate::MetadataError::ObjectNotFound)
                ),
                "abort is not an object publication"
            );
        }
        read.finish().unwrap();
    }
}

fn sequence() -> Vec<(NodeId, Kind)> {
    vec![
        (NodeId::new(4), PUBLISH),
        (NodeId::new(0), APPLY),
        (NodeId::new(4), APPLY),
        (NodeId::new(4), RELEASE),
        (NodeId::new(4), RETIRE),
    ]
}

#[test]
fn staging_remote_stream_put_contender_multipart_abort_retains_all_attempts_and_current_object() {
    for tls in [false, true] {
        for count in [None, Some(0), Some(2)] {
            for current in [None, Some(false), Some(true)] {
                with_prepared_scene(
                    tls,
                    current,
                    |f| stage(f, count),
                    |f, client, session, window, expected, old, (template, owners)| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let waiting_owners = deletion::waiting_owners(f);
                        let (command, context) = prepare(f, &waiting, &template, count);
                        let retained = part_publication::retained_reservations(f, &command);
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
                        assert_aborted(f, &command, &owners, old.as_ref());
                        assert_settled(f, &context, &waiting);
                        assert_eq!(deletion::waiting_owners(f), waiting_owners);
                        assert_eq!(creation::reservations(f, &command), retained);
                        assert_eq!(*events.lock().unwrap(), sequence());
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(fresh.test_snapshot(), &waiting, "abort changes neither the waiting session nor current-object comparison");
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
                        // The builder may refresh created_at, but must retain the
                        // exact original manifest and generation for displacement.
                        let mut expected_reclaim = waiting.stale_payload.clone();
                        if let Some(root) = &mut expected_reclaim {
                            use crate::metadata_command::ObjectPayloadReclaimCommand as R;
                            match root {
                                R::Segments(r) => {
                                    r.created_at = object::payload(&next).last_modified_millis
                                }
                                R::Multipart(r) => {
                                    r.created_at = object::payload(&next).last_modified_millis
                                }
                            }
                        }
                        assert_eq!(object::payload(&next).stale_payload, expected_reclaim);
                        assert_aborted(f, &command, &owners, old.as_ref());
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_multipart_abort_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_prepared_scene(
                tls,
                Some(true),
                |f| stage(f, Some(1)),
                |f, client, session, window, expected, old, (template, owners)| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let waiting_owners = deletion::waiting_owners(f);
                    let (command, context) = prepare(f, &waiting, &template, Some(1));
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
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            if n == 0 || (point.0 == NodeId::new(4) && n == 4) {
                                abort::assert_aborted(&pg, &command, &owners);
                            } else {
                                assert_eq!(
                                    pg.get_multipart_upload(&payload(&command).upload_id)
                                        .unwrap(),
                                    payload(&command).cleanup.upload
                                );
                                for owner in &owners {
                                    assert_eq!(append::load(&pg, owner), *owner);
                                }
                            }
                            read.finish().unwrap();
                        }
                    } else {
                        assert_aborted(f, &command, &owners, old.as_ref());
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
                    let unchanged = (
                        f.observe(),
                        events.lock().unwrap().clone(),
                        creation::reservations(f, &command),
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
                            creation::reservations(f, &command)
                        ),
                        unchanged
                    );
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_aborted(f, &command, &owners, old.as_ref());
                    assert_settled(f, &context, &waiting);
                    assert_eq!(creation::reservations(f, &command), retained);
                    assert_eq!(deletion::waiting_owners(f), waiting_owners);
                    let mut expected = Vec::new();
                    for event in sequence() {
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

#[test]
fn staging_remote_stream_put_contender_multipart_abort_retirement_requires_retained_windows() {
    for tls in [false, true] {
        // Selected parts (all become unreferenced), active replacement, empty
        // active session and previously closed attempt; allocated/future windows.
        for (owner_index, window_index) in [
            (0, 0),
            (0, 1),
            (1, 0),
            (2, 0),
            (3, 0),
            (3, 1),
            (4, 0),
            (5, 0),
            (5, 1),
        ] {
            with_prepared_scene(
                tls,
                None,
                |f| stage(f, Some(1)),
                |f, client, session, window, expected, _, (template, owners)| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let waiting = snapshot.test_snapshot().clone();
                    let waiting_owners = deletion::waiting_owners(f);
                    let (command, context) = prepare(f, &waiting, &template, Some(1));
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
                    assert_aborted(f, &command, &owners, None);
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![owners[owner_index].subject.id.attempt, window_index]).unwrap(), 1);
                    drop(pg);
                    enabled.store(false, Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damaged retained owner");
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
                    let before = (f.observe(), creation::reservations(f, &command));
                    let attempts = events.lock().unwrap().len();
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damage still blocks retirement");
                    assert_eq!(failure.test_remote_observations(NodeId::new(4)), observed);
                    assert_eq!(
                        &events.lock().unwrap()[attempts..],
                        &[(NodeId::new(4), RETIRE)]
                    );
                    assert_eq!((f.observe(), creation::reservations(f, &command)), before);
                    let attempted = events.lock().unwrap().clone();
                    drop(failure);
                    assert_eq!((f.observe(), creation::reservations(f, &command)), before);
                    assert_eq!(*events.lock().unwrap(), attempted, "no hidden Drop retry");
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
