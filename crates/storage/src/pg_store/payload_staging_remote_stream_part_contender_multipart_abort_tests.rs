// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-MPU abort metadata custody, not physical deletion or payload readback.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
    multipart_abort::assert_aborted,
    multipart_completion::stage_owner_set,
    object_publication::{apply_all, prepare_next_waiting_append},
};
use super::multipart_completion::{assert_closed_error, seed_upload};
use super::object_publication::with_prepared_scene;
use super::*;
use crate::metadata_command::AbortMultipartUploadCommand;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn payload(command: &MetadataCommandEnvelope) -> &AbortMultipartUploadCommand {
    let MetadataCommandPayload::AbortMultipartUpload(body) = command.payload() else {
        unreachable!()
    };
    body
}

fn current_objects(f: &Mixed, owner: &StagingOwnerRecord) -> Vec<Option<crate::StoredObject>> {
    (0..5)
        .map(|n| {
            let node = f.node(NodeId::new(n));
            let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
            match pg.get_object_version(
                &owner.subject.bucket,
                &owner.subject.key,
                crate::VersionId::Null,
            ) {
                Ok(object) => Some(object),
                Err(crate::MetadataError::ObjectNotFound) => None,
                Err(error) => panic!("{error}"),
            }
        })
        .collect()
}

fn stage_attempts(
    f: &mut Mixed,
    same_upload: bool,
    count: Option<usize>,
) -> (StagingOwnerRecord, Vec<StagingOwnerRecord>) {
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, multipart_target());
    let template = if same_upload {
        waiting.clone()
    } else {
        seed_upload(f, &waiting)
    };
    let owners = count.map_or_else(Vec::new, |count| stage_owner_set(f, &template, count));
    for (index, owner) in owners.iter().enumerate() {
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
        assert_ne!(
            owner.subject.payload_generation,
            waiting.subject.payload_generation
        );
        for other in &owners[..index] {
            assert_ne!(
                owner.subject.payload_generation,
                other.subject.payload_generation
            );
        }
    }
    prepare_next_waiting_append(f, &waiting);
    (template, owners)
}

fn install(
    f: &Mixed,
    template: &StagingOwnerRecord,
    waiting: &StagingOwnerRecord,
    same_upload: bool,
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
        let StagingTarget::UploadPart { upload_id, .. } = &waiting.subject.target else {
            unreachable!()
        };
        assert_eq!(body.upload_id == *upload_id, same_upload);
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
            usize::from(count.is_some()) * 2 + usize::from(same_upload)
        );
        assert_eq!(
            body.cleanup.stream_upload_segments.len(),
            count.unwrap_or(0)
                + if same_upload {
                    waiting.references.len()
                } else {
                    0
                }
        );
        assert_eq!(
            body.cleanup
                .stream_uploads
                .iter()
                .any(|s| s.session_id == waiting.subject.id.attempt),
            same_upload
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
    complete_pending::install(
        &mut ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
            .unwrap()
            .into_submission(),
        &node.get_pg(context.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let proof = &payload(&command).bucket_write_reservation;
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
    (command, context)
}

fn success_matrix(tls: bool, same_upload: bool) {
    for count in [None, Some(0), Some(2)] {
        for displaced in [None, Some(false), Some(true)] {
            with_prepared_scene(
                tls,
                displaced,
                |f| stage_attempts(f, same_upload, count),
                |f, client, session, preparation, old, (template, mut owners)| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let objects = current_objects(f, &waiting[0].0);
                    let held = creation::reservations(f);
                    if same_upload {
                        owners.push(waiting[0].0.clone());
                    }
                    let (command, context) =
                        install(f, &template, &waiting[0].0, same_upload, count);
                    assert_eq!(creation::reservations(f).len(), held.len() + 1);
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
                    assert_aborted(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                    assert_settled(f, &context, false);
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(*events.lock().unwrap(), expected_events(true));
                    let before = f.observe();
                    if same_upload {
                        let failure = after
                            .reinspect_remote(client, session)
                            .err()
                            .expect("aborted MPU cannot revive a waiting session");
                        assert_closed_error(failure.error());
                        let failure = failure
                            .retry_remote(client, session)
                            .err()
                            .expect("retry cannot revive a aborted MPU");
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
                    }
                    assert_eq!(f.observe(), before);
                    assert_eq!(current_objects(f, &waiting[0].0), objects);
                    assert_aborted(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_multipart_abort_unix_independent_upload() {
    success_matrix(false, false);
}
#[test]
fn staging_remote_stream_part_contender_multipart_abort_tls_independent_upload() {
    success_matrix(true, false);
}
#[test]
fn staging_remote_stream_part_contender_multipart_abort_unix_same_upload() {
    success_matrix(false, true);
}
#[test]
fn staging_remote_stream_part_contender_multipart_abort_tls_same_upload() {
    success_matrix(true, true);
}

fn retry_matrix(tls: bool) {
    for same_upload in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_prepared_scene(
                tls,
                Some(true),
                |f| stage_attempts(f, same_upload, Some(1)),
                |f, client, session, preparation, old, (template, mut owners)| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let objects = current_objects(f, &waiting[0].0);
                    let held = creation::reservations(f);
                    if same_upload {
                        owners.push(waiting[0].0.clone());
                    }
                    let (command, context) =
                        install(f, &template, &waiting[0].0, same_upload, Some(1));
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
                        assert_eq!(
                            creation::reservations(f),
                            before_release,
                            "release waits for all replicas"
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
                        assert_eq!(
                            applied,
                            if point.0 == NodeId::new(0) {
                                vec![0]
                            } else {
                                vec![0, 4]
                            }
                        );
                        for (n, (owner, _)) in waiting.iter().enumerate() {
                            let node = f.node(NodeId::new(n as u32));
                            let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            if applied.contains(&(n as u32)) {
                                abort::assert_aborted(&pg, &command, &owners);
                            } else {
                                assert_eq!(
                                    pg.get_multipart_upload(&payload(&command).upload_id)
                                        .unwrap(),
                                    payload(&command).cleanup.upload
                                );
                                for retained in &owners {
                                    assert_eq!(append::load(&pg, retained), *retained);
                                }
                            }
                            let expected = if same_upload && applied.contains(&(n as u32)) {
                                close::expected_closed(owner)
                            } else {
                                owner.clone()
                            };
                            assert_eq!(append::load(&pg, owner), expected);
                            read.finish().unwrap();
                        }
                    } else {
                        assert_aborted(f, &command, &owners, old.as_ref().map(|(o, _)| o));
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
                    if !same_upload {
                        assert_eq!(retained(f), waiting);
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
                    assert_aborted(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                    assert_settled(f, &context, false);
                    assert_eq!(creation::reservations(f), held);
                    let sequence: Vec<_> = expected_events(true)
                        .into_iter()
                        .flat_map(|p| if p == point { vec![p, p] } else { vec![p] })
                        .collect();
                    assert_eq!(*events.lock().unwrap(), sequence);
                    if same_upload {
                        let failure = after
                            .reinspect_remote(client, session)
                            .err()
                            .expect("aborted upload");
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
                    assert_eq!(current_objects(f, &waiting[0].0), objects);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_multipart_abort_unix_retries_only_unconfirmed_work() {
    retry_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_multipart_abort_tls_retries_only_unconfirmed_work() {
    retry_matrix(true);
}

fn damage_matrix(tls: bool) {
    // All part/session owner classes, plus the waiting session's allocated and
    // unused windows. An empty active attempt has only its initial unused slot.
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
        (6, 0),
        (6, 2),
    ] {
        with_prepared_scene(
            tls,
            None,
            |f| stage_attempts(f, true, Some(1)),
            |f, client, session, preparation, _, (template, mut owners)| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = retained(f);
                let held = creation::reservations(f);
                owners.push(waiting[0].0.clone());
                let (command, context) = install(f, &template, &waiting[0].0, true, Some(1));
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
                assert_aborted(f, &command, &owners, None);
                let node = f.node(NodeId::new(4));
                {
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![owners[owner_index].subject.id.attempt, window_index]).unwrap(), 1);
                }
                enabled.store(false, Ordering::SeqCst);
                let before = (f.observe(), f.shadows(), creation::reservations(f));
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("damaged abort custody cannot retire");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .starts_with("UploadPart contender retirement:"),
                    "{}",
                    failure.error()
                );
                let observed = failure.test_remote_observations(NodeId::new(4));
                assert_eq!(observed.3, Some(Reservation::Released));
                assert_eq!(observed.4, Some(Retirement::Unconfirmed));
                assert_eq!(creation::reservations(f), held);
                let attempts = events.lock().unwrap().len();
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("damage remains fail-closed");
                assert_eq!(failure.test_remote_observations(NodeId::new(4)), observed);
                assert_eq!(
                    &events.lock().unwrap()[attempts..],
                    &[(NodeId::new(4), RETIRE)]
                );
                assert_eq!(
                    (f.observe(), f.shadows(), creation::reservations(f)),
                    before
                );
                let attempted = events.lock().unwrap().clone();
                drop(failure);
                assert_eq!(*events.lock().unwrap(), attempted, "Drop cannot retry");
                assert_eq!(
                    (f.observe(), f.shadows(), creation::reservations(f)),
                    before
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
            },
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_multipart_abort_unix_requires_every_retained_window() {
    damage_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_multipart_abort_tls_requires_every_retained_window() {
    damage_matrix(true);
}
