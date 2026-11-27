// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only whole-MPU completion beside a waiting remote UploadPart.
//! These tests establish custody, not physical cleanup or payload readback.
use super::super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
    multipart_completion::{assert_complete, stage_owner_set},
    object_publication::{apply_all, prepare_next_waiting_append},
};
use super::object_publication::with_prepared_scene;
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;
use crate::VersionId;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

pub(super) fn assert_closed_error(
    error: &crate::node_runtime::pg_store::StagingWindowConfirmationError,
) {
    let crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
        StoreError::StorageRpc { detail, .. },
    ) = error
    else {
        panic!("expected authenticated remote rejection: {error}");
    };
    assert!(
        detail
            .as_str()
            .contains("confirmation owner/frontier differs"),
        "{}",
        detail.as_str()
    );
}

pub(super) fn seed_upload(f: &Mixed, waiting: &StagingOwnerRecord) -> StagingOwnerRecord {
    let node = f.node(NodeId::new(4));
    let upload_id = crate::tests::multipart_upload_id("completion-peer");
    let command = {
        let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                    crate::CreateMultipartUploadReq {
                        upload_id: upload_id.clone(),
                        bucket: waiting.subject.bucket.clone(),
                        key: waiting.subject.key.clone(),
                        tags: None,
                        metadata_blob: Default::default(),
                        system_metadata_blob: Default::default(),
                        initiator: crate::OwnerIdentity::from_principal("owner"),
                        owner: crate::OwnerIdentity::from_principal("owner"),
                        acl_grants: Default::default(),
                        public_read: false,
                        object_lock: Default::default(),
                        checksum: None,
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                    pg.next_generation_id(&waiting.subject.bucket, &waiting.subject.key)
                        .unwrap(),
                    None,
                    1_000,
                    proof(
                        &waiting.subject,
                        CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
                    ),
                ),
            )),
        )
    };
    apply_all(f, &context(&command));
    let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
    let upload = pg.get_multipart_upload(&upload_id).unwrap();
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    let mut template = waiting.clone();
    let StagingTarget::UploadPart { part_number, .. } = waiting.subject.target else {
        unreachable!()
    };
    template.subject.target = StagingTarget::UploadPart {
        upload_id,
        upload_generation: upload.object_generation_id,
        part_number,
    };
    template
}

fn stage_attempts(f: &mut Mixed, same_upload: bool, count: usize) -> Vec<StagingOwnerRecord> {
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, multipart_target());
    let template = if same_upload {
        waiting.clone()
    } else {
        seed_upload(f, &waiting)
    };
    let owners = stage_owner_set(f, &template, count);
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
    owners
}

fn install(
    f: &Mixed,
    owners: &[StagingOwnerRecord],
    waiting: &StagingOwnerRecord,
    same_upload: bool,
    count: usize,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> (MetadataCommandEnvelope, ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let command = {
        let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = completion::command(&pg, &owners[0], VersionId::Null);
        let MetadataCommandPayload::CommitMultipartObject(mut commit) = raw.payload().clone()
        else {
            unreachable!()
        };
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        commit.stale_payload = stale.cloned().map(|mut root| {
            match &mut root {
                ObjectPayloadReclaimCommand::Segments(r) => {
                    r.created_at = commit.last_modified_millis
                }
                ObjectPayloadReclaimCommand::Multipart(r) => {
                    r.created_at = commit.last_modified_millis
                }
            }
            root
        });
        let StagingTarget::UploadPart { upload_id, .. } = &waiting.subject.target else {
            unreachable!()
        };
        assert_eq!(commit.upload_id == *upload_id, same_upload);
        assert_eq!(
            commit
                .parts
                .iter()
                .map(|p| p.part_number)
                .collect::<Vec<_>>(),
            [3, 11]
        );
        assert_eq!(
            commit
                .omitted_parts
                .iter()
                .map(|p| p.part_number)
                .collect::<Vec<_>>(),
            [7]
        );
        assert_eq!(commit.stream_uploads.len(), if same_upload { 3 } else { 2 });
        assert_eq!(commit.selected_streaming_segments.len(), count * 2);
        assert_eq!(commit.omitted_streaming_segments.len(), count);
        assert_eq!(
            commit.stream_upload_segments.len(),
            count
                + if same_upload {
                    waiting.references.len()
                } else {
                    0
                }
        );
        assert_eq!(
            commit
                .stream_uploads
                .iter()
                .any(|s| s.session_id == waiting.subject.id.attempt),
            same_upload
        );
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitMultipartObject(commit))
    };
    let context = context(&command);
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartCompletion
    );
    complete_pending::install(
        &mut self::context(&command).into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    let proof = &completion::payload(&command).bucket_write_reservation;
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

fn success_matrix(tls: bool, same_upload: bool) {
    for count in [0, 2] {
        for displaced in [None, Some(false), Some(true)] {
            with_prepared_scene(
                tls,
                displaced,
                |f| stage_attempts(f, same_upload, count),
                |f, client, session, preparation, old, mut owners| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    if same_upload {
                        owners.push(waiting[0].0.clone());
                    }
                    let (command, context) = install(
                        f,
                        &owners,
                        &waiting[0].0,
                        same_upload,
                        count,
                        old.as_ref().map(|(_, r)| r),
                    );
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
                    assert_complete(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                    assert_settled(f, &context, false);
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(*events.lock().unwrap(), expected_events(true));
                    let before = f.observe();
                    if same_upload {
                        let failure = after
                            .reinspect_remote(client, session)
                            .err()
                            .expect("completed MPU cannot revive a waiting session");
                        assert_closed_error(failure.error());
                        let failure = failure
                            .retry_remote(client, session)
                            .err()
                            .expect("retry cannot revive a completed MPU");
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
                    assert_complete(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                    assert_eq!(creation::reservations(f), held);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_completion_unix_independent_upload() {
    success_matrix(false, false);
}
#[test]
fn staging_remote_stream_part_contender_completion_tls_independent_upload() {
    success_matrix(true, false);
}
#[test]
fn staging_remote_stream_part_contender_completion_unix_same_upload() {
    success_matrix(false, true);
}
#[test]
fn staging_remote_stream_part_contender_completion_tls_same_upload() {
    success_matrix(true, true);
}

fn retry_matrix(tls: bool) {
    for same_upload in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_prepared_scene(
                tls,
                Some(true),
                |f| stage_attempts(f, same_upload, 1),
                |f, client, session, preparation, old, mut owners| {
                    let submission = preparation
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = creation::reservations(f);
                    if same_upload {
                        owners.push(waiting[0].0.clone());
                    }
                    let (command, context) = install(
                        f,
                        &owners,
                        &waiting[0].0,
                        same_upload,
                        1,
                        old.as_ref().map(|(_, r)| r),
                    );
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
                            let expected = if same_upload && applied.contains(&(n as u32)) {
                                close::expected_closed(owner)
                            } else {
                                owner.clone()
                            };
                            assert_eq!(append::load(&pg, owner), expected);
                            read.finish().unwrap();
                        }
                    } else {
                        assert_complete(f, &command, &owners, old.as_ref().map(|(o, _)| o));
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
                    assert_complete(f, &command, &owners, old.as_ref().map(|(o, _)| o));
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
                            .expect("completed upload");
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
fn staging_remote_stream_part_contender_completion_unix_retries_only_unconfirmed_work() {
    retry_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_completion_tls_retries_only_unconfirmed_work() {
    retry_matrix(true);
}

fn damage_matrix(tls: bool) {
    for damage in [
        "selected",
        "omitted",
        "active",
        "empty-active",
        "waiting",
        "displaced-standard",
        "displaced-multipart",
    ] {
        with_prepared_scene(
            tls,
            Some(damage == "displaced-multipart"),
            |f| stage_attempts(f, true, 1),
            |f, client, session, preparation, old, mut owners| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = retained(f);
                let held = creation::reservations(f);
                owners.push(waiting[0].0.clone());
                let (command, context) = install(
                    f,
                    &owners,
                    &waiting[0].0,
                    true,
                    1,
                    old.as_ref().map(|(_, r)| r),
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
                assert_complete(f, &command, &owners, old.as_ref().map(|(o, _)| o));
                let node = f.node(NodeId::new(4));
                {
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    let changed = match damage {
                        "selected" => pg
                            .conn
                            .execute(
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                [owners[0].subject.id.attempt.as_str()],
                            )
                            .unwrap(),
                        "omitted" | "active" | "empty-active" | "waiting" => {
                            let index = match damage {
                                "omitted" => 1,
                                "active" => 3,
                                "empty-active" => 4,
                                _ => 6,
                            };
                            pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", [owners[index].subject.id.attempt.as_str()]).unwrap()
                        }
                        "displaced-standard" | "displaced-multipart" => {
                            let table = if damage == "displaced-standard" {
                                "object_segments_reclaims"
                            } else {
                                "multipart_reclaims"
                            };
                            pg.conn
                                .execute(
                                    &format!("DELETE FROM {table} WHERE bucket = ?1 AND key = ?2"),
                                    rusqlite::params![
                                        waiting[0].0.subject.bucket,
                                        waiting[0].0.subject.key
                                    ],
                                )
                                .unwrap()
                        }
                        _ => unreachable!(),
                    };
                    assert_eq!(changed, 1);
                }
                enabled.store(false, Ordering::SeqCst);
                let before = (f.observe(), f.shadows(), creation::reservations(f));
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("damaged completion custody cannot retire");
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
                let count = events.lock().unwrap().len();
                drop(failure);
                assert_eq!(events.lock().unwrap().len(), count, "Drop cannot retry");
                assert_eq!(
                    (f.observe(), f.shadows(), creation::reservations(f)),
                    before
                );
                assert_eq!(creation::reservations(f), held);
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
fn staging_remote_stream_part_contender_completion_unix_requires_every_retained_owner() {
    damage_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_completion_tls_requires_every_retained_owner() {
    damage_matrix(true);
}
