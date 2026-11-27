// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only, already-pending authenticated abandonment cleanup. Tombstone
//! setup is owner-local; this tests remote discovery/draining, not its preparation
//! or physical deletion. In-progress uploads retain production provisional keys.
use super::object_publication::{
    apply_all, load, prepare_next_waiting_append, stage_attempt, with_prepared_scene,
};
use super::*;
use crate::metadata_command::{AbortStreamUploadCommand, CommitStreamPartCommand};
use crate::node_runtime::pg_store::payload_staging::{
    abandonment::source::PartFinalizationSource, TerminalSlotWork,
};
use crate::node_runtime::traits::DurableBucketWriteReservationAcquire;

pub(in super::super::super) struct Cleanup {
    pub(in super::super::super) before: StagingOwnerRecord,
    pub(in super::super::super) source: MetadataCommandEnvelope,
    pub(in super::super::super) published_proof: Option<BucketWriteReservationProof>,
}

pub(in super::super::super) fn source(cleanup: &Cleanup) -> &CommitStreamPartCommand {
    let MetadataCommandPayload::CommitStreamPart(part) = cleanup.source.payload() else {
        unreachable!()
    };
    part
}

fn stage(f: &mut Mixed, count: usize, published: bool) -> Cleanup {
    apply_all(f, &f.context);
    let (waiting, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
    let mut template = part_publication::seed_upload(f);
    template.subject.id.attempt = crate::tests::stream_session_id("lost-finalizer");
    let owner = stage_attempt(f, template, count);
    let cleanup = capture(f, &owner, published);
    prepare_next_waiting_append(f, &waiting);
    cleanup
}

pub(in super::super::super) fn capture(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    published: bool,
) -> Cleanup {
    let mut command = part_publication::command(f, owner);
    let published_proof = if published {
        apply_all(f, &abandonment::source_context(&command));
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(part) = &mut payload else {
            unreachable!()
        };
        let proof = part.bucket_write_reservation.clone();
        part.bucket_write_reservation
            .reservation_id
            .push_str("-abandoned");
        let node = f.node(NodeId::new(4));
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        command = MetadataCommandEnvelope::new(
            complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id(),
            payload,
        );
        Some(proof)
    } else {
        None
    };
    let before = load(f, owner);
    let source_context = abandonment::source_context(&command);
    let encoded = source_context.encode_command().unwrap();
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        pg.test_record_complete_command_abandoned(member, &encoded)
            .unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    Cleanup {
        before,
        source: command,
        published_proof,
    }
}

fn install(
    f: &Mixed,
    cleanup: &Cleanup,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
) -> ContextualCommand {
    let context = install_context(f, cleanup);
    let node = f.node(NodeId::new(4));
    let proof = &source(cleanup).bucket_write_reservation;
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, context.id().pg_id().get());
    let pg = node.get_pg(bucket_pg).unwrap();
    terminal_release::seed_pg_reservations(
        &pg,
        proof,
        waiting.session.bucket_write_reservation.as_ref(),
    );
    if let Some(proof) = &cleanup.published_proof {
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
    }
    pg.refresh_metadata_command_state_digest().unwrap();
    context
}

pub(in super::super::super) fn install_context(f: &Mixed, cleanup: &Cleanup) -> ContextualCommand {
    let node = f.node(NodeId::new(4));
    let context = {
        let pg = node.get_pg(cleanup.before.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let payload = if cleanup.published_proof.is_some() {
            MetadataCommandPayload::AbortStreamUpload(Box::new(AbortStreamUploadCommand {
                bucket: cleanup.before.subject.bucket.clone(),
                key: cleanup.before.subject.key.clone(),
                session_id: cleanup.before.subject.id.attempt.clone(),
                staged_segments: Vec::new(),
                stream_create_bucket_write_reservation: None,
            }))
        } else {
            close::command(&pg, &cleanup.before).payload().clone()
        };
        ContextualCommand::abandoned_part(
            PartFinalizationSource::capture_for_test(&cleanup.source)
                .unwrap()
                .bind_cleanup(MetadataCommandEnvelope::new(id, payload), &topology())
                .unwrap(),
            &topology(),
        )
        .unwrap()
    };
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::AbandonedPart
    );
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(
        &mut copy.into_submission(),
        &node.get_pg(context.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    context
}

pub(in super::super::super) fn expected(cleanup: &Cleanup) -> StagingOwnerRecord {
    let proof = StagingBucketResource::capture(
        &source(cleanup).bucket_write_reservation,
        PgId::new(topology().bucket_pg_for(&cleanup.before.subject.bucket)),
    );
    let mut owner = cleanup.before.clone();
    if owner.lifecycle == StagingLifecycle::Active {
        owner = close::expected_closed(&owner);
        owner.resources.finalization = ResourceResponsibility::ReleaseDue(proof);
    } else {
        assert_eq!(owner.lifecycle, StagingLifecycle::Published);
        owner.resources.abandoned_finalizations.push(proof);
    }
    owner
}

pub(in super::super::super) fn assert_custody(f: &Mixed, cleanup: &Cleanup) {
    let command = source(cleanup);
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(cleanup.before.subject.object_pg.get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, &cleanup.before), expected(cleanup));
        assert!(matches!(
            pg.get_stream_upload(&cleanup.before.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(pg
            .list_stream_segments(&cleanup.before.subject.id.attempt)
            .unwrap()
            .is_empty());
        assert!(matches!(
            pg.get_object_generation_reservation(
                &cleanup.before.subject.bucket,
                &cleanup.before.subject.key,
                &cleanup.before.subject.id.attempt,
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        assert_eq!(
            pg.get_multipart_upload(&command.upload.upload_id).unwrap(),
            command.upload
        );
        assert_eq!(
            command.upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        if cleanup.published_proof.is_some() {
            assert_eq!(
                pg.get_multipart_part(&command.upload.upload_id, command.part.part_number)
                    .unwrap(),
                command.part
            );
            assert_eq!(
                pg.get_multipart_part_segments_for_upload_part(
                    &command.bucket,
                    &command.key,
                    &command.upload.upload_id,
                    command.part.part_number,
                )
                .unwrap(),
                command.segments
            );
        } else {
            assert!(matches!(
                pg.get_multipart_part(&command.upload.upload_id, command.part.part_number),
                Err(crate::MetadataError::PartNotFound { .. })
            ));
        }
        read.finish().unwrap();
    }
}

fn kept(f: &Mixed, cleanup: &Cleanup) -> Vec<crate::BucketWriteReservationRecord> {
    let records = creation::reservations(f, &cleanup.source);
    assert_eq!(
        records.len(),
        if cleanup.published_proof.is_some() {
            4
        } else {
            3
        }
    );
    records
        .into_iter()
        .filter(|r| !source(cleanup).bucket_write_reservation.matches_record(r))
        .collect()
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
fn staging_remote_stream_put_contender_finalizer_preserves_exact_custody_and_reinspects() {
    for tls in [false, true] {
        for published in [false, true] {
            for count in [0, 2] {
                with_prepared_scene(
                    tls,
                    Some(published),
                    |f| stage(f, count, published),
                    |f, client, session, window, expected, current, cleanup| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                        let owners = deletion::waiting_owners(f);
                        let context = install(f, &cleanup, &waiting);
                        let kept = kept(f, &cleanup);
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
                        assert_custody(f, &cleanup);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(deletion::waiting_owners(f), owners);
                        assert_eq!(creation::reservations(f, &cleanup.source), kept);
                        assert_eq!(*events.lock().unwrap(), sequence());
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
                        assert_eq!(
                            object_publication::load(f, current.as_ref().unwrap()),
                            current.unwrap()
                        );
                        assert_eq!(f.shadows(), shadows);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_finalizer_retries_only_unconfirmed_work() {
    for tls in [false, true] {
        for published in [false, true] {
            for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
                with_prepared_scene(
                    tls,
                    None,
                    |f| stage(f, 2, published),
                    |f, client, session, window, expected, _, cleanup| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let owners = deletion::waiting_owners(f);
                        let context = install(f, &cleanup, &waiting);
                        let before = creation::reservations(f, &cleanup.source);
                        let kept = kept(f, &cleanup);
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
                            assert_eq!(creation::reservations(f, &cleanup.source), before);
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
                            assert_custody(f, &cleanup);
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
                            assert_eq!(creation::reservations(f, &cleanup.source), kept);
                        }
                        assert_eq!(deletion::waiting_owners(f), owners);
                        let unchanged = (
                            f.observe(),
                            events.lock().unwrap().clone(),
                            creation::reservations(f, &cleanup.source),
                        );
                        let failure = crate::clock::with_time_override(bounds.3, || {
                            failure.retry_remote(client, session, &replicas)
                        })
                        .err()
                        .expect("immutable cutoff");
                        assert_eq!(failure.test_remote_observations(point.0), observed);
                        assert_eq!(failure.test_remote_evidence(), bounds);
                        assert_eq!(
                            (
                                f.observe(),
                                events.lock().unwrap().clone(),
                                creation::reservations(f, &cleanup.source)
                            ),
                            unchanged
                        );
                        enabled.store(false, Ordering::SeqCst);
                        let after = failure
                            .retry_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_custody(f, &cleanup);
                        assert_settled(f, &context, &waiting);
                        assert_eq!(creation::reservations(f, &cleanup.source), kept);
                        assert_eq!(deletion::waiting_owners(f), owners);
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
}

#[test]
fn staging_remote_stream_put_contender_finalizer_retirement_requires_source_bound_owner() {
    for tls in [false, true] {
        for published in [false, true] {
            for (count, damage) in [(0, "window"), (2, "window"), (2, "proof"), (2, "identity")] {
                with_prepared_scene(
                    tls,
                    None,
                    |f| stage(f, count, published),
                    |f, client, session, window, expected, _, cleanup| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let waiting = snapshot.test_snapshot().clone();
                        let owners = deletion::waiting_owners(f);
                        let context = install(f, &cleanup, &waiting);
                        let kept = kept(f, &cleanup);
                        let enabled = Arc::new(AtomicBool::new(true));
                        let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let shadows = f.shadows();
                        let failure = snapshot
                            .into_reinspection()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .finish_remote(client, session, &replicas)
                            .err()
                            .expect("pause at lost release confirmation");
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
                        let unchanged = (f.observe(), creation::reservations(f, &cleanup.source));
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
                        assert_eq!(
                            (f.observe(), creation::reservations(f, &cleanup.source)),
                            unchanged
                        );
                        assert_eq!(creation::reservations(f, &cleanup.source), kept);
                        assert_eq!(deletion::waiting_owners(f), owners);
                        assert_eq!(f.shadows(), shadows);
                        assert_eq!(
                            node.get_pg(context.id().pg_id().get())
                                .unwrap()
                                .conn
                                .query_row(
                                    "SELECT count(*) FROM metadata_command_pending_slot",
                                    [],
                                    |r| r.get::<_, u64>(0),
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
