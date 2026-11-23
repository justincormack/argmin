// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only part creation beside a waiting PUT. No physical cleanup claim.
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

fn install_creation(
    f: &Mixed,
    waiting: &crate::StreamPutFinalizeStorageSnapshot,
) -> (
    StagingOwnerRecord,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    // Establish an in-progress MPU through complete command application, with
    // its production provisional encryption lineage, on every actual member.
    let upload = draft(f, true);
    for n in 0..5 {
        apply(
            &f.node(NodeId::new(n))
                .get_pg(upload.id().pg_id().get())
                .unwrap(),
            &upload,
        );
    }
    let mut owner = fresh_capture::template(StagingTarget::StreamPut);
    owner.subject.id.attempt = crate::tests::stream_session_id("part-create");
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let upload = pg
        .get_multipart_upload(&crate::tests::multipart_upload_id("remote-contender"))
        .unwrap();
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    let StagingTarget::UploadPart { part_number, .. } = multipart_target() else {
        unreachable!()
    };
    owner.subject.target = StagingTarget::UploadPart {
        upload_id: upload.upload_id,
        upload_generation: upload.object_generation_id,
        part_number,
    };
    owner.subject.id.introduction =
        complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    owner.subject.payload_generation = pg
        .next_generation_id(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
    assert_eq!(owner.subject.bucket, waiting.session.bucket);
    assert_eq!(owner.subject.key, waiting.session.key);
    assert_ne!(owner.subject.payload_generation, waiting.generation_id);
    let command = introduction::command(&owner);
    let context =
        ContextualCommand::from_described(candidate::capture(&pg, &owner, command.clone(), false));
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::UploadPartCreation
    );
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
    drop(pg);
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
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
    (owner, command, context)
}

pub(super) fn reservations(
    f: &Mixed,
    command: &MetadataCommandEnvelope,
) -> Vec<crate::BucketWriteReservationRecord> {
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    f.node(NodeId::new(4))
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap()
        .durable_bucket_write_reservations(&proof.bucket)
        .unwrap()
}

fn assert_created(f: &Mixed, template: &StagingOwnerRecord, command: &MetadataCommandEnvelope) {
    let MetadataCommandPayload::CreateStreamUpload(create) = command.payload() else {
        unreachable!()
    };
    let mut first = None;
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(template.subject.object_pg.get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        let owner = append::load(&pg, template);
        assert_eq!(owner.subject, template.subject);
        assert_eq!(owner.lifecycle, StagingLifecycle::Active);
        assert_eq!(owner.windows.len(), 1);
        assert!(owner.references.is_empty());
        assert_eq!(
            owner.resources.creation,
            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                &create.bucket_write_reservation,
                PgId::new(topology().bucket_pg_for(&owner.subject.bucket))
            ))
        );
        assert!(matches!(
            owner.resources.generation,
            ResourceResponsibility::Live(_)
        ));
        assert_eq!(
            owner.resources.finalization,
            ResourceResponsibility::NoResource
        );
        if let Some(first) = &first {
            assert_eq!(&owner, first);
        } else {
            first = Some(owner);
        }
        let session = pg.get_stream_upload(&template.subject.id.attempt).unwrap();
        assert_eq!(
            crate::StreamUploadCommandRecord::from(&session),
            create.session
        );
        assert_eq!(session.state, crate::StreamUploadState::InProgress);
        assert!(session.bucket_write_reservation.is_none());
        assert_eq!(session.next_segment_vid, create.initial_next_segment_vid);
        assert_eq!(session.cleanup_after, create.cleanup_after);
        assert_eq!(
            session.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        assert_eq!(
            pg.get_object_generation_reservation(
                &template.subject.bucket,
                &template.subject.key,
                &template.subject.id.attempt
            )
            .unwrap(),
            template.subject.payload_generation
        );
        read.finish().unwrap();
    }
}

#[test]
fn staging_remote_stream_put_contender_creation_retains_sessions_and_exact_cleanup_owner() {
    for tls in [false, true] {
        for (appended, origin) in [
            (false, "installed"),
            (true, "inspected"),
            (true, "uncertain"),
        ] {
            with_window(
                tls,
                appended,
                origin,
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let old = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let (owner, command, context) = install_creation(f, &old);
                    let before = reservations(f, &command);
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
                    assert_created(f, &owner, &command);
                    assert_settled(f, &context, &old);
                    assert_eq!(reservations(f, &command), retained);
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
                    assert_eq!(fresh.test_snapshot(), &old);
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

#[test]
fn staging_remote_stream_put_contender_creation_retries_partial_apply_release_and_retirement() {
    for tls in [false, true] {
        for point in [(0, APPLY), (4, APPLY), (4, RELEASE), (4, RETIRE)] {
            with_window(
                tls,
                true,
                "uncertain",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let old = snapshot.test_snapshot().clone();
                    let bounds = snapshot.test_reinspection_evidence();
                    let (owner, command, context) = install_creation(f, &old);
                    let before = reservations(f, &command);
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
                    let observed = failure.test_remote_observations(point.0);
                    assert_eq!(failure.test_remote_evidence(), bounds);
                    if point.1 == APPLY {
                        assert_eq!(observed.2, Applied::Unconfirmed);
                        assert_eq!(
                            reservations(f, &command),
                            before,
                            "no release before the complete cohort"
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
                    } else {
                        assert_created(f, &owner, &command);
                        assert_eq!(reservations(f, &command), retained);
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
                    let unchanged = (f.observe(), events.lock().unwrap().clone());
                    let failure = crate::clock::with_time_override(bounds.3, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("original cutoff");
                    assert_eq!(failure.test_remote_observations(point.0), observed);
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), unchanged);
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_created(f, &owner, &command);
                    assert_settled(f, &context, &old);
                    assert_eq!(reservations(f, &command), retained);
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
                    assert_eq!(fresh.test_snapshot(), &old);
                    assert_eq!(f.shadows(), shadows);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_creation_damaged_custody_blocks_retirement() {
    for tls in [false, true] {
        for damage in ["owner", "window", "creation-proof"] {
            with_window(
                tls,
                true,
                "installed",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let old = snapshot.test_snapshot().clone();
                    let (owner, command, context) = install_creation(f, &old);
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let failure = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost release confirmation before retirement");
                    assert_created(f, &owner, &command);
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    let sql = match damage {
                    "owner" => "DELETE FROM payload_staging_owners WHERE attempt = ?1",
                    "window" => "DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0",
                    "creation-proof" => "UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE attempt = ?1 AND role = 0",
                    _ => unreachable!(),
                };
                    assert_eq!(
                        pg.conn
                            .execute(sql, [owner.subject.id.attempt.as_str()])
                            .unwrap(),
                        1
                    );
                    drop(pg);
                    enabled.store(false, Ordering::SeqCst);
                    let before = (f.observe(), f.shadows(), reservations(f, &command));
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damaged creation owner cannot retire");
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
                    let event_count = events.lock().unwrap().len();
                    drop(failure);
                    assert_eq!(
                        events.lock().unwrap().len(),
                        event_count,
                        "Drop must not retry"
                    );
                    assert_eq!(
                        (f.observe(), f.shadows(), reservations(f, &command)),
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
                    assert_eq!(
                        pg.get_stream_upload(&old.session.session_id).unwrap(),
                        old.session
                    );
                },
            );
        }
    }
}
