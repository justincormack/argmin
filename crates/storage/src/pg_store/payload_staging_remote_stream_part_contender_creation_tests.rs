// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only creation beside a waiting UploadPart; no physical cleanup claim.
use super::*;
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::payload_staging::{capture::StagingCapture, TerminalSlotWork};
use crate::types::AdmittedRouteEffectFence;

fn prepare(
    f: &Mixed,
    waiting: &StagingOwnerRecord,
    same_part: bool,
) -> (
    StagingOwnerRecord,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let mut owner = waiting.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id("part-create");
    let StagingTarget::UploadPart {
        upload_id,
        upload_generation,
        part_number,
    } = &mut owner.subject.target
    else {
        unreachable!()
    };
    if !same_part {
        *part_number += 1;
    }
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let upload = pg.get_multipart_upload(upload_id).unwrap();
    *upload_generation = upload.object_generation_id;
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    owner.subject.id.introduction =
        complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
    owner.subject.payload_generation = pg
        .next_generation_id(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    assert_ne!(
        owner.subject.payload_generation,
        pg.get_object_generation_reservation(
            &waiting.subject.bucket,
            &waiting.subject.key,
            &waiting.subject.id.attempt
        )
        .unwrap()
    );
    owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
    let raw = introduction::command(&owner);
    let MetadataCommandPayload::CreateStreamUpload(mut create) = raw.payload().clone() else {
        unreachable!()
    };
    create.session.encryption = upload.encryption;
    create.bucket_write_reservation.reservation_id = "independent-part-creation".into();
    create.bucket_write_reservation.owner_token = "independent-part-creation-owner".into();
    let proof = create.bucket_write_reservation.clone();
    let command =
        MetadataCommandEnvelope::new(raw.id(), MetadataCommandPayload::CreateStreamUpload(create));
    let config = capture::config(&owner);
    let read = pg.command_build_snapshot().unwrap();
    let described = StagingCapture {
        topology: &topology(),
        placement: PayloadPlacementInput::from_server_config(&config),
        effect_fence: AdmittedRouteEffectFence::unbounded(config.cluster_epoch),
    }
    .introduction_candidate(&pg, config.node_id, command.clone(), &proof)
    .unwrap();
    read.finish().unwrap();
    let context = ContextualCommand::from_described(described);
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::UploadPartCreation
    );
    drop(pg);
    let bucket_pg = topology().bucket_pg_for(&proof.bucket);
    assert_ne!(bucket_pg, owner.subject.object_pg.get());
    let pg = node.get_pg(bucket_pg).unwrap();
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
    drop(pg);
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(
        &mut copy.into_submission(),
        &node.get_pg(owner.subject.object_pg.get()).unwrap(),
    )
    .unwrap();
    (owner, command, context)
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
        assert_eq!(
            owner.resources.generation,
            ResourceResponsibility::Live(StagingGenerationResource {
                reservation_id: template.subject.id.attempt.clone(),
                generation: template.subject.payload_generation,
            })
        );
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

pub(super) fn reservations(f: &Mixed) -> Vec<crate::BucketWriteReservationRecord> {
    let owner = fresh_capture::template(multipart_target());
    f.node(NodeId::new(4))
        .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
        .unwrap()
        .durable_bucket_write_reservations(&owner.subject.bucket)
        .unwrap()
}

#[test]
fn staging_remote_stream_part_contender_creation_preserves_both_attempts_and_finalizer() {
    for tls in [false, true] {
        for same_part in [false, true] {
            for (appended, history) in [
                (false, "installed"),
                (true, "inspected"),
                (true, "uncertain"),
            ] {
                with_submission!(
                    tls,
                    appended,
                    history,
                    false,
                    |f, client, session, submission| {
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let waiting = retained(f);
                        let held = reservations(f);
                        let (created, command, context) = prepare(f, &waiting[0].0, same_part);
                        assert_eq!(reservations(f).len(), held.len() + 1);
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
                        assert_created(f, &created, &command);
                        assert_settled(f, &context, false);
                        assert_eq!(retained(f), waiting);
                        assert_eq!(reservations(f), held);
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
                                None,
                            )
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .prepare(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(
                            rebuilt.id().log_index().get(),
                            context.id().log_index().get() + 1
                        );
                        assert_eq!(rebuilt.test_binding_state(), bounds);
                        assert_eq!(
                            part::payload(&rebuilt.test_command()).bucket_write_reservation,
                            part::payload(&original).bucket_write_reservation
                        );
                        assert_eq!(f.shadows(), shadows);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_creation_retries_exact_partial_apply_and_release() {
    for tls in [false, true] {
        for point in expected_events(true) {
            with_submission!(
                tls,
                true,
                "uncertain",
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let waiting = retained(f);
                    let held = reservations(f);
                    let (created, command, context) = prepare(f, &waiting[0].0, true);
                    let before_release = reservations(f);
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
                    assert_eq!(
                        failure.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    if matches!(point.1, PUBLISH | APPLY) {
                        assert_eq!(
                            reservations(f),
                            before_release,
                            "release must wait for all replicas"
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
                            if point.1 == PUBLISH {
                                vec![]
                            } else if point.0 == NodeId::new(0) {
                                vec![0]
                            } else {
                                vec![0, 4]
                            }
                        );
                        if point.1 == PUBLISH {
                            assert_eq!(observed.1, Published::Unconfirmed);
                        } else {
                            assert_eq!(observed.2, Applied::Unconfirmed);
                        }
                    } else {
                        assert_created(f, &created, &command);
                        assert_eq!(reservations(f), held);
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
                    .expect("expired original authority");
                    assert_eq!(failure.test_remote_observations(point.0), observed);
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), before);
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_created(f, &created, &command);
                    assert_settled(f, &context, false);
                    assert_eq!(retained(f), waiting);
                    assert_eq!(reservations(f), held);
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
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_creation_requires_durable_custody_before_retirement() {
    for tls in [false, true] {
        for damage in [
            "owner",
            "window",
            "creation-proof",
            "generation-responsibility",
            "high-water",
        ] {
            with_submission!(
                tls,
                true,
                "installed",
                false,
                |f, client, session, submission| {
                    let waiting = retained(f);
                    let held = reservations(f);
                    let (created, command, context) = prepare(f, &waiting[0].0, true);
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
                        .expect("lost release reply");
                    assert_created(f, &created, &command);
                    assert_eq!(reservations(f), held);
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                        let sql=match damage {
                        "owner"=>"DELETE FROM payload_staging_owners WHERE attempt = ?1",
                        "window"=>"DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0",
                        "creation-proof"=>"UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE attempt = ?1 AND role = 0",
                        "generation-responsibility"=>"UPDATE payload_staging_owners SET generation_state = 3 - generation_state WHERE attempt = ?1",
                        "high-water"=>"UPDATE object_write_counters SET max_committed_generation = 1 WHERE (bucket, key) IN (SELECT bucket, key FROM payload_staging_owners WHERE attempt = ?1)",
                        _=>unreachable!(),
                    };
                        assert_eq!(
                            pg.conn
                                .execute(sql, [created.subject.id.attempt.as_str()])
                                .unwrap(),
                            1
                        );
                    }
                    enabled.store(false, Ordering::SeqCst);
                    let before = (f.observe(), f.shadows(), reservations(f));
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("damaged creation owner cannot retire");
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
                    let count = events.lock().unwrap().len();
                    drop(failure);
                    assert_eq!(events.lock().unwrap().len(), count, "Drop cannot retry");
                    assert_eq!((f.observe(), f.shadows(), reservations(f)), before);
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
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_creation_all_remote_preserves_exact_order() {
    for tls in [false, true] {
        with_scope_endpoints(
            [(4, tls), (0, !tls), (1, tls), (2, !tls), (3, tls)],
            true,
            "uncertain",
            false,
            |f, client, session, preparation| {
                let submission = preparation
                    .prepare(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = retained(f);
                let held = reservations(f);
                let (created, command, context) = prepare(f, &waiting[0].0, true);
                let replicas: Vec<_> = [3, 1, 2, 0]
                    .into_iter()
                    .map(|n| &*f.remote(NodeId::new(n)).unwrap().client)
                    .collect();
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let shadows = f.shadows();
                let after = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .finish_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_created(f, &created, &command);
                assert_settled(f, &context, false);
                assert_eq!(retained(f), waiting);
                assert_eq!(reservations(f), held);
                assert_eq!(
                    *events.lock().unwrap(),
                    vec![
                        (NodeId::new(4), PUBLISH),
                        (NodeId::new(0), APPLY),
                        (NodeId::new(4), APPLY),
                        (NodeId::new(1), APPLY),
                        (NodeId::new(2), APPLY),
                        (NodeId::new(3), APPLY),
                        (NodeId::new(4), RELEASE),
                        (NodeId::new(4), RETIRE)
                    ]
                );
                let _ready = after
                    .reinspect_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(f.shadows(), shadows);
            },
        );
    }
}
