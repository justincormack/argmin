// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only contenders beside an independently held UploadPart finalizer.
use super::*;
use crate::metadata_command::{
    CreateMultipartUploadCommand, MetadataCommandEnvelope, MetadataCommandPayload,
    CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
    TerminalReservationObservation as Reservation, TerminalSlotRetirementObservation as Retirement,
};
use crate::traits::DurableBucketWriteReservationAcquire;
use std::sync::{atomic::AtomicBool, Mutex};

const PUBLISH: Kind = Kind::MetadataCommandPublicationStart;
const APPLY: Kind = Kind::MetadataCommandApplyAndRecord;
const RELEASE: Kind = Kind::ProofRelease;
const RETIRE: Kind = Kind::MetadataCommandPendingSlotRemove;
type Events = Arc<Mutex<Vec<(NodeId, Kind)>>>;

#[path = "payload_staging_remote_stream_part_contender_creation_tests.rs"]
mod creation;

#[path = "payload_staging_remote_stream_part_contender_object_tests.rs"]
mod object_publication;

#[path = "payload_staging_remote_stream_part_contender_part_tests.rs"]
mod part_publication;

#[path = "payload_staging_remote_stream_part_contender_deletion_tests.rs"]
mod deletion;

#[path = "payload_staging_remote_stream_part_contender_completion_tests.rs"]
mod multipart_completion;

#[path = "payload_staging_remote_stream_part_contender_abort_tests.rs"]
mod stream_abort;

#[path = "payload_staging_remote_stream_part_contender_multipart_abort_tests.rs"]
mod multipart_abort;

#[path = "payload_staging_remote_stream_part_contender_finalizer_tests.rs"]
mod abandoned_finalizer;

struct Observation<'a> {
    fixture: &'a Mixed,
    events: Events,
}
impl std::ops::Deref for Observation<'_> {
    type Target = Mutex<Vec<(NodeId, Kind)>>;
    fn deref(&self) -> &Self::Target {
        &self.events
    }
}
impl Drop for Observation<'_> {
    fn drop(&mut self) {
        // The request scope releases its own finalizer after this primary
        // section ends; that is not a contender effect.
        for peer in &self.fixture.remote {
            peer.server
                .set_response_frame_test_hook(Arc::new(|_, _| {}));
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_rejects_bad_clients_expiry_and_reconnect() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "installed",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let bounds = submission.test_binding_state();
                install(f, false);
                let captured = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let witness = &*f.remote(NodeId::new(0)).unwrap().client;
                let replicas = [witness];
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let before = (f.observe(), f.shadows());
                let mut failure = captured
                    .finish_remote(client, session, &[])
                    .err()
                    .expect("missing witness");
                for clients in [vec![witness, witness], vec![witness, client]] {
                    failure = failure
                        .retry_remote(client, session, &clients)
                        .err()
                        .expect("crossed replica set");
                }
                failure = failure
                    .retry_remote(witness, session, &replicas)
                    .err()
                    .expect("foreign primary");
                failure = crate::clock::with_time_override(u64::MAX, || {
                    failure.retry_remote(client, session, &replicas)
                })
                .err()
                .expect("expired authority");
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                failure = failure
                    .retry_remote(client, &replacement, &replicas)
                    .err()
                    .expect("no reconnect");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("original remote primary session"),
                    "{}",
                    failure.error()
                );
                assert_eq!(
                    failure.test_remote_observations(NodeId::new(4)).0,
                    "captured"
                );
                assert_eq!(
                    failure.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&original).bucket_write_reservation.clone()
                    )
                );
                drop(failure);
                assert!(events.lock().unwrap().is_empty());
                assert_eq!((f.observe(), f.shadows()), before);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_rejects_abandoned_source_aliasing_waiting_finalizer()
{
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "installed",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let waiting = retained(f);
                let source = original.clone();
                let source_context = abandonment::source_context(&source);
                let encoded = source_context.encode_command().unwrap();
                for member in 0..5 {
                    let node = f.node(NodeId::new(member));
                    let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                    pg.test_record_complete_command_abandoned(member, &encoded)
                        .unwrap();
                    pg.recover_complete_command_state(
                        PgStoreRecoveryContext::for_node(NodeId::new(member)),
                        &topology(),
                    )
                    .unwrap();
                }
                let node = f.node(NodeId::new(4));
                let context = {
                    let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                    let raw = close::command(&pg, &waiting[0].0);
                    let id = complete_node_startup::next(&pg, original.id().cluster_epoch()).id();
                    ContextualCommand::abandoned_part(
                        crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&source).unwrap()
                            .bind_cleanup(MetadataCommandEnvelope::new(id, raw.payload().clone()), &topology()).unwrap(),
                        &topology(),
                    )
                    .unwrap()
                };
                assert_eq!(
                    context.terminal_slot_work(),
                    crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::AbandonedPart
                );
                complete_node_startup::install(
                    &node.get_pg(original.id().pg_id().get()).unwrap(),
                    &context,
                );
                let captured = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let before = (f.observe(), f.shadows());
                let held = creation::reservations(f);
                let failure = captured
                    .finish_remote(client, session, &replicas)
                    .err()
                    .expect("source cannot release the independently held waiting finalizer");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("cannot release the waiting finalizer"),
                    "{}",
                    failure.error()
                );
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("same gate");
                drop(failure);
                assert!(events.lock().unwrap().is_empty());
                assert_eq!((f.observe(), f.shadows()), before);
                assert_eq!(retained(f), waiting);
                assert_eq!(creation::reservations(f), held);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_checks_retirement_custody_after_release() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "uncertain",
            false,
            |f, client, session, submission| {
                let command = install(f, true);
                let owners = retained(f);
                let captured = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let enabled = Arc::new(AtomicBool::new(true));
                let events = observe(f, Some((NodeId::new(4), RELEASE)), &enabled);
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let failure = captured
                    .finish_remote(client, session, &replicas)
                    .err()
                    .expect("lost release reply");
                enabled.store(false, Ordering::SeqCst);
                let node = f.node(NodeId::new(4));
                node.get_pg(command.id().pg_id().get())
                    .unwrap()
                    .conn
                    .execute_batch("UPDATE metadata_command_pending_slot SET scope_bucket = NULL")
                    .unwrap();
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("damaged custody blocks retirement");
                assert!(
                    failure.error().to_string().contains("retirement"),
                    "{}",
                    failure.error()
                );
                assert_eq!(
                    failure.test_remote_observations(NodeId::new(4)).3,
                    Some(Reservation::Released)
                );
                let before = (f.observe(), f.shadows(), events.lock().unwrap().clone());
                drop(failure);
                assert_eq!(
                    (f.observe(), f.shadows(), events.lock().unwrap().clone()),
                    before
                );
                assert_eq!(retained(f), owners);
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                assert_eq!(
                    pg.conn
                        .query_row(
                            "SELECT log_index FROM metadata_command_pending_slot",
                            [],
                            |r| r.get::<_, u64>(0)
                        )
                        .unwrap(),
                    command.id().log_index().get()
                );
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_all_remote_cohort_ignores_client_order() {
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
                let command = install(f, true);
                let owners = retained(f);
                let captured = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let replicas: Vec<_> = [3, 1, 2, 0]
                    .into_iter()
                    .map(|n| &*f.remote(NodeId::new(n)).unwrap().client)
                    .collect();
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let shadows = f.shadows();
                let after = captured
                    .finish_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_settled(f, &command, true);
                assert_eq!(retained(f), owners);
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

fn install(f: &Mixed, reservation: bool) -> ContextualCommand {
    let (owner, _, _) = allocation_remote::inputs(f, multipart_target());
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
    let proof = proof(
        &owner.subject,
        CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
    );
    let command = if reservation {
        ContextualCommand::decode_field(MetadataCommandEnvelope::new(next.id(),
            MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                    crate::CreateMultipartUploadReq {
                        upload_id: crate::tests::multipart_upload_id("remote-part-contender"),
                        bucket: owner.subject.bucket.clone(), key: owner.subject.key.clone(),
                        tags: None, metadata_blob: Default::default(), system_metadata_blob: Default::default(),
                        initiator: crate::OwnerIdentity::from_principal("owner"), owner: crate::OwnerIdentity::from_principal("owner"),
                        acl_grants: Default::default(), public_read: false, object_lock: Default::default(),
                        checksum: None, encryption: crate::tests::metadata_only_test_encryption(),
                    }, pg.next_generation_id(&owner.subject.bucket, &owner.subject.key).unwrap(), None, 1_000, proof.clone()
                )))), &[1, 0, 0], &topology()).unwrap()
    } else {
        next
    };
    let encoded = command.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
    drop(pg);
    if reservation {
        let bucket_pg = topology().bucket_pg_for(&proof.bucket);
        assert_ne!(bucket_pg, owner.subject.object_pg.get());
        let pg = node.get_pg(bucket_pg).unwrap();
        let acquired = pg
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
        assert!(proof.matches_record(&acquired));
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    command
}

fn retained(f: &Mixed) -> Vec<(StagingOwnerRecord, ExpectedStreamAppendState)> {
    let template = fresh_capture::template(multipart_target());
    (0..5)
        .map(|n| {
            let node = f.node(NodeId::new(n));
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let tx = pg.command_build_snapshot().unwrap();
            let owner = append::load(&pg, &template);
            let expected = preparation::expected(&pg, &owner);
            tx.finish().unwrap();
            (owner, expected)
        })
        .collect()
}

fn assert_settled(f: &Mixed, command: &ContextualCommand, reservation: bool) {
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            command.id().log_index().get()
        );
        assert!(pg
            .pending_metadata_command_route_references(n)
            .unwrap()
            .is_none());
        if reservation {
            let upload = pg
                .get_multipart_upload(&crate::tests::multipart_upload_id("remote-part-contender"))
                .unwrap();
            let owner = fresh_capture::template(multipart_target());
            assert_eq!(upload.bucket, owner.subject.bucket);
            assert_eq!(upload.key, owner.subject.key);
        }
    }
}

fn observe<'a>(
    f: &'a Mixed,
    fault: Option<(NodeId, Kind)>,
    enabled: &Arc<AtomicBool>,
) -> Observation<'a> {
    let events = Arc::new(Mutex::new(Vec::new()));
    for n in 0..5 {
        let node = NodeId::new(n);
        let Some(peer) = f.remote(node) else { continue };
        let events = Arc::clone(&events);
        let enabled = Arc::clone(enabled);
        let primary = Arc::downgrade(&f.remote(NodeId::new(4)).unwrap().server);
        let pg = f.context.id().pg_id();
        peer.server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if matches!(kind, PUBLISH | APPLY | RELEASE | RETIRE) {
                    primary
                        .upgrade()
                        .unwrap()
                        .test_require_window_primary_held(pg);
                    events.lock().unwrap().push((node, kind));
                    if fault == Some((node, kind)) && enabled.load(Ordering::SeqCst) {
                        frame.payload = rpc::encode_storage_rpc_success_response(&[0xff]);
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                }
            }));
    }
    Observation { fixture: f, events }
}

fn expected_events(reservation: bool) -> Vec<(NodeId, Kind)> {
    let mut events = vec![
        (NodeId::new(4), PUBLISH),
        (NodeId::new(0), APPLY),
        (NodeId::new(4), APPLY),
    ];
    if reservation {
        events.push((NodeId::new(4), RELEASE));
    }
    events.push((NodeId::new(4), RETIRE));
    events
}

fn success_matrix(tls: bool) {
    for appended in [false, true] {
        for history in ["installed", "inspected", "uncertain"] {
            for reservation in [None, Some(false), Some(true)] {
                with_submission!(
                    tls,
                    appended,
                    history,
                    false,
                    |f, client, session, submission| {
                        let original = submission.test_command();
                        let bounds = submission.test_binding_state();
                        let command = reservation.map(|r| install(f, r));
                        let owners = retained(f);
                        let before = (f.observe(), f.shadows());
                        let captured = submission
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let after = captured
                            .finish_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if let Some(command) = &command {
                            assert_settled(f, command, reservation.unwrap());
                            assert_eq!(
                                *events.lock().unwrap(),
                                expected_events(reservation.unwrap())
                            );
                        } else {
                            assert!(events.lock().unwrap().is_empty());
                            assert_eq!((f.observe(), f.shadows()), before);
                        }
                        assert_eq!(retained(f), owners);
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
                                &super::super::reinspection::input(&snapshot),
                                None,
                            )
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .prepare(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(
                            rebuilt.id().log_index().get(),
                            original.id().log_index().get() + u64::from(command.is_some())
                        );
                        assert_eq!(
                            part::payload(&rebuilt.test_command()).bucket_write_reservation,
                            part::payload(&original).bucket_write_reservation
                        );
                        assert_eq!(rebuilt.test_binding_state(), bounds);
                        assert_eq!(f.shadows(), before.1);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_unix_finishes_one_and_reinspects() {
    success_matrix(false);
}
#[test]
fn staging_remote_stream_part_contender_drain_tls_finishes_one_and_reinspects() {
    success_matrix(true);
}

#[test]
fn staging_remote_stream_part_contender_drain_retries_only_unconfirmed_steps() {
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
                    let command = install(f, true);
                    let owners = retained(f);
                    let captured = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let enabled = Arc::new(AtomicBool::new(true));
                    let events = observe(f, Some(point), &enabled);
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let failure = captured
                        .finish_remote(client, session, &replicas)
                        .err()
                        .expect("lost confirmation");
                    let observations = failure.test_remote_observations(point.0);
                    match point.1 {
                        PUBLISH => {
                            assert_eq!(observations.1, Published::Unconfirmed);
                            assert_eq!(observations.2, Applied::NoAttemptObserved);
                        }
                        APPLY => {
                            assert_eq!(observations.1, Published::MarkerConfirmed);
                            assert_eq!(observations.2, Applied::Unconfirmed);
                        }
                        RELEASE => {
                            assert_eq!(observations.3, Some(Reservation::Unconfirmed));
                            assert_eq!(observations.4, Some(Retirement::NoAttemptObserved));
                        }
                        RETIRE => {
                            assert_eq!(observations.3, Some(Reservation::Released));
                            assert_eq!(observations.4, Some(Retirement::Unconfirmed));
                        }
                        _ => unreachable!(),
                    }
                    if point == (NodeId::new(0), APPLY) {
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                            assert_eq!(
                                pg.metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index,
                                command.id().log_index().get() - u64::from(n != 0)
                            );
                        }
                    }
                    let before = (f.observe(), f.shadows(), events.lock().unwrap().clone());
                    let failure = failure
                        .retry_remote(client, session, &[])
                        .err()
                        .expect("missing witness");
                    assert_eq!(failure.test_remote_observations(point.0), observations);
                    assert_eq!(
                        failure.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    assert_eq!(
                        (f.observe(), f.shadows(), events.lock().unwrap().clone()),
                        before
                    );
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_settled(f, &command, true);
                    assert_eq!(retained(f), owners);
                    let expected: Vec<_> = expected_events(true)
                        .into_iter()
                        .flat_map(|p| if p == point { vec![p, p] } else { vec![p] })
                        .collect();
                    assert_eq!(*events.lock().unwrap(), expected);
                    let _ready = after
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_contender_drain_never_drains_successor_on_reinspection() {
    for tls in [false, true] {
        for present in [false, true] {
            with_submission!(
                tls,
                true,
                "installed",
                false,
                |f, client, session, submission| {
                    if present {
                        install(f, false);
                    }
                    let captured = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let after = captured
                        .finish_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let successor = install(f, false);
                    let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                    let before = (f.observe(), f.shadows());
                    let failure = after
                        .reinspect_remote(client, session)
                        .err()
                        .expect("successor prevents settled prefix");
                    let failure = failure
                        .retry_remote(client, session)
                        .err()
                        .expect("only reinspection retry");
                    drop(failure);
                    assert!(events.lock().unwrap().is_empty());
                    assert_eq!((f.observe(), f.shadows()), before);
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(successor.id().pg_id().get()).unwrap();
                    let slot: (u64,bool) = pg.conn.query_row("SELECT log_index, publication_started FROM metadata_command_pending_slot", [], |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
                    assert_eq!(slot, (successor.id().log_index().get(), false));
                }
            );
        }
    }
}
