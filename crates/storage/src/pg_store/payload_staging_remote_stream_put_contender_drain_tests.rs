// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only quiescent/MPU-creation contenders. No physical cleanup claim.
use super::*;
use crate::metadata_command::{
    CreateMultipartUploadCommand, MetadataCommandEnvelope, MetadataCommandPayload,
    CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
    TerminalReservationObservation as Reservation, TerminalSlotRetirementObservation as Retirement,
};
use crate::node_runtime::traits::PgMetadataStore;
use std::sync::{atomic::AtomicBool, Mutex};

const PUBLISH: Kind = Kind::MetadataCommandPublicationStart;
const APPLY: Kind = Kind::MetadataCommandApplyAndRecord;
const RELEASE: Kind = Kind::ProofRelease;
const RETIRE: Kind = Kind::MetadataCommandPendingSlotRemove;
type Events = Arc<Mutex<Vec<(NodeId, Kind)>>>;

#[path = "payload_staging_remote_stream_put_contender_creation_tests.rs"]
mod creation;

#[path = "payload_staging_remote_stream_put_contender_deletion_tests.rs"]
pub(in super::super) mod deletion;

#[path = "payload_staging_remote_stream_put_contender_object_tests.rs"]
pub(in super::super) mod object_publication;

#[path = "payload_staging_remote_stream_put_contender_part_tests.rs"]
pub(in super::super) mod part_publication;

#[path = "payload_staging_remote_stream_put_contender_completion_tests.rs"]
pub(in super::super) mod multipart_completion;

#[path = "payload_staging_remote_stream_put_contender_abort_tests.rs"]
pub(in super::super) mod stream_abort;

#[path = "payload_staging_remote_stream_put_contender_multipart_abort_tests.rs"]
pub(in super::super) mod multipart_abort;

#[path = "payload_staging_remote_stream_put_contender_finalizer_tests.rs"]
pub(in super::super) mod abandoned_finalizer;

#[path = "payload_staging_remote_stream_put_request_tests.rs"]
mod request;

fn draft(f: &Mixed, reservation: bool) -> ContextualCommand {
    let (owner, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
    let node = f.node(NodeId::new(4));
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
        if reservation {
            let proof = proof(
                &owner.subject,
                CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
            );
            let command = MetadataCommandEnvelope::new(next.id(), MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(crate::CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("remote-contender"),
                    bucket: owner.subject.bucket.clone(), key: owner.subject.key.clone(),
                    tags: None, metadata_blob: Default::default(), system_metadata_blob: Default::default(),
                    initiator: crate::OwnerIdentity::from_principal("owner"), owner: crate::OwnerIdentity::from_principal("owner"),
                    acl_grants: Default::default(), public_read: false, object_lock: Default::default(),
                    checksum: None, encryption: crate::tests::metadata_only_test_encryption(),
                }, pg.next_generation_id(&owner.subject.bucket, &owner.subject.key).unwrap(), None, 1_000, proof)
            )));
            ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap()
        } else {
            next
        }
    }
}

fn install(f: &Mixed, reservation: bool) -> ContextualCommand {
    let (owner, _, expected) = allocation_remote::inputs(f, StagingTarget::StreamPut);
    let node = f.node(NodeId::new(4));
    let command = draft(f, reservation);
    if reservation {
        let proof = proof(
            &owner.subject,
            CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        );
        let ExpectedStreamAppendState::PutObject { session, .. } = expected else {
            unreachable!()
        };
        let bucket_pg = topology().bucket_pg_for(&proof.bucket);
        assert_ne!(bucket_pg, command.id().pg_id().get());
        let pg = node.get_pg(bucket_pg).unwrap();
        terminal_release::seed_pg_reservations(
            &pg,
            &proof,
            session.bucket_write_reservation.as_ref(),
        );
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    let encoded = command.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(
        &mut copy.into_submission(),
        &node.get_pg(command.id().pg_id().get()).unwrap(),
    )
    .unwrap();
    command
}

fn observe(f: &Mixed, fault: Option<(NodeId, Kind)>, enabled: &Arc<AtomicBool>) -> Events {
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
    events
}

fn assert_settled(
    f: &Mixed,
    command: &ContextualCommand,
    old: &crate::StreamPutFinalizeStorageSnapshot,
) {
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            command.id().log_index().get()
        );
        assert_eq!(
            pg.get_stream_upload(&old.session.session_id).unwrap(),
            old.session
        );
        assert!(pg.conn.is_autocommit());
    }
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(command.id().pg_id().get()).unwrap();
    assert_eq!(
        pg.conn
            .query_row(
                "SELECT count(*) FROM metadata_command_pending_slot",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    drop(pg);
    if command.terminal_slot_work()
        == crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::ReservationOnly
    {
        let (owner, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
        let proof = proof(
            &owner.subject,
            CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        );
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        let records = pg.durable_bucket_write_reservations(&proof.bucket).unwrap();
        assert_eq!(
            records.len(),
            2,
            "waiting stream and independent canary survive"
        );
        assert!(records
            .iter()
            .all(|r| r.reservation_id != proof.reservation_id));
        assert!(records.iter().any(|r| r.reservation_id
            == old
                .session
                .bucket_write_reservation
                .as_ref()
                .unwrap()
                .reservation_id));
    }
}

#[test]
fn staging_remote_stream_put_contender_drain_finishes_one_and_reinspects_original_window() {
    for tls in [false, true] {
        for reservation in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                with_window(
                    tls,
                    reservation,
                    origin,
                    |f, client, session, window, expected| {
                        let snapshot = window
                            .prepare_stream_put_remote(client, session, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let old = snapshot.test_snapshot().clone();
                        let bounds = snapshot.test_reinspection_evidence();
                        let command = install(f, reservation);
                        let captured = snapshot
                            .into_reinspection()
                            .inspect_contender_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                        let shadows = f.shadows();
                        let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                        let after = captured
                            .finish_remote(client, session, &replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_settled(f, &command, &old);
                        let mut expected = vec![
                            (NodeId::new(4), PUBLISH),
                            (NodeId::new(0), APPLY),
                            (NodeId::new(4), APPLY),
                        ];
                        if reservation {
                            expected.push((NodeId::new(4), RELEASE));
                        }
                        expected.push((NodeId::new(4), RETIRE));
                        assert_eq!(*events.lock().unwrap(), expected);
                        let fresh = after
                            .reinspect_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(fresh.test_snapshot(), &old);
                        let refreshed = fresh.test_reinspection_evidence();
                        assert_eq!(
                            refreshed.0.applied_log_index,
                            command.id().log_index().get()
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
fn staging_remote_stream_put_contender_drain_retries_only_unconfirmed_steps() {
    for tls in [false, true] {
        for point in [
            (4, PUBLISH),
            (0, APPLY),
            (4, APPLY),
            (4, RELEASE),
            (4, RETIRE),
        ] {
            with_window(
                tls,
                true,
                "uncertain",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let old = snapshot.test_snapshot().clone();
                    let original = snapshot.test_reinspection_evidence();
                    let command = install(f, true);
                    let captured = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let enabled = Arc::new(AtomicBool::new(true));
                    let point = (NodeId::new(point.0), point.1);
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
                    let before = (f.observe(), f.shadows(), events.lock().unwrap().clone());
                    let failure = failure
                        .retry_remote(client, session, &[])
                        .err()
                        .expect("missing remote witness");
                    assert_eq!(failure.test_remote_observations(point.0), observations);
                    assert_eq!(failure.test_remote_evidence(), original);
                    assert_eq!(
                        (f.observe(), f.shadows(), events.lock().unwrap().clone()),
                        before
                    );
                    enabled.store(false, Ordering::SeqCst);
                    let after = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_settled(f, &command, &old);
                    let mut expected = Vec::new();
                    for p in [
                        (NodeId::new(4), PUBLISH),
                        (NodeId::new(0), APPLY),
                        (NodeId::new(4), APPLY),
                        (NodeId::new(4), RELEASE),
                        (NodeId::new(4), RETIRE),
                    ] {
                        expected.push(p);
                        if p == point {
                            expected.push(p);
                        }
                    }
                    assert_eq!(*events.lock().unwrap(), expected);
                    let fresh = after
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(fresh.test_snapshot(), &old);
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_drain_preserves_custody_on_bad_clients_expiry_and_reconnect()
{
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "installed",
            |f, client, session, window, expected| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = snapshot.test_reinspection_evidence();
                install(f, false);
                let captured = snapshot
                    .into_reinspection()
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
                        .expect("crossed connection set");
                }
                failure = failure
                    .retry_remote(witness, session, &replicas)
                    .err()
                    .expect("foreign primary");
                failure = crate::clock::with_time_override(original.3, || {
                    failure.retry_remote(client, session, &replicas)
                })
                .err()
                .expect("original cutoff");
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
                assert_eq!(failure.test_remote_evidence(), original);
                assert_eq!(
                    failure.test_remote_observations(NodeId::new(4)).0,
                    "captured"
                );
                assert!(events.lock().unwrap().is_empty());
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_contender_drain_never_drains_a_successor_during_reinspection() {
    for tls in [false, true] {
        for present in [false, true] {
            with_window(
                tls,
                false,
                "installed",
                |f, client, session, window, expected| {
                    let snapshot = window
                        .prepare_stream_put_remote(client, session, &expected)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if present {
                        install(f, false);
                    }
                    let captured = snapshot
                        .into_reinspection()
                        .inspect_contender_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                    let after = captured
                        .finish_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = install(f, false);
                    let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                    let before = (f.observe(), f.shadows());
                    let failure = after
                        .reinspect_remote(client, session)
                        .err()
                        .expect("successor prevents settled prefix");
                    let failure = failure
                        .retry_remote(client, session)
                        .err()
                        .expect("only reinspection remains possible");
                    drop(failure);
                    assert!(events.lock().unwrap().is_empty());
                    assert_eq!((f.observe(), f.shadows()), before);
                    let node = f.node(NodeId::new(4));
                    let pg = node.get_pg(next.id().pg_id().get()).unwrap();
                    let slot: (u64, bool) = pg.conn.query_row("SELECT log_index, publication_started FROM metadata_command_pending_slot", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                    assert_eq!(slot, (next.id().log_index().get(), false));
                },
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_contender_drain_orders_an_entirely_remote_cohort() {
    for tls in [false, true] {
        let (_dir, f, proof) = allocation_remote::setup_with_endpoints(
            StagingTarget::StreamPut,
            true,
            [(4, tls), (3, !tls), (2, tls), (1, !tls), (0, tls)],
        );
        run_terminal(
            &f,
            proof.as_ref(),
            "installed",
            |f, primary, mut terminal| {
                primary.retire(&mut terminal);
                let window = primary
                    .confirm(terminal, deadline(), |_| {})
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let Primary::Remote(client, session) = primary else {
                    unreachable!()
                };
                let (_, _, expected) = allocation_remote::inputs(f, StagingTarget::StreamPut);
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let old = snapshot.test_snapshot().clone();
                let command = install(f, true);
                let captured = snapshot
                    .into_reinspection()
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
                assert_settled(f, &command, &old);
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
                let fresh = after
                    .reinspect_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.test_snapshot(), &old);
                assert_eq!(f.shadows(), shadows);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_contender_drain_empty_multipart_abort_requires_release_and_reinspection(
) {
    for tls in [false, true] {
        with_window(
            tls,
            true,
            "installed",
            |f, client, session, window, expected| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = snapshot.test_snapshot().clone();
                let owner = part_publication::seed_upload(f);
                let node = f.node(NodeId::new(4));
                let (context, proof) = {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                    let draft = abort::command(&pg, &owner);
                    let mut payload = draft.payload().clone();
                    let MetadataCommandPayload::AbortMultipartUpload(body) = &mut payload else {
                        unreachable!()
                    };
                    body.bucket_write_reservation.cluster_epoch = next.id().cluster_epoch();
                    let proof = body.bucket_write_reservation.clone();
                    let context = ContextualCommand::decode_field(
                        MetadataCommandEnvelope::new(next.id(), payload),
                        &[1, 0, 0],
                        &topology(),
                    )
                    .unwrap();
                    assert_eq!(context.terminal_slot_work(), crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::MultipartAbort);
                    let encoded = context.encode_command().unwrap();
                    let copy = ContextualCommand::decode_command(
                        encoded.bytes(),
                        encoded.checksum_crc64(),
                        &topology(),
                    )
                    .unwrap();
                    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
                    (context, proof)
                };
                {
                    let pg = node
                        .get_pg(topology().bucket_pg_for(&proof.bucket))
                        .unwrap();
                    terminal_release::seed_pg_reservations(
                        &pg,
                        &proof,
                        waiting.session.bucket_write_reservation.as_ref(),
                    );
                    pg.refresh_metadata_command_state_digest().unwrap();
                }
                let captured = snapshot
                    .into_reinspection()
                    .inspect_contender_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let shadows = f.shadows();
                let events = observe(f, None, &Arc::new(AtomicBool::new(false)));
                let after = captured
                    .finish_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_settled(f, &context, &waiting);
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
                assert_eq!(fresh.test_snapshot(), &waiting);
                assert_eq!(f.shadows(), shadows);
            },
        );
    }
}
