// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Finite metadata-only request completion over installed Unix/TLS and mixed
//! replicas. Logical value and uncertain custody remain inseparable on retry.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use std::sync::Mutex;

macro_rules! with_prepared {
    ($endpoints:expr, $appended:expr, $history:expr, |$f:ident, $client:ident, $session:ident, $prepared:ident, $owner:ident, $command:ident, $proof:ident, $replicas:ident| $body:block) => {
        let (_dir, fixture, proof) = allocation_remote::setup_with_endpoints(
            StagingTarget::StreamPut,
            $appended,
            $endpoints,
        );
        run_terminal(
            &fixture,
            proof.as_ref(),
            $history,
            |$f, primary, mut terminal| {
                primary.retire(&mut terminal);
                let window = primary
                    .confirm(terminal, deadline(), |_| {})
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let Primary::Remote($client, $session) = primary else {
                    unreachable!()
                };
                let ($owner, _, expected) = allocation_remote::inputs($f, StagingTarget::StreamPut);
                let snapshot = window
                    .prepare_stream_put_remote($client, $session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let committed = evidence(snapshot.test_snapshot(), snapshot.encryption_subject());
                let input = input(snapshot.test_snapshot(), &committed);
                let $prepared = snapshot
                    .prepare_terminal_remote($client, $session, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let $command = $prepared.test_command();
                let $proof = $command
                    .payload()
                    .primary_bucket_write_reservation_proof()
                    .unwrap();
                let bucket_pg = PgId::new(topology().bucket_pg_for(&$proof.bucket));
                assert_ne!(bucket_pg, $command.id().pg_id());
                {
                    let node = $f.node($f.map.pg_route(bucket_pg).unwrap().primary_node_id());
                    let pg = node.get_pg(bucket_pg.get()).unwrap();
                    terminal_release::seed_pg_reservations(&pg, $proof, None);
                    pg.refresh_metadata_command_state_digest().unwrap();
                }
                // Deliberately non-application order. Connections are not authority
                // to choose the cohort or its witness-first application sequence.
                let $replicas: Vec<_> = [3, 1, 2, 0]
                    .into_iter()
                    .filter_map(|n| $f.remote(NodeId::new(n)).map(|peer| peer.client.as_ref()))
                    .collect();
                $body
            },
        );
    };
}

struct LogicalValue {
    value: &'static str,
    dropped: Arc<AtomicUsize>,
}
impl Drop for LogicalValue {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

type Events = Arc<Mutex<Vec<(NodeId, Kind)>>>;

fn observe_rpc(
    f: &Mixed,
    fault: Option<(NodeId, Kind)>,
    enabled: &Arc<std::sync::atomic::AtomicBool>,
) -> Events {
    let events = Arc::new(Mutex::new(Vec::new()));
    for n in 0..5 {
        let node = NodeId::new(n);
        let Some(peer) = f.remote(node) else { continue };
        let events = Arc::clone(&events);
        let enabled = Arc::clone(enabled);
        peer.server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                events.lock().unwrap().push((node, kind));
                if fault == Some((node, kind)) && enabled.load(Ordering::SeqCst) {
                    frame.payload =
                        rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                            message: "stream finish lost effect confirmation".into(),
                        })
                        .unwrap();
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                        .unwrap();
                }
            }));
    }
    events
}

fn count(events: &Events, target: (NodeId, Kind)) -> usize {
    events
        .lock()
        .unwrap()
        .iter()
        .filter(|&&event| event == target)
        .count()
}

fn assert_outcome<T>(
    outcome: &crate::FinalizeStreamPutOutcome<T>,
    command: &MetadataCommandEnvelope,
) {
    let commit = object::payload(command);
    assert_eq!(outcome.version_id, commit.object.version_id);
    assert_eq!(outcome.encryption, commit.object.encryption);
    assert_eq!(outcome.live_tags, commit.object.tags);
    assert_eq!(outcome.live_size, commit.object.size);
    assert_eq!(outcome.live_last_modified, commit.last_modified_millis);
    assert_eq!(outcome.stale_generation_id, None);
}

#[test]
fn staging_remote_stream_put_finish_completes_original_cohort_and_logical_value() {
    fn run<const N: usize>(endpoints: [(u32, bool); N], appended: bool, origin: &str) {
        with_prepared!(
            endpoints,
            appended,
            origin,
            |f, client, session, prepared, owner, command, proof, replicas| {
                let enabled = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let events = observe_rpc(f, None, &enabled);
                let shadows = f.shadows();
                let dropped = Arc::new(AtomicUsize::new(0));
                let outcome = prepared
                    .finish_remote(
                        client,
                        session,
                        &replicas,
                        LogicalValue {
                            value: "original decision",
                            dropped: Arc::clone(&dropped),
                        },
                    )
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_outcome(&outcome, &command);
                assert_eq!(outcome.value.value, "original decision");
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                assert_eq!(f.shadows(), shadows);
                assert_eq!(
                    count(&events, (NodeId::new(4), Kind::StagingStreamPutInstall)),
                    1
                );
                assert_eq!(count(&events, (NodeId::new(4), PUBLISH)), 1);
                assert_eq!(
                    count(
                        &events,
                        (NodeId::new(4), Kind::MetadataCommandPendingSlotRemove)
                    ),
                    1
                );
                let applied: Vec<_> = events
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|&(node, kind)| (kind == APPLY).then_some(node))
                    .collect();
                assert_eq!(
                    applied,
                    if N == 4 {
                        vec![0, 4, 2, 3]
                    } else {
                        vec![0, 4, 1, 2, 3]
                    }
                    .into_iter()
                    .map(NodeId::new)
                    .collect::<Vec<_>>()
                );
                assert_eq!(terminal_release_tests::reservations(f, proof).len(), 1);
                for n in 0..5 {
                    let node = f.node(NodeId::new(n));
                    let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                    object::assert_object(&pg, &command);
                    let tx = pg.command_build_snapshot().unwrap();
                    assert_eq!(
                        append::load(&pg, &owner),
                        object::expected(&owner, &command)
                    );
                    tx.finish().unwrap();
                    if n == 4 {
                        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                    }
                }
                drop(outcome);
                assert_eq!(dropped.load(Ordering::SeqCst), 1);
            }
        );
    }
    for tls in [false, true] {
        for appended in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                run(
                    std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                    appended,
                    origin,
                );
                run([(0, tls), (2, tls), (3, tls), (4, tls)], appended, origin);
            }
        }
    }
}

#[test]
fn staging_remote_stream_put_finish_retries_exact_failed_phase_without_internal_loop() {
    for tls in [false, true] {
        for point in [
            "installation",
            "marker",
            "witness",
            "primary",
            "replica",
            "release",
            "retirement",
        ] {
            with_prepared!(
                std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                true,
                "uncertain",
                |f, client, session, prepared, _owner, command, proof, replicas| {
                    let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                    let target = match point {
                        "installation" => (NodeId::new(4), Kind::StagingStreamPutInstall),
                        "marker" => (NodeId::new(4), PUBLISH),
                        "witness" => (NodeId::new(0), APPLY),
                        "primary" => (NodeId::new(4), APPLY),
                        "replica" => (NodeId::new(3), APPLY),
                        "release" => (
                            f.map.pg_route(bucket_pg).unwrap().primary_node_id(),
                            Kind::ProofRelease,
                        ),
                        "retirement" => (NodeId::new(4), Kind::MetadataCommandPendingSlotRemove),
                        _ => unreachable!(),
                    };
                    let phase = match point {
                        "installation" => "installation",
                        "release" | "retirement" => "terminal",
                        _ => "publication",
                    };
                    let enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
                    let events = observe_rpc(f, Some(target), &enabled);
                    let dropped = Arc::new(AtomicUsize::new(0));
                    let failure = prepared
                        .finish_remote(
                            client,
                            session,
                            &replicas,
                            LogicalValue {
                                value: "retained",
                                dropped: Arc::clone(&dropped),
                            },
                        )
                        .err()
                        .expect("lost confirmation");
                    assert_eq!(failure.test_phase(), phase, "{}", failure.error());
                    assert_eq!(
                        count(&events, target),
                        1,
                        "one effect attempt, never an internal retry"
                    );
                    let cutoff = failure.test_cutoff();
                    let before = f.observe();
                    let event_count = events.lock().unwrap().len();
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("reply remains lost");
                    assert_eq!(failure.test_phase(), phase);
                    assert_eq!(failure.test_cutoff(), cutoff);
                    assert_eq!(count(&events, target), 2);
                    assert_eq!(
                        events.lock().unwrap().len(),
                        event_count + 1,
                        "confirmed predecessors are not resent"
                    );
                    let replayed = f.observe();
                    for (n, (actual, expected)) in replayed.iter().zip(&before).enumerate() {
                        assert_eq!(
                            actual.0, expected.0,
                            "{point}: node {n} durable state changed on replay"
                        );
                        if point == "marker" && n == 4 {
                            // Publication revalidates by trial apply/rollback.
                            // SQLite counts rolled-back writes too; they are
                            // not repeated durable publication/application.
                            assert!(actual.1 > expected.1);
                        } else {
                            assert_eq!(actual.1, expected.1, "{point}: node {n} repeated writes");
                        }
                    }
                    assert_eq!(dropped.load(Ordering::SeqCst), 0);
                    enabled.store(false, Ordering::SeqCst);
                    let outcome = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_outcome(&outcome, &command);
                    assert_eq!(outcome.value.value, "retained");
                    assert_eq!(count(&events, target), 3);
                    for node in 0..5 {
                        assert_eq!(
                            count(&events, (NodeId::new(node), APPLY)),
                            if target == (NodeId::new(node), APPLY) {
                                3
                            } else {
                                1
                            }
                        );
                    }
                    assert_eq!(terminal_release_tests::reservations(f, proof).len(), 1);
                    drop(outcome);
                    assert_eq!(dropped.load(Ordering::SeqCst), 1);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_put_finish_rejects_incomplete_or_crossed_connections_before_installation()
{
    for tls in [false, true] {
        with_prepared!(
            [(0, tls), (2, tls), (3, tls), (4, tls)],
            true,
            "installed",
            |f, client, session, prepared, _owner, command, proof, replicas| {
                let events = observe_rpc(
                    f,
                    None,
                    &Arc::new(std::sync::atomic::AtomicBool::new(false)),
                );
                let before = (
                    f.observe(),
                    f.shadows(),
                    terminal_release_tests::reservations(f, proof),
                );
                let mut failure = prepared
                    .finish_remote(client, session, &[], ())
                    .expect_err("missing remote replicas cannot select shadow stores");
                let cutoff = failure.test_cutoff();
                let mut duplicate = replicas.clone();
                duplicate.push(replicas[0]);
                let mut extra = replicas.clone();
                extra.push(client);
                for peers in [&duplicate, &extra] {
                    failure = failure
                        .retry_remote(client, session, peers)
                        .expect_err("invalid replica list");
                    assert_eq!(failure.test_phase(), "installation");
                    assert_eq!(failure.test_cutoff(), cutoff);
                }
                failure = failure
                    .retry_remote(replicas[0], session, &replicas)
                    .expect_err("wrong primary client");
                assert!(events.lock().unwrap().is_empty());
                assert_eq!(
                    (
                        f.observe(),
                        f.shadows(),
                        terminal_release_tests::reservations(f, proof)
                    ),
                    before
                );
                let outcome = failure
                    .retry_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_outcome(&outcome, &command);
            }
        );
    }
}

#[test]
fn staging_remote_stream_put_finish_failed_phases_never_renew_or_reconnect() {
    for tls in [false, true] {
        for (kind, phase, stage) in [
            (
                Kind::StagingStreamPutInstall,
                "installation",
                "installation",
            ),
            (PUBLISH, "publication", "publication"),
            (Kind::ProofRelease, "terminal", "release"),
            (
                Kind::MetadataCommandPendingSlotRemove,
                "terminal",
                "retirement-not-sent",
            ),
        ] {
            with_prepared!(
                [(0, tls), (2, tls), (3, tls), (4, tls)],
                true,
                "installed",
                |f, client, session, prepared, _owner, command, proof, replicas| {
                    let enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
                    let fault_node = if kind == Kind::ProofRelease {
                        f.map
                            .pg_route(PgId::new(topology().bucket_pg_for(&proof.bucket)))
                            .unwrap()
                            .primary_node_id()
                    } else {
                        NodeId::new(4)
                    };
                    let events = observe_rpc(f, Some((fault_node, kind)), &enabled);
                    let dropped = Arc::new(AtomicUsize::new(0));
                    let failure = prepared
                        .finish_remote(
                            client,
                            session,
                            &replicas,
                            LogicalValue {
                                value: "retain until dropped",
                                dropped: Arc::clone(&dropped),
                            },
                        )
                        .err()
                        .expect("lost reply");
                    assert_eq!(failure.test_phase(), phase);
                    enabled.store(false, Ordering::SeqCst);
                    let cutoff = failure.test_cutoff();
                    let before = (
                        f.observe(),
                        f.shadows(),
                        terminal_release_tests::reservations(f, proof),
                    );
                    let count = events.lock().unwrap().len();
                    let failure = crate::clock::with_time_override(cutoff.1, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("immutable cutoff");
                    assert_eq!(failure.test_error_stage(), stage);
                    if phase == "terminal" {
                        assert!(matches!(
                            failure.test_terminal_preflight_cause(),
                            Some(StoreError::OperationDeadlineExceeded { .. })
                        ));
                    } else {
                        assert!(
                            failure.error().to_string().contains("deadline")
                                || failure.error().to_string().contains("expired"),
                            "{}",
                            failure.error()
                        );
                    }
                    assert_eq!(failure.test_cutoff(), cutoff);
                    session.test_close_primary_section();
                    let failure = failure
                        .retry_remote(client, session, &replicas)
                        .err()
                        .expect("closed original session");
                    assert_eq!(failure.test_error_stage(), stage);
                    let replacement = client
                        .open_metadata_command_critical_section_until(
                            command.id().pg_id(),
                            deadline(),
                        )
                        .unwrap();
                    let failure = failure
                        .retry_remote(client, &replacement, &replicas)
                        .err()
                        .expect("replacement cannot resume custody");
                    assert_eq!(failure.test_error_stage(), stage);
                    if phase == "terminal" {
                        assert!(matches!(
                            failure.test_terminal_preflight_cause(),
                            Some(StoreError::RouteCapabilitySubjectMismatch {
                                operation:
                                    "confirmed window requires its original remote primary session"
                            })
                        ));
                    } else {
                        assert!(
                            failure
                                .error()
                                .to_string()
                                .contains("original remote primary session"),
                            "{}",
                            failure.error()
                        );
                    }
                    assert_eq!(failure.test_phase(), phase);
                    assert_eq!(failure.test_cutoff(), cutoff);
                    assert_eq!(dropped.load(Ordering::SeqCst), 0);
                    // Opening the replacement uses its own RPCs; no request effect
                    // may be dispatched after the first failed completion attempt.
                    assert!(events.lock().unwrap()[count..].iter().all(|(_, k)| ![
                        Kind::StagingStreamPutInstall,
                        PUBLISH,
                        APPLY,
                        Kind::ProofRelease,
                        Kind::MetadataCommandPendingSlotRemove
                    ]
                    .contains(k)));
                    drop(failure);
                    assert_eq!(dropped.load(Ordering::SeqCst), 1);
                    assert_eq!(
                        (
                            f.observe(),
                            f.shadows(),
                            terminal_release_tests::reservations(f, proof)
                        ),
                        before
                    );
                }
            );
        }
    }
}
