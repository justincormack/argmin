// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only terminal custody over installed Unix/TLS; no physical cleanup.
use super::*;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation as Reservation, TerminalSlotRetirementObservation as Retired,
};
use crate::node_runtime::traits::PgMetadataStore;

const RELEASE: Kind = Kind::ProofRelease;
const RETIRE: Kind = Kind::MetadataCommandPendingSlotRemove;

pub(super) fn reservations(
    f: &Mixed,
    proof: &BucketWriteReservationProof,
) -> Vec<crate::BucketWriteReservationRecord> {
    let pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    f.node(f.map.pg_route(pg).unwrap().primary_node_id())
        .get_pg(pg.get())
        .unwrap()
        .durable_bucket_write_reservations(&proof.bucket)
        .unwrap()
}

macro_rules! with_terminal {
    ($outcome:expr, $endpoints:expr, $appended:expr, $history:expr, |$f:ident, $client:ident, $session:ident, $t:ident, $owner:ident, $command:ident, $proof:ident| $body:block) => {
        with_publication!(@outcome $outcome, $endpoints, $appended, $history, |$f, $client, $session, p, $owner, $command| {
            let $proof = $command.payload().primary_bucket_write_reservation_proof().unwrap();
            let bucket_pg = PgId::new(topology().bucket_pg_for(&$proof.bucket));
            assert_ne!(bucket_pg, $command.id().pg_id());
            assert!(reservations($f, $proof).iter().any(|r| $proof.matches_record(r)),
                "terminal must use the real finalization-scope reservation");
            p.publish_remote($client, $session).unwrap();
            for n in [0, 4, 2, 3, 1] {
                if let Some(peer) = $f.remote(NodeId::new(n)) {
                    p.apply_remote($client, $session, &peer.client).unwrap();
                } else { p.apply_embedded_replica($client, $session, NodeId::new(n)).unwrap(); }
            }
            let id = p.id();
            let cutoff = p.test_cutoff();
            let before = $f.observe();
            let mut $t = p.into_remote_terminal().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!($t.id(), id);
            assert_eq!($t.test_cutoff(), cutoff);
            assert_eq!($t.test_installation().unwrap().installation, crate::node_runtime::pg_store::payload_staging::submission::InstallationObservation::Installed);
            assert_eq!($t.reservation(), Reservation::NoAttemptObserved);
            assert_eq!($t.retirement(), Retired::NoAttemptObserved);
            assert!($t.work().has_reservation_release());
            for n in 0..5 { assert_eq!($t.application(NodeId::new(n)), Applied::Applied); }
            assert_eq!($f.observe(), before, "consuming handoff is effect-free");
            $body
        });
    };
}

#[path = "payload_staging_remote_stream_part_outcome_tests.rs"]
mod outcome_tests;

#[test]
fn staging_remote_stream_part_finish_preflight_reports_next_terminal_stage() {
    for tls in [false, true] {
        for stage in ["release", "retirement-not-sent", "result"] {
            with_terminal!(
                if stage == "release" {
                    ScopeProofOutcome::Retained
                } else {
                    ScopeProofOutcome::Released
                },
                [(0, tls), (2, tls), (3, tls), (4, tls)],
                true,
                "installed",
                |f, client, session, t, _owner, _command, proof| {
                    if stage != "release" {
                        t.release_reservation(client, session).unwrap();
                    }
                    if stage == "result" {
                        t.retire(client, session).unwrap();
                    }
                    let cutoff = t.test_cutoff();
                    let before = (f.observe(), reservations(f, proof));
                    let replicas: Vec<_> = [0, 2, 3]
                        .into_iter()
                        .map(|n| f.remote(NodeId::new(n)).unwrap().client.as_ref())
                        .collect();
                    let failure = crate::clock::with_time_override(cutoff.1, || {
                        t.test_finish_remote(client, session, &replicas)
                    })
                    .expect_err("expired terminal preflight");
                    assert_eq!(failure.test_error_stage(), stage);
                    assert!(matches!(
                        failure.test_terminal_preflight_cause(),
                        Some(StoreError::OperationDeadlineExceeded { .. })
                    ));
                    assert_eq!(failure.test_phase(), "terminal");
                    assert_eq!(failure.test_cutoff(), cutoff);
                    assert_eq!((f.observe(), reservations(f, proof)), before);
                    drop(failure);
                    assert_eq!((f.observe(), reservations(f, proof)), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_uncertain_release_drop_does_not_retry() {
    for tls in [false, true] {
        for applied in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&calls);
            with_terminal!(
                if applied {
                    ScopeProofOutcome::Released
                } else {
                    ScopeProofOutcome::Retained
                },
                std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                true,
                "uncertain",
                |f, client, session, t, _owner, _command, proof| {
                    let pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                    let peer = f
                        .remote(f.map.pg_route(pg).unwrap().primary_node_id())
                        .unwrap();
                    if !applied {
                        f.node(peer.node).get_pg(pg.get()).unwrap().conn.execute_batch(
                            "CREATE TEMP TRIGGER refuse_finalizer_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'finalizer release fault'); END;",
                        ).unwrap();
                    }
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == RELEASE {
                                count.fetch_add(1, Ordering::SeqCst);
                                if applied {
                                    frame.payload = rpc::encode_storage_rpc_error_response(
                                        &rpc::StorageRpcErrorResponse {
                                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                            message: "finalizer release confirmation lost".into(),
                                        },
                                    )
                                    .unwrap();
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            }
                        }));
                    let before = f.observe();
                    assert!(t.release_reservation(client, session).is_err());
                    assert_eq!(t.reservation(), Reservation::Unconfirmed);
                    assert_eq!(
                        reservations(f, proof)
                            .iter()
                            .any(|r| proof.matches_record(r)),
                        !applied
                    );
                    assert!(t.retire(client, session).is_err());
                    assert_eq!(t.retirement(), Retired::NoAttemptObserved);
                    drop(t);
                    assert_eq!(f.observe(), before);
                }
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "neither terminal nor request scope Drop retries release"
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_releases_exact_proof_and_retires_only_slot() {
    for tls in [false, true] {
        for appended in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                // Retain a genuinely embedded member while bucket release and
                // primary retirement travel over authenticated Unix/TLS.
                with_terminal!(
                    ScopeProofOutcome::Released,
                    [(0, tls), (2, !tls), (3, tls), (4, tls)],
                    appended,
                    origin,
                    |f, client, session, t, owner, command, proof| {
                        let before = f.observe();
                        let reserved = reservations(f, proof);
                        assert!(reserved.len() >= 2, "retain an unrelated proof canary");
                        assert!(t.retire(client, session).is_err());
                        assert_eq!(t.retirement(), Retired::NoAttemptObserved);
                        t.release_reservation(client, session).unwrap();
                        assert_eq!(t.reservation(), Reservation::Released);
                        let remaining = reservations(f, proof);
                        assert_eq!(
                            remaining,
                            reserved
                                .into_iter()
                                .filter(|r| !proof.matches_record(r))
                                .collect::<Vec<_>>()
                        );
                        assert!(!remaining.is_empty(), "unrelated reservations must survive");
                        assert_eq!(
                            f.observe(),
                            before,
                            "bucket release does not mutate object PG"
                        );
                        t.release_reservation(client, session).unwrap();
                        assert_eq!(reservations(f, proof), remaining);
                        t.retire(client, session).unwrap();
                        assert_eq!(t.retirement(), Retired::Retired);
                        let retired = f.observe();
                        assert_ne!(retired[4], before[4]);
                        assert_eq!(retired[..4], before[..4]);
                        t.retire(client, session).unwrap();
                        assert_eq!(f.observe(), retired);
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                            part::assert_part(&pg, &command);
                            let tx = pg.command_build_snapshot().unwrap();
                            assert_eq!(
                                append::load(&pg, &owner),
                                part::expected_publication(&owner, &command)
                            );
                            tx.finish().unwrap();
                            if n == 4 {
                                assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                            }
                        }
                        drop(t);
                        assert_eq!(f.observe(), retired);
                        assert_eq!(reservations(f, proof), remaining);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_requires_every_confirmation_and_original_cutoff() {
    for tls in [false, true] {
        with_publication!(@endpoints [(0, tls), (2, tls), (3, tls), (4, tls)], true, "uncertain",
            |f, client, session, p, _owner, _command| {
            let binding = p.test_binding_state();
            let cutoff = p.test_cutoff();
            for next in [None, Some(0), Some(4), Some(2), Some(3), Some(1)] {
                let before = f.observe();
                let failure = p.into_remote_terminal().err().expect("incomplete cohort");
                assert!(failure.error().to_string().contains("confirmed"));
                p = failure.into_publication();
                assert_eq!(p.test_binding_state(), binding);
                assert_eq!(f.observe(), before);
                match next {
                    None => p.publish_remote(client, session).unwrap(),
                    Some(1) => assert!(p.test_apply_embedded_replica(client, session, NodeId::new(1), |stage| {
                        if stage == "after-commit" { return Err(StoreError::OperationDeadlineExceeded { context: "stream UploadPart last reply lost" }); }
                        Ok(())
                    }).is_err()),
                    Some(n) => { p.apply_remote(client, session, &f.remote(NodeId::new(n)).unwrap().client).unwrap(); }
                }
            }
            let before = f.observe();
            let failure = p.into_remote_terminal().err().expect("last reply unconfirmed");
            p = failure.into_publication();
            assert_eq!(p.application(NodeId::new(1)), Applied::Unconfirmed);
            p.apply_embedded_replica(client, session, NodeId::new(1)).unwrap();
            assert_eq!(f.observe(), before);
            let failure = crate::clock::with_time_override(cutoff.1, || p.into_remote_terminal()).err().expect("expired handoff");
            p = failure.into_publication();
            assert_eq!(p.test_binding_state(), binding);
            assert_eq!(p.test_cutoff(), cutoff);
            drop(p.into_remote_terminal().unwrap_or_else(|e| panic!("{}", e.error())));
            assert_eq!(f.observe(), before);
        });
    }
}

#[test]
fn staging_remote_stream_part_terminal_release_uncertainty_blocks_retirement() {
    for tls in [false, true] {
        with_terminal!(
            ScopeProofOutcome::Released,
            std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
            true,
            "uncertain",
            |f, client, session, t, _owner, _command, proof| {
                let pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                let peer = f
                    .remote(f.map.pg_route(pg).unwrap().primary_node_id())
                    .unwrap();
                let node = f.node(peer.node);
                let before = f.observe();
                let reserved = reservations(f, proof);
                node.get_pg(pg.get()).unwrap().conn.execute_batch("CREATE TEMP TRIGGER refuse_stream_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'stream release fault'); END;").unwrap();
                assert!(t.release_reservation(client, session).is_err());
                assert_eq!(t.reservation(), Reservation::Unconfirmed);
                assert_eq!(reservations(f, proof), reserved);
                assert!(t.retire(client, session).is_err());
                node.get_pg(pg.get())
                    .unwrap()
                    .conn
                    .execute_batch("DROP TRIGGER refuse_stream_release")
                    .unwrap();
                peer.server
                    .set_response_frame_test_hook(Arc::new(|kind, frame| {
                        if kind == RELEASE {
                            frame.payload = rpc::encode_storage_rpc_error_response(
                                &rpc::StorageRpcErrorResponse {
                                    code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                    message: "lost stream release confirmation".into(),
                                },
                            )
                            .unwrap();
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                assert!(t.release_reservation(client, session).is_err());
                assert_eq!(t.reservation(), Reservation::Unconfirmed);
                let remaining = reservations(f, proof);
                assert!(!remaining.is_empty(), "unrelated reservations must survive");
                assert!(!remaining.iter().any(|r| proof.matches_record(r)));
                assert!(t.retire(client, session).is_err());
                assert_eq!(t.retirement(), Retired::NoAttemptObserved);
                assert_eq!(f.observe(), before);
                peer.server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                t.release_reservation(client, session).unwrap();
                assert_eq!(t.reservation(), Reservation::Released);
                assert_eq!(reservations(f, proof), remaining);
                t.retire(client, session).unwrap();
                assert_eq!(t.retirement(), Retired::Retired);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_terminal_release_holds_primary_through_bucket_confirmation() {
    for tls in [false, true] {
        with_terminal!(
            ScopeProofOutcome::Released,
            std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
            true,
            "installed",
            |f, client, session, t, _owner, _command, proof| {
                let pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                let peer = f
                    .remote(f.map.pg_route(pg).unwrap().primary_node_id())
                    .unwrap();
                let (ready_tx, ready_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let release_rx = std::sync::Mutex::new(release_rx);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == RELEASE {
                            ready_tx.send(()).unwrap();
                            release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap();
                        }
                    }));
                std::thread::scope(|scope| {
                    let id = t.id();
                    let worker = scope.spawn(move || {
                        ready_rx
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .unwrap();
                        let error = session
                            .borrow_complete_primary(
                                client,
                                id.pg_id(),
                                id.cluster_epoch(),
                                Instant::now() + std::time::Duration::from_millis(30),
                            )
                            .err();
                        release_tx.send(()).unwrap();
                        assert!(error
                            .expect("primary held through bucket reply")
                            .to_string()
                            .contains("borrow complete primary session"));
                    });
                    t.release_reservation(client, session).unwrap();
                    worker.join().unwrap();
                });
                assert_eq!(t.reservation(), Reservation::Released);
                assert!(!reservations(f, proof)
                    .iter()
                    .any(|r| proof.matches_record(r)));
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_terminal_rejects_crossed_closed_reopened_and_expired() {
    for tls in [false, true] {
        for phase in 0..3 {
            with_terminal!(
                if phase == 0 {
                    ScopeProofOutcome::Retained
                } else {
                    ScopeProofOutcome::Released
                },
                [(0, tls), (2, tls), (3, tls), (4, tls)],
                true,
                "installed",
                |f, client, session, t, _owner, _command, proof| {
                    if phase >= 1 {
                        t.release_reservation(client, session).unwrap();
                    }
                    if phase == 2 {
                        t.retire(client, session).unwrap();
                    }
                    let before = f.observe();
                    let reserved = reservations(f, proof);
                    let history = (t.reservation(), t.retirement());
                    let other = &f.remote(NodeId::new(0)).unwrap().client;
                    assert!(t.release_reservation(other, session).is_err());
                    assert!(t.retire(other, session).is_err());
                    crate::clock::with_time_override(t.test_cutoff().1, || {
                        assert!(t.release_reservation(client, session).is_err());
                        assert!(t.retire(client, session).is_err());
                    });
                    session.test_close_primary_section();
                    assert!(t.release_reservation(client, session).is_err());
                    assert!(t.retire(client, session).is_err());
                    let replacement = client
                        .open_metadata_command_critical_section_until(t.id().pg_id(), deadline())
                        .unwrap();
                    assert!(matches!(
                        t.release_reservation(client, &replacement),
                        Err(crate::BucketSnapshotLoadError::Store(
                            StoreError::RouteCapabilitySubjectMismatch {
                                operation:
                                    "confirmed window requires its original remote primary session"
                            }
                        ))
                    ));
                    assert!(t
                        .retire(client, &replacement)
                        .unwrap_err()
                        .to_string()
                        .contains("original remote primary session"));
                    assert_eq!((t.reservation(), t.retirement()), history);
                    drop(t);
                    assert_eq!(f.observe(), before);
                    assert_eq!(reservations(f, proof), reserved);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_uncertain_retirement_keeps_exact_absence_retry() {
    for tls in [false, true] {
        for fault in ["empty", "error", "closed-error"] {
            with_terminal!(
                ScopeProofOutcome::Released,
                [(0, tls), (2, tls), (3, tls), (4, tls)],
                true,
                "installed",
                |f, client, session, t, owner, command, proof| {
                    t.release_reservation(client, session).unwrap();
                    let primary = f.remote(NodeId::new(4)).unwrap();
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != RETIRE {
                                return;
                            }
                            frame.payload = if fault == "empty" {
                                rpc::encode_storage_rpc_success_response(&[])
                            } else {
                                rpc::encode_storage_rpc_error_response(
                                    &rpc::StorageRpcErrorResponse {
                                        code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                        message: "lost stream retirement confirmation".into(),
                                    },
                                )
                                .unwrap()
                            };
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                fault != "closed-error",
                            )
                            .unwrap();
                        }));
                    assert!(t.retire(client, session).is_err());
                    assert_eq!(t.retirement(), Retired::Unconfirmed);
                    let after = f.observe();
                    {
                        let node = f.node(NodeId::new(4));
                        let pg = node.get_pg(t.id().pg_id().get()).unwrap();
                        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                        let tx = pg.command_build_snapshot().unwrap();
                        assert_eq!(
                            append::load(&pg, &owner),
                            part::expected_publication(&owner, &command)
                        );
                        tx.finish().unwrap();
                    }
                    if fault == "closed-error" {
                        assert!(t.retire(client, session).is_err());
                        session.test_close_primary_section();
                        let replacement = client
                            .open_metadata_command_critical_section_until(
                                t.id().pg_id(),
                                deadline(),
                            )
                            .unwrap();
                        assert!(t.retire(client, &replacement).is_err());
                        assert_eq!(t.retirement(), Retired::Unconfirmed);
                    } else {
                        primary
                            .server
                            .set_response_frame_test_hook(Arc::new(|_, _| {}));
                        t.retire(client, session).unwrap();
                        assert_eq!(t.retirement(), Retired::Retired);
                        t.retire(client, session).unwrap();
                    }
                    assert!(!reservations(f, proof)
                        .iter()
                        .any(|r| proof.matches_record(r)));
                    drop(t);
                    assert_eq!(f.observe(), after);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_retirement_not_sent_and_unwind_preserve_history() {
    for tls in [false, true] {
        with_terminal!(
            ScopeProofOutcome::Released,
            [(0, tls), (2, tls), (3, tls), (4, tls)],
            true,
            "uncertain",
            |f, client, session, t, _owner, _command, proof| {
                t.release_reservation(client, session).unwrap();
                let before = (f.observe(), reservations(f, proof));
                session.test_introduction_retire_before_dispatch(false);
                assert!(t.retire(client, session).is_err());
                assert_eq!(t.retirement(), Retired::NoAttemptObserved);
                session.test_introduction_retire_before_dispatch(true);
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    t.retire(client, session)
                }))
                .is_err());
                assert_eq!(t.retirement(), Retired::Unconfirmed);
                session.test_introduction_retire_before_dispatch(false);
                assert!(t.retire(client, session).is_err());
                assert_eq!(t.retirement(), Retired::Unconfirmed);
                assert_eq!((f.observe(), reservations(f, proof)), before);
                t.retire(client, session).unwrap();
                assert_eq!(t.retirement(), Retired::Retired);
                assert_eq!(t.reservation(), Reservation::Released);
                let after = (f.observe(), reservations(f, proof));
                drop(t);
                assert_eq!((f.observe(), reservations(f, proof)), after);
            }
        );
    }
}
