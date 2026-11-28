// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact real creation proofs through mixed-cohort terminal release/retirement.
use super::*;
use crate::node_runtime::pg_store::{
    RemoteStreamIntroductionPublication, TerminalReservationObservation as Released,
    TerminalSlotRetirementObservation as Retired,
};
const RETIRE: Kind = Kind::MetadataCommandPendingSlotRemove;

macro_rules! introduction_prepared {
    ($fixture:expr, |$i:ident, $primary:ident, $route:ident, $session:ident, $owner:ident, $replicas:ident, $before:ident, $held:ident, $proof:ident| $body:block) => {{
        let $i = $fixture;
        seed(&$i);
        let $before = reservations(&$i);
        let $primary = $i.f.remote(NodeId::new(4)).unwrap();
        let _running: Vec<_> = $i.f.remote.iter().map(serve).collect();
        let admission = $i.f.handle.admit_current_route().unwrap();
        let expected = with_scope(&$i, &admission, |scope| {
            let $held = reservations(&$i);
            assert_eq!($held.len(), $before.len() + 1);
            let $proof = BucketWriteReservationProof::from($held.iter().find(|r| !$before.contains(r)).unwrap());
            let $route = admission.complete_fanout_route($i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch()).unwrap();
            let $session = $primary.client.open_complete_fanout_primary(&$route, deadline()).unwrap();
            let $replicas: Vec<_> = $i.f.remote.iter().filter(|p| p.node != NodeId::new(4)).map(|p| p.client.as_ref()).collect();
            let $owner = $route.prepare_request_stream_introduction_remote(scope, &$primary.client, &$session, $i.precondition(), Some(50_000), deadline()).unwrap();
            $body
            Ok(reservations(&$i))
        }).unwrap().unwrap();
        let after = reservations(&$i);
        (after, $before, expected)
    }};
}

#[path = "payload_staging_stream_introduction_remote_finish_tests.rs"]
mod finish;
#[path = "payload_staging_stream_introduction_mixed_finish_tests.rs"]
mod mixed_finish;

macro_rules! published {
    ($target:expr, $tls:expr, |$i:ident, $primary:ident, $route:ident, $session:ident, $p:ident, $before:ident, $held:ident, $proof:ident| $body:block) => {{
        published!(@fixture fixture_with_remotes($target, [(4, $tls), (0, !$tls)]), |$i, $primary, $route, $session, $p, $before, $held, $proof| $body);
    }};
    (@fixture $fixture:expr, |$i:ident, $primary:ident, $route:ident, $session:ident, $p:ident, $before:ident, $held:ident, $proof:ident| $body:block) => {{
        let $i = $fixture;
        seed(&$i);
        let $before = reservations(&$i);
        let $primary = $i.f.remote(NodeId::new(4)).unwrap();
        let _running: Vec<_> = $i.f.remote.iter().map(serve).collect();
        let admission = $i.f.handle.admit_current_route().unwrap();
        let expected = with_scope(&$i, &admission, |scope| {
            let $held = reservations(&$i);
            assert_eq!($held.len(), $before.len() + 1);
            let $proof = BucketWriteReservationProof::from($held.iter().find(|r| !$before.contains(r)).unwrap());
            let $route = admission.complete_fanout_route($i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch()).unwrap();
            let $session = $primary.client.open_complete_fanout_primary(&$route, deadline()).unwrap();
            let mut owner = $route.prepare_request_stream_introduction_remote(scope, &$primary.client, &$session, $i.precondition(), Some(50_000), deadline()).unwrap();
            owner.install().unwrap();
            let mut $p = owner.into_publication().unwrap_or_else(|e| panic!("{}", e.error()));
            $p.publish().unwrap();
            $body
            Ok(reservations(&$i))
        }).unwrap().unwrap();
        assert_eq!(reservations(&$i), expected, "frontend scope changed terminal proof custody");
    }};
}
#[path = "payload_staging_stream_introduction_remote_window_tests.rs"]
mod window;

fn apply(i: &RemoteInputs, p: &mut RemoteStreamIntroductionPublication<'_>, node: u32) {
    if let Some(peer) = i.f.remote(NodeId::new(node)) {
        p.apply_remote(&peer.client).unwrap();
    } else {
        p.apply_embedded_replica(NodeId::new(node)).unwrap();
    }
}
fn apply_all(i: &RemoteInputs, p: &mut RemoteStreamIntroductionPublication<'_>) {
    for node in [0, 4, 2, 3, 1] {
        apply(i, p, node);
    }
}
fn slot_count(i: &RemoteInputs) -> u64 {
    with_pg(i, |pg| {
        pg.conn
            .query_row(
                "SELECT COUNT(*) FROM metadata_command_pending_slot",
                [],
                |r| r.get(0),
            )
            .unwrap()
    })
}
fn assert_retained(i: &RemoteInputs, proof: &BucketWriteReservationProof) {
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, i.f.context.id().pg_id(), &i.request.session_id)
            .unwrap()
            .unwrap();
        let session = pg.get_stream_upload(&i.request.session_id).unwrap();
        let generation: u64 = pg.conn.query_row("SELECT generation_id FROM object_generation_reservations WHERE reservation_id = ?1", [&i.request.session_id], |r| r.get(0)).unwrap();
        snapshot.finish().unwrap();
        assert_eq!(owner.subject.payload_generation.get(), generation);
        assert_eq!(owner.lifecycle, StagingLifecycle::Active);
        assert_eq!(owner.windows.len(), 1);
        assert!(owner.references.is_empty());
        let resource = StagingBucketResource::capture(
            proof,
            PgId::new(topology().bucket_pg_for(&proof.bucket)),
        );
        assert_eq!(
            owner.resources.creation,
            if i.upload.is_some() {
                ResourceResponsibility::ReleaseDue(resource)
            } else {
                ResourceResponsibility::Live(resource)
            }
        );
        assert_eq!(
            owner.resources.finalization,
            ResourceResponsibility::NoResource
        );
        assert_eq!(session.state, crate::StreamUploadState::InProgress);
        assert_eq!(session.target, i.request.target);
        assert_eq!(session.encryption, i.request.encryption);
    }
}

#[test]
fn staging_stream_introduction_remote_terminal_exact_release_retirement_unix_tls() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            published!(
                target.clone(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    let id = p.id();
                    let bounds = p.test_bounds();
                    for member in [0, 4, 2, 3, 1] {
                        let snapshot = i.f.observe();
                        let failure = p.into_terminal().err().expect("incomplete cohort");
                        assert!(failure.error().to_string().contains("confirmed"));
                        p = failure.into_publication();
                        assert_eq!(p.id(), id);
                        assert_eq!(p.test_bounds(), bounds);
                        assert_eq!(i.f.observe(), snapshot);
                        assert_eq!(reservations(&i), held);
                        apply(&i, &mut p, member);
                    }
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(terminal.id(), id);
                    assert_eq!(
                        terminal.test_bounds(),
                        (bounds.0, bounds.1.portable_wall_valid_until_ms)
                    );
                    assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
                    if i.upload.is_some() {
                        assert_eq!(terminal.release(), Released::NoAttemptObserved);
                        assert!(terminal.retire().is_err());
                        assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
                        assert_eq!(slot_count(&i), 1);
                    } else {
                        assert_eq!(terminal.release(), Released::NotRequired);
                    }
                    terminal.release_creation_proof().unwrap();
                    let expected = if i.upload.is_some() { &before } else { &held };
                    assert_eq!(&reservations(&i), expected);
                    assert_eq!(
                        terminal.release(),
                        if i.upload.is_some() {
                            Released::Released
                        } else {
                            Released::NotRequired
                        }
                    );
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    assert_eq!(terminal.retirement(), Retired::Retired);
                    assert_eq!(slot_count(&i), 0);
                    assert_retained(&i, &proof);
                    let state = i.f.observe();
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    assert_eq!(
                        i.f.observe(),
                        state,
                        "confirmed work repeated object-PG effects"
                    );
                    assert_eq!(&reservations(&i), expected);
                    drop(terminal);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(&reservations(&i), expected);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_terminal_release_loss_and_unwind_block_retirement() {
    for tls in [false, true] {
        for unwind in [false, true] {
            published!(
                multipart_target(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    apply_all(&i, &mut p);
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        terminal.test_release_fault(unwind)
                    }));
                    if unwind {
                        assert!(result.is_err());
                    } else {
                        assert!(matches!(
                            result.unwrap(),
                            Err(crate::BucketSnapshotLoadError::Store(
                                StoreError::OperationDeadlineExceeded {
                                    context: "terminal reservation release reply lost"
                                }
                            ))
                        ));
                    }
                    assert_eq!(terminal.release(), Released::Unconfirmed);
                    assert_eq!(
                        reservations(&i),
                        if unwind { held.clone() } else { before.clone() }
                    );
                    assert!(terminal.retire().is_err());
                    assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
                    assert_eq!(slot_count(&i), 1);
                    terminal.release_creation_proof().unwrap();
                    assert_eq!(terminal.release(), Released::Released);
                    assert_eq!(reservations(&i), before);
                    terminal.retire().unwrap();
                    assert_eq!(slot_count(&i), 0);
                    assert_retained(&i, &proof);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_terminal_retirement_reply_failures_keep_progress() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for disconnect in [false, true] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        let release = terminal.release();
                        let count = Arc::new(AtomicUsize::new(0));
                        let hit = Arc::clone(&count);
                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == RETIRE && hit.fetch_add(1, Ordering::SeqCst) == 0 {
                            if disconnect { crate::node_runtime::server::StorageNodeServer::test_lose_retirement_reply(); }
                            else { frame.payload = rpc::encode_storage_rpc_success_response(b"bad retirement confirmation"); rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap(); }
                        }
                    }));
                        assert!(terminal.retire().is_err());
                        assert_eq!(count.load(Ordering::SeqCst), 1);
                        assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                        assert_eq!(terminal.release(), release);
                        assert_eq!(slot_count(&i), 0);
                        let state = i.f.observe();
                        if disconnect {
                            let replacement = primary
                                .client
                                .open_complete_fanout_primary(&route, deadline())
                                .unwrap();
                            assert!(terminal.retire().is_err());
                            assert!(terminal.release_creation_proof().is_err());
                            assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                            assert_eq!(count.load(Ordering::SeqCst), 1);
                            drop(replacement);
                        } else {
                            terminal.retire().unwrap();
                            assert_eq!(terminal.retirement(), Retired::Retired);
                            assert_eq!(count.load(Ordering::SeqCst), 2);
                            terminal.retire().unwrap();
                            assert_eq!(
                                count.load(Ordering::SeqCst),
                                2,
                                "confirmed retirement redispatched"
                            );
                        }
                        assert_eq!(i.f.observe(), state);
                        assert_retained(&i, &proof);
                        drop(terminal);
                        assert_eq!(
                            reservations(&i),
                            if i.upload.is_some() {
                                before.clone()
                            } else {
                                held.clone()
                            }
                        );
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_terminal_expiry_and_closed_session_preserve_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for stage in [
                "before-release",
                "after-release",
                "after-retirement",
                "closed",
            ] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if matches!(stage, "after-release" | "after-retirement") {
                            terminal.release_creation_proof().unwrap();
                        }
                        if stage == "after-retirement" {
                            terminal.retire().unwrap();
                        }
                        let observations = (terminal.release(), terminal.retirement());
                        let bounds = terminal.test_bounds();
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        let _clock = if stage == "closed" {
                            session.test_close_primary_section();
                            None
                        } else {
                            Some(crate::clock::test_time_override_guard(bounds.1))
                        };
                        assert!(terminal.release_creation_proof().is_err());
                        assert!(terminal.retire().is_err());
                        assert_eq!((terminal.release(), terminal.retirement()), observations);
                        assert_eq!(terminal.test_bounds(), bounds);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        drop(terminal);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        assert_retained(&i, &proof);
                    }
                );
            }
        }
    }
}
