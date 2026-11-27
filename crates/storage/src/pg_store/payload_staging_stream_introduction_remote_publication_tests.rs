// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authentic original-session publication and mixed replica application, without
//! terminal release/retirement or physical-write permission.
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
    RemoteStreamIntroductionPublication, StreamIntroductionInstallation as Installed,
};
const MARKER: Kind = Kind::MetadataCommandPublicationStart;
const APPLY: Kind = Kind::MetadataCommandApplyAndRecord;

macro_rules! prepared {
    ($target:expr, $tls:expr, $peer:expr, |$i:ident, $primary:ident, $route:ident, $session:ident, $sender:ident| $body:block) => {{
        let $i = fixture_with_remotes($target, [(4, $tls), ($peer, !$tls)]);
        let $primary = $i.f.remote(NodeId::new(4)).unwrap();
        let _running: Vec<_> = $i.f.remote.iter().map(|peer| peer.run()).collect();
        let admission = $i.f.handle.admit_current_route().unwrap();
        let $route = admission
            .complete_fanout_route($i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch())
            .unwrap();
        let $session = $primary
            .client
            .open_complete_fanout_primary(&$route, deadline())
            .unwrap();
        let mut $sender = $route
            .prepare_stream_introduction_remote(
                &$primary.client,
                &$session,
                (&$i.request, $i.precondition(), Some(50_000)),
                &$i.proof,
                deadline(),
            )
            .unwrap()
            .into_submission();
        $body
    }};
}
fn apply(
    i: &RemoteInputs,
    p: &mut RemoteStreamIntroductionPublication<'_>,
    node: u32,
) -> Result<(), String> {
    let id = NodeId::new(node);
    let result = match i.f.remote(id) {
        Some(peer) => p.apply_remote(&peer.client),
        None => p.apply_embedded_replica(id),
    };
    result.map(|_| ()).map_err(|e| e.to_string())
}
fn with_pg<T>(i: &RemoteInputs, node: u32, f: impl FnOnce(&PgStore) -> T) -> T {
    let runtime = i.f.node(NodeId::new(node));
    let pg = runtime.get_pg(i.f.context.id().pg_id().get()).unwrap();
    f(&pg)
}
fn started(i: &RemoteInputs) -> bool {
    with_pg(i, 4, |pg| {
        pg.conn
            .query_row(
                "SELECT publication_started FROM metadata_command_pending_slot",
                [],
                |r| r.get(0),
            )
            .unwrap()
    })
}
fn index(i: &RemoteInputs, node: u32) -> u64 {
    with_pg(i, node, |pg| {
        pg.metadata_command_replica_state()
            .unwrap()
            .applied_log_index
    })
}
fn corrupt_once(peer: &fanout_mixed::Remote, kind: Kind) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&count);
    peer.server
        .set_response_frame_test_hook(Arc::new(move |actual, frame| {
            if actual == kind && observed.fetch_add(1, Ordering::SeqCst) == 0 {
                frame.payload = rpc::encode_storage_rpc_success_response(b"bad confirmation");
                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                    .unwrap();
            }
        }));
    count
}

#[test]
fn staging_stream_introduction_remote_publication_requires_installation_preserving_owner() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for uncertain in [false, true] {
                prepared!(
                    target.clone(),
                    tls,
                    0,
                    |i, primary, route, session, sender| {
                        if uncertain {
                            corrupt_once(primary, Kind::StagingStreamIntroductionInstall);
                            assert!(sender.install().is_err());
                        }
                        let expected = if uncertain {
                            Installed::Unconfirmed
                        } else {
                            Installed::NoAcceptanceObserved
                        };
                        let before = i.f.observe();
                        let id = sender.id();
                        let bounds = sender.test_bounds();
                        let error = sender
                            .into_publication()
                            .err()
                            .expect("uninstalled publication");
                        assert!(error
                            .error()
                            .to_string()
                            .contains("requires confirmed installation"));
                        let mut sender = error.into_submission();
                        assert_eq!(sender.id(), id);
                        assert_eq!(sender.installation(), expected);
                        assert_eq!(sender.test_bounds(), bounds);
                        assert_eq!(i.f.observe(), before);
                        sender.install().unwrap();
                        let before = i.f.observe();
                        let _clock = crate::clock::test_time_override_guard(bounds.1);
                        let mut p = sender
                            .into_publication()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(p.id(), id);
                        assert_eq!(p.test_bounds().0, bounds.0);
                        assert_eq!(p.test_bounds().1.portable_wall_valid_until_ms, bounds.1);
                        assert_eq!(p.test_bounds().2, crate::node_runtime::pg_store::payload_staging::submission::InstallationObservation::Installed);
                        assert!(p.publish().is_err());
                        assert_eq!(p.publication(), Published::NoAttemptObserved);
                        drop(p);
                        assert_eq!(i.f.observe(), before);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_publication_mixed_cohort_exact_owner_unix_tls() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for peer in [0, 2] {
                prepared!(
                    target.clone(),
                    tls,
                    peer,
                    |i, primary, route, session, sender| {
                        sender.install().unwrap();
                        let mut p = sender
                            .into_publication()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let bounds = p.test_bounds();
                        let shadows = i.f.shadows();
                        let before = i.f.observe();
                        assert!(apply(&i, &mut p, 0)
                            .unwrap_err()
                            .contains("marker is not confirmed"));
                        assert_eq!(i.f.observe(), before);
                        p.publish().unwrap();
                        assert!(started(&i));
                        assert_eq!(p.publication(), Published::MarkerConfirmed);
                        for node in 0..5 {
                            assert_eq!(index(&i, node), 0);
                        }
                        let before = i.f.observe();
                        for (node, diagnostic) in [
                            (4, "witness confirmation"),
                            (2, "primary confirmation"),
                            (99, "not in the admitted cohort"),
                        ] {
                            assert!(apply(&i, &mut p, node).unwrap_err().contains(diagnostic));
                            assert_eq!(
                                p.application(NodeId::new(node)),
                                Applied::NoAttemptObserved
                            );
                        }
                        assert_eq!(i.f.observe(), before);
                        for (position, node) in [0, 4, 2, 3, 1].into_iter().enumerate() {
                            assert!(p.confirmed_members().is_err());
                            apply(&i, &mut p, node).unwrap();
                            assert_eq!(p.application(NodeId::new(node)), Applied::Applied);
                            assert_eq!(
                                (0..5)
                                    .filter(|&member| index(&i, member) == p.id().log_index().get())
                                    .count(),
                                position + 1
                            );
                        }
                        assert_eq!(p.confirmed_members().unwrap(), 5);
                        let mut expected = None;
                        for node in 0..5 {
                            let state = with_pg(&i, node, |pg| {
                                let snapshot = pg.command_build_snapshot().unwrap();
                                let owner =
                                    sql::load(&pg.conn, p.id().pg_id(), &i.request.session_id)
                                        .unwrap()
                                        .unwrap();
                                let session = pg.get_stream_upload(&i.request.session_id).unwrap();
                                let generation: u64 = pg.conn.query_row("SELECT generation_id FROM object_generation_reservations WHERE reservation_id = ?1", [&i.request.session_id], |r| r.get(0)).unwrap();
                                snapshot.finish().unwrap();
                                assert_eq!(owner.subject.id.introduction, p.id());
                                assert_eq!(owner.subject.payload_generation.get(), generation);
                                assert_eq!(owner.lifecycle, StagingLifecycle::Active);
                                assert_eq!(owner.windows.len(), 1);
                                assert!(owner.references.is_empty());
                                assert_eq!(session.encryption, i.request.encryption);
                                assert_eq!(session.target, i.request.target);
                                assert_eq!(session.state, crate::StreamUploadState::InProgress);
                                assert_eq!(session.cleanup_after, Some(50_000));
                                let resource = StagingBucketResource::capture(
                                    &i.proof,
                                    PgId::new(topology().bucket_pg_for(&i.proof.bucket)),
                                );
                                assert_eq!(
                                    owner.resources.creation,
                                    if i.upload.is_some() {
                                        ResourceResponsibility::ReleaseDue(resource)
                                    } else {
                                        ResourceResponsibility::Live(resource)
                                    }
                                );
                                (owner, session)
                            });
                            if let Some(expected) = &expected {
                                assert_eq!(&state, expected);
                            } else {
                                expected = Some(state);
                            }
                        }
                        let complete = i.f.observe();
                        assert!(p.apply_embedded_replica(NodeId::new(4)).is_err());
                        assert!(p.apply_embedded_replica(NodeId::new(peer)).is_err());
                        for node in [0, 4, 2, 3, 1] {
                            apply(&i, &mut p, node).unwrap();
                        }
                        assert_eq!(
                            i.f.observe(),
                            complete,
                            "confirmed application repeated effects"
                        );
                        assert!(started(&i), "publication retired pending custody");
                        assert_eq!(p.test_bounds(), bounds);
                        assert_eq!(
                            i.f.shadows(),
                            shadows,
                            "remote endpoint fell back to shadow stores"
                        );
                        drop(p);
                        assert_eq!(i.f.observe(), complete, "Drop released terminal custody");
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_publication_bad_confirmations_preserve_order_and_retry() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            prepared!(
                target.clone(),
                tls,
                0,
                |i, primary, route, session, sender| {
                    sender.install().unwrap();
                    let mut p = sender
                        .into_publication()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let calls = corrupt_once(primary, MARKER);
                    assert!(p.publish().is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert!(started(&i));
                    assert_eq!(p.publication(), Published::Unconfirmed);
                    let before = i.f.observe();
                    assert!(apply(&i, &mut p, 0).is_err());
                    assert_eq!(i.f.observe(), before);
                    p.publish().unwrap();
                    assert_eq!(p.publication(), Published::MarkerConfirmed);
                    // Publication repeats trial apply in a rolled-back savepoint.
                    // SQLite total_changes includes those writes, unlike durable state.
                    for (after, before) in i.f.observe().iter().zip(&before) {
                        assert_eq!(after.0, before.0, "marker replay changed durable state");
                    }
                    for node in [0, 4] {
                        let remote = i.f.remote(NodeId::new(node)).unwrap();
                        let count = corrupt_once(remote, APPLY);
                        assert!(apply(&i, &mut p, node).is_err());
                        assert_eq!(count.load(Ordering::SeqCst), 1);
                        assert_eq!(p.application(NodeId::new(node)), Applied::Unconfirmed);
                        assert_eq!(index(&i, node), p.id().log_index().get());
                        let before = i.f.observe();
                        assert!(apply(&i, &mut p, if node == 0 { 4 } else { 2 }).is_err());
                        assert_eq!(i.f.observe(), before);
                        apply(&i, &mut p, node).unwrap();
                        assert_eq!(p.application(NodeId::new(node)), Applied::Applied);
                        assert_eq!(
                            i.f.observe(),
                            before,
                            "exact application replay mutated state"
                        );
                    }
                    for node in [2, 3, 1] {
                        apply(&i, &mut p, node).unwrap();
                    }
                    assert_eq!(p.confirmed_members().unwrap(), 5);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_publication_embedded_unwind_and_expiry_retain_history() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        prepared!(target, false, 2, |i, primary, route, session, sender| {
            sender.install().unwrap();
            let mut p = sender
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            p.publish().unwrap();
            let mut reached = false;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                p.test_apply_embedded(NodeId::new(0), |point| {
                    if point == "after-commit" {
                        reached = true;
                        panic!("lost witness confirmation");
                    }
                    Ok(())
                })
            }));
            assert!(result.is_err());
            assert!(reached);
            assert_eq!(p.application(NodeId::new(0)), Applied::Unconfirmed);
            assert_eq!(index(&i, 0), p.id().log_index().get());
            let before = i.f.observe();
            assert!(apply(&i, &mut p, 4).is_err());
            let bounds = p.test_bounds();
            {
                let _clock =
                    crate::clock::test_time_override_guard(bounds.1.portable_wall_valid_until_ms);
                assert!(apply(&i, &mut p, 0).is_err());
                assert!(p.publish().is_err());
                assert!(p.confirmed_members().is_err());
                assert_eq!(p.application(NodeId::new(0)), Applied::Unconfirmed);
                assert_eq!(p.publication(), Published::MarkerConfirmed);
                assert_eq!(p.test_bounds(), bounds);
                assert_eq!(i.f.observe(), before);
            }
            apply(&i, &mut p, 0).unwrap();
            assert_eq!(i.f.observe(), before);
            for node in [4, 2, 3, 1] {
                apply(&i, &mut p, node).unwrap();
            }
            assert_eq!(p.confirmed_members().unwrap(), 5);
        });
    }
}

#[test]
fn staging_stream_introduction_remote_publication_closed_session_never_reconnects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for published in [false, true] {
                prepared!(
                    target.clone(),
                    tls,
                    0,
                    |i, primary, route, session, sender| {
                        sender.install().unwrap();
                        let mut p = sender
                            .into_publication()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if published {
                            p.publish().unwrap();
                            apply(&i, &mut p, 0).unwrap();
                        }
                        let original = p.publication();
                        let witness = p.application(NodeId::new(0));
                        let before = i.f.observe();
                        session.test_close_primary_section();
                        let replacement = primary
                            .client
                            .open_complete_fanout_primary(&route, deadline())
                            .unwrap();
                        assert!(p.publish().is_err());
                        for node in [0, 4, 2] {
                            assert!(apply(&i, &mut p, node).is_err());
                        }
                        assert!(p.confirmed_members().is_err());
                        assert_eq!(p.publication(), original);
                        assert_eq!(p.application(NodeId::new(0)), witness);
                        assert_eq!(i.f.observe(), before);
                        drop(p);
                        assert_eq!(i.f.observe(), before);
                        drop(replacement);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_publication_lost_replies_keep_exact_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for stage in ["marker", "witness", "primary"] {
                prepared!(
                    target.clone(),
                    tls,
                    0,
                    |i, primary, route, session, sender| {
                        sender.install().unwrap();
                        let mut p = sender
                            .into_publication()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if stage != "marker" {
                            p.publish().unwrap();
                        }
                        if stage == "primary" {
                            apply(&i, &mut p, 0).unwrap();
                        }
                        let node = if stage == "witness" { 0 } else { 4 };
                        let kind = if stage == "marker" { MARKER } else { APPLY };
                        let count = Arc::new(AtomicUsize::new(0));
                        let observed = Arc::clone(&count);
                        i.f.remote(NodeId::new(node)).unwrap().server.set_response_frame_test_hook(Arc::new(move |actual, _| {
                        if actual == kind && observed.fetch_add(1, Ordering::SeqCst) == 0 {
                            if kind == MARKER {
                                crate::node_runtime::server::StorageNodeServer::test_lose_publication_reply();
                            } else {
                                crate::node_runtime::server::StorageNodeServer::test_lose_application_reply();
                            }
                        }
                    }));
                        if stage == "marker" {
                            assert!(p.publish().is_err());
                            assert_eq!(p.publication(), Published::Unconfirmed);
                            assert!(started(&i));
                        } else {
                            assert!(apply(&i, &mut p, node).is_err());
                            assert_eq!(p.application(NodeId::new(node)), Applied::Unconfirmed);
                            assert_eq!(index(&i, node), p.id().log_index().get());
                        }
                        assert_eq!(count.load(Ordering::SeqCst), 1);
                        let before = i.f.observe();
                        assert!(p.confirmed_members().is_err());
                        assert!(apply(&i, &mut p, if node == 0 { 4 } else { 2 }).is_err());
                        if stage == "witness" {
                            // Replica reconnect is safe: original primary is still held.
                            apply(&i, &mut p, 0).unwrap();
                            assert_eq!(p.application(NodeId::new(0)), Applied::Applied);
                            assert_eq!(i.f.observe(), before);
                            for node in [4, 2, 3, 1] {
                                apply(&i, &mut p, node).unwrap();
                            }
                            assert_eq!(p.confirmed_members().unwrap(), 5);
                        } else {
                            // Primary reconnect cannot replace the captured section.
                            assert!(p.publish().is_err());
                            assert!(apply(&i, &mut p, node).is_err());
                            assert_eq!(count.load(Ordering::SeqCst), 1);
                            assert_eq!(i.f.observe(), before);
                        }
                        let after = i.f.observe();
                        drop(p);
                        assert_eq!(i.f.observe(), after);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_publication_rejects_foreign_same_node_client() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let foreign = fixture_with_remotes(target.clone(), [(0, false), (4, false)]);
        // No foreign listener: rejection must happen before transport, not because
        // its same-node endpoint or command happens to be unavailable.
        prepared!(target, false, 0, |i, primary, route, session, sender| {
            sender.install().unwrap();
            let mut p = sender
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            p.publish().unwrap();
            let before = i.f.observe();
            let foreign_before = foreign.f.observe();
            for node in [0, 4] {
                let error = p
                    .apply_remote(&foreign.f.remote(NodeId::new(node)).unwrap().client)
                    .unwrap_err();
                assert!(
                    error.to_string().contains("exact admitted peer client"),
                    "{error}"
                );
                assert_eq!(p.application(NodeId::new(node)), Applied::NoAttemptObserved);
            }
            assert_eq!(i.f.observe(), before);
            assert_eq!(foreign.f.observe(), foreign_before);
        });
    }
}
