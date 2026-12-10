// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate installation only: no session apply, proof release or shard effects.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionInstallation as Observed;
use crate::storage_rpc::complete_stream_introduction_install as install;
const INSTALL: Kind = Kind::StagingStreamIntroductionInstall;

macro_rules! prepared {
    ($target:expr, $tls:expr, $lost:expr, |$i:ident, $primary:ident, $route:ident, $session:ident, $sender:ident, $ticket:ident| $body:block) => {{
        let $i = fixture($target, $tls);
        let $primary = $i.f.remote(NodeId::new(4)).unwrap();
        if $lost {
            $primary.server.set_response_frame_test_hook(Arc::new(|kind, _| {
                if kind == KIND { crate::node_runtime::server::StorageNodeServer::test_stream_introduction_lose_commit_confirmation(); }
            }));
        }
        let _running = $primary.run();
        let admission = $i.f.handle.admit_current_route().unwrap();
        let $route = admission.complete_fanout_route($i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch()).unwrap();
        let $session = $primary.client.open_complete_fanout_primary(&$route, deadline()).unwrap();
        let prepared = $route.prepare_stream_introduction_remote(&$primary.client, &$session,
            (&$i.request, $i.precondition(), Some(50_000)), &$i.proof, deadline()).unwrap();
        let (request, response) = prepared.test_bytes();
        let route = wire::decode_request(request).unwrap().route;
        let $ticket = install::Request { node: route.node, pg: route.pg, epoch: route.epoch,
            preparation: rpc::complete_stream_allocation::digest(request), response: rpc::complete_stream_allocation::digest(response) };
        let mut $sender = prepared.into_submission();
        $body
    }};
}
fn with_pg<T>(i: &RemoteInputs, f: impl FnOnce(&PgStore) -> T) -> T {
    let node = i.f.node(NodeId::new(4));
    let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
    f(&pg)
}

#[test]
fn staging_stream_introduction_remote_install_sql_deadline_and_unwind_preserve_receiver_history() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for unwind in [false, true] {
            let i = fixture(target.clone(), false);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let before = i.f.observe();
            primary.server.test_stream_introduction_installation_scope(&i.wire_request(), |install, observe, until| {
                let clock = crate::clock::test_time_and_monotonic_override_guard(crate::clock::current_time_millis(), crate::clock::monotonic_time_millis());
                let reached = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let hit = Arc::clone(&reached);
                if unwind {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        PgStore::test_with_before_pending_slot_finish_hook(move |_| {
                            hit.store(true, Ordering::SeqCst);
                            panic!("interrupted parked stream installation");
                        }, &mut *install)
                    }));
                    assert!(result.is_err());
                    assert_eq!(observe(), Observed::Unconfirmed);
                    with_pg(&i, |pg| { pg.conn.execute_batch("CREATE TEMP TRIGGER reject_stream_install BEFORE INSERT ON metadata_command_pending_slot BEGIN SELECT RAISE(ABORT, 'definitive retry rejection'); END;").unwrap(); });
                    let error = install().unwrap_err();
                    assert_eq!(error.code, rpc::StorageRpcErrorCode::Internal);
                    assert!(error.message.contains("definitive retry rejection"));
                    assert_eq!(observe(), Observed::Unconfirmed);
                    with_pg(&i, |pg| { pg.conn.execute_batch("DROP TRIGGER reject_stream_install").unwrap(); });
                    install().unwrap();
                    assert_eq!(observe(), Observed::Installed);
                } else {
                    // Keep portable/monotonic fences alive. Only the captured
                    // Instant work deadline expires at the final SQL boundary.
                    let error = PgStore::test_with_before_pending_slot_effect_hook(move |transaction| {
                        assert!(transaction);
                        hit.store(true, Ordering::SeqCst);
                        std::thread::sleep(until.saturating_duration_since(std::time::Instant::now()));
                    }, &mut *install).unwrap_err();
                    assert!(error.message.contains("deadline"), "{error:?}");
                    assert_eq!(observe(), Observed::NoAcceptanceObserved);
                    assert_eq!(i.f.observe(), before);
                    assert!(install().is_err(), "retry renewed captured deadline");
                }
                assert!(reached.load(Ordering::SeqCst));
                drop(clock);
            });
        }
    }
}

#[test]
fn staging_stream_introduction_remote_install_exact_owner_and_no_apply_unix_tls() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            prepared!(
                target.clone(),
                tls,
                false,
                |i, primary, route, session, sender, ticket| {
                    let before = i.f.observe();
                    let state = with_pg(&i, introduction::state);
                    let bounds = sender.test_bounds();
                    let id = sender.id();
                    for field in 0..5 {
                        let mut crossed = ticket;
                        match field {
                            0 => crossed.preparation[0] ^= 1,
                            1 => crossed.response[0] ^= 1,
                            2 => crossed.node = NodeId::new(99),
                            3 => crossed.pg = crate::PgId::new(ticket.pg.get() + 1),
                            4 => {
                                crossed.epoch =
                                    crate::ClusterEpoch::new(ticket.epoch.get() + 1).unwrap()
                            }
                            _ => unreachable!(),
                        }
                        assert!(
                            session
                                .test_stream_introduction_install_request(install::encode(crossed))
                                .unwrap()
                                .is_err(),
                            "{field}"
                        );
                        assert_eq!(i.f.observe(), before);
                    }
                    assert_eq!(sender.installation(), Observed::NoAcceptanceObserved);
                    sender.install().unwrap();
                    assert_eq!(sender.installation(), Observed::Installed);
                    assert_eq!(sender.id(), id);
                    assert_eq!(sender.test_bounds(), bounds);
                    with_pg(&i, |pg| {
                        assert_eq!(introduction::state(pg), state, "installation applied state");
                        assert!(pg
                            .pending_staging_protection(&topology())
                            .unwrap()
                            .unwrap()
                            .window
                            .is_some());
                        assert_eq!(
                            pg.pending_metadata_command_route_references(4)
                                .unwrap()
                                .unwrap()
                                .id,
                            id
                        );
                        let bucket: String = pg
                            .conn
                            .query_row(
                                "SELECT scope_bucket FROM metadata_command_pending_slot",
                                [],
                                |r| r.get(0),
                            )
                            .unwrap();
                        assert_eq!(bucket, i.request.bucket.as_str());
                    });
                    let installed = i.f.observe();
                    assert_ne!(before[4], installed[4]);
                    assert_eq!(before[..4], installed[..4]);
                    sender.install().unwrap();
                    assert_eq!(i.f.observe(), installed);
                    with_pg(&i, |pg| {
                        pg.conn
                            .execute(
                                "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
                                [],
                            )
                            .unwrap();
                    });
                    let damaged = i.f.observe();
                    sender.install().unwrap(); // Confirmed sender must not redispatch.
                    let reply = session
                        .test_stream_introduction_install_request(install::encode(ticket))
                        .unwrap()
                        .unwrap();
                    install::require_confirmation(ticket, &reply).unwrap(); // Receiver confirmation also never regresses.
                    assert_eq!(
                        i.f.observe(),
                        damaged,
                        "historical confirmation repaired slot"
                    );
                    drop(sender);
                    assert_eq!(i.f.observe(), damaged, "Drop cleaned accepted custody");
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_install_uncertain_commit_survives_damaged_retry() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            prepared!(
                target.clone(),
                tls,
                true,
                |i, primary, route, session, sender, ticket| {
                    let state = with_pg(&i, introduction::state);
                    let bounds = sender.test_bounds();
                    assert!(sender.install().is_err());
                    assert_eq!(sender.installation(), Observed::Unconfirmed);
                    let installed = with_pg(&i, complete_pending::observe);
                    with_pg(&i, |pg| {
                        pg.conn
                            .execute(
                                "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
                                [],
                            )
                            .unwrap();
                    });
                    let damaged = i.f.observe();
                    assert!(sender.install().is_err());
                    assert_eq!(sender.installation(), Observed::Unconfirmed);
                    assert_eq!(i.f.observe(), damaged);
                    with_pg(&i, |pg| {
                        pg.conn
                            .execute(
                                "UPDATE metadata_command_pending_slot SET scope_bucket = ?1",
                                [i.request.bucket.as_str()],
                            )
                            .unwrap();
                    });
                    let repaired = i.f.observe();
                    sender.install().unwrap();
                    assert_eq!(sender.installation(), Observed::Installed);
                    assert_eq!(sender.test_bounds(), bounds);
                    assert_eq!(i.f.observe(), repaired, "exact retry rewrote installation");
                    with_pg(&i, |pg| {
                        assert_eq!(complete_pending::observe(pg), installed);
                        assert_eq!(introduction::state(pg), state);
                    });
                    let _ = ticket;
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_install_bad_or_lost_reply_retains_uncertainty() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for disconnect in [false, true] {
                prepared!(
                    target.clone(),
                    tls,
                    false,
                    |i, primary, route, session, sender, ticket| {
                        let calls = Arc::new(AtomicUsize::new(0));
                        let count = Arc::clone(&calls);
                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind == INSTALL && count.fetch_add(1, Ordering::SeqCst) == 0 {
                    if disconnect { crate::node_runtime::server::StorageNodeServer::test_lose_stream_introduction_reply(); }
                    else {
                        frame.payload = rpc::encode_storage_rpc_success_response(b"bad confirmation");
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                    }
                }
            }));
                        assert!(sender.install().is_err());
                        assert_eq!(sender.installation(), Observed::Unconfirmed);
                        let installed = i.f.observe();
                        if disconnect {
                            assert!(sender.install().is_err());
                            assert_eq!(sender.installation(), Observed::Unconfirmed);
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            let replacement = primary
                                .client
                                .open_complete_fanout_primary(&route, deadline())
                                .unwrap();
                            assert!(replacement
                                .test_stream_introduction_install_request(install::encode(ticket))
                                .unwrap()
                                .is_err());
                        } else {
                            sender.install().unwrap();
                            assert_eq!(sender.installation(), Observed::Installed);
                            assert_eq!(calls.load(Ordering::SeqCst), 2);
                        }
                        assert_eq!(i.f.observe(), installed);
                        drop(sender);
                        assert_eq!(i.f.observe(), installed);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_install_not_sent_and_unwind_do_not_reset_history() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            prepared!(
                target.clone(),
                tls,
                false,
                |i, primary, route, session, sender, ticket| {
                    let before = i.f.observe();
                    let bounds = sender.test_bounds();
                    session.test_stream_introduction_install_before_dispatch(false);
                    assert!(sender.install().is_err());
                    assert_eq!(sender.installation(), Observed::NoAcceptanceObserved);
                    session.test_stream_introduction_install_before_dispatch(true);
                    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                        || sender.install()
                    ))
                    .is_err());
                    assert_eq!(sender.installation(), Observed::Unconfirmed);
                    session.test_stream_introduction_install_before_dispatch(false);
                    assert!(sender.install().is_err());
                    assert_eq!(sender.installation(), Observed::Unconfirmed);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(sender.test_bounds(), bounds);
                    sender.install().unwrap();
                    assert_eq!(sender.installation(), Observed::Installed);
                    let installed = i.f.observe();
                    session.test_close_primary_section();
                    assert!(sender.install().is_err());
                    assert_eq!(sender.installation(), Observed::Installed);
                    assert_eq!(i.f.observe(), installed);
                    let _ = ticket;
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_install_expiry_never_renews_or_regresses_confirmation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for installed in [false, true] {
                prepared!(
                    target.clone(),
                    tls,
                    false,
                    |i, primary, route, session, sender, ticket| {
                        if installed {
                            sender.install().unwrap();
                        }
                        let observed = sender.installation();
                        let bounds = sender.test_bounds();
                        let before = i.f.observe();
                        let _clock = crate::clock::test_time_override_guard(bounds.1);
                        assert!(sender.install().is_err());
                        assert_eq!(sender.installation(), observed);
                        assert_eq!(sender.test_bounds(), bounds);
                        assert_eq!(i.f.observe(), before);
                        drop(sender);
                        assert_eq!(i.f.observe(), before);
                        let _ = ticket;
                    }
                );
            }
        }
    }
}
