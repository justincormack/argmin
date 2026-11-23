// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The finite driver derives all member choices from the retained cohort, not
//! connection-list order, and stops on the first uncertain remote response.
use super::*;

#[test]
fn staging_direct_contender_finish_mixed_unix_tls_orders_members_and_retains_lost_replies() {
    for tls in [false, true] {
        for loss in [None, Some(0), Some(2)] {
            with_mixed_ready!(tls, |f, mixed, ready, admission| {
                let original = files::load_owner(&f);
                let bytes = physical(&f);
                let proofs = reservations(&f, &original.subject.bucket);
                let bounds = ready.test_terminal_bounds();
                let primary = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = primary.lock_until(deadline()).unwrap();
                let id = creation::install_creation(&f).0.subject.id.introduction;
                let shadows = mixed.shadows();
                let drain = ready
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_embedded_drain(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let witness = mixed.remote(NodeId::new(0)).unwrap();
                let trailing = mixed.remote(NodeId::new(2)).unwrap();
                let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                for peer in [witness, trailing] {
                    let calls = Arc::clone(&calls);
                    let primary_node = Arc::clone(f.map.node(NodeId::new(4)).unwrap().test_node());
                    let lock = f.map.runtime_state().metadata_command_pg_lock(id.pg_id());
                    let node = peer.node;
                    let fail = AtomicBool::new(loss == Some(node.as_u32()));
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::MetadataCommandApplyAndRecord {
                                assert!(
                                    lock.try_lock().is_none(),
                                    "retain the admitted primary section through transport"
                                );
                                let applied = primary_node
                                    .get_pg(id.pg_id().get())
                                    .unwrap()
                                    .metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index;
                                if node == NodeId::new(0) {
                                    assert!(
                                        applied < id.log_index().get(),
                                        "witness must precede primary"
                                    );
                                } else {
                                    assert_eq!(
                                        applied,
                                        id.log_index().get(),
                                        "primary must precede trailing replica"
                                    );
                                }
                                calls.lock().unwrap().push(node);
                                if fail.swap(false, Ordering::SeqCst) {
                                    frame.payload.truncate(1);
                                }
                            }
                        }));
                }
                // Intentionally reverse connection order. It is not apply order.
                let clients = [&*trailing.client, &*witness.client];
                let result = drain.finish_mixed(&section, &clients);
                let ready = if let Some(node) = loss {
                    let failure = result
                        .err()
                        .expect("uncertain response must stop the finite driver");
                    assert_eq!(failure.id(), id);
                    assert_eq!(failure.test_terminal_bounds(), bounds);
                    assert_eq!(failure.test_attempts(), if node == 0 { 3 } else { 6 });
                    assert_eq!(
                        failure.test_confirmations(NodeId::new(node)).1,
                        Applied::Unconfirmed
                    );
                    assert_eq!(
                        failure.test_confirmations(NodeId::new(4)).1,
                        if node == 0 {
                            Applied::NoAttemptObserved
                        } else {
                            Applied::Applied
                        }
                    );
                    let observed = mixed.observe();
                    let sent = calls.lock().unwrap().clone();
                    // Even after acceptance, invalid connectivity cannot reset
                    // history, retry through a shadow, or perform another effect.
                    let failure = failure
                        .retry_mixed(&section, &[])
                        .err()
                        .expect("remote members are mandatory");
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("exactly its remote replica clients"));
                    assert_eq!(
                        failure.test_confirmations(NodeId::new(node)).1,
                        Applied::Unconfirmed
                    );
                    assert_eq!(mixed.observe(), observed);
                    assert_eq!(*calls.lock().unwrap(), sent);
                    failure
                        .retry_mixed(&section, &clients)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{}", e.error()))
                };
                let expected = match loss {
                    None => vec![0, 2],
                    Some(0) => vec![0, 0, 2],
                    Some(2) => vec![0, 2, 2],
                    _ => unreachable!(),
                };
                assert_eq!(
                    *calls.lock().unwrap(),
                    expected.into_iter().map(NodeId::new).collect::<Vec<_>>()
                );
                assert_eq!(ready.test_terminal_bounds(), bounds);
                assert_eq!(ready.test_attempts(), 9 + usize::from(loss.is_some()));
                let failure = ready
                    .inspect_contender_embedded(&section)
                    .err()
                    .expect("winner inspection still mandatory");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("must reinspect the winner"));
                let _inspected = failure
                    .into_writer()
                    .inspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(files::load_owner(&f), original);
                assert_eq!(physical(&f), bytes);
                assert_eq!(reservations(&f, &original.subject.bucket), proofs);
                assert_eq!(mixed.shadows(), shadows);
            });
        }
    }
}

#[test]
fn staging_direct_contender_finish_mixed_rejects_incomplete_duplicate_and_crossed_clients_before_effects(
) {
    for tls in [false, true] {
        with_mixed_ready!(tls, |f, mixed, ready, admission| {
            let bounds = ready.test_terminal_bounds();
            let bytes = physical(&f);
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let id = install_next(&f);
            let before = mixed.observe();
            let shadows = mixed.shadows();
            let drain = ready
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_embedded_drain(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let witness = mixed.remote(NodeId::new(0)).unwrap();
            let trailing = mixed.remote(NodeId::new(2)).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            for peer in [witness, trailing] {
                let calls = Arc::clone(&calls);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |_, _| {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }));
            }
            let crossed = UnixStorageNodeClient::new(
                witness.node,
                id.cluster_epoch(),
                f._dir.path().join("not-the-admitted-peer.sock"),
            );
            let mut failure = drain
                .finish_embedded(&section)
                .err()
                .expect("embedded entry cannot use remote shadows");
            for clients in [
                vec![&*witness.client],
                vec![&*trailing.client],
                vec![&*witness.client, &*trailing.client, &*witness.client],
                vec![&crossed, &*trailing.client],
            ] {
                failure = failure
                    .retry_mixed(&section, &clients)
                    .err()
                    .expect("invalid connection plan");
                assert_eq!(failure.id(), id);
                assert_eq!(failure.test_attempts(), 1);
                assert_eq!(failure.test_terminal_bounds(), bounds);
                assert_eq!(
                    failure.test_confirmations(NodeId::new(0)).0,
                    Published::NoAttemptObserved
                );
                assert_eq!(
                    failure.test_confirmations(NodeId::new(0)).1,
                    Applied::NoAttemptObserved
                );
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(mixed.observe(), before);
                assert_next_unstarted(&f, id);
            }
            let ready = failure
                .retry_mixed(&section, &[&trailing.client, &witness.client])
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_attempts(), 8);
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(physical(&f), bytes);
            assert_eq!(mixed.shadows(), shadows);
        });
    }
}

#[test]
fn staging_direct_contender_finish_mixed_stops_before_remote_work_when_budget_or_deadline_expires()
{
    for expired in [false, true] {
        with_mixed_ready!(false, |f, mixed, ready, admission| {
            let bounds = ready.test_terminal_bounds();
            let bytes = physical(&f);
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let id = install_next(&f);
            let mut drain = ready
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_embedded_drain(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            drain.advance_embedded(&section).unwrap();
            let before = mixed.observe();
            let attempts = drain.test_attempts();
            if !expired {
                drain.test_limit_attempts(attempts);
            }
            let witness = mixed.remote(NodeId::new(0)).unwrap();
            let trailing = mixed.remote(NodeId::new(2)).unwrap();
            let clients = [&*trailing.client, &*witness.client];
            let calls = Arc::new(AtomicUsize::new(0));
            for peer in [witness, trailing] {
                let calls = Arc::clone(&calls);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |_, _| {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }));
            }
            let run = || {
                let failure = drain
                    .finish_mixed(&section, &clients)
                    .err()
                    .expect("exhausted work");
                assert!(failure.error().to_string().contains(if expired {
                    "original work cutoff"
                } else {
                    "attempt budget"
                }));
                assert_eq!(failure.id(), id);
                assert_eq!(failure.test_attempts(), attempts);
                let failure = failure
                    .retry_mixed(&section, &clients)
                    .err()
                    .expect("no renewal on retry");
                assert_eq!(failure.test_attempts(), attempts);
                assert_eq!(failure.test_terminal_bounds(), bounds);
                assert_eq!(
                    failure.test_confirmations(NodeId::new(0)).0,
                    Published::MarkerConfirmed
                );
                assert_eq!(
                    failure.test_confirmations(NodeId::new(0)).1,
                    Applied::NoAttemptObserved
                );
            };
            if expired {
                crate::clock::with_time_override(bounds.1, run);
            } else {
                run();
            }
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(mixed.observe(), before);
            assert_eq!(physical(&f), bytes);
        });
    }
}
