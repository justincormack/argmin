// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Same finite driver through installed remote-primary/witness servers, with
//! embedded remaining members. No independent sender or replacement session.
macro_rules! check_remote_contender_finish {
    ($f:ident, $primary:ident, $drain:ident, $held:ident, $bounds:ident, $case:ident, $route:ident, $id:ident, $input:ident) => {{
        use crate::node_runtime::pg_store::{
            TerminalReservationObservation as Reservation,
            TerminalSlotRetirementObservation as Retirement,
        };
        let witness = $f.remote(NodeId::new(0)).unwrap();
        let clients = [&*witness.client];
        let initial_attempts = $drain.test_attempts();
        assert_eq!(initial_attempts, 1);
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let all_calls = Arc::new(AtomicUsize::new(0));
        let failure_point = match $case {
            "terminal-driver-marker" => {
                Some(($primary.node, Kind::MetadataCommandPublicationStart))
            }
            "terminal-driver-witness" => Some((witness.node, Kind::MetadataCommandApplyAndRecord)),
            "terminal-driver-primary" => Some(($primary.node, Kind::MetadataCommandApplyAndRecord)),
            "terminal-driver-release" => Some(($primary.node, Kind::ProofRelease)),
            "terminal-driver-retire" => {
                Some(($primary.node, Kind::MetadataCommandPendingSlotRemove))
            }
            _ => None,
        };
        for peer in [$primary, witness] {
            let calls = Arc::clone(&calls);
            let all_calls = Arc::clone(&all_calls);
            let primary = Arc::downgrade(&$primary.server);
            let node = peer.node;
            let pg_id = $id.pg_id();
            let lost = std::sync::atomic::AtomicBool::new(false);
            peer.server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    all_calls.fetch_add(1, Ordering::SeqCst);
                    if matches!(
                        kind,
                        Kind::MetadataCommandPublicationStart
                            | Kind::MetadataCommandApplyAndRecord
                            | Kind::ProofRelease
                            | Kind::MetadataCommandPendingSlotRemove
                    ) {
                        primary
                            .upgrade()
                            .unwrap()
                            .test_require_window_primary_held(pg_id);
                        calls.lock().unwrap().push((node, kind));
                        if failure_point == Some((node, kind)) && !lost.swap(true, Ordering::SeqCst)
                        {
                            frame.payload = rpc::encode_storage_rpc_success_response(&[0xff]);
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }
                }));
        }
        'finish: {
            let before = $f.observe();
            if matches!($case, "terminal-driver-budget" | "terminal-driver-expired") {
                if $case == "terminal-driver-budget" {
                    $drain.test_limit_attempts(initial_attempts + 1);
                }
                let run = || {
                    let failure = $drain
                        .finish_remote(&$primary.client, &$held, &clients)
                        .err()
                        .expect("finite work bound");
                    assert!(
                        failure.error().to_string().contains(
                            if $case == "terminal-driver-budget" {
                                "attempt budget"
                            } else {
                                "original work cutoff"
                            }
                        ),
                        "{}",
                        failure.error()
                    );
                    let expected_attempts =
                        initial_attempts + usize::from($case == "terminal-driver-budget");
                    assert_eq!(failure.test_attempts(), expected_attempts);
                    assert_eq!(
                        failure.test_confirmations(witness.node).1,
                        Applied::NoAttemptObserved
                    );
                    assert_eq!(
                        failure.test_confirmations(witness.node).0,
                        if $case == "terminal-driver-budget" {
                            Published::MarkerConfirmed
                        } else {
                            Published::NoAttemptObserved
                        }
                    );
                    let sent = all_calls.load(Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(&$primary.client, &$held, &clients)
                        .err()
                        .expect("retry cannot renew original work");
                    assert_eq!(failure.test_attempts(), expected_attempts);
                    assert_eq!(failure.test_terminal_bounds(), $bounds);
                    assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                    assert_eq!(
                        calls.lock().unwrap().len(),
                        usize::from($case == "terminal-driver-budget")
                    );
                };
                if $case == "terminal-driver-expired" {
                    crate::clock::with_time_override($bounds.1, run);
                    assert_eq!($f.observe(), before);
                } else {
                    run();
                }
                break 'finish;
            }
            if matches!(
                $case,
                "terminal-driver-clients" | "terminal-driver-reconnect"
            ) {
                let mut failure = $drain
                    .finish_remote(&$primary.client, &$held, &[])
                    .err()
                    .expect("remote witness is mandatory");
                for replicas in [
                    vec![&*witness.client, &*witness.client],
                    vec![&*witness.client, &*$primary.client],
                ] {
                    failure = failure
                        .retry_remote(&$primary.client, &$held, &replicas)
                        .err()
                        .expect("duplicate or primary replica entry");
                    assert_eq!(failure.test_attempts(), initial_attempts);
                    assert_eq!(
                        failure.test_confirmations(witness.node).0,
                        Published::NoAttemptObserved
                    );
                }
                failure = failure
                    .retry_remote(&witness.client, &$held, &clients)
                    .err()
                    .expect("replica cannot replace the retained primary client");
                assert_eq!(failure.test_terminal_bounds(), $bounds);
                assert_eq!(all_calls.load(Ordering::SeqCst), 0);
                assert_eq!($f.observe(), before);
                if $case == "terminal-driver-reconnect" {
                    $held
                        .borrow_complete_primary(
                            &$primary.client,
                            $id.pg_id(),
                            $id.cluster_epoch(),
                            $bounds.0,
                        )
                        .unwrap()
                        .release_until()
                        .unwrap();
                    let replacement = $primary
                        .client
                        .open_complete_fanout_primary(&$route, deadline())
                        .unwrap();
                    let sent = all_calls.load(Ordering::SeqCst);
                    failure = failure
                        .retry_remote(&$primary.client, &$held, &clients)
                        .err()
                        .expect("closed original session");
                    failure = failure
                        .retry_remote(&$primary.client, &replacement, &clients)
                        .err()
                        .expect("same-client reconnect cannot replace original session identity");
                    assert_eq!(failure.test_attempts(), initial_attempts);
                    assert_eq!(failure.test_terminal_bounds(), $bounds);
                    assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                    assert_eq!($f.observe(), before);
                    break 'finish;
                }
                let ready = failure
                    .retry_remote(&$primary.client, &$held, &clients)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_attempts(), 9);
                let _inspected = ready
                    .inspect_remote(&$primary.client, &$held)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                break 'finish;
            }
            let result = $drain.finish_remote(&$primary.client, &$held, &clients);
            let ready = if let Some((node, kind)) = failure_point {
                let failure = result
                    .err()
                    .expect("first failed response must stop the driver");
                assert_eq!(failure.id(), $id);
                assert_eq!(failure.test_terminal_bounds(), $bounds);
                let (published, applied, release, retirement) = failure.test_confirmations(node);
                let expected_attempts = match kind {
                    Kind::MetadataCommandPublicationStart => {
                        assert_eq!(published, Published::Unconfirmed);
                        assert_eq!(applied, Applied::NoAttemptObserved);
                        2
                    }
                    Kind::MetadataCommandApplyAndRecord => {
                        assert_eq!(published, Published::MarkerConfirmed);
                        assert_eq!(applied, Applied::Unconfirmed);
                        if node == witness.node {
                            assert_eq!(
                                failure.test_confirmations($primary.node).1,
                                Applied::NoAttemptObserved
                            );
                            3
                        } else {
                            4
                        }
                    }
                    Kind::ProofRelease => {
                        assert_eq!(release, Some(Reservation::Unconfirmed));
                        assert_eq!(retirement, Some(Retirement::NoAttemptObserved));
                        8
                    }
                    Kind::MetadataCommandPendingSlotRemove => {
                        assert_eq!(release, Some(Reservation::Released));
                        assert_eq!(retirement, Some(Retirement::Unconfirmed));
                        9
                    }
                    _ => unreachable!(),
                };
                assert_eq!(failure.test_attempts(), expected_attempts);
                let observed = $f.observe();
                let sent = all_calls.load(Ordering::SeqCst);
                let failure = failure
                    .retry_remote(&$primary.client, &$held, &[])
                    .err()
                    .expect("invalid retry cannot reset prior uncertainty");
                assert_eq!(failure.test_attempts(), expected_attempts);
                assert_eq!(
                    failure.test_confirmations(node),
                    (published, applied, release, retirement)
                );
                assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                assert_eq!($f.observe(), observed);
                failure
                    .retry_remote(&$primary.client, &$held, &clients)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
            } else {
                result.unwrap_or_else(|e| panic!("{}", e.error()))
            };
            assert_eq!(
                ready.test_attempts(),
                9 + usize::from(failure_point.is_some())
            );
            assert_eq!(ready.test_terminal_bounds(), $bounds);
            let mut expected = Vec::new();
            for point in [
                ($primary.node, Kind::MetadataCommandPublicationStart),
                (witness.node, Kind::MetadataCommandApplyAndRecord),
                ($primary.node, Kind::MetadataCommandApplyAndRecord),
                ($primary.node, Kind::ProofRelease),
                ($primary.node, Kind::MetadataCommandPendingSlotRemove),
            ] {
                expected.push(point);
                if failure_point == Some(point) {
                    expected.push(point);
                }
            }
            assert_eq!(*calls.lock().unwrap(), expected);
            let next = if $case == "terminal-driver-successor" {
                let node = $f.node($primary.node);
                let pg = node.get_pg($id.pg_id().get()).unwrap();
                let command = complete_node_startup::next(&pg, $id.cluster_epoch());
                let id = command.id();
                complete_pending::install(&mut command.into_submission(), &pg).unwrap();
                Some(id)
            } else {
                None
            };
            let after = $f.observe();
            let sent = all_calls.load(Ordering::SeqCst);
            let ready = ready
                .inspect_contender_remote(&$primary.client, &$held)
                .err()
                .expect("winner reinspection is mandatory")
                .into_writer();
            assert_eq!(all_calls.load(Ordering::SeqCst), sent);
            assert_eq!($f.observe(), after);
            if let Some(next) = next {
                let node = $f.node($primary.node);
                let pg = node.get_pg($id.pg_id().get()).unwrap();
                let slot: (u64, bool) = pg
                    .conn
                    .query_row(
                        "SELECT log_index, publication_started FROM metadata_command_pending_slot",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap();
                assert_eq!(slot, (next.log_index().get(), false));
            } else {
                let inspected = ready
                    .inspect_remote(&$primary.client, &$held)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let checked = std::cell::Cell::new(false);
                let _prepared = inspected
                    .prepare_terminal_remote_if(&$primary.client, &$held, &$input, |snapshot| {
                        checked.set(true);
                        assert!(
                            snapshot.existing_etag.is_none(),
                            "other-key contender is not this object's winner"
                        );
                        Ok::<_, ()>(())
                    })
                    .unwrap_or_else(|e| panic!("post-drain decision: {:?}", e.error()));
                assert!(checked.get());
                assert_eq!($f.observe(), after);
            }
        }
    }};
}

#[test]
fn staging_direct_contender_finish_remote_unix_tls_preserves_each_uncertain_phase() {
    for case in [
        "terminal-driver-none",
        "terminal-driver-marker",
        "terminal-driver-witness",
        "terminal-driver-primary",
        "terminal-driver-release",
        "terminal-driver-retire",
        "terminal-driver-successor",
    ] {
        super::encrypted_request_case(false, Some(case));
    }
}

#[test]
fn staging_direct_contender_finish_remote_unix_tls_rejects_invalid_clients_and_reconnect() {
    for case in ["terminal-driver-clients", "terminal-driver-reconnect"] {
        super::encrypted_request_case(false, Some(case));
    }
}

#[test]
fn staging_direct_contender_finish_remote_unix_tls_keeps_original_work_bounds() {
    for case in ["terminal-driver-budget", "terminal-driver-expired"] {
        super::encrypted_request_case(false, Some(case));
    }
}
