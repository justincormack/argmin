// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The waiting request keeps real encrypted files and its own reservation while
//! one captured contender publishes. No terminal cleanup or live selection.
macro_rules! check_remote_contender_progress {
    ($f:ident, $primary:ident, $ready:ident, $held:ident, $bounds:ident, $case:ident, $route:ident, $owner:ident, $input:ident) => {{
        use crate::node_runtime::pg_store::{
            ApplicationObservation as Applied, PublicationObservation as Published,
        };
        let owners = || {
            (0..5)
                .map(|n| {
                    let node = $f.node(NodeId::new(n));
                    let pg = node.get_pg($owner.subject.object_pg.get()).unwrap();
                    let read = pg.command_build_snapshot().unwrap();
                    let owner = sql::load(
                        &pg.conn,
                        $owner.subject.object_pg,
                        &$owner.subject.id.attempt,
                    )
                    .unwrap()
                    .unwrap();
                    read.finish().unwrap();
                    owner
                })
                .collect::<Vec<_>>()
        };
        let before_owners = owners();
        let proofs = reservations(&$f, &$owner.subject.bucket);
        let shadows = $f.shadows();
        let finalizer_case = $case.strip_prefix("terminal-finalizer-");
        let finalizer = finalizer_case.map(|_| contender_finalizer::install_cleanup(&$f));
        let normalized_case = finalizer_case.map(|case| format!("terminal-{case}"));
        let $case = normalized_case.as_deref().unwrap_or($case);
        let command = if let Some((context, _)) = &finalizer {
            let encoded = context.encode_command().unwrap();
            ContextualCommand::decode_command(
                encoded.bytes(),
                encoded.checksum_crc64(),
                &topology(),
            )
            .unwrap()
        } else if $case.starts_with("terminal-") {
            contender_terminal::install_creation(&$f)
        } else {
            let node = $f.node($primary.node);
            let pg = node.get_pg($ready.id().pg_id().get()).unwrap();
            let command = complete_node_startup::next(&pg, $ready.id().cluster_epoch());
            let encoded = command.encode_command().unwrap();
            let copy = ContextualCommand::decode_command(
                encoded.bytes(),
                encoded.checksum_crc64(),
                &topology(),
            )
            .unwrap();
            complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
            command
        };
        let id = command.id();
        let captured = $ready
            .inspect_contender_remote(&$primary.client, &$held)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(captured.contender_id(), Some(id));
        let witness = $f.remote(NodeId::new(0)).unwrap();
        let captured = captured
            .into_remote_drain(&witness.client, &$held)
            .err()
            .expect("replica cannot replace captured primary")
            .into_writer();
        let mut drain = captured
            .into_remote_drain(&$primary.client, &$held)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        'drain: {
            if $case.starts_with("terminal-driver-") {
                check_remote_contender_finish!(
                    $f, $primary, drain, $held, $bounds, $case, $route, id, $input
                );
                break 'drain;
            }
            drain = drain
                .into_remote_terminal(&$primary.client, &$held)
                .err()
                .expect("publication must finish before terminal custody")
                .into_writer();
            assert_eq!(drain.test_terminal_bounds(), $bounds);
            let attempts = drain.test_attempts();
            let before = $f.observe();
            let calls = Arc::new(AtomicUsize::new(0));
            for peer in [$primary, witness] {
                let count = Arc::clone(&calls);
                let primary = Arc::downgrade(&$primary.server);
                let pg_id = id.pg_id();
                let loss = match $case {
                    "drain-marker" if peer.node == NodeId::new(4) => {
                        Some(Kind::MetadataCommandPublicationStart)
                    }
                    "drain-primary" if peer.node == NodeId::new(4) => {
                        Some(Kind::MetadataCommandApplyAndRecord)
                    }
                    "drain-witness" if peer.node == NodeId::new(0) => {
                        Some(Kind::MetadataCommandApplyAndRecord)
                    }
                    _ => None,
                };
                let fired = std::sync::atomic::AtomicBool::new(false);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if matches!(
                            kind,
                            Kind::MetadataCommandPublicationStart
                                | Kind::MetadataCommandApplyAndRecord
                        ) {
                            primary
                                .upgrade()
                                .unwrap()
                                .test_require_window_primary_held(pg_id);
                            count.fetch_add(1, Ordering::SeqCst);
                            if loss == Some(kind) && !fired.swap(true, Ordering::SeqCst) {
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
            if matches!($case, "drain-expired" | "drain-budget" | "drain-reconnect") {
                let result = match $case {
                    "drain-expired" => crate::clock::with_time_override($bounds.1, || {
                        drain.advance_remote(&$primary.client, &$held, None)
                    }),
                    "drain-budget" => {
                        drain.test_limit_attempts(attempts);
                        drain.advance_remote(&$primary.client, &$held, None)
                    }
                    _ => {
                        $held
                            .borrow_complete_primary(
                                &$primary.client,
                                id.pg_id(),
                                id.cluster_epoch(),
                                $bounds.0,
                            )
                            .unwrap()
                            .release_until()
                            .unwrap();
                        let replacement = $primary
                            .client
                            .open_complete_fanout_primary(&$route, deadline())
                            .unwrap();
                        drain.advance_remote(&$primary.client, &replacement, None)
                    }
                };
                assert!(result.is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(drain.publication(), Published::NoAttemptObserved);
                assert_eq!($f.observe(), before);
            } else {
                assert!(drain
                    .advance_remote(&$primary.client, &$held, Some(&witness.client))
                    .is_err());
                assert_eq!(drain.test_attempts(), attempts);
                assert_eq!($f.observe(), before);
                if $case == "drain-marker" {
                    assert!(drain
                        .advance_remote(&$primary.client, &$held, None)
                        .is_err());
                    assert_eq!(drain.publication(), Published::Unconfirmed);
                    let changed = $f.observe();
                    let sent = calls.load(Ordering::SeqCst);
                    assert!(
                        crate::clock::with_time_override($bounds.1, || drain.advance_remote(
                            &$primary.client,
                            &$held,
                            None
                        ))
                        .is_err()
                    );
                    assert_eq!(calls.load(Ordering::SeqCst), sent);
                    assert_eq!(drain.publication(), Published::Unconfirmed);
                    assert!(drain
                        .advance_remote(&$primary.client, &$held, Some(&witness.client))
                        .is_err());
                    assert_eq!($f.observe(), changed);
                    drain
                        .advance_remote(&$primary.client, &$held, None)
                        .unwrap();
                    // A not-yet-applied marker retry reruns trial apply and rolls it
                    // back. SQLite total_changes includes that rolled-back work;
                    // compare every durable row, not that connection counter.
                    assert_eq!(
                        $f.observe()
                            .into_iter()
                            .map(|(state, _)| state)
                            .collect::<Vec<_>>(),
                        changed
                            .into_iter()
                            .map(|(state, _)| state)
                            .collect::<Vec<_>>(),
                        "marker retry preserves exact durable state"
                    );
                } else {
                    drain
                        .advance_remote(&$primary.client, &$held, None)
                        .unwrap();
                }
                assert_eq!(drain.publication(), Published::MarkerConfirmed);
                for n in [0, 4, 1, 2, 3] {
                    let node = NodeId::new(n);
                    let target = $f.remote(node).map(|p| p.client.as_ref());
                    let before = $f.observe();
                    let attempts = drain.test_attempts();
                    let wrong = if n == 4 {
                        &witness.client
                    } else {
                        &$primary.client
                    };
                    assert!(drain
                        .advance_remote(&$primary.client, &$held, Some(wrong))
                        .is_err());
                    if target.is_some() {
                        assert!(
                            drain
                                .advance_remote(&$primary.client, &$held, None)
                                .is_err(),
                            "no embedded shadow fallback"
                        );
                        let substitute = crate::node_client::UnixStorageNodeClient::new(
                            node,
                            id.cluster_epoch(),
                            "/absent-contender.sock",
                        );
                        assert!(drain
                            .advance_remote(&$primary.client, &$held, Some(&substitute))
                            .is_err());
                    }
                    assert_eq!(drain.test_attempts(), attempts);
                    assert_eq!($f.observe(), before);
                    if ($case == "drain-witness" && n == 0) || ($case == "drain-primary" && n == 4)
                    {
                        assert!(drain
                            .advance_remote(&$primary.client, &$held, target)
                            .is_err());
                        assert_eq!(drain.application(node), Applied::Unconfirmed);
                        let changed = $f.observe();
                        let sent = calls.load(Ordering::SeqCst);
                        assert!(crate::clock::with_time_override($bounds.1, || drain
                            .advance_remote(&$primary.client, &$held, target))
                        .is_err());
                        assert_eq!(calls.load(Ordering::SeqCst), sent);
                        assert_eq!(drain.application(node), Applied::Unconfirmed);
                        let progress = drain
                            .advance_remote(&$primary.client, &$held, target)
                            .unwrap();
                        assert_eq!(progress.applied_node(), Some(node));
                        assert_eq!(
                            $f.observe(),
                            changed,
                            "uncertain apply retry must not mutate again"
                        );
                    } else {
                        assert_eq!(
                            drain
                                .advance_remote(&$primary.client, &$held, target)
                                .unwrap()
                                .applied_node(),
                            Some(node)
                        );
                    }
                    assert_eq!(drain.application(node), Applied::Applied);
                }
                let attempts = drain.test_attempts();
                let before = $f.observe();
                assert!(drain
                    .advance_remote(&$primary.client, &$held, None)
                    .unwrap()
                    .is_ready());
                assert!(drain
                    .advance_remote(&$primary.client, &$held, Some(&witness.client))
                    .is_err());
                assert_eq!(drain.test_attempts(), attempts);
                assert_eq!($f.observe(), before);
                assert!(
                    crate::clock::with_time_override($bounds.1, || drain.advance_remote(
                        &$primary.client,
                        &$held,
                        None
                    ))
                    .is_err(),
                    "ready still requires original authority"
                );
                for n in 0..5 {
                    let node = $f.node(NodeId::new(n));
                    let pg = node.get_pg(id.pg_id().get()).unwrap();
                    assert_eq!(
                        pg.metadata_command_replica_state()
                            .unwrap()
                            .applied_log_index,
                        id.log_index().get()
                    );
                }
            }
            assert_eq!(drain.test_terminal_bounds(), $bounds);
            if $case.starts_with("terminal-") {
                check_remote_contender_terminal!(
                    $f, $primary, drain, $held, $bounds, $case, $route, id, proofs, $input
                );
            } else {
                let before_drop = $f.observe();
                drop(drain);
                assert_eq!($f.observe(), before_drop);
            }
        }
        assert_eq!(owners(), before_owners);
        if let Some((context, owner)) = &finalizer {
            contender_finalizer::assert_custody(&$f, context, owner);
        }
        let remaining = reservations(&$f, &$owner.subject.bucket);
        if matches!(
            $case,
            "terminal-reconnect"
                | "terminal-driver-budget"
                | "terminal-driver-expired"
                | "terminal-driver-reconnect"
        ) {
            assert_eq!(remaining.len(), proofs.len() + 1);
            assert!(proofs.iter().all(|proof| remaining.contains(proof)));
        } else {
            assert_eq!(remaining, proofs);
        }
        assert_eq!($f.shadows(), shadows);
    }};
}

#[test]
fn staging_direct_contender_remote_progress_unix_tls_retains_waiting_payload_and_exact_history() {
    for case in [
        "drain-none",
        "drain-marker",
        "drain-witness",
        "drain-primary",
        "drain-expired",
        "drain-budget",
        "drain-reconnect",
    ] {
        super::encrypted_request_case(false, Some(case));
    }
}
