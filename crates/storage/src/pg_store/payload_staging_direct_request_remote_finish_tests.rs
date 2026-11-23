// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exercise the shared driver through installed primary/witness peers, including
//! loss after durable effects. No replacement sender/session or fresh budget.
macro_rules! check_request_remote_finish {
    ($f:ident, $primary:ident, $witness:ident, $prepared:ident, $held:ident, $route:ident, $command:ident, $bounds:ident, $case:ident) => {{
        let mut prepared = $prepared;
        let initial = prepared.test_finish_attempts();
        let clients = [&*$witness.client];
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let all_calls = Arc::new(AtomicUsize::new(0));
        let lost_point = match $case {
            "install" => Some(($primary.node, Kind::StagingDirectInstall)),
            "marker" => Some(($primary.node, Kind::MetadataCommandPublicationStart)),
            "witness" => Some(($witness.node, Kind::MetadataCommandApplyAndRecord)),
            "primary" => Some(($primary.node, Kind::MetadataCommandApplyAndRecord)),
            "release" => Some(($primary.node, Kind::ProofRelease)),
            "retire" => Some(($primary.node, Kind::MetadataCommandPendingSlotRemove)),
            _ => None,
        };
        for peer in [$primary, $witness] {
            let calls = Arc::clone(&calls);
            let all_calls = Arc::clone(&all_calls);
            let primary = Arc::downgrade(&$primary.server);
            let node = peer.node;
            let pg = $command.id().pg_id();
            let lost = std::sync::atomic::AtomicBool::new(false);
            peer.server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    all_calls.fetch_add(1, Ordering::SeqCst);
                    if matches!(
                        kind,
                        Kind::StagingDirectInstall
                            | Kind::MetadataCommandPublicationStart
                            | Kind::MetadataCommandApplyAndRecord
                            | Kind::ProofRelease
                            | Kind::MetadataCommandPendingSlotRemove
                    ) {
                        primary
                            .upgrade()
                            .unwrap()
                            .test_require_window_primary_held(pg);
                        calls.lock().unwrap().push((node, kind));
                        if lost_point == Some((node, kind)) && !lost.swap(true, Ordering::SeqCst) {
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
        'driver: {
            if matches!($case, "expired" | "budget") {
                if $case == "budget" {
                    prepared.test_finish_attempt_limit(initial + 2);
                }
                let run = || {
                    let failure = prepared
                        .finish_remote(&$primary.client, &$held, &clients)
                        .expect_err("original work bound");
                    assert!(
                        failure.error().to_string().contains(if $case == "budget" {
                            "attempt budget"
                        } else {
                            "original work cutoff"
                        }),
                        "{}",
                        failure.error()
                    );
                    let attempts = initial + if $case == "budget" { 2 } else { 0 };
                    assert_eq!(failure.test_attempts(), attempts);
                    let observed = $f.observe();
                    let sent = all_calls.load(Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(&$primary.client, &$held, &clients)
                        .expect_err("retry cannot renew work");
                    assert_eq!(failure.test_attempts(), attempts);
                    assert_eq!($f.observe(), observed);
                    assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                    assert_eq!(
                        calls.lock().unwrap().len(),
                        if $case == "budget" { 2 } else { 0 }
                    );
                };
                if $case == "expired" {
                    crate::clock::with_time_override($bounds.1, run);
                } else {
                    run();
                }
                break 'driver;
            }
            let outcome = if matches!($case, "clients" | "reconnect") {
                let observed = $f.observe();
                let mut failure = prepared
                    .finish_remote(&$primary.client, &$held, &[])
                    .expect_err("missing witness");
                for replicas in [
                    vec![&*$witness.client, &*$witness.client],
                    vec![&*$witness.client, &*$primary.client],
                ] {
                    failure = failure
                        .retry_remote(&$primary.client, &$held, &replicas)
                        .expect_err("invalid exact connection set");
                    assert_eq!(failure.test_attempts(), initial);
                }
                failure = failure
                    .retry_remote(&$witness.client, &$held, &clients)
                    .expect_err("wrong primary");
                assert_eq!($f.observe(), observed);
                assert_eq!(all_calls.load(Ordering::SeqCst), 0);
                if $case == "reconnect" {
                    $held
                        .borrow_complete_primary(
                            &$primary.client,
                            $command.id().pg_id(),
                            $command.id().cluster_epoch(),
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
                        .expect_err("closed original");
                    failure = failure
                        .retry_remote(&$primary.client, &replacement, &clients)
                        .expect_err("same-client reconnect");
                    assert_eq!(failure.test_attempts(), initial);
                    assert_eq!($f.observe(), observed);
                    assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                    break 'driver;
                }
                failure
                    .retry_remote(&$primary.client, &$held, &clients)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
            } else {
                let result = prepared.finish_remote(&$primary.client, &$held, &clients);
                if let Some((_, kind)) = lost_point {
                    let failure = result.expect_err("first failed confirmation stops driver");
                    let effects = match $case {
                        "install" => 1,
                        "marker" => 2,
                        "witness" => 3,
                        "primary" => 4,
                        "release" => 8,
                        "retire" => 9,
                        _ => unreachable!(),
                    };
                    assert_eq!(failure.test_attempts(), initial + effects);
                    assert_eq!(
                        failure.test_phase(),
                        match kind {
                            Kind::StagingDirectInstall => "installation",
                            Kind::ProofRelease | Kind::MetadataCommandPendingSlotRemove =>
                                "terminal",
                            _ => "publication",
                        }
                    );
                    let failure = failure
                        .into_reinspection()
                        .err()
                        .expect("uncertainty cannot discard command");
                    let observed = $f.observe();
                    let sent = all_calls.load(Ordering::SeqCst);
                    let failure = failure
                        .retry_remote(&$primary.client, &$held, &[])
                        .expect_err("invalid retry must preserve history");
                    assert_eq!(failure.test_attempts(), initial + effects);
                    let failure = crate::clock::with_time_override($bounds.1, || {
                        failure.retry_remote(&$primary.client, &$held, &clients)
                    })
                    .expect_err("original immutable cutoff");
                    assert_eq!(failure.test_attempts(), initial + effects);
                    assert_eq!(all_calls.load(Ordering::SeqCst), sent);
                    assert_eq!($f.observe(), observed);
                    let failure = failure
                        .into_reinspection()
                        .err()
                        .expect("later rejection cannot erase uncertainty");
                    failure
                        .retry_remote(&$primary.client, &$held, &clients)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{}", e.error()))
                }
            };
            let mut expected = Vec::new();
            for point in [
                ($primary.node, Kind::StagingDirectInstall),
                ($primary.node, Kind::MetadataCommandPublicationStart),
                ($witness.node, Kind::MetadataCommandApplyAndRecord),
                ($primary.node, Kind::MetadataCommandApplyAndRecord),
                ($primary.node, Kind::ProofRelease),
                ($primary.node, Kind::MetadataCommandPendingSlotRemove),
            ] {
                expected.push(point);
                if lost_point == Some(point) {
                    expected.push(point);
                }
            }
            assert_eq!(
                *calls.lock().unwrap(),
                expected,
                "never repeat confirmed earlier phases"
            );
            let crate::metadata_command::MetadataCommandPayload::CommitDirectPutObject(commit) =
                $command.payload()
            else {
                panic!("direct command")
            };
            assert_eq!(outcome.version_id, commit.object.version_id);
            assert_eq!(outcome.encryption, commit.object.encryption);
            assert_eq!(outcome.live_tags, commit.object.tags);
            assert_eq!(outcome.live_size, commit.object.size);
            assert_eq!(outcome.live_last_modified, commit.last_modified_millis);
        }
    }};
}

#[test]
fn staging_direct_request_finish_remote_unix_tls_preserves_each_uncertain_phase() {
    for case in [
        "none", "install", "marker", "witness", "primary", "release", "retire",
    ] {
        super::encrypted_request_with_driver(true, None, false, Some(case));
    }
}

#[test]
fn staging_direct_request_finish_remote_unix_tls_rejects_clients_and_reconnect() {
    super::encrypted_request_with_driver(true, None, false, Some("clients"));
    super::encrypted_request_with_driver(false, None, false, Some("reconnect"));
}

#[test]
fn staging_direct_request_finish_remote_unix_tls_preserves_work_bounds() {
    for case in ["budget", "expired"] {
        super::encrypted_request_with_driver(false, None, false, Some(case));
    }
}
