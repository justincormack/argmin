// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The real encrypted request fixture supplies files, acknowledgements and the
//! original held remote primary section. Capture is read-only, not draining.
macro_rules! check_remote_contender {
    ($f:ident, $primary:ident, $ready:ident, $held:ident, $bounds:ident, $case:ident, $route:ident) => {{
        let calls = Arc::new(AtomicUsize::new(0));
        let reads = Arc::clone(&calls);
        let malformed = $case == "malformed";
        $primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind == Kind::MetadataCommandPendingEnvelope {
                    let call = reads.fetch_add(1, Ordering::SeqCst);
                    if malformed && call == 0 {
                        frame.payload = rpc::encode_storage_rpc_success_response(&[2, 0]);
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                } else if kind == Kind::MetadataCommandReplicaState {
                    reads.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let initial = $f.observe();
        let attempts = $ready.test_attempts();
        let clear = $ready.inspect_contender_remote(&$primary.client, &$held);
        let mut ready = if malformed {
            let failure = clear.err().expect("malformed authenticated pending reply");
            assert!(
                failure
                    .error()
                    .to_string()
                    .contains("decode direct contender response"),
                "{}",
                failure.error()
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            failure.into_writer()
        } else {
            let clear = clear.unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(clear.contender_id(), None);
            assert!(!clear.publication_started());
            assert_eq!(clear.test_attempts(), attempts + 1);
            assert_eq!(
                calls.load(Ordering::SeqCst),
                2,
                "clear requires strict primary-window inspection too"
            );
            clear
                .into_clear_payload()
                .unwrap_or_else(|e| panic!("{}", e.error()))
        };
        assert_eq!($f.observe(), initial);
        assert_eq!(ready.test_terminal_bounds(), $bounds);
        match $case {
            "clear" | "malformed" => {
                let clear = ready
                    .inspect_contender_remote(&$primary.client, &$held)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let ready = clear
                    .into_clear_payload()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_terminal_bounds(), $bounds);
                drop(ready);
            }
            "expired" | "budget" => {
                let sent = calls.load(Ordering::SeqCst);
                let limit = ready.test_attempts();
                let result = if $case == "expired" {
                    crate::clock::with_time_override($bounds.1, || {
                        ready.inspect_contender_remote(&$primary.client, &$held)
                    })
                } else {
                    ready.test_limit_attempts(limit);
                    ready.inspect_contender_remote(&$primary.client, &$held)
                };
                let failure = result
                    .err()
                    .expect("original bounds reject before transport");
                assert_eq!(calls.load(Ordering::SeqCst), sent);
                assert_eq!(failure.into_writer().test_terminal_bounds(), $bounds);
            }
            "reconnect" => {
                $held
                    .borrow_complete_primary(
                        &$primary.client,
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                        $bounds.0,
                    )
                    .unwrap()
                    .release_until()
                    .unwrap();
                let replacement = $primary
                    .client
                    .open_complete_fanout_primary(&$route, deadline())
                    .unwrap();
                let sent = calls.load(Ordering::SeqCst);
                let failure = ready
                    .inspect_contender_remote(&$primary.client, &replacement)
                    .err()
                    .expect("same-client reconnect cannot replace original section");
                assert_eq!(calls.load(Ordering::SeqCst), sent);
                assert_eq!(failure.into_writer().test_terminal_bounds(), $bounds);
            }
            "crossed-client" => {
                let client = crate::node_client::UnixStorageNodeClient::new(
                    $primary.node,
                    ready.id().cluster_epoch(),
                    std::path::PathBuf::from("/no-contender-server.sock"),
                );
                let sent = calls.load(Ordering::SeqCst);
                let failure = ready
                    .inspect_contender_remote(&client, &$held)
                    .err()
                    .expect("same-node substitute is not admitted connectivity");
                assert_eq!(calls.load(Ordering::SeqCst), sent);
                assert_eq!(failure.into_writer().test_terminal_bounds(), $bounds);
            }
            "original" => {
                let original = $f.context.encode_command().unwrap();
                let reply = rpc::complete_pending::encode(
                    Some((original.checksum_crc64(), original.bytes())),
                    true,
                )
                .unwrap();
                $primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandPendingEnvelope {
                            frame.payload = rpc::encode_storage_rpc_success_response(&reply);
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let failure = ready
                    .inspect_contender_remote(&$primary.client, &$held)
                    .err()
                    .expect("original introduction is not a contender");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("introduction slot was not retired"),
                    "{}",
                    failure.error()
                );
                assert_eq!(failure.into_writer().test_terminal_bounds(), $bounds);
            }
            "current" | "historical" => {
                let command = {
                    let node = $f.node($primary.node);
                    let pg = node.get_pg(ready.id().pg_id().get()).unwrap();
                    let epoch = ready.id().cluster_epoch();
                    let epoch = if $case == "historical" {
                        ClusterEpoch::new(epoch.get() - 1).unwrap()
                    } else {
                        epoch
                    };
                    let command = complete_node_startup::next(&pg, epoch);
                    complete_node_startup::install(&pg, &command);
                    // The raw fixture marker update invalidates the warm
                    // prefix. Explicit read-only validation isolates the
                    // pending barrier rather than a cold-cache rejection.
                    let writes = pg.conn.total_changes();
                    pg.validate_complete_direct_reinspection_prefix(
                        $primary.node,
                        ready.id().cluster_epoch(),
                        &topology(),
                        $bounds.0,
                        crate::types::AdmittedRouteEffectFence::unbounded(
                            ready.id().cluster_epoch(),
                        ),
                    )
                    .unwrap();
                    assert_eq!(pg.conn.total_changes(), writes);
                    command
                };
                let before = $f.observe();
                let sent = calls.load(Ordering::SeqCst);
                let captured = ready.inspect_contender_remote(&$primary.client, &$held);
                if $case == "historical" {
                    let failure = captured
                        .err()
                        .expect("epoch-filtered absence is not a clear slot");
                    let detail = match failure.error() {
                        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                            StoreError::StorageRpc { detail, .. },
                        ) => detail.as_str(),
                        error => panic!("expected pending barrier RPC error: {error:?}"),
                    };
                    assert!(detail.contains("pending command"), "{detail}");
                    assert_eq!(calls.load(Ordering::SeqCst), sent + 2);
                    assert_eq!(failure.into_writer().test_terminal_bounds(), $bounds);
                } else {
                    let captured = captured.unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(captured.contender_id(), Some(command.id()));
                    assert!(captured.publication_started());
                    assert_eq!(
                        captured.test_contender_bytes().unwrap(),
                        command.encode_command().unwrap().bytes()
                    );
                    assert_eq!(calls.load(Ordering::SeqCst), sent + 1);
                    let failure = captured
                        .into_clear_payload()
                        .err()
                        .expect("present contender cannot detach");
                    assert_eq!(failure.into_writer().contender_id(), Some(command.id()));
                }
                assert_eq!(
                    $f.observe(),
                    before,
                    "capture/drop does not mutate contender or waiting payload"
                );
            }
            _ => unreachable!(),
        }
        if !matches!($case, "current" | "historical") {
            assert_eq!(
                $f.observe(),
                initial,
                "errors and Drop preserve durable custody"
            );
        }
    }};
}

#[test]
fn staging_direct_contender_remote_unix_tls_captures_one_slot_without_detaching_payload() {
    for case in [
        "clear",
        "malformed",
        "expired",
        "budget",
        "reconnect",
        "crossed-client",
        "original",
        "current",
        "historical",
    ] {
        super::encrypted_request_case(false, Some(case));
    }
}
