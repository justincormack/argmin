// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn staging_direct_request_loop_mixed_unix_tls_yields_before_own_publication() {
    for tls in [false, true] {
        with_mixed_ready!(tls, |f, mixed, ready, admission, crypto, wrap| {
            let owner = files::load_owner(&f);
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let id = install_next(&f);
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(
                terminal_input(crypto.encryption.clone(), crypto.payload_crc64),
                |_| {
                    decisions.set(decisions.get() + 1);
                    Ok::<_, &'static str>(())
                },
            );
            let witness = mixed.remote(NodeId::new(0)).unwrap();
            let trailing = mixed.remote(NodeId::new(2)).unwrap();
            let clients = [&*trailing.client, &*witness.client];
            let shadows = mixed.shadows();
            let request = request
                .advance_mixed(&section, &clients)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("yield");
            assert_eq!(decisions.get(), 0);
            for n in 0..5 {
                let node = mixed.node(NodeId::new(n));
                assert_eq!(
                    node.get_pg(id.pg_id().get())
                        .unwrap()
                        .metadata_command_replica_state()
                        .unwrap()
                        .applied_log_index,
                    id.log_index().get()
                );
            }
            let outcome = request
                .advance_mixed(&section, &clients)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .ok()
                .expect("request complete");
            assert_eq!(decisions.get(), 1);
            assert_eq!(
                mixed.shadows(),
                shadows,
                "never use embedded remote shadows"
            );
            let mut stored = physical(&f)
                .into_iter()
                .take(usize::from(owner.windows[0].geometry.ec.k))
                .flatten()
                .collect::<Vec<_>>();
            stored.truncate(crypto.storage_bytes.len());
            for n in 0..5 {
                let node = mixed.node(NodeId::new(n));
                let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                let StoredObject::Live(row) = pg
                    .get_object_version(
                        &owner.subject.bucket,
                        &owner.subject.key,
                        crate::VersionId::Null,
                    )
                    .unwrap()
                else {
                    panic!("live")
                };
                assert_eq!(row.size, outcome.live_size);
                assert_eq!(row.encryption, outcome.encryption);
                assert_eq!(
                    crypto.open_committed_payload(&row.encryption, &wrap, &stored),
                    vec![0x61; 4096]
                );
            }
        });
    }
}

#[test]
fn staging_direct_request_finish_mixed_unix_tls_uses_exact_cohort_and_preserves_uncertainty() {
    for tls in [false, true] {
        for case in [
            "none", "witness", "trailing", "clients", "budget", "expired",
        ] {
            with_mixed_ready!(tls, |f, mixed, ready, admission, crypto, wrap| {
                let owner = files::load_owner(&f);
                let physical_before = physical(&f);
                let bounds = ready.test_terminal_bounds();
                let primary = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = primary.lock_until(deadline()).unwrap();
                let input = terminal_input(crypto.encryption.clone(), crypto.payload_crc64);
                let inspected = ready
                    .inspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let decisions = std::cell::Cell::new(0);
                let mut prepared = inspected
                    .prepare_terminal_embedded_if(&section, &input, |_| {
                        decisions.set(decisions.get() + 1);
                        Ok::<_, &'static str>(())
                    })
                    .unwrap_or_else(|e| panic!("{:?}", e.error()));
                let command = prepared.test_command();
                let initial = prepared.test_finish_attempts();
                let witness = mixed.remote(NodeId::new(0)).unwrap();
                let trailing = mixed.remote(NodeId::new(2)).unwrap();
                let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                for peer in [witness, trailing] {
                    let calls = Arc::clone(&calls);
                    let node = peer.node;
                    let primary = Arc::clone(f.map.node(NodeId::new(4)).unwrap().test_node());
                    let id = command.id();
                    let lock = f.map.runtime_state().metadata_command_pg_lock(id.pg_id());
                    let loss = AtomicBool::new(
                        (case == "witness" && node == witness.node)
                            || (case == "trailing" && node == trailing.node),
                    );
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::MetadataCommandApplyAndRecord {
                                assert!(lock.try_lock().is_none());
                                let applied = primary
                                    .get_pg(id.pg_id().get())
                                    .unwrap()
                                    .metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index;
                                if node == NodeId::new(0) {
                                    assert!(applied < id.log_index().get());
                                } else {
                                    assert_eq!(applied, id.log_index().get());
                                }
                                calls.lock().unwrap().push(node);
                                if loss.swap(false, Ordering::SeqCst) {
                                    frame.payload.truncate(1);
                                }
                            }
                        }));
                }
                let clients = [&*trailing.client, &*witness.client];
                let shadows = mixed.shadows();
                'driver: {
                    if matches!(case, "budget" | "expired") {
                        if case == "budget" {
                            prepared.test_finish_attempt_limit(initial + 2);
                        }
                        let run = || {
                            let failure = prepared
                                .finish_mixed(&section, &clients)
                                .expect_err("original bound");
                            let count = initial + if case == "budget" { 2 } else { 0 };
                            assert_eq!(failure.test_attempts(), count);
                            assert!(
                                failure.error().to_string().contains(if case == "budget" {
                                    "attempt budget"
                                } else {
                                    "original work cutoff"
                                }),
                                "{}",
                                failure.error()
                            );
                            let observed = mixed.observe();
                            let failure = failure
                                .retry_mixed(&section, &clients)
                                .expect_err("no renewed budget");
                            assert_eq!(failure.test_attempts(), count);
                            assert_eq!(mixed.observe(), observed);
                        };
                        if case == "expired" {
                            crate::clock::with_time_override(bounds.1, run);
                        } else {
                            run();
                        }
                        assert!(calls.lock().unwrap().is_empty());
                        break 'driver;
                    }
                    let outcome = if case == "clients" {
                        let before = mixed.observe();
                        let mut failure = prepared
                            .finish_embedded(&section)
                            .expect_err("no shadow fallback");
                        for clients in [
                            vec![&*witness.client],
                            vec![&*witness.client, &*witness.client],
                        ] {
                            failure = failure
                                .retry_mixed(&section, &clients)
                                .expect_err("incomplete/duplicate set");
                            assert_eq!(failure.test_attempts(), initial);
                        }
                        assert_eq!(mixed.observe(), before);
                        assert!(calls.lock().unwrap().is_empty());
                        failure
                            .retry_mixed(&section, &clients)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                    } else {
                        let result = prepared.finish_mixed(&section, &clients);
                        if case == "none" {
                            result.unwrap_or_else(|e| panic!("{}", e.error()))
                        } else {
                            let failure = result.expect_err("lost confirmation");
                            assert_eq!(failure.test_phase(), "publication");
                            let count = initial + if case == "witness" { 3 } else { 6 };
                            assert_eq!(failure.test_attempts(), count);
                            let failure = failure
                                .into_reinspection()
                                .err()
                                .expect("accepted command retained");
                            let observed = mixed.observe();
                            let sent = calls.lock().unwrap().clone();
                            let failure = failure
                                .retry_embedded(&section)
                                .expect_err("cannot replace remote peers with shadows");
                            assert_eq!(failure.test_attempts(), count);
                            let failure = crate::clock::with_time_override(bounds.1, || {
                                failure.retry_mixed(&section, &clients)
                            })
                            .expect_err("original cutoff");
                            assert_eq!(failure.test_attempts(), count);
                            assert_eq!(mixed.observe(), observed);
                            assert_eq!(*calls.lock().unwrap(), sent);
                            failure
                                .retry_mixed(&section, &clients)
                                .unwrap_or_else(|e| panic!("{}", e.error()))
                        }
                    };
                    let mut expected = vec![witness.node];
                    if case == "witness" {
                        expected.push(witness.node);
                    }
                    expected.push(trailing.node);
                    if case == "trailing" {
                        expected.push(trailing.node);
                    }
                    assert_eq!(*calls.lock().unwrap(), expected);
                    super::super::super::assert_outcome(&outcome, &command);
                    let window = &owner.windows[0];
                    let mut stored = Vec::new();
                    for (index, node) in window
                        .participants
                        .files
                        .iter()
                        .enumerate()
                        .take(usize::from(window.geometry.ec.k))
                    {
                        let key = crate::ShardKey::new(
                            &window.segment_hash,
                            window.start.get(),
                            index as u8,
                        );
                        stored.extend(
                            f.map
                                .node(*node)
                                .unwrap()
                                .test_node()
                                .read_shard_file(window.participants.data_pg.get(), &key)
                                .unwrap(),
                        );
                    }
                    stored.truncate(crypto.storage_bytes.len());
                    assert_eq!(stored, crypto.storage_bytes);
                    for node in 0..5 {
                        let runtime = mixed.node(NodeId::new(node));
                        let pg = runtime.get_pg(owner.subject.object_pg.get()).unwrap();
                        object::assert_object(&pg, &command);
                        let StoredObject::Live(row) = pg
                            .get_object_version(
                                &owner.subject.bucket,
                                &owner.subject.key,
                                crate::VersionId::Null,
                            )
                            .unwrap()
                        else {
                            panic!("live")
                        };
                        assert_eq!(
                            crypto.open_committed_payload(&row.encryption, &wrap, &stored),
                            vec![0x61; 4096]
                        );
                        if node == 4 {
                            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                        }
                    }
                }
                assert_eq!(decisions.get(), 1);
                assert_eq!(mixed.shadows(), shadows);
                assert_eq!(physical(&f), physical_before);
            });
        }
    }
}
