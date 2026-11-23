// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real embedded stores under an installed remote primary. Metadata-only
//! custody evidence, not a claim of physical ciphertext readback.
use super::*;

macro_rules! with_mixed {
    ($tls:expr, $member:expr, $appended:expr, $history:expr, |$f:ident, $client:ident, $session:ident, $p:ident, $owner:ident, $command:ident| $body:block) => {
        with_publication!(@endpoints
            [(4, $tls), (if $member == 0 { 1 } else { 0 }, !$tls), (2, $tls), (3, !$tls)],
            $appended, $history, |$f, $client, $session, $p, $owner, $command| {
                assert!($f.remote(NodeId::new($member)).is_none(), "target must be genuinely embedded");
                $body
            });
    };
}

#[test]
fn staging_mixed_stream_put_application_orders_witness_and_later_members() {
    for tls in [false, true] {
        for embedded in [0, 1] {
            for appended in [false, true] {
                for history in ["installed", "inspected", "uncertain"] {
                    with_mixed!(
                        tls,
                        embedded,
                        appended,
                        history,
                        |f, client, session, p, owner, command| {
                            let binding = p.test_binding_state();
                            let cutoff = p.test_cutoff();
                            let before = f.observe();
                            let shadows = f.shadows();
                            assert!(p
                                .apply_embedded_replica(client, session, NodeId::new(embedded))
                                .is_err());
                            assert_eq!(f.observe(), before);
                            p.publish_remote(client, session).unwrap();
                            for member in [0, 4, 1, 2, 3] {
                                if embedded == 1 && member != 1 && member != 2 && member != 3 {
                                    let before = f.observe();
                                    assert!(p
                                        .apply_embedded_replica(
                                            client,
                                            session,
                                            NodeId::new(embedded)
                                        )
                                        .is_err());
                                    assert_eq!(
                                        p.application(NodeId::new(embedded)),
                                        Applied::NoAttemptObserved
                                    );
                                    assert_eq!(f.observe(), before);
                                }
                                let before = f.observe();
                                let node_id = NodeId::new(member);
                                let state = if member == embedded {
                                    p.apply_embedded_replica(client, session, node_id).unwrap()
                                } else {
                                    p.apply_remote(
                                        client,
                                        session,
                                        &f.remote(node_id).unwrap().client,
                                    )
                                    .unwrap()
                                };
                                assert_eq!(state.applied_log_index, p.id().log_index().get());
                                assert_eq!(p.application(node_id), Applied::Applied);
                                {
                                    let node = f.node(node_id);
                                    let pg = node.get_pg(p.id().pg_id().get()).unwrap();
                                    object::assert_object(&pg, &command);
                                    let tx = pg.command_build_snapshot().unwrap();
                                    assert_eq!(
                                        append::load(&pg, &owner),
                                        object::expected(&owner, &command)
                                    );
                                    tx.finish().unwrap();
                                }
                                let applied = f.observe();
                                for other in 0..5 {
                                    if other != member as usize {
                                        assert_eq!(applied[other], before[other]);
                                    }
                                }
                                if member == embedded {
                                    p.apply_embedded_replica(client, session, node_id).unwrap();
                                    assert_eq!(
                                        f.observe(),
                                        applied,
                                        "exact replay cannot mutate SQL"
                                    );
                                }
                            }
                            assert_eq!(p.test_binding_state(), binding);
                            assert_eq!(p.test_cutoff(), cutoff);
                            assert_eq!(f.shadows(), shadows);
                            let before = f.observe();
                            let failure = p
                                .into_terminal()
                                .err()
                                .expect("must retain remote session for terminal handoff");
                            assert!(failure
                                .error()
                                .to_string()
                                .contains("original remote section"));
                            drop(failure.into_publication());
                            assert_eq!(f.observe(), before, "no Drop cleanup or proof release");
                        }
                    );
                }
            }
        }
    }
}

#[test]
fn staging_mixed_stream_put_application_rejects_crossed_members_and_reconnected_primary() {
    for tls in [false, true] {
        with_mixed!(
            tls,
            1,
            true,
            "uncertain",
            |f, client, session, p, _owner, _command| {
                p.publish_remote(client, session).unwrap();
                for n in [0, 4] {
                    p.apply_remote(client, session, &f.remote(NodeId::new(n)).unwrap().client)
                        .unwrap();
                }
                let before = f.observe();
                let binding = p.test_binding_state();
                let cutoff = p.test_cutoff();
                for n in [0, 4, 99] {
                    assert!(p
                        .apply_embedded_replica(client, session, NodeId::new(n))
                        .is_err());
                }
                assert!(p
                    .apply_embedded_replica(
                        &f.remote(NodeId::new(0)).unwrap().client,
                        session,
                        NodeId::new(1)
                    )
                    .is_err());
                crate::clock::with_time_override(cutoff.1, || {
                    assert!(p
                        .apply_embedded_replica(client, session, NodeId::new(1))
                        .is_err());
                });
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(p.id().pg_id(), deadline())
                    .unwrap();
                let error = p
                    .apply_embedded_replica(client, &replacement, NodeId::new(1))
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("original remote primary session"),
                    "{error}"
                );
                assert_eq!(p.application(NodeId::new(1)), Applied::NoAttemptObserved);
                assert_eq!(p.test_binding_state(), binding);
                assert_eq!(p.test_cutoff(), cutoff);
                drop(p);
                assert_eq!(f.observe(), before);
            }
        );
    }
}

#[test]
fn staging_mixed_stream_put_application_uncertainty_preserves_witness_order_and_custody() {
    for tls in [false, true] {
        for embedded in [0, 1] {
            for (stage, unwind) in [
                ("before-commit", false),
                ("after-commit", false),
                ("after-commit", true),
            ] {
                with_mixed!(
                    tls,
                    embedded,
                    true,
                    "uncertain",
                    |f, client, session, p, owner, command| {
                        p.publish_remote(client, session).unwrap();
                        if embedded == 1 {
                            for n in [0, 4] {
                                p.apply_remote(
                                    client,
                                    session,
                                    &f.remote(NodeId::new(n)).unwrap().client,
                                )
                                .unwrap();
                            }
                        }
                        let node_id = NodeId::new(embedded);
                        let binding = p.test_binding_state();
                        let cutoff = p.test_cutoff();
                        let mut reached = false;
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            p.test_apply_embedded_replica(client, session, node_id, |at| {
                                if at == stage {
                                    reached = true;
                                    assert!(!unwind, "mixed stream PUT confirmation unwind");
                                    return Err(StoreError::OperationDeadlineExceeded {
                                        context: "mixed stream PUT confirmation lost",
                                    });
                                }
                                Ok(())
                            })
                        }));
                        assert!(reached);
                        if unwind {
                            assert!(result.is_err());
                        } else {
                            assert!(result
                                .unwrap()
                                .unwrap_err()
                                .to_string()
                                .contains("mixed stream PUT confirmation lost"));
                        }
                        assert_eq!(p.application(node_id), Applied::Unconfirmed);
                        {
                            let node = f.node(node_id);
                            let pg = node.get_pg(p.id().pg_id().get()).unwrap();
                            let tx = pg.command_build_snapshot().unwrap();
                            assert_eq!(
                                append::load(&pg, &owner),
                                if stage == "after-commit" {
                                    object::expected(&owner, &command)
                                } else {
                                    owner.clone()
                                }
                            );
                            tx.finish().unwrap();
                        }
                        let uncertain = f.observe();
                        if embedded == 0 {
                            assert!(
                                p.apply_remote(client, session, client).is_err(),
                                "unconfirmed witness blocks primary"
                            );
                            assert_eq!(p.application(NodeId::new(4)), Applied::NoAttemptObserved);
                        }
                        crate::clock::with_time_override(cutoff.1, || {
                            assert!(p.apply_embedded_replica(client, session, node_id).is_err());
                        });
                        assert_eq!(p.application(node_id), Applied::Unconfirmed);
                        assert_eq!(f.observe(), uncertain);
                        p.apply_embedded_replica(client, session, node_id).unwrap();
                        assert_eq!(p.application(node_id), Applied::Applied);
                        if stage == "after-commit" {
                            assert_eq!(
                                f.observe(),
                                uncertain,
                                "no repeated mutation on exact replay"
                            );
                        }
                        let applied = f.observe();
                        assert!(p
                            .test_apply_embedded_replica(client, session, node_id, |at| {
                                if at == "after-commit" {
                                    return Err(StoreError::OperationDeadlineExceeded {
                                        context: "confirmed stream PUT reply lost",
                                    });
                                }
                                Ok(())
                            })
                            .is_err());
                        assert_eq!(p.application(node_id), Applied::Applied);
                        assert_eq!(p.test_binding_state(), binding);
                        assert_eq!(p.test_cutoff(), cutoff);
                        drop(p);
                        assert_eq!(f.observe(), applied);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_mixed_stream_put_application_holds_primary_through_embedded_confirmation() {
    for tls in [false, true] {
        with_mixed!(
            tls,
            0,
            true,
            "installed",
            |f, client, session, p, _owner, _command| {
                p.publish_remote(client, session).unwrap();
                let (ready_tx, ready_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                std::thread::scope(|scope| {
                    let id = p.id();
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
                            .expect("primary held through embedded confirmation")
                            .to_string()
                            .contains("borrow complete primary session"));
                    });
                    p.test_apply_embedded_replica(client, session, NodeId::new(0), |stage| {
                        if stage == "after-commit" {
                            ready_tx.send(()).unwrap();
                            release_rx
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap();
                        }
                        Ok(())
                    })
                    .unwrap();
                    worker.join().unwrap();
                });
                assert_eq!(p.application(NodeId::new(0)), Applied::Applied);
                let before = f.observe();
                drop(p);
                assert_eq!(f.observe(), before);
            }
        );
    }
}
