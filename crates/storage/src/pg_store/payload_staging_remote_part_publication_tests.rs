// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real abandoned pair -> remote install -> publication -> ordered application.
//! Metadata fixtures; terminal handoff is not physical cleanup or owner retirement.
use super::*;
use crate::node_runtime::pg_store::{
    AbandonedPartInstallationObservation as I, ApplicationObservation as A,
    PublicationObservation as P, RemotePreparedAbandonedPart,
};
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{self as wire, StorageRpcMessageKind as Kind};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn apply(f: &fanout_mixed::Mixed, owner: &mut RemotePreparedAbandonedPart<'_, '_>, node: u32) {
    if let Some(peer) = f.remote(NodeId::new(node)) {
        owner.apply_remote(&peer.client).unwrap();
    } else {
        owner.apply_embedded_replica(NodeId::new(node)).unwrap();
    }
}

#[test]
fn staging_remote_part_publication_unsent_unwind_and_expiry_preserve_custody() {
    for tls in [false, true] {
        for stage in ["publication", "primary"] {
            for case in ["unsent", "unwind", "expiry"] {
                remote_part_sender::with_handoff(
                    tls,
                    2,
                    "uncertain",
                    |f, cleanup, owner, session| {
                        let primary = f.remote(NodeId::new(4)).unwrap();
                        let history = owner.installation_observation();
                        let mut pair = owner
                            .prepare_part_cleanup_remote(&primary.client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        pair.install().unwrap();
                        if stage == "primary" {
                            pair.publish().unwrap();
                            apply(f, &mut pair, 0);
                        }
                        let bounds = pair.test_bounds();
                        let before = f.observe();
                        let calls = Arc::new(AtomicUsize::new(0));
                        let counter = Arc::clone(&calls);
                        primary
                            .server
                            .set_response_frame_test_hook(Arc::new(move |_, _| {
                                counter.fetch_add(1, Ordering::SeqCst);
                            }));
                        let clock = (case == "expiry")
                            .then(|| crate::clock::test_time_override_guard(bounds.1 + 1));
                        if case != "expiry" {
                            if stage == "publication" {
                                session.test_append_publish_before_dispatch(case == "unwind");
                            } else {
                                session.test_append_apply_before_dispatch(case == "unwind");
                            }
                        }
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            if stage == "publication" {
                                pair.publish()
                            } else {
                                pair.apply_remote(&primary.client).map(|_| ())
                            }
                        }));
                        if case == "unwind" {
                            assert!(result.is_err());
                        } else {
                            assert!(result.unwrap().is_err());
                        }
                        assert_eq!(calls.load(Ordering::SeqCst), 0);
                        assert_eq!(f.observe(), before);
                        assert_eq!(pair.test_bounds(), bounds);
                        assert_eq!(pair.test_custody(&f.context, cleanup, &topology()), history);
                        if stage == "publication" {
                            assert_eq!(
                                pair.cleanup_publication(),
                                if case == "unwind" {
                                    P::Unconfirmed
                                } else {
                                    P::NoAttemptObserved
                                }
                            );
                        } else {
                            assert_eq!(
                                pair.cleanup_application(NodeId::new(4)),
                                if case == "unwind" {
                                    A::Unconfirmed
                                } else {
                                    A::NoAttemptObserved
                                }
                            );
                        }
                        drop(clock);
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_part_publication_unix_tls_all_origins_order_and_consuming_terminal() {
    for tls in [false, true] {
        for count in [0, 2] {
            for origin in ["inspected", "installed", "uncertain"] {
                remote_part_sender::with_handoff(
                    tls,
                    count,
                    origin,
                    |f, cleanup, owner, session| {
                        let primary = f.remote(NodeId::new(4)).unwrap();
                        let witness = f.remote(NodeId::new(0)).unwrap();
                        let history = owner.installation_observation();
                        let mut pair = owner
                            .prepare_part_cleanup_remote(&primary.client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let before = f.observe();
                        pair.publish().unwrap_err();
                        assert_eq!(pair.cleanup_publication(), P::NoAttemptObserved);
                        let failure = match pair.into_terminal() {
                            Err(e) => e,
                            Ok(_) => panic!("uninstalled terminal"),
                        };
                        assert!(failure.error().to_string().contains("installation"));
                        let mut pair = failure.into_prepared();
                        assert_eq!(f.observe(), before);
                        pair.install().unwrap();
                        pair.apply_remote(&witness.client).unwrap_err();
                        assert_eq!(
                            pair.cleanup_application(NodeId::new(0)),
                            A::NoAttemptObserved
                        );
                        pair.publish().unwrap();
                        let before = f.observe();
                        pair.apply_remote(&primary.client).unwrap_err();
                        pair.apply_embedded_replica(NodeId::new(2)).unwrap_err();
                        pair.apply_embedded_replica(NodeId::new(4)).unwrap_err();
                        pair.apply_embedded_replica(NodeId::new(0)).unwrap_err();
                        assert_eq!(f.observe(), before);
                        let bounds = pair.test_bounds();
                        let mut expected = None;
                        for member in [0, 4, 2, 3] {
                            apply(f, &mut pair, member);
                            let node = f.node(NodeId::new(member));
                            let pg = node.get_pg(cleanup.id().pg_id().get()).unwrap();
                            cleanup.inspect_abandoned_part_custody(&pg, member).unwrap();
                            let state = (
                                introduction::state(&pg),
                                complete_maintenance::log_state(&pg),
                                pg.metadata_command_replica_state().unwrap(),
                            );
                            assert_eq!(state.2.applied_log_index, cleanup.id().log_index().get());
                            if let Some(expected) = &expected {
                                assert_eq!(&state, expected);
                            } else {
                                expected = Some(state);
                            }
                            drop(pg);
                            let after = f.observe();
                            apply(f, &mut pair, member);
                            assert_eq!(f.observe(), after, "exact application replay mutated");
                            assert_eq!(pair.cleanup_application(NodeId::new(member)), A::Applied);
                        }
                        let failure = match pair.into_terminal() {
                            Err(e) => e,
                            Ok(_) => panic!("missing last member"),
                        };
                        assert!(
                            failure.error().to_string().contains("4 of 5"),
                            "{}",
                            failure.error()
                        );
                        let mut pair = failure.into_prepared();
                        assert_eq!(pair.test_custody(&f.context, cleanup, &topology()), history);
                        apply(f, &mut pair, 1);
                        let node = f.node(NodeId::new(1));
                        let pg = node.get_pg(cleanup.id().pg_id().get()).unwrap();
                        cleanup.inspect_abandoned_part_custody(&pg, 1).unwrap();
                        assert_eq!(
                            (
                                introduction::state(&pg),
                                complete_maintenance::log_state(&pg),
                                pg.metadata_command_replica_state().unwrap()
                            ),
                            expected.unwrap()
                        );
                        drop(pg);
                        let after = f.observe();
                        let terminal = pair
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.test_custody(&f.context, cleanup, &topology(), history);
                        assert_eq!(terminal.test_bounds(), bounds);
                        assert_eq!(terminal.source_id(), f.context.id());
                        assert_eq!(terminal.cleanup_id(), cleanup.id());
                        for member in 0..5 {
                            assert_eq!(
                                terminal.cleanup_application(NodeId::new(member)),
                                A::Applied
                            );
                        }
                        drop(terminal);
                        assert_eq!(
                            f.observe(),
                            after,
                            "terminal handoff/drop must not release or retire anything"
                        );
                    },
                );
            }
        }
    }
}

#[test]
fn staging_remote_part_publication_crossed_confirmations_block_successors_and_retry_exactly() {
    for tls in [false, true] {
        for stage in ["publication", "witness", "primary"] {
            remote_part_sender::with_handoff(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let witness = f.remote(NodeId::new(0)).unwrap();
                let history = owner.installation_observation();
                let mut pair = owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                pair.install().unwrap();
                if stage != "publication" {
                    pair.publish().unwrap();
                }
                if stage == "primary" {
                    apply(f, &mut pair, 0);
                }
                let target = if stage == "witness" { witness } else { primary };
                let kind = if stage == "publication" {
                    Kind::MetadataCommandPublicationStart
                } else {
                    Kind::MetadataCommandApplyAndRecord
                };
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                target
                    .server
                    .set_response_frame_test_hook(Arc::new(move |observed, frame| {
                        if observed == kind && counter.fetch_add(1, Ordering::SeqCst) == 0 {
                            let body = wire::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .unwrap();
                            let body = if stage == "publication" {
                                let mut reply =
                                    wire::complete_publication::decode_confirmation(&body).unwrap();
                                reply.command_sha256[0] ^= 1;
                                wire::complete_publication::encode_confirmation(reply)
                            } else {
                                let mut reply =
                                    wire::complete_application::decode_confirmation(&body).unwrap();
                                reply.command_sha256[0] ^= 1;
                                wire::complete_application::encode_confirmation(reply)
                            };
                            frame.payload = wire::encode_storage_rpc_success_response(&body);
                            wire::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                if stage == "publication" {
                    pair.publish().unwrap_err();
                    assert_eq!(pair.cleanup_publication(), P::Unconfirmed);
                } else {
                    pair.apply_remote(&target.client).unwrap_err();
                    assert_eq!(pair.cleanup_application(target.node), A::Unconfirmed);
                }
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                let after = f.observe();
                match stage {
                    "publication" => {
                        pair.apply_remote(&witness.client).unwrap_err();
                    }
                    "witness" => {
                        pair.apply_remote(&primary.client).unwrap_err();
                    }
                    "primary" => {
                        pair.apply_embedded_replica(NodeId::new(2)).unwrap_err();
                    }
                    _ => unreachable!(),
                }
                assert_eq!(f.observe(), after);
                if stage == "publication" {
                    pair.publish().unwrap();
                } else {
                    pair.apply_remote(&target.client).unwrap();
                }
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                if stage == "publication" {
                    // Publication reruns its rolled-back application trial and
                    // exact marker update. SQLite total_changes counts both;
                    // neither may change the durable command or owner state.
                    let replay = f.observe();
                    for (actual, expected) in replay.iter().zip(&after) {
                        assert_eq!(actual.0, expected.0);
                    }
                } else {
                    assert_eq!(f.observe(), after, "applied replay must be read-only");
                }
                assert_eq!(pair.cleanup_installation(), I::Installed);
                assert_eq!(pair.test_custody(&f.context, cleanup, &topology()), history);
                for member in [0, 4, 2, 3, 1] {
                    apply(f, &mut pair, member);
                }
                drop(
                    pair.into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error())),
                );
            });
        }
    }
}

#[test]
fn staging_remote_part_publication_disconnect_retains_pair_and_forbids_primary_reconnection() {
    for tls in [false, true] {
        for stage in ["publication", "witness", "primary"] {
            remote_part_sender::with_handoff(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let witness = f.remote(NodeId::new(0)).unwrap();
                let history = owner.installation_observation();
                let mut pair = owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                pair.install().unwrap();
                if stage != "publication" {
                    pair.publish().unwrap();
                }
                if stage == "primary" {
                    apply(f, &mut pair, 0);
                }
                let target = if stage == "witness" { witness } else { primary };
                target
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if stage == "publication" && kind == Kind::MetadataCommandPublicationStart {
                            StorageNodeServer::test_lose_publication_reply();
                        }
                        if stage != "publication" && kind == Kind::MetadataCommandApplyAndRecord {
                            StorageNodeServer::test_lose_application_reply();
                        }
                    }));
                if stage == "publication" {
                    pair.publish().unwrap_err();
                } else {
                    pair.apply_remote(&target.client).unwrap_err();
                }
                let after = f.observe();
                let bounds = pair.test_bounds();
                let failure = match pair.into_terminal() {
                    Err(e) => e,
                    Ok(_) => panic!("unconfirmed terminal"),
                };
                let mut pair = failure.into_prepared();
                target
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                if stage == "witness" {
                    // Replica reconnection is permitted under the SAME held primary.
                    pair.apply_remote(&witness.client).unwrap();
                    assert_eq!(f.observe(), after);
                    for member in [4, 2, 3, 1] {
                        apply(f, &mut pair, member);
                    }
                    drop(
                        pair.into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error())),
                    );
                } else {
                    let reopened = primary
                        .client
                        .open_metadata_command_critical_section(f.context.id().pg_id())
                        .unwrap();
                    pair.publish().unwrap_err();
                    pair.apply_embedded_replica(NodeId::new(2)).unwrap_err();
                    assert_eq!(pair.test_bounds(), bounds);
                    assert_eq!(pair.test_custody(&f.context, cleanup, &topology()), history);
                    assert_eq!(f.observe(), after);
                    drop(reopened);
                }
            });
        }
    }
}

#[test]
fn staging_remote_part_publication_embedded_commit_failure_keeps_uncertainty_and_replay() {
    for tls in [false, true] {
        for phase in ["before-commit", "after-commit", "unwind"] {
            remote_part_sender::with_handoff(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let history = owner.installation_observation();
                let mut pair = owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                pair.install().unwrap();
                pair.publish().unwrap();
                apply(f, &mut pair, 0);
                apply(f, &mut pair, 4);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pair.test_apply_embedded_replica(NodeId::new(2), |at| {
                        if phase == "unwind" && at == "after-commit" {
                            panic!("injected part application unwind");
                        }
                        if at == phase {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "injected part application commit failure",
                            })
                        } else {
                            Ok(())
                        }
                    })
                }));
                if phase == "unwind" {
                    assert!(result.is_err());
                } else {
                    assert!(result.unwrap().is_err());
                }
                assert_eq!(pair.cleanup_application(NodeId::new(2)), A::Unconfirmed);
                let after = f.observe();
                pair.apply_embedded_replica(NodeId::new(2)).unwrap();
                if phase != "before-commit" {
                    assert_eq!(f.observe(), after);
                }
                assert_eq!(pair.test_custody(&f.context, cleanup, &topology()), history);
                for member in [3, 1] {
                    apply(f, &mut pair, member);
                }
                let terminal = pair
                    .into_terminal()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                terminal.test_custody(&f.context, cleanup, &topology(), history);
            });
        }
    }
}
