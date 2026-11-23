// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real all-member abandonment through preparation, replacement, publication,
//! application, exact finalizer release and paired retirement. No seeded handoff.
use super::*;
use crate::node_client::UnixStorageNodeMetadataCommandSession;
use crate::node_runtime::pg_store::{
    RemotePartTerminalHandoff, TerminalReservationObservation as R,
    TerminalSlotRetirementObservation as T,
};
use crate::node_runtime::traits::PgMetadataStore;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{self as wire, StorageRpcMessageKind as Kind};
use crate::BucketWriteReservationProof;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn with_terminal(
    tls: bool,
    count: usize,
    origin: &str,
    action: impl FnOnce(
        &fanout_mixed::Mixed,
        &ContextualCommand,
        RemotePartTerminalHandoff<'_, '_>,
        &UnixStorageNodeMetadataCommandSession,
        &BucketWriteReservationProof,
    ),
) {
    remote_part_sender::with_handoff_and_proof(
        tls,
        count,
        origin,
        |f, cleanup, owner, session, proof| {
            let bucket_pg = topology().bucket_pg_for(&proof.bucket);
            assert_ne!(bucket_pg, f.context.id().pg_id().get());
            for member in 0..5 {
                terminal_release::seed_pg_reservations(
                    &f.node(NodeId::new(member)).get_pg(bucket_pg).unwrap(),
                    proof,
                    None,
                );
            }
            let primary = f.remote(NodeId::new(4)).unwrap();
            let history = owner.installation_observation();
            let mut pair = owner
                .prepare_part_cleanup_remote(&primary.client, session)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            pair.install().unwrap();
            pair.publish().unwrap();
            for member in [0, 4, 2, 3, 1] {
                let member = NodeId::new(member);
                if let Some(peer) = f.remote(member) {
                    pair.apply_remote(&peer.client).unwrap();
                } else {
                    pair.apply_embedded_replica(member).unwrap();
                }
            }
            let terminal = pair
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.test_custody(&f.context, cleanup, &topology(), history);
            action(f, cleanup, terminal, session, proof);
        },
    );
}

fn buckets(
    f: &fanout_mixed::Mixed,
    proof: &BucketWriteReservationProof,
) -> Vec<(u64, Vec<crate::BucketWriteReservationRecord>)> {
    (0..5)
        .map(|member| {
            let node = f.node(NodeId::new(member));
            let pg = node
                .get_pg(topology().bucket_pg_for(&proof.bucket))
                .unwrap();
            (
                pg.conn.total_changes(),
                pg.durable_bucket_write_reservations(&proof.bucket).unwrap(),
            )
        })
        .collect()
}

fn retained(
    f: &fanout_mixed::Mixed,
) -> Vec<(
    Vec<crate::node_runtime::pg_store::MetadataCheckpointTableBlock>,
    Vec<Vec<String>>,
    crate::metadata_command::MetadataCommandReplicaState,
)> {
    (0..5)
        .map(|member| {
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                introduction::state(&pg),
                complete_maintenance::log_state(&pg),
                pg.metadata_command_replica_state().unwrap(),
            )
        })
        .collect()
}

fn slot_present(f: &fanout_mixed::Mixed) -> bool {
    f.node(NodeId::new(4))
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM metadata_command_pending_slot)",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn staging_remote_part_terminal_real_chain_releases_only_exact_proof_and_retires_only_slot() {
    for tls in [false, true] {
        for count in [0, 2] {
            for origin in ["inspected", "installed", "uncertain"] {
                with_terminal(tls, count, origin, |f, _, mut terminal, _, proof| {
                    let before = f.observe();
                    let resources = buckets(f, proof);
                    let bounds = terminal.test_bounds();
                    assert!(slot_present(f));
                    assert!(terminal.retire().is_err());
                    assert_eq!(terminal.slot_retirement_observation(), T::NoAttemptObserved);
                    assert_eq!(f.observe(), before);
                    let (result, cutoffs) = crate::node_client::UnixStorageNodeClient::test_observe_proof_release_deadlines(|| terminal.release_retained_finalizer_reservation());
                    result.unwrap();
                    assert_eq!(
                        terminal.retained_finalizer_reservation_observation(),
                        R::Released
                    );
                    assert_eq!(cutoffs.len(), 1);
                    assert!(cutoffs[0].portable_wall_valid_until_ms <= bounds.1);
                    assert_eq!(f.observe(), before, "release cannot retire owner or slot");
                    let after = buckets(f, proof);
                    for member in 0..5 {
                        if member == 4 {
                            assert_eq!(after[member].0, resources[member].0 + 1);
                            let expected: Vec<_> = resources[member]
                                .1
                                .iter()
                                .filter(|r| r.reservation_id != proof.reservation_id)
                                .cloned()
                                .collect();
                            assert!(!expected.is_empty());
                            assert_eq!(after[member].1, expected);
                        } else {
                            assert_eq!(after[member], resources[member]);
                        }
                    }
                    terminal.release_retained_finalizer_reservation().unwrap();
                    assert_eq!(
                        buckets(f, proof),
                        after,
                        "confirmed release does not redispatch"
                    );
                    let durable = retained(f);
                    // A forward wall-clock change must not reproject the
                    // shortened local deadline past the retained receiver cutoff.
                    let (result, wire_cutoffs) =
                        UnixStorageNodeMetadataCommandSession::test_observe_retirement_deadlines(
                            || {
                                // Stay within authenticated RPC's future-skew bound;
                                // transport-only tests cover larger clock moves.
                                crate::clock::with_time_override(
                                    crate::clock::current_time_millis() + 100,
                                    || terminal.retire(),
                                )
                            },
                        );
                    result.unwrap();
                    assert_eq!(wire_cutoffs.len(), 1);
                    assert!(wire_cutoffs[0].portable_wall_valid_until_ms <= bounds.1);
                    assert_eq!(terminal.slot_retirement_observation(), T::Retired);
                    assert!(!slot_present(f));
                    assert!(
                        complete_pending::observe(
                            &f.node(NodeId::new(4))
                                .get_pg(f.context.id().pg_id().get())
                                .unwrap()
                        )
                        .iter()
                        .all(Vec::is_empty),
                        "retirement removes every pending side index"
                    );
                    assert_eq!(
                        retained(f),
                        durable,
                        "retirement preserves owners, resources and log"
                    );
                    let retired = f.observe();
                    assert_eq!(&retired[..4], &before[..4], "only primary slot is retired");
                    terminal.retire().unwrap();
                    assert_eq!(f.observe(), retired);
                    assert_eq!(terminal.test_bounds(), bounds);
                    crate::clock::with_time_override(bounds.1 + 1, || {
                        assert!(terminal.retire().is_err());
                        assert!(terminal.release_retained_finalizer_reservation().is_err());
                        assert_eq!(terminal.slot_retirement_observation(), T::Retired);
                        assert_eq!(
                            terminal.retained_finalizer_reservation_observation(),
                            R::Released
                        );
                    });
                    drop(terminal);
                    assert_eq!(f.observe(), retired);
                    assert_eq!(buckets(f, proof), after);
                });
            }
        }
    }
}

#[test]
fn staging_remote_part_terminal_release_uncertainty_blocks_retirement_and_retries_exactly() {
    for tls in [false, true] {
        for case in ["conflict", "lost"] {
            with_terminal(tls, 2, "uncertain", |f, _, mut terminal, _, proof| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let bucket_pg = topology().bucket_pg_for(&proof.bucket);
                let mutate = |token: &str| {
                    f.node(primary.node).get_pg(bucket_pg).unwrap().conn.execute(
                        "UPDATE bucket_write_reservations SET owner_token = ?1 WHERE reservation_id = ?2",
                        rusqlite::params![token, proof.reservation_id],
                    ).unwrap();
                };
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::ProofRelease
                            && counter.fetch_add(1, Ordering::SeqCst) == 0
                            && case == "lost"
                        {
                            frame.payload = wire::encode_storage_rpc_success_response(&[0xff]);
                            wire::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                if case == "conflict" {
                    mutate("crossed");
                }
                let before = f.observe();
                let (result, cutoffs) =
                    crate::node_client::UnixStorageNodeClient::test_observe_proof_release_deadlines(
                        || terminal.release_retained_finalizer_reservation(),
                    );
                assert!(result.is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(
                    terminal.retained_finalizer_reservation_observation(),
                    R::Unconfirmed
                );
                assert!(terminal.retire().is_err());
                assert_eq!(terminal.slot_retirement_observation(), T::NoAttemptObserved);
                assert_eq!(f.observe(), before);
                if case == "conflict" {
                    mutate(&proof.owner_token);
                }
                let after = buckets(f, proof);
                let (result, retry) =
                    crate::node_client::UnixStorageNodeClient::test_observe_proof_release_deadlines(
                        || terminal.release_retained_finalizer_reservation(),
                    );
                result.unwrap();
                assert_eq!(retry, cutoffs);
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                if case == "lost" {
                    assert_eq!(buckets(f, proof), after);
                }
                assert_eq!(
                    terminal.retained_finalizer_reservation_observation(),
                    R::Released
                );
                terminal.retire().unwrap();
                assert!(!slot_present(f));
            });
        }
    }
}

#[test]
fn staging_remote_part_terminal_retirement_faults_keep_same_owner_and_confirmed_release() {
    for tls in [false, true] {
        for case in [
            "bad-reply",
            "disconnect",
            "corrupt",
            "unsent",
            "unwind",
            "expiry",
        ] {
            with_terminal(tls, 2, "uncertain", |f, _, mut terminal, session, proof| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let bounds = terminal.test_bounds();
                if case == "expiry" {
                    let _clock = crate::clock::test_time_override_guard(bounds.1 + 1);
                    terminal.test_source_valid().unwrap();
                    let before = buckets(f, proof);
                    assert!(terminal.release_retained_finalizer_reservation().is_err());
                    assert_eq!(
                        terminal.retained_finalizer_reservation_observation(),
                        R::NoAttemptObserved
                    );
                    assert_eq!(buckets(f, proof), before);
                }
                terminal.release_retained_finalizer_reservation().unwrap();
                let resources = buckets(f, proof);
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandPendingSlotRemove
                            && counter.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            if case == "bad-reply" {
                                frame.payload = wire::encode_storage_rpc_success_response(&[0xff]);
                                wire::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }
                            if case == "disconnect" {
                                StorageNodeServer::test_lose_retirement_reply();
                            }
                        }
                    }));
                if case == "corrupt" {
                    f.node(primary.node).get_pg(f.context.id().pg_id().get()).unwrap().conn.execute_batch(
                        "UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE role = 1").unwrap();
                }
                if matches!(case, "unsent" | "unwind") {
                    session.test_introduction_retire_before_dispatch(case == "unwind");
                }
                let before = f.observe();
                let clock = (case == "expiry")
                    .then(|| crate::clock::test_time_override_guard(bounds.1 + 1));
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| terminal.retire()));
                if case == "unwind" {
                    assert!(result.is_err());
                } else {
                    assert!(result.unwrap().is_err());
                }
                drop(clock);
                assert_eq!(
                    terminal.retained_finalizer_reservation_observation(),
                    R::Released
                );
                assert_eq!(buckets(f, proof), resources);
                assert_eq!(
                    terminal.slot_retirement_observation(),
                    if matches!(case, "unsent" | "expiry") {
                        T::NoAttemptObserved
                    } else {
                        T::Unconfirmed
                    }
                );
                assert_eq!(terminal.test_bounds(), bounds);
                let after = f.observe();
                if !matches!(case, "bad-reply" | "disconnect") {
                    assert_eq!(after, before);
                }
                if case == "disconnect" {
                    let replacement = primary
                        .client
                        .open_metadata_command_critical_section(f.context.id().pg_id())
                        .unwrap();
                    assert!(terminal.retire().is_err());
                    assert!(terminal.release_retained_finalizer_reservation().is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert_eq!(f.observe(), after);
                    drop(replacement);
                } else if case != "corrupt" {
                    terminal.retire().unwrap();
                    assert_eq!(terminal.slot_retirement_observation(), T::Retired);
                    if case == "bad-reply" {
                        assert_eq!(f.observe(), after);
                    }
                    let retired = f.observe();
                    terminal.retire().unwrap();
                    assert_eq!(f.observe(), retired);
                }
            });
        }
    }
}
