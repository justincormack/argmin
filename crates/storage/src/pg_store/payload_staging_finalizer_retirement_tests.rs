// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Source-bearing historical retirement hands off cleanup; no physical effects.
use super::*;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;

fn materialized(
    mixed: &Mixed,
) -> Vec<(
    Vec<crate::node_runtime::pg_store::command_log::MetadataCheckpointTableBlock>,
    crate::node_runtime::pg_store::MetadataCommandReplicaState,
)> {
    [4, 2, 0]
        .into_iter()
        .map(|id| {
            let node = mixed.node(id);
            let pg = node
                .get_pg(mixed.fixture.context.id().pg_id().get())
                .unwrap();
            (
                introduction::state(&pg),
                pg.metadata_command_replica_state().unwrap(),
            )
        })
        .collect()
}

fn matrix(transport: &str) {
    let endpoints = match transport {
        "embedded" => vec![(2, false)],
        "unix" => vec![(4, false)],
        "tls" => vec![(4, true), (2, false)],
        _ => unreachable!(),
    };
    for history in ["installed", "inspected", "uncertain"] {
        let mixed = Mixed::with_finalizer_release(&endpoints);
        retirement::with_terminal(&mixed, history, deadline(), |admission, terminal| {
            assert!(terminal.work().retained_finalization_proof);
            assert_eq!(terminal.reservation_observation(), O::NotRequired);
            let proof = retained_proof(&mixed);
            for id in [4, 2] {
                let node = mixed.node(id);
                let pg = node
                    .get_pg(topology().bucket_pg_for(&proof.bucket))
                    .unwrap();
                terminal_release::seed_pg_reservations(&pg, &proof, None);
                pg.refresh_metadata_command_state_digest().unwrap();
            }
            let replacement = reservations(&mixed, 2, &proof);
            let objects = materialized(&mixed);
            let pending = mixed.observe();
            let remote = mixed.peers.iter().find(|p| p.id == NodeId::new(4));
            let replies = Arc::new(AtomicUsize::new(0));
            if let Some(remote) = remote {
                let replies = Arc::clone(&replies);
                remote
                    .server
                    .set_response_envelope_test_hook(Arc::new(move |kind, bytes| {
                        if kind == Kind::MetadataCommandPendingSlotRemove
                            && replies.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            *bytes.last_mut().unwrap() ^= 1;
                        }
                    }));
            }
            let _running = remote.map(Remote::run);
            let retire = |terminal: &mut CompleteTerminalHandoff<'_>, lose: bool| {
                if let Some(remote) = remote {
                    let session = terminal
                        .open_primary_session(&remote.client, deadline())
                        .unwrap();
                    terminal.retire_remote(&remote.client, &session, deadline())
                } else {
                    let route = admission
                        .embedded_historical_publication_route(
                            &mixed.fixture.runtime_map,
                            terminal.id().pg_id(),
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    terminal.test_retire_embedded_with_hook(&section, deadline(), |point| {
                        if lose && point == "after-commit" {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "source-bound retirement lost reply",
                            });
                        }
                        Ok(())
                    })
                }
            };
            retire(terminal, false).expect_err("unreleased finalizer cannot retire");
            assert_eq!(
                terminal.slot_retirement_observation(),
                Retired::NoAttemptObserved
            );
            terminal.release_reservation().unwrap();
            assert_eq!(
                terminal.retained_finalizer_reservation_observation(),
                O::NoAttemptObserved
            );
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || terminal.test_interrupt_retained_finalizer_release()
            ))
            .is_err());
            assert_eq!(
                terminal.retained_finalizer_reservation_observation(),
                O::Unconfirmed
            );
            retire(terminal, false).expect_err("uncertain finalizer release cannot retire");
            assert_eq!(mixed.observe(), pending);
            assert_eq!(
                replies.load(Ordering::SeqCst),
                0,
                "blocked before transport"
            );
            terminal.release_retained_finalizer_reservation().unwrap();
            assert_eq!(
                terminal.retained_finalizer_reservation_observation(),
                O::Released
            );
            let released = reservations(&mixed, 4, &proof);
            assert!(!released
                .1
                .iter()
                .any(|r| r.reservation_id == proof.reservation_id));
            retire(terminal, true).expect_err("committed retirement reply lost");
            assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
            {
                let node = mixed.node(4);
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            }
            assert_eq!(materialized(&mixed), objects);
            retire(terminal, false).unwrap();
            assert_eq!(terminal.slot_retirement_observation(), Retired::Retired);
            let confirmed = mixed.observe();
            retire(terminal, false).unwrap();
            assert_eq!(
                mixed.observe(),
                confirmed,
                "confirmed retry does not mutate"
            );
            assert_eq!(
                replies.load(Ordering::SeqCst),
                if remote.is_some() { 2 } else { 0 }
            );
            assert_eq!(
                materialized(&mixed),
                objects,
                "owners, windows, references, proofs and prefix survive"
            );
            assert_eq!(reservations(&mixed, 4, &proof), released);
            assert_eq!(reservations(&mixed, 2, &proof), replacement);
        });
    }
}

#[test]
fn staging_finalizer_retirement_embedded_requires_release_and_reconfirms_lost_reply() {
    matrix("embedded");
}
#[test]
fn staging_finalizer_retirement_unix_requires_release_and_reconfirms_lost_reply() {
    matrix("unix");
}
#[test]
fn staging_finalizer_retirement_tls_requires_release_and_reconfirms_lost_reply() {
    matrix("tls");
}

#[test]
fn staging_finalizer_retirement_rechecks_durable_proof_on_present_and_absent_slot() {
    for absent in [false, true] {
        for damage in [
            "DELETE FROM payload_staging_resources WHERE role = 1",
            "UPDATE payload_staging_resources SET owner_token = owner_token || '-crossed' WHERE role = 1",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0",
        ] {
            let mixed = Mixed::with_finalizer_release(&[]);
            retirement::with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                let proof = retained_proof(&mixed);
                let node = mixed.node(4);
                terminal_release::seed_pg_reservations(&node.get_pg(topology().bucket_pg_for(&proof.bucket)).unwrap(), &proof, None);
                terminal.release_retained_finalizer_reservation().unwrap();
                let route = admission.embedded_historical_publication_route(&mixed.fixture.runtime_map, terminal.id().pg_id()).unwrap();
                let section = route.lock_until(deadline()).unwrap();
                if absent {
                    terminal.test_retire_embedded_with_hook(&section, deadline(), |point| {
                        if point == "after-commit" { return Err(StoreError::OperationDeadlineExceeded { context: "source-bound retirement reply lost" }); }
                        Ok(())
                    }).unwrap_err();
                }
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                pg.conn.execute_batch(damage).unwrap();
                let before = (pg.conn.total_changes(), snapshot(&pg));
                drop(pg);
                terminal.retire_embedded(&section, deadline()).expect_err("missing exact custody must block removal and absence confirmation");
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                assert_eq!((pg.conn.total_changes(), snapshot(&pg)), before, "{absent}: {damage}");
                assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
            });
        }
    }
}
