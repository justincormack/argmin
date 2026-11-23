// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate metadata-only root completion; no physical cleanup receipt.
use super::*;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;

fn matrix(transport: &str) {
    for kind in 0..5 {
        for history in ["inspected", "installed", "uncertain"] {
            let (mixed, proof) = setup(Case::Reclaim(kind), &faults::endpoints(transport));
            assert!(proof.is_none());
            with_terminal(&mixed, history, deadline(), |admission, terminal| {
                assert!(terminal.work().is_quiescent());
                assert_eq!(terminal.reservation_observation(), O::NotRequired);
                let pg_id = terminal.id().pg_id().get();
                let before: Vec<_> = [2, 4].into_iter().map(|id| {
                    let node = mixed.node(id);
                    let pg = node.get_pg(pg_id).unwrap();
                    let roots: u64 = pg.conn.query_row("SELECT (SELECT count(*) FROM object_segments_reclaims) + (SELECT count(*) FROM multipart_reclaims)", [], |r| r.get(0)).unwrap();
                    assert_eq!(roots, 0);
                    let owners: u64 = pg.conn.query_row("SELECT count(*) FROM payload_staging_owners WHERE lifecycle = 4 AND generation_state = 2", [], |r| r.get(0)).unwrap();
                    assert!(owners > 0);
                    let resources: u64 = pg.conn.query_row("SELECT count(*) FROM payload_staging_resources AS r JOIN payload_staging_owners AS o ON o.attempt = r.attempt WHERE r.role = 0 AND r.state = 2 AND o.lifecycle = 4 AND o.generation_state = 2", [], |r| r.get(0)).unwrap();
                    assert_eq!(resources, owners);
                    introduction::state(&pg)
                }).collect();
                let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
                if let Some(remote) = mixed.peers.iter().find(|p| p.id == NodeId::new(4)) {
                    let session = terminal
                        .open_primary_session(&remote.client, deadline())
                        .unwrap();
                    terminal
                        .retire_remote(&remote.client, &session, deadline())
                        .unwrap();
                } else {
                    let route = admission
                        .embedded_historical_publication_route(
                            &mixed.fixture.runtime_map,
                            terminal.id().pg_id(),
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    terminal.retire_embedded(&section, deadline()).unwrap();
                }
                assert_eq!(terminal.slot_retirement_observation(), Retired::Retired);
                for (id, expected) in [2, 4].into_iter().zip(before) {
                    let node = mixed.node(id);
                    let pg = node.get_pg(pg_id).unwrap();
                    assert_eq!(introduction::state(&pg), expected);
                    if id == 4 {
                        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                    }
                }
            });
        }
    }
}

#[test]
fn staging_reclaim_retirement_embedded_handoff() {
    matrix("embedded");
}

#[test]
fn staging_reclaim_retirement_unix_handoff() {
    matrix("unix");
}

#[test]
fn staging_reclaim_retirement_tls_handoff() {
    matrix("tls");
}

#[test]
fn staging_reclaim_retirement_lost_reply_requires_retained_owner() {
    for kind in [0, 2, 4] {
        release_handoff::damaged_retry(Case::Reclaim(kind), "DELETE FROM payload_staging_resources WHERE role = 0 AND attempt = (SELECT attempt FROM payload_staging_owners ORDER BY attempt LIMIT 1)", "staging resource");
    }
}
