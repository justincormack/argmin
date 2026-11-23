// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete abort handoff retains cleanup, without deleting files or owners.
use super::*;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;

fn matrix(transport: &str) {
    // PUT has an exact creation-proof release; exercise response loss and the
    // pre-release retirement gate through the shared real transport matrix.
    matrix_cases(transport, &[Case::AbortPut, Case::EmptyAbortPut]);
    let endpoints = match transport {
        "embedded" => vec![(2, false)],
        "unix" => vec![(4, false)],
        "tls" => vec![(4, true), (2, false)],
        _ => unreachable!(),
    };
    for case in [Case::AbortPart, Case::EmptyAbortPart] {
        for history in ["installed", "inspected", "uncertain"] {
            let (mixed, proof) = setup(case, &endpoints);
            assert!(proof.is_none());
            with_terminal(&mixed, history, deadline(), |admission, terminal| {
                assert_eq!(terminal.reservation_observation(), O::NotRequired);
                let materialized: Vec<_> = [2, 4]
                    .into_iter()
                    .map(|id| {
                        let node = mixed.node(id);
                        let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        let owner = append::load(&pg, &fixture(multipart_target()));
                        assert_eq!(
                            owner.lifecycle,
                            StagingLifecycle::Retiring(StagingRetirement::Unpublished)
                        );
                        assert_eq!(
                            owner.windows.len(),
                            if case == Case::AbortPart { 2 } else { 1 }
                        );
                        assert!(owner.references.is_empty());
                        assert!(matches!(
                            owner.resources.creation,
                            ResourceResponsibility::ReleaseDue(_)
                        ));
                        assert!(matches!(
                            owner.resources.generation,
                            ResourceResponsibility::ReleaseDue(_)
                        ));
                        let state = introduction::state(&pg);
                        snapshot.finish().unwrap();
                        state
                    })
                    .collect();
                let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
                terminal.release_reservation().unwrap();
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
                for (id, expected) in [2, 4].into_iter().zip(materialized) {
                    let node = mixed.node(id);
                    let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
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
fn staging_stream_abort_retirement_embedded_complete_handoff() {
    matrix("embedded");
}
#[test]
fn staging_stream_abort_retirement_unix_complete_handoff() {
    matrix("unix");
}
#[test]
fn staging_stream_abort_retirement_tls_complete_handoff() {
    matrix("tls");
}

#[test]
fn staging_stream_abort_retirement_lost_reply_rechecks_custody_before_absence_confirmation() {
    for case in [
        Case::AbortPut,
        Case::EmptyAbortPut,
        Case::AbortPart,
        Case::EmptyAbortPart,
    ] {
        for absent in [false, true] {
            let (mixed, proof) = setup(case, &[(2, false)]);
            with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                if let Some(proof) = &proof {
                    seed(&mixed, proof);
                }
                terminal.release_reservation().unwrap();
                let route = admission
                    .embedded_historical_publication_route(
                        &mixed.fixture.runtime_map,
                        terminal.id().pg_id(),
                    )
                    .unwrap();
                let section = route.lock_until(deadline()).unwrap();
                if absent {
                    terminal
                        .test_retire_embedded_with_hook(&section, deadline(), |point| {
                            if point == "after-commit" {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "abort retirement reply lost",
                                });
                            }
                            Ok(())
                        })
                        .unwrap_err();
                }
                let node = mixed.node(4);
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                assert_eq!(
                    pg.conn
                        .execute("DELETE FROM payload_staging_resources WHERE role = 0", [])
                        .unwrap(),
                    1
                );
                drop(pg);
                let before = mixed.observe();
                terminal
                    .retire_embedded(&section, deadline())
                    .expect_err("missing cleanup obligation cannot confirm retirement");
                assert_eq!(mixed.observe(), before);
                assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
            });
        }
    }
}
