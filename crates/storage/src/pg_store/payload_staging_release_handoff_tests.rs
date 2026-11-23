// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real candidate all-member apply and slot retirement, without physical cleanup.
use super::*;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;

fn matrix(transport: &str, case: Case) {
    for history in ["inspected", "installed", "uncertain"] {
        let (mixed, command_proof) = setup(case, &faults::endpoints(transport));
        let stream = case != Case::ReleaseDirect;
        let append = matches!(case, Case::AppendPut | Case::AppendPart);
        let part = case == Case::AppendPart;
        assert_eq!(command_proof.is_some(), case == Case::RetainPut);
        with_terminal(&mixed, history, deadline(), |admission, terminal| {
            assert!(terminal.work().is_quiescent());
            assert_eq!(terminal.reservation_observation(), O::NotRequired);
            let template = fixture(if part {
                multipart_target()
            } else if stream {
                StagingTarget::StreamPut
            } else {
                StagingTarget::DirectPut
            });
            let proof = command_proof.clone().unwrap_or_else(|| {
                crate::node_runtime::pg_store::payload_staging::tests::proof(
                    &template.subject,
                    template.subject.creation_operation(),
                )
            });
            seed(&mixed, &proof);
            let original_bucket = reservations(&mixed, 4, &proof);
            let current_bucket = reservations(&mixed, 2, &proof);
            let pg_id = terminal.id().pg_id().get();
            let materialized: Vec<_> = [2, 4]
                .into_iter()
                .map(|id| {
                    let node = mixed.node(id);
                    let pg = node.get_pg(pg_id).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    let owner = append::load(&pg, &template);
                    assert_eq!(
                        owner.lifecycle,
                        if stream {
                            StagingLifecycle::Active
                        } else {
                            StagingLifecycle::Retiring(StagingRetirement::Unpublished)
                        }
                    );
                    assert_eq!(owner.windows.len(), if append { 2 } else { 1 });
                    assert_eq!(owner.references.len(), usize::from(append));
                    let resource = StagingBucketResource::capture(
                        &proof,
                        PgId::new(topology().bucket_pg_for(&proof.bucket)),
                    );
                    assert_eq!(
                        owner.resources.creation,
                        if stream && !part {
                            ResourceResponsibility::Live(resource)
                        } else {
                            ResourceResponsibility::ReleaseDue(resource)
                        }
                    );
                    let generation = pg.get_object_generation_reservation(
                        &owner.subject.bucket,
                        &owner.subject.key,
                        &owner.subject.id.attempt,
                    );
                    if stream {
                        assert!(matches!(
                            owner.resources.generation,
                            ResourceResponsibility::Live(_)
                        ));
                        assert_eq!(generation.unwrap(), owner.subject.payload_generation);
                        let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
                        assert_eq!(session.state, crate::StreamUploadState::InProgress);
                        if part {
                            assert!(session.bucket_write_reservation.is_none());
                        } else {
                            assert!(session
                                .bucket_write_reservation
                                .unwrap()
                                .has_same_stable_identity(&proof));
                        }
                    } else {
                        assert!(matches!(
                            owner.resources.generation,
                            ResourceResponsibility::ReleaseDue(_)
                        ));
                        assert!(matches!(
                            generation,
                            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
                        ));
                    }
                    let state = introduction::state(&pg);
                    snapshot.finish().unwrap();
                    state
                })
                .collect();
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
            for (id, expected) in [2, 4].into_iter().zip(materialized) {
                let node = mixed.node(id);
                let pg = node.get_pg(pg_id).unwrap();
                assert_eq!(introduction::state(&pg), expected);
                if id == 4 {
                    assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                }
            }
            assert_eq!(reservations(&mixed, 4, &proof), original_bucket);
            assert_eq!(reservations(&mixed, 2, &proof), current_bucket);
        });
    }
}

#[test]
fn staging_direct_release_retirement_embedded_handoff() {
    matrix("embedded", Case::ReleaseDirect);
}

#[test]
fn staging_direct_release_retirement_unix_handoff() {
    matrix("unix", Case::ReleaseDirect);
}

#[test]
fn staging_direct_release_retirement_tls_handoff() {
    matrix("tls", Case::ReleaseDirect);
}

#[test]
fn staging_put_creation_retirement_embedded_handoff() {
    matrix("embedded", Case::RetainPut);
}

#[test]
fn staging_put_creation_retirement_unix_handoff() {
    matrix("unix", Case::RetainPut);
}

#[test]
fn staging_put_creation_retirement_tls_handoff() {
    matrix("tls", Case::RetainPut);
}

#[test]
fn staging_append_retirement_embedded_handoff() {
    for case in [Case::AppendPut, Case::AppendPart] {
        matrix("embedded", case);
    }
}

#[test]
fn staging_append_retirement_unix_handoff() {
    for case in [Case::AppendPut, Case::AppendPart] {
        matrix("unix", case);
    }
}

#[test]
fn staging_append_retirement_tls_handoff() {
    for case in [Case::AppendPut, Case::AppendPart] {
        matrix("tls", case);
    }
}

#[test]
fn staging_put_creation_retirement_lost_reply_still_requires_exact_retained_proof() {
    damaged_retry(Case::RetainPut,
        "UPDATE payload_staging_resources SET owner_token = owner_token || '-crossed' WHERE role = 0",
        "creation retirement resource differs");
}

#[test]
fn staging_append_retirement_lost_reply_still_requires_selected_custody() {
    for case in [Case::AppendPut, Case::AppendPart] {
        damaged_retry(
            case,
            "DELETE FROM payload_staging_references WHERE window_index = 0",
            "staging selected reference",
        );
    }
}

pub(super) fn damaged_retry(case: Case, damage: &str, diagnostic: &'static str) {
    for transport in ["embedded", "unix", "tls"] {
        for absent in [false, true] {
            let (mixed, _) = setup(case, &faults::endpoints(transport));
            with_terminal(&mixed, "uncertain", deadline(), |admission, terminal| {
                let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
                let remote = mixed.peers.iter().find(|p| p.id == NodeId::new(4));
                let route = remote.is_none().then(|| {
                    admission
                        .embedded_historical_publication_route(
                            &mixed.fixture.runtime_map,
                            terminal.id().pg_id(),
                        )
                        .unwrap()
                });
                let section = route.as_ref().map(|r| r.lock_until(deadline()).unwrap());
                let mut session = remote.map(|r| {
                    terminal
                        .open_primary_session(&r.client, deadline())
                        .unwrap()
                });
                if absent {
                    if let Some(remote) = remote {
                        remote
                            .server
                            .set_response_envelope_test_hook(Arc::new(|kind, bytes| {
                                if kind == Kind::MetadataCommandPendingSlotRemove {
                                    *bytes.last_mut().unwrap() ^= 1;
                                }
                            }));
                        terminal
                            .retire_remote(&remote.client, session.as_ref().unwrap(), deadline())
                            .unwrap_err();
                        drop(session.take());
                        session = Some(
                            terminal
                                .open_primary_session(&remote.client, deadline())
                                .unwrap(),
                        );
                    } else {
                        terminal
                            .test_retire_embedded_with_hook(
                                section.as_ref().unwrap(),
                                deadline(),
                                |point| {
                                    if point == "after-commit" {
                                        return Err(StoreError::OperationDeadlineExceeded {
                                            context: "stream retirement reply lost",
                                        });
                                    }
                                    Ok(())
                                },
                            )
                            .unwrap_err();
                    }
                }
                let node = mixed.node(4);
                let pg_id = terminal.id().pg_id().get();
                let before = {
                    let pg = node.get_pg(pg_id).unwrap();
                    assert_eq!(pg.conn.execute(damage, []).unwrap(), 1);
                    (
                        pg.conn.total_changes(),
                        complete_pending::observe(&pg),
                        introduction::state(&pg),
                    )
                };
                if let Some(remote) = remote {
                    // Remove the response corruption: rejection must come from
                    // receiver custody validation, not an invalid reply envelope.
                    remote
                        .server
                        .set_response_envelope_test_hook(Arc::new(|_, _| {}));
                    let seen = Arc::new(AtomicUsize::new(0));
                    let count = Arc::clone(&seen);
                    remote
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::MetadataCommandPendingSlotRemove {
                                let error =
                                    crate::storage_rpc::decode_storage_rpc_response_payload(
                                        &frame.payload,
                                    )
                                    .unwrap()
                                    .expect_err("damaged custody must be rejected by receiver");
                                assert!(error.message.contains(diagnostic), "{}", error.message);
                                count.fetch_add(1, Ordering::SeqCst);
                            }
                        }));
                    let error = terminal
                        .retire_remote(&remote.client, session.as_ref().unwrap(), deadline())
                        .unwrap_err();
                    assert!(
                        matches!(
                            error,
                            crate::node_runtime::pg_store::CompleteRetirementSendError::Unconfirmed(
                                StoreError::StorageRpc {
                                    failure: crate::storage_rpc::StorageRpcErrorCode::Internal,
                                    ..
                                }
                            )
                        ),
                        "{error}"
                    );
                    assert_eq!(seen.load(Ordering::SeqCst), 1, "no hidden retry");
                } else {
                    terminal
                        .test_retire_embedded_with_hook(
                            section.as_ref().unwrap(),
                            deadline(),
                            |_| panic!("damaged custody reached slot DELETE"),
                        )
                        .unwrap_err();
                }
                assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
                let pg = node.get_pg(pg_id).unwrap();
                assert_eq!(
                    (
                        pg.conn.total_changes(),
                        complete_pending::observe(&pg),
                        introduction::state(&pg)
                    ),
                    before
                );
                assert_eq!(before.1.iter().all(Vec::is_empty), absent);
            });
        }
    }
}

#[test]
fn staging_direct_release_retirement_retry_requires_owner_even_with_absent_slot() {
    for absent in [false, true] {
        let (mixed, _) = setup(Case::ReleaseDirect, &[]);
        with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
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
                                context: "release retirement reply lost",
                            });
                        }
                        Ok(())
                    })
                    .unwrap_err();
            }
            let node = mixed.node(4);
            let pg_id = terminal.id().pg_id().get();
            let before = {
                let pg = node.get_pg(pg_id).unwrap();
                assert_eq!(
                    pg.conn
                        .execute("DELETE FROM payload_staging_resources WHERE role = 0", [])
                        .unwrap(),
                    1
                );
                (
                    pg.conn.total_changes(),
                    complete_pending::observe(&pg),
                    introduction::state(&pg),
                )
            };
            terminal
                .test_retire_embedded_with_hook(&section, deadline(), |_| {
                    panic!("missing creation custody reached DELETE")
                })
                .unwrap_err();
            assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
            let pg = node.get_pg(pg_id).unwrap();
            assert_eq!(
                (
                    pg.conn.total_changes(),
                    complete_pending::observe(&pg),
                    introduction::state(&pg)
                ),
                before
            );
            assert_eq!(before.1.iter().all(Vec::is_empty), absent);
        });
    }
}
