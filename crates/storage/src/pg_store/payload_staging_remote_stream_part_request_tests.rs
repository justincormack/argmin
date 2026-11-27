// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only outer remote iterations with the real exclusive finalizer.
use super::*;
use std::cell::Cell;
use std::sync::atomic::AtomicBool;

const PREPARE: Kind = Kind::StagingStreamPartPrepare;
const INSTALL: Kind = Kind::StagingStreamPartInstall;
const RELEASE: Kind = Kind::ProofRelease;
const RETIRE: Kind = Kind::MetadataCommandPendingSlotRemove;

#[test]
fn staging_remote_stream_part_request_decides_from_same_part_winner() {
    use super::super::super::super::super::stream_put_snapshot_sender::contender_drain::{
        object_publication::stage_attempt, part_publication::command as part_command,
    };
    for tls in [false, true] {
        with_prepared!(
            ScopeProofOutcome::Unaccepted,
            [(4, tls), (0, !tls)],
            true,
            "installed",
            |f, client, session, prepared, owner, _original, proof, replicas| {
                let held = terminal_release_tests::reservations(f, proof);
                let mut template = owner.clone();
                template.subject.id.attempt = crate::tests::stream_session_id("winning-part");
                let winner = stage_attempt(f, template, 2);
                let command = part_command(f, &winner);
                let context =
                    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
                        .unwrap();
                let node = f.node(NodeId::new(4));
                install_context(&node.get_pg(context.id().pg_id().get()).unwrap(), &context);
                let winner_proof = &part::payload(&command).bucket_write_reservation;
                {
                    let pg = node
                        .get_pg(topology().bucket_pg_for(&winner_proof.bucket))
                        .unwrap();
                    let record = pg
                        .acquire_durable_bucket_write_reservation(
                            crate::traits::DurableBucketWriteReservationAcquire {
                                name: &winner_proof.bucket,
                                reservation_id: &winner_proof.reservation_id,
                                owner_token: &winner_proof.owner_token,
                                cluster_epoch: winner_proof.cluster_epoch,
                                operation_kind: &winner_proof.operation_kind,
                                created_at: winner_proof.created_at,
                                lease_deadline: winner_proof.lease_deadline,
                                target_context: winner_proof.target_context.as_deref(),
                            },
                        )
                        .unwrap();
                    assert!(winner_proof.matches_record(&record));
                    pg.refresh_metadata_command_state_digest().unwrap();
                }
                let calls = Cell::new(0);
                let request = prepared
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_remote_request(|snapshot| {
                        calls.set(calls.get() + 1);
                        assert_eq!(
                            snapshot.auth_snapshot.existing_part_generation,
                            Some(part::payload(&command).part.generation)
                        );
                        Err::<(Option<crate::ChecksumBytes>, ()), _>("winner rejected")
                    });
                let request = request
                    .advance_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                    .into_outcome_or_reinspection()
                    .expect_err("contender yields");
                assert_eq!(calls.get(), 0);
                assert_eq!(terminal_release_tests::reservations(f, proof), held);
                let before = f.observe();
                let failure = request
                    .advance_remote(client, session, &replicas)
                    .err()
                    .expect("fresh decision");
                assert_eq!(failure.request_error(), Some(&"winner rejected"));
                assert_eq!(calls.get(), 1);
                drop(failure);
                assert_eq!(f.observe(), before);
                assert_eq!(terminal_release_tests::reservations(f, proof), held);
                for n in 0..5 {
                    let node = f.node(NodeId::new(n));
                    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
                    part::assert_part(&pg, &command);
                    let tx = pg.command_build_snapshot().unwrap();
                    assert_eq!(
                        append::load(&pg, &winner),
                        part::expected_publication(&winner, &command)
                    );
                    assert_eq!(append::load(&pg, &owner), owner);
                    tx.finish().unwrap();
                }
            }
        );
    }
}

struct Value {
    decision: usize,
    dropped: Arc<AtomicUsize>,
}
impl Drop for Value {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

fn assert_complete<T>(
    f: &Mixed,
    owner: &StagingOwnerRecord,
    original: &MetadataCommandEnvelope,
    outcome: &crate::FinalizeStreamPartOutcome<T>,
) {
    let mut payload = original.payload().clone();
    let crate::metadata_command::MetadataCommandPayload::CommitStreamPart(part) = &mut payload
    else {
        unreachable!()
    };
    assert!(outcome.last_modified >= part.part.last_modified);
    part.part.last_modified = outcome.last_modified;
    let command = MetadataCommandEnvelope::new(original.id(), payload);
    for n in 0..5 {
        let node = f.node(NodeId::new(n));
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        part::assert_part(&pg, &command);
        let tx = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, owner),
            part::expected_publication(owner, &command)
        );
        tx.finish().unwrap();
        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
    }
}

fn uncertainty_matrix(tls: bool) {
    for point in [
        None,
        Some((4, PREPARE)),
        Some((4, INSTALL)),
        Some((4, PUBLISH)),
        Some((0, APPLY)),
        Some((4, APPLY)),
        Some((4, RELEASE)),
        Some((4, RETIRE)),
    ] {
        with_prepared!(
            ScopeProofOutcome::Released,
            [(4, tls), (0, !tls)],
            true,
            "uncertain",
            |f, client, session, prepared, owner, command, proof, replicas| {
                let held = terminal_release_tests::reservations(f, proof);
                let enabled = Arc::new(AtomicBool::new(true));
                let events = observe_rpc(f, point.map(|(n, k)| (NodeId::new(n), k)), &enabled);
                let calls = Cell::new(0);
                let dropped = Arc::new(AtomicUsize::new(0));
                let shadows = f.shadows();
                let before = f.observe();
                let request = prepared
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_remote_request(|snapshot| {
                        assert_eq!(
                            snapshot.part_generation_id,
                            owner.subject.payload_generation
                        );
                        assert_eq!(
                            snapshot.auth_snapshot.session.session_id,
                            owner.subject.id.attempt
                        );
                        calls.set(calls.get() + 1);
                        Ok::<_, &'static str>((
                            part::payload(&command).part.checksum.clone(),
                            Value {
                                decision: calls.get(),
                                dropped: Arc::clone(&dropped),
                            },
                        ))
                    });
                let result = request.advance_remote(client, session, &replicas);
                assert_eq!(calls.get(), 1);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                let step = if point.is_some() {
                    let failure = result.err().expect("lost phase confirmation");
                    assert!(failure.storage_error().is_some());
                    assert!(failure.request_error().is_none());
                    if point == Some((4, PREPARE)) {
                        assert_eq!(f.observe(), before);
                    }
                    let unchanged = (f.observe(), events.lock().unwrap().clone());
                    let failure = crate::clock::with_time_override(u64::MAX, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("immutable cutoff");
                    assert!(failure
                        .storage_error()
                        .unwrap()
                        .to_string()
                        .contains("original work cutoff"));
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), unchanged);
                    assert_eq!(dropped.load(Ordering::SeqCst), 0);
                    enabled.store(false, Ordering::SeqCst);
                    failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                };
                let outcome = step
                    .into_outcome_or_reinspection()
                    .ok()
                    .expect("own completion");
                assert_eq!(calls.get(), 1);
                assert_eq!(outcome.value.decision, 1);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                assert_complete(f, &owner, &command, &outcome);
                assert_eq!(
                    terminal_release_tests::reservations(f, proof),
                    held.into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect::<Vec<_>>()
                );
                for event in [
                    (4, PREPARE),
                    (4, INSTALL),
                    (4, PUBLISH),
                    (0, APPLY),
                    (4, APPLY),
                    (4, RELEASE),
                    (4, RETIRE),
                ] {
                    assert_eq!(
                        count(&events, (NodeId::new(event.0), event.1)),
                        1 + usize::from(point == Some(event)),
                        "{point:?}: {event:?}"
                    );
                }
                assert_eq!(f.shadows(), shadows);
                let before = (f.observe(), events.lock().unwrap().clone());
                drop(outcome);
                assert_eq!(dropped.load(Ordering::SeqCst), 1);
                assert_eq!((f.observe(), events.lock().unwrap().clone()), before);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_request_unix_uncertainty_preserves_decision() {
    uncertainty_matrix(false);
}
#[test]
fn staging_remote_stream_part_request_tls_uncertainty_preserves_decision() {
    uncertainty_matrix(true);
}

#[test]
fn staging_remote_stream_part_request_definitive_rejection_redecides_empty_and_populated_parts() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_prepared!(
                ScopeProofOutcome::Released,
                [(4, tls), (0, !tls)],
                appended,
                "installed",
                |f, client, session, prepared, owner, command, proof, replicas| {
                    let calls = Cell::new(0);
                    let dropped = Arc::new(AtomicUsize::new(0));
                    let before = f.observe();
                    let enabled = Arc::new(AtomicBool::new(false));
                    let events = observe_rpc(f, None, &enabled);
                    let request = prepared
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .into_remote_request(|snapshot| {
                            assert_eq!(
                                snapshot.auth_snapshot.staging_segments.len(),
                                usize::from(appended)
                            );
                            calls.set(calls.get() + 1);
                            Ok::<_, &'static str>((
                                part::payload(&command).part.checksum.clone(),
                                Value {
                                    decision: calls.get(),
                                    dropped: Arc::clone(&dropped),
                                },
                            ))
                        });
                    let failure = request
                        .advance_remote(client, session, &[])
                        .err()
                        .expect("missing witness is definitive");
                    assert!(failure.storage_error().is_some());
                    assert_eq!(calls.get(), 1);
                    assert_eq!(dropped.load(Ordering::SeqCst), 0);
                    assert_eq!(count(&events, (NodeId::new(4), INSTALL)), 0);
                    assert_eq!(f.observe(), before);
                    let outcome = failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                        .into_outcome_or_reinspection()
                        .ok()
                        .expect("fresh completion");
                    assert_eq!(calls.get(), 2);
                    assert_eq!(outcome.value.decision, 2);
                    assert_eq!(dropped.load(Ordering::SeqCst), 1);
                    assert_complete(f, &owner, &command, &outcome);
                    assert!(!terminal_release_tests::reservations(f, proof)
                        .iter()
                        .any(|r| proof.matches_record(r)));
                    drop(outcome);
                    assert_eq!(dropped.load(Ordering::SeqCst), 2);
                }
            );
        }
    }
}

fn install_contender(f: &Mixed) -> ContextualCommand {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
    let context = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
    install_context(&pg, &context);
    context
}

fn install_context(pg: &PgStore, context: &ContextualCommand) {
    // Use the closed pending transition, not the startup fixture's raw SQL
    // publication-marker edit, which deliberately invalidates prefix evidence.
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(&mut copy.into_submission(), pg).unwrap();
}

#[test]
fn staging_remote_stream_part_request_contender_retry_yields_and_blocks_successor() {
    for tls in [false, true] {
        for lost in [false, true] {
            for successor in [false, true] {
                with_prepared!(
                    if successor {
                        ScopeProofOutcome::Unaccepted
                    } else {
                        ScopeProofOutcome::Released
                    },
                    [(4, tls), (0, !tls)],
                    true,
                    "installed",
                    |f, client, session, prepared, _owner, command, proof, replicas| {
                        let calls = Cell::new(0);
                        let held = terminal_release_tests::reservations(f, proof);
                        let request = prepared
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .into_remote_request(|_| {
                                calls.set(calls.get() + 1);
                                Ok::<_, &'static str>((
                                    part::payload(&command).part.checksum.clone(),
                                    (),
                                ))
                            });
                        let context = install_contender(f);
                        let enabled = Arc::new(AtomicBool::new(lost));
                        let events = observe_rpc(f, Some((NodeId::new(0), APPLY)), &enabled);
                        let result = request.advance_remote(client, session, &replicas);
                        assert_eq!(calls.get(), 0);
                        let step = if lost {
                            let failure = result.err().expect("lost contender reply");
                            assert!(failure.storage_error().is_some());
                            enabled.store(false, Ordering::SeqCst);
                            failure
                                .retry_remote(client, session, &replicas)
                                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                        } else {
                            result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                        };
                        let request = step
                            .into_outcome_or_reinspection()
                            .expect_err("contender yields");
                        assert_eq!(calls.get(), 0);
                        assert_eq!(terminal_release_tests::reservations(f, proof), held);
                        for n in 0..5 {
                            assert_eq!(
                                f.node(NodeId::new(n))
                                    .get_pg(context.id().pg_id().get())
                                    .unwrap()
                                    .metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index,
                                context.id().log_index().get()
                            );
                        }
                        assert_eq!(
                            count(&events, (NodeId::new(0), APPLY)),
                            1 + usize::from(lost)
                        );
                        if successor {
                            install_contender(f);
                            events.lock().unwrap().clear();
                            let before = f.observe();
                            let failure = request
                                .advance_remote(client, session, &replicas)
                                .err()
                                .expect("successor blocks reinspection");
                            let failure = failure
                                .retry_remote(client, session, &replicas)
                                .err()
                                .expect("retry preserves barrier");
                            assert!(failure.storage_error().is_some());
                            assert_eq!(calls.get(), 0);
                            for kind in [PUBLISH, APPLY, RELEASE, RETIRE, INSTALL] {
                                assert!(!events.lock().unwrap().iter().any(|&(_, k)| k == kind));
                            }
                            drop(failure);
                            assert_eq!(f.observe(), before);
                            assert_eq!(terminal_release_tests::reservations(f, proof), held);
                        } else {
                            let outcome = request
                                .advance_remote(client, session, &replicas)
                                .unwrap_or_else(|e| {
                                    if let Some(error) = e.storage_error() {
                                        if let Some(crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(StoreError::StorageRpc { detail, .. })) = error.downcast_ref() {
                                            panic!("{error:?}: {}", detail.as_str());
                                        }
                                    }
                                    panic!("{:?}", e.storage_error())
                                })
                                .into_outcome_or_reinspection()
                                .ok()
                                .expect("own completion");
                            assert_eq!(calls.get(), 1);
                            assert!(
                                outcome.last_modified >= part::payload(&command).part.last_modified
                            );
                        }
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_request_rejects_foreign_expired_and_reconnected_session() {
    for tls in [false, true] {
        with_prepared!(
            ScopeProofOutcome::Unaccepted,
            [(4, tls), (0, !tls)],
            true,
            "installed",
            |f, client, session, prepared, _owner, _command, proof, replicas| {
                let calls = Cell::new(0);
                let request = prepared
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_remote_request(|_| {
                        calls.set(calls.get() + 1);
                        Ok::<_, &'static str>((None, ()))
                    });
                let events = observe_rpc(f, None, &Arc::new(AtomicBool::new(false)));
                let before = (
                    f.observe(),
                    f.shadows(),
                    terminal_release_tests::reservations(f, proof),
                );
                let witness = &*f.remote(NodeId::new(0)).unwrap().client;
                let failure = request
                    .advance_remote(witness, session, &replicas)
                    .err()
                    .expect("foreign client");
                let failure = crate::clock::with_time_override(u64::MAX, || {
                    failure.retry_remote(client, session, &replicas)
                })
                .err()
                .expect("expired");
                assert!(failure
                    .storage_error()
                    .unwrap()
                    .to_string()
                    .contains("original work cutoff"));
                session.test_close_primary_section();
                let replacement = client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                events.lock().unwrap().clear();
                let failure = failure
                    .retry_remote(client, &replacement, &replicas)
                    .err()
                    .expect("no reconnect");
                assert!(failure
                    .storage_error()
                    .unwrap()
                    .to_string()
                    .contains("original remote primary session"));
                assert_eq!(calls.get(), 0);
                assert!(events.lock().unwrap().is_empty());
                drop(failure);
                assert_eq!(
                    (
                        f.observe(),
                        f.shadows(),
                        terminal_release_tests::reservations(f, proof)
                    ),
                    before
                );
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_request_rejection_and_unwind_preserve_finalizer() {
    for tls in [false, true] {
        for unwind in [false, true] {
            with_prepared!(
                ScopeProofOutcome::Unaccepted,
                [(4, tls), (0, !tls)],
                true,
                "installed",
                |f, client, session, prepared, _owner, _command, proof, replicas| {
                    let before = (f.observe(), terminal_release_tests::reservations(f, proof));
                    let calls = Cell::new(0);
                    let request = prepared
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .into_remote_request(|_| {
                            calls.set(calls.get() + 1);
                            assert!(!unwind, "request unwind");
                            Err::<(Option<crate::ChecksumBytes>, ()), _>("request rejected")
                        });
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        request.advance_remote(client, session, &replicas)
                    }));
                    if unwind {
                        assert!(result.is_err());
                    } else {
                        let failure = result.ok().unwrap().err().expect("rejected");
                        assert_eq!(failure.request_error(), Some(&"request rejected"));
                        assert!(failure.storage_error().is_none());
                        let failure = failure
                            .retry_remote(client, session, &replicas)
                            .err()
                            .expect("fresh rejection");
                        assert_eq!(failure.request_error(), Some(&"request rejected"));
                        drop(failure);
                    }
                    assert_eq!(calls.get(), if unwind { 1 } else { 2 });
                    assert_eq!(
                        (f.observe(), terminal_release_tests::reservations(f, proof)),
                        before
                    );
                }
            );
        }
    }
}
