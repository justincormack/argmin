// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only terminal effects. Physical cleanup and live selection stay gated.
use super::*;

#[path = "payload_staging_stream_put_finish_tests.rs"]
mod finish;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation as Reservation, TerminalSlotRetirementObservation as Retirement,
};

fn seed_reservations(f: &Setup, command: &MetadataCommandEnvelope) {
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    assert_ne!(bucket_pg, command.id().pg_id());
    let primary = f.map.pg_route(bucket_pg).unwrap().primary_node_id();
    let pg = f
        .map
        .node(primary)
        .unwrap()
        .test_node()
        .get_pg(bucket_pg.get())
        .unwrap();
    terminal_release::seed_pg_reservations(&pg, proof, None);
    pg.refresh_metadata_command_state_digest().unwrap();
}

fn reservations(
    f: &Setup,
    command: &MetadataCommandEnvelope,
) -> (u64, Vec<crate::BucketWriteReservationRecord>) {
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap();
    let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    let primary = f.map.pg_route(bucket_pg).unwrap().primary_node_id();
    let pg = f
        .map
        .node(primary)
        .unwrap()
        .test_node()
        .get_pg(bucket_pg.get())
        .unwrap();
    (
        pg.conn.total_changes(),
        pg.durable_bucket_write_reservations(&proof.bucket).unwrap(),
    )
}

macro_rules! terminal {
    ($f:expr, $prepared:expr, $section:expr) => {{
        let prepared = $prepared;
        let command = prepared.test_command();
        seed_reservations($f, &command);
        let mut submission = prepared.into_submission();
        submission.install_embedded($section).unwrap();
        let mut publication = submission
            .into_publication()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        publication.publish_embedded($section).unwrap();
        for node in [0, 4, 2, 3, 1] {
            publication
                .apply_embedded($section, NodeId::new(node))
                .unwrap();
        }
        let cutoff = publication.test_cutoff();
        let terminal = publication
            .into_terminal()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        (terminal, command, cutoff)
    }};
}

fn assert_objects(f: &Setup, owner: &StagingOwnerRecord, command: &MetadataCommandEnvelope) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        object::assert_object(&pg, command);
        let tx = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, owner), object::expected(owner, command));
        tx.finish().unwrap();
    }
}

#[path = "payload_staging_stream_put_terminal_outcome_tests.rs"]
mod outcome;

#[test]
fn staging_stream_put_terminal_release_and_retirement_preserve_objects_and_owners() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for versioning in [
            BucketVersioningState::Disabled,
            BucketVersioningState::Suspended,
            BucketVersioningState::Enabled,
        ] {
            let f = setup_segments(count);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let snapshot = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let committed = evidence(snapshot.test_snapshot(), snapshot.encryption_subject());
                let mut input = input(snapshot.test_snapshot(), &committed);
                input.versioning = versioning;
                if versioning == BucketVersioningState::Enabled {
                    input.version_id = VersionId::from_u64(100);
                }
                let prepared = snapshot
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let (mut terminal, command, _) = terminal!(&f, prepared, section);
                // Finalization carries the original creation proof directly;
                // ReleaseStreamCreationProof is the optional abort-proof case.
                assert_eq!(terminal.work().reservation, crate::node_runtime::pg_store::payload_staging::TerminalReservationWork::ReleaseCommandProof);
                assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
                assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
                let before = observe(&f);
                assert!(terminal.retire_embedded(section).is_err());
                assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
                assert_eq!(observe(&f), before);
                let reservation_before = reservations(&f, &command);
                assert_eq!(reservation_before.1.len(), 2);
                let proof = command
                    .payload()
                    .primary_bucket_write_reservation_proof()
                    .unwrap();
                assert_eq!(
                    proof.operation_kind,
                    crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                );
                let ResourceResponsibility::Live(creation) = &owner.resources.creation else {
                    panic!("creation proof");
                };
                assert_eq!(
                    StagingBucketResource::capture(
                        proof,
                        PgId::new(topology().bucket_pg_for(&proof.bucket))
                    )
                    .identity,
                    creation.identity
                );
                assert!(reservation_before.1.iter().any(|r| proof.matches_record(r)));
                terminal.release_reservation_embedded(section).unwrap();
                assert_eq!(terminal.reservation(), Reservation::Released);
                let after = reservations(&f, &command);
                assert_eq!(after.0, reservation_before.0 + 1);
                assert_eq!(
                    after.1,
                    reservation_before
                        .1
                        .into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect::<Vec<_>>()
                );
                assert_eq!(after.1.len(), 1);
                terminal.release_reservation_embedded(section).unwrap();
                assert_eq!(reservations(&f, &command), after);
                assert_eq!(observe(&f), before);
                assert_objects(&f, &owner, &command);
                terminal.retire_embedded(section).unwrap();
                assert_eq!(terminal.retirement(), Retirement::Retired);
                assert_objects(&f, &owner, &command);
                for node in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(node))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                }
                let after = observe(&f);
                terminal
                    .test_retire(section, |_| panic!("confirmed retirement redispatched"))
                    .unwrap();
                drop(terminal);
                assert_eq!(observe(&f), after);
            });
        }
    }
}

#[test]
fn staging_stream_put_terminal_release_faults_and_lost_reply_preserve_history() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(2);
    allocation::with_confirmed(&f, "uncertain", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let (mut terminal, command, cutoff) =
            terminal!(&f, prepared!(window, section, &expected), section);
        let before = reservations(&f, &command);
        let objects = observe(&f);
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || terminal.test_interrupt_release(section)
        ))
        .is_err());
        assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
        assert_eq!(reservations(&f, &command), before);
        let proof = command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap();
        let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
        let primary = f.map.pg_route(bucket_pg).unwrap().primary_node_id();
        let node = f.map.node(primary).unwrap().test_node();
        node.get_pg(bucket_pg.get()).unwrap().conn.execute_batch("CREATE TEMP TRIGGER refuse_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'stream release fault'); END;").unwrap();
        let error = terminal.release_reservation_embedded(section).unwrap_err();
        let crate::BucketSnapshotLoadError::Metadata(error) = error else {
            panic!("{error:?}");
        };
        assert!(
            error.to_string().contains("stream release fault"),
            "{error}"
        );
        assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
        assert_eq!(reservations(&f, &command), before);
        node.get_pg(bucket_pg.get())
            .unwrap()
            .conn
            .execute_batch("DROP TRIGGER refuse_release")
            .unwrap();
        crate::clock::with_time_override(cutoff.1, || {
            assert!(terminal.release_reservation_embedded(section).is_err())
        });
        assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
        assert!(matches!(
            terminal.test_lose_release_reply(section),
            Err(crate::BucketSnapshotLoadError::Store(
                StoreError::OperationDeadlineExceeded {
                    context: "terminal reservation release reply lost"
                }
            ))
        ));
        assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
        let after = reservations(&f, &command);
        assert_eq!(after.0, before.0 + 1);
        assert_eq!(after.1.len(), 1);
        assert!(terminal.retire_embedded(section).is_err());
        assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
        terminal.release_reservation_embedded(section).unwrap();
        assert_eq!(terminal.reservation(), Reservation::Released);
        assert_eq!(reservations(&f, &command), after);
        assert_eq!(observe(&f), objects);
        assert_objects(&f, &owner, &command);
        drop(terminal);
        assert_eq!(observe(&f), objects);
        assert_eq!(reservations(&f, &command), after);
    });
}

#[test]
fn staging_stream_put_terminal_retirement_faults_and_unwind_keep_retry_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for stage in ["before-delete", "before-commit", "after-commit"] {
        for unwind in [false, true] {
            let f = setup_segments(1);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let (mut terminal, command, cutoff) =
                    terminal!(&f, prepared!(window, section, &expected), section);
                terminal.release_reservation_embedded(section).unwrap();
                let reached = std::cell::Cell::new(false);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    terminal.test_retire(section, |point| {
                        if point == stage {
                            reached.set(true);
                            assert!(!unwind, "stream retirement unwind");
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "stream retirement fault",
                            });
                        }
                        Ok(())
                    })
                }));
                assert!(reached.get());
                if unwind {
                    assert!(result.is_err());
                } else {
                    assert!(result
                        .unwrap()
                        .unwrap_err()
                        .to_string()
                        .contains("stream retirement fault"));
                }
                assert_eq!(terminal.reservation(), Reservation::Released);
                assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                assert_eq!(
                    complete_pending::observe(&pg).iter().all(Vec::is_empty),
                    stage == "after-commit"
                );
                drop(pg);
                assert_objects(&f, &owner, &command);
                let before = observe(&f);
                crate::clock::with_time_override(cutoff.1, || {
                    assert!(terminal.retire_embedded(section).is_err())
                });
                assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
                assert_eq!(observe(&f), before);
                terminal.retire_embedded(section).unwrap();
                assert_eq!(terminal.retirement(), Retirement::Retired);
                if stage == "after-commit" {
                    assert_eq!(observe(&f), before);
                }
                let after = observe(&f);
                terminal
                    .test_retire(section, |_| panic!("redispatched"))
                    .unwrap();
                drop(terminal);
                assert_eq!(observe(&f), after);
                assert_objects(&f, &owner, &command);
            });
        }
    }
}

#[test]
fn staging_stream_put_terminal_retirement_enforces_original_cutoff_at_sql_boundary() {
    let now = crate::clock::current_time_millis();
    let clock = crate::clock::test_time_override_guard(now);
    for stage in ["before-delete", "before-commit"] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let (mut terminal, command, cutoff) =
                terminal!(&f, prepared!(window, section, &expected), section);
            assert!(cutoff.1 < owner.windows.last().unwrap().cutoff_ms);
            terminal.release_reservation_embedded(section).unwrap();
            let before = {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                complete_pending::observe(&pg)
            };
            let reached = std::cell::Cell::new(false);
            let error = terminal
                .test_retire(section, |point| {
                    if point == stage {
                        reached.set(true);
                        clock.set(cutoff.1);
                    }
                    Ok(())
                })
                .unwrap_err();
            clock.set(now);
            assert!(reached.get());
            assert!(error.to_string().contains("deadline"), "{error}");
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            assert_eq!(complete_pending::observe(&pg), before);
            drop(pg);
            assert_objects(&f, &owner, &command);
            terminal.retire_embedded(section).unwrap();
            assert_eq!(terminal.retirement(), Retirement::Retired);
        });
    }
}

#[test]
fn staging_stream_put_terminal_retirement_requires_custody_even_when_slot_absent() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for absent in [false, true] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let (mut terminal, command, _) =
                terminal!(&f, prepared!(window, section, &expected), section);
            terminal.release_reservation_embedded(section).unwrap();
            if absent {
                assert!(terminal
                    .test_retire(section, |point| {
                        if point == "after-commit" {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "lost stream retirement reply",
                            });
                        }
                        Ok(())
                    })
                    .is_err());
            }
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let original = {
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                let token: String = pg.conn.query_row("SELECT owner_token FROM payload_staging_resources WHERE attempt = ?1 AND role = 0", [&owner.subject.id.attempt], |r| r.get(0)).unwrap();
                pg.conn.execute("UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE attempt = ?1 AND role = 0", [&owner.subject.id.attempt]).unwrap();
                token
            };
            let before = observe(&f);
            let error = terminal
                .test_retire(section, |_| panic!("invalid custody reached mutation"))
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("staging object publication does not bind"),
                "{error}"
            );
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            assert_eq!(observe(&f), before);
            {
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                assert_eq!(
                    complete_pending::observe(&pg).iter().all(Vec::is_empty),
                    absent
                );
                pg.conn.execute("UPDATE payload_staging_resources SET owner_token = ?1 WHERE attempt = ?2 AND role = 0", rusqlite::params![original, owner.subject.id.attempt]).unwrap();
            }
            terminal.retire_embedded(section).unwrap();
            assert_eq!(terminal.retirement(), Retirement::Retired);
            assert_objects(&f, &owner, &command);
        });
    }
}

#[test]
fn staging_stream_put_terminal_effects_reject_foreign_sections_without_mutation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let foreign = setup_segments(1);
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let (mut terminal, command, _) =
            terminal!(&f, prepared!(window, section, &expected), section);
        let admission = foreign.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                command.id().pg_id(),
                command.id().cluster_epoch(),
            )
            .unwrap();
        let foreign_section = route.lock_until(deadline()).unwrap();
        for released in [false, true] {
            if released {
                terminal.release_reservation_embedded(section).unwrap();
            }
            let before = (observe(&f), observe(&foreign), reservations(&f, &command));
            let history = (terminal.reservation(), terminal.retirement());
            assert!(terminal
                .release_reservation_embedded(&foreign_section)
                .is_err());
            assert!(terminal.retire_embedded(&foreign_section).is_err());
            assert_eq!((terminal.reservation(), terminal.retirement()), history);
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &command)),
                before
            );
        }
    });
}

#[test]
fn staging_stream_put_terminal_retirement_preserves_displaced_standard_and_multipart_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        let (old, segment) = overwrite::predecessor(multipart);
        overwrite::seed(&f, &old, &segment);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let (mut terminal, command, _) =
                terminal!(&f, prepared!(window, section, &expected), section);
            let mut displaced = old.clone();
            displaced.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
            for reference in &mut displaced.references {
                let StagingDestination::Object {
                    generation,
                    part_number,
                } = reference.destination
                else {
                    panic!("object reference");
                };
                reference.destination = StagingDestination::Reclaim {
                    generation,
                    part_number,
                };
            }
            let retained = || {
                assert_objects(&f, &owner, &command);
                for member in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(member))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    let tx = pg.command_build_snapshot().unwrap();
                    assert_eq!(append::load(&pg, &old), displaced);
                    match object::payload(&command).stale_payload.as_ref().unwrap() {
                        crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root) => {
                            assert_eq!(
                                pg.get_object_segments_reclaim(
                                    &root.bucket,
                                    &root.key,
                                    root.generation_id
                                )
                                .unwrap(),
                                Some(root.clone())
                            )
                        }
                        crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root) => {
                            assert_eq!(
                                pg.get_multipart_reclaim(
                                    &root.bucket,
                                    &root.key,
                                    root.generation_id
                                )
                                .unwrap(),
                                Some(root.clone())
                            )
                        }
                    }
                    tx.finish().unwrap();
                }
            };
            retained();
            terminal.release_reservation_embedded(section).unwrap();
            terminal.retire_embedded(section).unwrap();
            assert_eq!(terminal.retirement(), Retirement::Retired);
            retained();
            let after = observe(&f);
            drop(terminal);
            assert_eq!(observe(&f), after);
        });
    }
}
