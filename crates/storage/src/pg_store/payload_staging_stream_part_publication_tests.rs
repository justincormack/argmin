// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only terminal custody with a real scoped finalization reservation.
//! No physical-readback or live-request activation claim.
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
    TerminalReservationObservation as Reservation, TerminalSlotRetirementObservation as Retirement,
};

#[path = "payload_staging_stream_part_outcome_tests.rs"]
mod outcome;

fn marker(f: &Setup) -> bool {
    f.map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .conn
        .query_row(
            "SELECT publication_started FROM metadata_command_pending_slot",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn durable(f: &Setup) -> impl PartialEq + std::fmt::Debug {
    (0..5)
        .map(|member| {
            let pg = f
                .map
                .node(NodeId::new(member))
                .unwrap()
                .test_node()
                .get_pg(f.context.id().pg_id().get())
                .unwrap();
            complete_node_startup::snapshot(&pg)
        })
        .collect::<Vec<_>>()
}

pub(super) fn assert_parts(
    f: &Setup,
    owner: &StagingOwnerRecord,
    command: &crate::metadata_command::MetadataCommandEnvelope,
) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        part::assert_part(&pg, command);
        let tx = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, owner),
            part::expected_publication(owner, command)
        );
        tx.finish().unwrap();
    }
}

#[test]
fn staging_stream_part_publication_requires_confirmed_installation_and_keeps_cutoff() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let mut prepared = prepared!(f, owner, scope, &section, window);
            for uncertain in [false, true] {
                if uncertain {
                    assert!(PgStore::test_with_lost_complete_install_confirmation(
                        || prepared.install_embedded(&section)
                    )
                    .is_err());
                }
                let installation = prepared.installation();
                let state = observe(&f);
                let failure = prepared
                    .into_publication()
                    .err()
                    .expect("installation not confirmed");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("requires confirmed installation"));
                prepared = failure.into_terminal();
                assert_eq!(prepared.installation(), installation);
                assert_eq!(observe(&f), state);
            }
            prepared.install_embedded(&section).unwrap();
            let state = observe(&f);
            let mut publication =
                crate::clock::with_time_override(u64::MAX, || prepared.into_publication())
                    .unwrap_or_else(|e| panic!("{}", e.error()));
            let cutoff = publication.test_cutoff();
            crate::clock::with_time_override(cutoff.1, || {
                assert!(publication.publish_embedded(&section).is_err());
                assert!(publication
                    .apply_embedded(&section, NodeId::new(0))
                    .is_err());
            });
            assert_eq!(publication.publication(), Published::NoAttemptObserved);
            assert_eq!(observe(&f), state);
            drop(publication);
            assert!(scope.bind(&section, &input(&owner)).is_err());
        }
    );
    assert_eq!(reservations(&f, &owner).len(), before.len() + 1);
}

#[test]
fn staging_stream_part_publication_orders_all_members_before_release_and_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (retained, _, _) = allocation::inputs(&f, multipart_target());
            let mut prepared = prepared!(f, owner, scope, &section, window);
            let command = prepared.test_command();
            prepared.install_embedded(&section).unwrap();
            let mut publication = prepared
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(publication
                .apply_embedded(&section, NodeId::new(0))
                .is_err());
            publication.publish_embedded(&section).unwrap();
            assert!(marker(&f));
            // Marker revalidation trial-applies and rolls back; total_changes
            // counts those rolled-back writes. Durable state must be identical.
            let after_marker = durable(&f);
            publication.publish_embedded(&section).unwrap();
            assert_eq!(durable(&f), after_marker);
            for node in [4, 1, 99] {
                assert!(publication
                    .apply_embedded(&section, NodeId::new(node))
                    .is_err());
                assert_eq!(
                    publication.application(NodeId::new(node)),
                    Applied::NoAttemptObserved
                );
            }
            for member in [0, 4, 2, 3, 1] {
                let state = observe(&f);
                let failure = publication
                    .into_terminal()
                    .err()
                    .expect("incomplete cohort");
                assert!(failure.error().to_string().contains("confirmed"));
                publication = failure.into_publication();
                assert_eq!(observe(&f), state);
                publication
                    .apply_embedded(&section, NodeId::new(member))
                    .unwrap();
                assert_eq!(
                    publication.application(NodeId::new(member)),
                    Applied::Applied
                );
                let state = observe(&f);
                publication
                    .apply_embedded(&section, NodeId::new(member))
                    .unwrap();
                assert_eq!(observe(&f), state);
                assert_eq!(reservations(&f, &owner).len(), before.len() + 1);
            }
            assert_parts(&f, &retained, &command);
            let before_handoff = observe(&f);
            let failure = publication
                .into_remote_terminal()
                .err()
                .expect("embedded origin");
            assert!(failure
                .error()
                .to_string()
                .contains("requires remote preparation"));
            publication = failure.into_publication();
            assert_eq!(observe(&f), before_handoff);
            let cutoff = publication.test_cutoff();
            let failure =
                crate::clock::with_time_override(cutoff.1, || publication.into_terminal())
                    .err()
                    .expect("expired handoff");
            publication = failure.into_publication();
            assert_eq!(publication.test_cutoff(), cutoff);
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.id(), command.id());
            for node in 0..5 {
                assert_eq!(terminal.application(NodeId::new(node)), Applied::Applied);
            }
            assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
            assert!(terminal.retire_embedded(&section).is_err());
            assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(terminal.reservation(), Reservation::Released);
            assert_eq!(reservations(&f, &owner), before);
            terminal.retire_embedded(&section).unwrap();
            assert_eq!(terminal.retirement(), Retirement::Retired);
            assert_parts(&f, &retained, &command);
            for member in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            }
            let state = observe(&f);
            terminal.release_reservation_embedded(&section).unwrap();
            terminal
                .test_retire(&section, |_| panic!("confirmed retirement redispatched"))
                .unwrap();
            drop(terminal);
            assert_eq!(observe(&f), state);
            assert!(scope.bind(&section, &input(&owner)).is_err());
        }
    );
    assert_eq!(reservations(&f, &owner), before);
}

#[test]
fn staging_stream_part_publication_marker_uncertainty_retains_request_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (at, unwind) in [
        ("before-commit", false),
        ("after-commit", false),
        ("after-commit", true),
    ] {
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let mut prepared = prepared!(f, owner, scope, &section, window);
                prepared.install_embedded(&section).unwrap();
                let mut publication = prepared
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut reached = false;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    publication.test_publish(&section, |stage| {
                        if stage == at {
                            reached = true;
                            assert!(!unwind, "injected UploadPart marker unwind");
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "lost UploadPart marker reply",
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
                        .contains("lost UploadPart marker reply"));
                }
                assert_eq!(publication.publication(), Published::Unconfirmed);
                assert_eq!(marker(&f), at == "after-commit");
                assert!(publication
                    .apply_embedded(&section, NodeId::new(0))
                    .is_err());
                let failure = publication.into_terminal().err().expect("uncertain marker");
                publication = failure.into_publication();
                let cutoff = publication.test_cutoff();
                crate::clock::with_time_override(cutoff.1, || {
                    assert!(publication.publish_embedded(&section).is_err())
                });
                assert_eq!(publication.publication(), Published::Unconfirmed);
                publication.publish_embedded(&section).unwrap();
                assert_eq!(publication.publication(), Published::MarkerConfirmed);
                assert_eq!(publication.test_cutoff(), cutoff);
                let state = observe(&f);
                drop(publication);
                assert_eq!(observe(&f), state);
            }
        );
        assert_eq!(reservations(&f, &owner).len(), before.len() + 1);
    }
}

#[test]
fn staging_stream_part_publication_apply_uncertainty_blocks_successor_and_handoff() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, at, unwind) in [
        (0, "before-commit", false),
        (0, "after-commit", false),
        (0, "after-commit", true),
        (4, "after-commit", false),
        (4, "after-commit", true),
        (1, "after-commit", false),
    ] {
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let (retained, _, _) = allocation::inputs(&f, multipart_target());
                let mut prepared = prepared!(f, owner, scope, &section, window);
                let command = prepared.test_command();
                prepared.install_embedded(&section).unwrap();
                let mut publication = prepared
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                publication.publish_embedded(&section).unwrap();
                for member in [0, 4, 2, 3, 1].into_iter().take_while(|n| *n != target) {
                    publication
                        .apply_embedded(&section, NodeId::new(member))
                        .unwrap();
                }
                let mut reached = false;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    publication.test_apply(&section, NodeId::new(target), |stage| {
                        if stage == at {
                            reached = true;
                            assert!(!unwind, "injected UploadPart apply unwind");
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "lost UploadPart apply reply",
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
                        .contains("lost UploadPart apply reply"));
                }
                assert_eq!(
                    publication.application(NodeId::new(target)),
                    Applied::Unconfirmed
                );
                let failure = publication.into_terminal().err().expect("lost apply reply");
                publication = failure.into_publication();
                if target != 1 {
                    assert!(publication
                        .apply_embedded(&section, NodeId::new(if target == 0 { 4 } else { 1 }))
                        .is_err());
                }
                let cutoff = publication.test_cutoff();
                crate::clock::with_time_override(cutoff.1, || {
                    assert!(publication
                        .apply_embedded(&section, NodeId::new(target))
                        .is_err())
                });
                assert_eq!(
                    publication.application(NodeId::new(target)),
                    Applied::Unconfirmed
                );
                let state = observe(&f);
                publication
                    .apply_embedded(&section, NodeId::new(target))
                    .unwrap();
                if at == "after-commit" {
                    assert_eq!(observe(&f), state);
                }
                for member in [0, 4, 2, 3, 1] {
                    publication
                        .apply_embedded(&section, NodeId::new(member))
                        .unwrap();
                }
                assert_parts(&f, &retained, &command);
                let state = observe(&f);
                drop(
                    publication
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error())),
                );
                assert_eq!(observe(&f), state);
            }
        );
        assert_eq!(reservations(&f, &owner).len(), before.len() + 1);
    }
}

#[test]
fn staging_stream_part_publication_rejects_crossed_section_and_damaged_indexes() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["foreign", "scope", "staging", "routes"] {
        let (foreign, _) = setup();
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let mut prepared = prepared!(f, owner, scope, &section, window);
                prepared.install_embedded(&section).unwrap();
                let mut publication = prepared
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let admission = foreign.handle.admit_current_route().unwrap();
                let route = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        publication.id().pg_id(),
                        publication.id().cluster_epoch(),
                    )
                    .unwrap();
                let foreign_section = route.lock_until(deadline()).unwrap();
                {
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(publication.id().pg_id().get())
                        .unwrap();
                    match damage {
                        "scope" => pg
                            .conn
                            .execute_batch(
                                "UPDATE metadata_command_pending_slot SET scope_bucket = 'crossed'",
                            )
                            .unwrap(),
                        "staging" => pg
                            .conn
                            .execute_batch(
                                "DELETE FROM metadata_command_pending_staging_protection",
                            )
                            .unwrap(),
                        "routes" => pg
                            .conn
                            .execute_batch(
                                "DELETE FROM metadata_command_pending_route_dependencies",
                            )
                            .unwrap(),
                        _ => (),
                    }
                }
                let state = (observe(&f), observe(&foreign));
                let selected = if damage == "foreign" {
                    &foreign_section
                } else {
                    &section
                };
                assert!(publication.publish_embedded(selected).is_err());
                assert_eq!(
                    publication.publication(),
                    if damage == "foreign" {
                        Published::NoAttemptObserved
                    } else {
                        Published::Unconfirmed
                    }
                );
                assert!(publication
                    .apply_embedded(selected, NodeId::new(0))
                    .is_err());
                assert!(!marker(&f));
                drop(publication);
                assert_eq!((observe(&f), observe(&foreign)), state);
            }
        );
    }
}

#[test]
fn staging_stream_part_terminal_release_and_retirement_lost_replies_retain_history() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (retained, _, _) = allocation::inputs(&f, multipart_target());
            let mut prepared = prepared!(f, owner, scope, &section, window);
            let command = prepared.test_command();
            prepared.install_embedded(&section).unwrap();
            let mut publication = prepared
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish_embedded(&section).unwrap();
            for member in [0, 4, 2, 3, 1] {
                publication
                    .apply_embedded(&section, NodeId::new(member))
                    .unwrap();
            }
            let cutoff = publication.test_cutoff();
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let held = reservations(&f, &owner);
            node.get_pg(topology().bucket_pg_for(&owner.subject.bucket)).unwrap().conn.execute_batch(
                "CREATE TEMP TRIGGER fail_part_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'injected part release failure'); END;"
            ).unwrap();
            let error = terminal.release_reservation_embedded(&section).unwrap_err();
            let crate::BucketSnapshotLoadError::Metadata(MetadataError::Db { context, source }) =
                error
            else {
                panic!("expected database release failure, got {error:?}");
            };
            assert_eq!(
                context,
                "release metadata command durable bucket write reservation"
            );
            assert!(
                source.to_string().contains("injected part release failure"),
                "{source}"
            );
            assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
            assert_eq!(reservations(&f, &owner), held);
            node.get_pg(topology().bucket_pg_for(&owner.subject.bucket))
                .unwrap()
                .conn
                .execute_batch("DROP TRIGGER fail_part_release")
                .unwrap();
            assert!(terminal.test_lose_release_reply(&section).is_err());
            assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
            assert_eq!(reservations(&f, &owner), before);
            assert!(terminal.retire_embedded(&section).is_err());
            crate::clock::with_time_override(cutoff.1, || {
                assert!(terminal.release_reservation_embedded(&section).is_err())
            });
            assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(terminal.reservation(), Reservation::Released);
            let mut reached_before = false;
            assert!(terminal
                .test_retire(&section, |stage| {
                    if stage == "before-commit" {
                        reached_before = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "injected part retirement rejection",
                        });
                    }
                    Ok(())
                })
                .is_err());
            assert!(reached_before);
            // Rolled-back writes count as SQLite total_changes; exact durable
            // slot presence, not that diagnostic counter, establishes rollback.
            assert!(marker(&f));
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            let mut reached = false;
            let error = terminal
                .test_retire(&section, |stage| {
                    if stage == "after-commit" {
                        reached = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "lost UploadPart retirement reply",
                        });
                    }
                    Ok(())
                })
                .unwrap_err();
            assert!(reached);
            assert!(error
                .to_string()
                .contains("lost UploadPart retirement reply"));
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            crate::clock::with_time_override(cutoff.1, || {
                assert!(terminal.retire_embedded(&section).is_err())
            });
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            terminal.retire_embedded(&section).unwrap();
            assert_eq!(terminal.retirement(), Retirement::Retired);
            assert_parts(&f, &retained, &command);
        }
    );
    assert_eq!(reservations(&f, &owner), before);
}

#[test]
fn staging_stream_part_publication_empty_and_multisegment_keep_exact_owners() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        let (f, owner) = setup_count(count);
        let mut before = reservations(&f, &owner);
        if count == 0 {
            // Confirming the still-pending creation releases its proof, not the
            // separately acquired finalization proof or the canary reservation.
            let creation = proof(&owner.subject, owner.subject.creation_operation());
            before.retain(|record| !creation.matches_record(record));
        }
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let (retained, _, expected) = allocation::inputs(&f, multipart_target());
                let snapshot = window
                    .prepare_stream_part_embedded(&section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut selected = input(&owner);
                selected.total_size = snapshot.logical().staged_size;
                selected.payload_crc64 = snapshot.logical().staged_payload_crc64;
                let mut prepared = snapshot
                    .prepare_terminal_in_scope(&section, &selected, None, scope)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let command = prepared.test_command();
                let MetadataCommandPayload::CommitStreamPart(part) = command.payload() else {
                    unreachable!()
                };
                assert_eq!(part.segments.len(), count);
                assert_eq!(part.part.size, count as u64 * 4);
                prepared.install_embedded(&section).unwrap();
                let mut publication = prepared
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                publication.publish_embedded(&section).unwrap();
                for member in [0, 4, 2, 3, 1] {
                    publication
                        .apply_embedded(&section, NodeId::new(member))
                        .unwrap();
                }
                let mut terminal = publication
                    .into_terminal()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                terminal.release_reservation_embedded(&section).unwrap();
                terminal.retire_embedded(&section).unwrap();
                assert_parts(&f, &retained, &command);
            }
        );
        assert_eq!(reservations(&f, &owner), before);
    }
}
