// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only publication and handoff; no claim of physical payload readback.
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
};

#[path = "payload_staging_stream_put_terminal_retirement_tests.rs"]
mod retirement;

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

#[test]
fn staging_stream_put_terminal_publication_requires_confirmation_and_preserves_cutoff() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "uncertain", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let prepared = prepared!(window, section, &expected);
        let history = prepared.test_binding_state();
        let mut submission = prepared.into_submission();
        for uncertain in [false, true] {
            if uncertain {
                assert!(PgStore::test_with_lost_complete_install_confirmation(
                    || submission.install_embedded(section)
                )
                .is_err());
            }
            let state = submission.installation();
            let before = observe(&f);
            let failure = submission
                .into_publication()
                .err()
                .expect("unconfirmed installation");
            assert!(failure
                .error()
                .to_string()
                .contains("requires confirmed installation"));
            submission = failure.into_submission();
            assert_eq!(submission.installation(), state);
            assert_eq!(submission.test_binding_state(), history);
            assert_eq!(observe(&f), before);
        }
        submission.install_embedded(section).unwrap();
        let before = observe(&f);
        let mut publication =
            crate::clock::with_time_override(owner.windows.last().unwrap().cutoff_ms, || {
                submission
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()))
            });
        let cutoff = publication.test_cutoff();
        assert_eq!(cutoff.0, history.0);
        assert!(cutoff.1 <= owner.windows.last().unwrap().cutoff_ms);
        assert_eq!(publication.test_binding_state(), history);
        assert_eq!(publication.publication(), Published::NoAttemptObserved);
        crate::clock::with_time_override(cutoff.1, || {
            assert!(publication.publish_embedded(section).is_err());
            assert!(publication.apply_embedded(section, NodeId::new(0)).is_err());
        });
        assert_eq!(publication.publication(), Published::NoAttemptObserved);
        assert_eq!(observe(&f), before);
        drop(publication);
        retained(&f, &owner);
        assert_eq!(observe(&f), before);
    });
}

#[test]
fn staging_stream_put_terminal_publication_orders_members_and_hands_off_exact_references() {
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
                let command = prepared.test_command();
                let history = prepared.test_binding_state();
                let mut submission = prepared.into_submission();
                submission.install_embedded(section).unwrap();
                let mut publication = submission
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert!(publication.apply_embedded(section, NodeId::new(0)).is_err());
                assert_eq!(
                    publication.application(NodeId::new(0)),
                    Applied::NoAttemptObserved
                );
                publication.publish_embedded(section).unwrap();
                retained(&f, &owner); // trial apply for the marker must roll back
                for node in [4, 1, 99] {
                    assert!(publication
                        .apply_embedded(section, NodeId::new(node))
                        .is_err());
                    assert_eq!(
                        publication.application(NodeId::new(node)),
                        Applied::NoAttemptObserved
                    );
                }
                for member in [0, 4, 2, 3, 1] {
                    let before = observe(&f);
                    let failure = publication
                        .into_terminal()
                        .err()
                        .expect("not all members confirmed");
                    assert!(failure.error().to_string().contains("confirmed"));
                    publication = failure.into_publication();
                    assert_eq!(publication.test_binding_state(), history);
                    assert_eq!(observe(&f), before);
                    let node = NodeId::new(member);
                    let state = publication.apply_embedded(section, node).unwrap();
                    assert_eq!(state.applied_log_index, command.id().log_index().get());
                    assert_eq!(publication.application(node), Applied::Applied);
                    {
                        let pg = f
                            .map
                            .node(node)
                            .unwrap()
                            .test_node()
                            .get_pg(command.id().pg_id().get())
                            .unwrap();
                        object::assert_object(&pg, &command);
                        let tx = pg.command_build_snapshot().unwrap();
                        assert_eq!(
                            append::load(&pg, &owner),
                            object::expected(&owner, &command)
                        );
                        tx.finish().unwrap();
                    }
                    let before = observe(&f);
                    publication.apply_embedded(section, node).unwrap();
                    assert_eq!(observe(&f), before);
                }
                let before = observe(&f);
                let cutoff = publication.test_cutoff();
                let failure =
                    crate::clock::with_time_override(cutoff.1, || publication.into_terminal())
                        .err()
                        .expect("expired handoff");
                let publication = failure.into_publication();
                assert_eq!(publication.test_cutoff(), cutoff);
                let terminal = publication
                    .into_terminal()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(terminal.id(), command.id());
                for member in 0..5 {
                    assert_eq!(
                        terminal.application_observation(NodeId::new(member)),
                        Applied::Applied
                    );
                }
                assert_eq!(terminal.installation_observation().unwrap().installation, crate::node_runtime::pg_store::payload_staging::submission::InstallationObservation::Installed);
                assert!(terminal.work().has_reservation_release());
                assert!(marker(&f));
                drop(terminal);
                assert_eq!(observe(&f), before);
            });
        }
    }
}

#[test]
fn staging_stream_put_terminal_publication_marker_failure_and_unwind_retain_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (at, unwind) in [
        ("before-commit", false),
        ("after-commit", false),
        ("after-commit", true),
    ] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let mut submission = prepared!(window, section, &expected).into_submission();
            submission.install_embedded(section).unwrap();
            let mut publication = submission
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let cutoff = publication.test_cutoff();
            let mut reached = false;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                publication.test_publish(section, |stage| {
                    if stage == at {
                        reached = true;
                        assert!(!unwind, "lost stream PUT marker reply");
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "lost stream PUT marker reply",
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
                    .contains("lost stream PUT marker reply"));
            }
            assert_eq!(publication.publication(), Published::Unconfirmed);
            assert_eq!(marker(&f), at == "after-commit");
            assert!(publication.apply_embedded(section, NodeId::new(0)).is_err());
            let failure = publication.into_terminal().err().expect("uncertain marker");
            publication = failure.into_publication();
            crate::clock::with_time_override(cutoff.1, || {
                assert!(publication.publish_embedded(section).is_err())
            });
            assert_eq!(publication.publication(), Published::Unconfirmed);
            publication.publish_embedded(section).unwrap();
            assert_eq!(publication.publication(), Published::MarkerConfirmed);
            assert_eq!(publication.test_cutoff(), cutoff);
            crate::clock::with_time_override(cutoff.1, || {
                assert!(publication.publish_embedded(section).is_err())
            });
            assert_eq!(publication.publication(), Published::MarkerConfirmed);
            retained(&f, &owner);
            let before = observe(&f);
            drop(publication);
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_terminal_publication_apply_uncertainty_blocks_handoff_and_successors() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, at, unwind) in [
        (0, "before-commit", false),
        (0, "after-commit", false),
        (0, "after-commit", true),
        (4, "after-commit", false),
        (4, "after-commit", true),
        (1, "after-commit", false),
    ] {
        let f = setup_segments(2);
        allocation::with_confirmed(&f, "uncertain", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            let history = prepared.test_binding_state();
            let mut submission = prepared.into_submission();
            submission.install_embedded(section).unwrap();
            let mut publication = submission
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish_embedded(section).unwrap();
            for member in [0, 4, 2, 3, 1].into_iter().take_while(|n| *n != target) {
                publication
                    .apply_embedded(section, NodeId::new(member))
                    .unwrap();
            }
            let node = NodeId::new(target);
            let cutoff = publication.test_cutoff();
            let mut reached = false;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                publication.test_apply(section, node, |stage| {
                    if stage == at {
                        reached = true;
                        assert!(!unwind, "lost stream PUT apply reply");
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "lost stream PUT apply reply",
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
                    .contains("lost stream PUT apply reply"));
            }
            assert_eq!(publication.application(node), Applied::Unconfirmed);
            let failure = publication
                .into_terminal()
                .err()
                .expect("lost reply is not all-member evidence");
            publication = failure.into_publication();
            assert_eq!(publication.test_binding_state(), history);
            if target != 1 {
                let blocked = NodeId::new(if target == 0 { 4 } else { 1 });
                assert!(publication.apply_embedded(section, blocked).is_err());
                assert_eq!(publication.application(blocked), Applied::NoAttemptObserved);
            }
            {
                let pg = f
                    .map
                    .node(node)
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                let tx = pg.command_build_snapshot().unwrap();
                assert_eq!(
                    append::load(&pg, &owner),
                    if at == "after-commit" {
                        object::expected(&owner, &command)
                    } else {
                        owner.clone()
                    }
                );
                tx.finish().unwrap();
            }
            crate::clock::with_time_override(cutoff.1, || {
                assert!(publication.apply_embedded(section, node).is_err())
            });
            assert_eq!(publication.application(node), Applied::Unconfirmed);
            let before = observe(&f);
            publication.apply_embedded(section, node).unwrap();
            if at == "after-commit" {
                assert_eq!(observe(&f), before);
            }
            for member in [0, 4, 2, 3, 1] {
                publication
                    .apply_embedded(section, NodeId::new(member))
                    .unwrap();
            }
            let before = observe(&f);
            drop(
                publication
                    .into_terminal()
                    .unwrap_or_else(|e| panic!("{}", e.error())),
            );
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_terminal_publication_rejects_crossed_sections_and_damaged_indexes() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["foreign", "scope", "staging", "routes"] {
        let foreign = setup_segments(1);
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let mut submission = prepared!(window, section, &expected).into_submission();
            submission.install_embedded(section).unwrap();
            let mut publication = submission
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
                        .execute_batch("DELETE FROM metadata_command_pending_staging_protection")
                        .unwrap(),
                    "routes" => pg
                        .conn
                        .execute_batch("DELETE FROM metadata_command_pending_route_dependencies")
                        .unwrap(),
                    _ => (),
                }
            }
            let before = (observe(&f), observe(&foreign));
            let selected = if damage == "foreign" {
                &foreign_section
            } else {
                section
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
            assert_eq!(
                publication.application(NodeId::new(0)),
                Applied::NoAttemptObserved
            );
            assert!(!marker(&f));
            retained(&f, &owner);
            drop(publication);
            assert_eq!((observe(&f), observe(&foreign)), before);
        });
    }
}
