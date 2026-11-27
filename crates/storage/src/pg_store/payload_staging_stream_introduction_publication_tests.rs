// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fresh PUT/UploadPart introduction through original embedded members only.
//! No proof release, pending-slot retirement or physical-write handoff.
use super::*;
use crate::node_runtime::pg_store::payload_staging::submission::InstallationObservation;
use crate::node_runtime::pg_store::{
    ApplicationObservation as Applied, PublicationObservation as Published,
    StreamIntroductionInstallation as Installed,
};

macro_rules! captured {
    ($target:expr, $until:expr, |$i:ident, $section:ident, $captured:ident| $body:block) => {{
        let $i = inputs($target);
        let admission = $i.f.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                $i.f.context.id().pg_id(),
                $i.f.context.id().cluster_epoch(),
            )
            .unwrap();
        let $section = route.lock_until($until).unwrap();
        let mut $captured = $section
            .prepare_stream_introduction(&$i.request, &$i.precondition(), Some(50_000), &$i.proof)
            .unwrap();
        $body
    }};
}

fn members(
    i: &Inputs,
) -> Vec<(
    Vec<crate::node_runtime::pg_store::command_log::MetadataCheckpointTableBlock>,
    u64,
    u64,
)> {
    (0..5)
        .map(|member| {
            let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
            (
                introduction::state(&pg),
                pg.metadata_command_replica_state()
                    .unwrap()
                    .applied_log_index,
                pg.conn.total_changes(),
            )
        })
        .collect()
}

fn started(i: &Inputs) -> bool {
    installation::with_pg(i, |pg| {
        pg.conn
            .query_row(
                "SELECT publication_started FROM metadata_command_pending_slot",
                [],
                |r| r.get(0),
            )
            .unwrap()
    })
}

fn injected() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: "injected stream introduction publication failure",
    }
}

#[test]
fn staging_stream_introduction_publication_transfer_keeps_installation_and_fixed_cutoffs() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for state in ["fresh", "uncertain", "installed", "expired"] {
            let clock = crate::clock::test_time_override_guard(2_000);
            captured!(
                target.clone(),
                Instant::now() + Duration::from_secs(600),
                |i, section, captured| {
                    if state == "uncertain" {
                        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            PgStore::test_with_before_pending_slot_finish_hook(
                                |_| panic!("lost introduction installation"),
                                || captured.install(),
                            )
                        }))
                        .is_err());
                        assert_eq!(captured.installation(), Installed::Unconfirmed);
                    } else if state != "fresh" {
                        captured.install().unwrap();
                    }
                    let expected = captured.installation();
                    let id = captured.id();
                    let before = i.observe();
                    clock.set(if state == "expired" { 302_001 } else { 1_000 });
                    match captured.into_publication() {
                        Err(failure) => {
                            assert!(failure
                                .error()
                                .to_string()
                                .contains("requires confirmed installation"));
                            let captured = failure.into_introduction();
                            assert_eq!(captured.id(), id);
                            assert_eq!(captured.installation(), expected);
                            assert_ne!(expected, Installed::Installed);
                            drop(captured);
                        }
                        Ok(mut publication) => {
                            assert_eq!(expected, Installed::Installed);
                            assert_eq!(publication.id(), id);
                            assert_eq!(publication.publication(), Published::NoAttemptObserved);
                            let (_, cutoff, history) = publication.test_retained_bounds();
                            assert_eq!(cutoff.portable_wall_valid_until_ms, 302_000);
                            assert_eq!(history, InstallationObservation::Installed);
                            if state == "expired" {
                                section
                                    .staging_capture_fence()
                                    .unwrap()
                                    .require_valid_for(section.epoch())
                                    .unwrap();
                                assert!(publication.publish().is_err());
                                assert_eq!(publication.publication(), Published::NoAttemptObserved);
                            }
                            drop(publication);
                        }
                    }
                    assert_eq!(
                        i.observe(),
                        before,
                        "{state}: transfer or Drop mutated storage"
                    );
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_publication_orders_cohort_and_retains_exact_session_owner() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let clock = crate::clock::test_time_override_guard(2_000);
        captured!(
            target.clone(),
            Instant::now() + Duration::from_secs(600),
            |i, section, captured| {
                captured.install().unwrap();
                let mut publication = captured
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = publication.test_retained_bounds();
                let before = members(&i);
                assert!(publication
                    .apply(NodeId::new(0))
                    .unwrap_err()
                    .to_string()
                    .contains("marker is not confirmed"));
                assert!(publication.confirmed_members().is_err());
                assert_eq!(members(&i), before);
                publication.publish().unwrap();
                assert!(started(&i));
                assert_eq!(publication.publication(), Published::MarkerConfirmed);
                // Publication's dry-run must not persist any materialized owner/session.
                for (after, before) in members(&i).iter().zip(&before) {
                    assert_eq!(after.0, before.0);
                    assert_eq!(after.1, before.1);
                }
                let before = members(&i);
                for (node, diagnostic) in [
                    (4, "witness confirmation"),
                    (2, "primary confirmation"),
                    (99, "not in the admitted acting set"),
                ] {
                    let error = publication.apply(NodeId::new(node)).unwrap_err();
                    assert!(error.to_string().contains(diagnostic), "{error}");
                    assert_eq!(
                        publication.application(NodeId::new(node)),
                        Applied::NoAttemptObserved
                    );
                }
                assert_eq!(members(&i), before);
                // Acting set [4,2,0,3,1], witness 0: do not use acting-set order.
                for (position, node) in [0, 4, 2, 3, 1].into_iter().enumerate() {
                    assert!(publication.confirmed_members().is_err());
                    let state = publication.apply(NodeId::new(node)).unwrap();
                    assert_eq!(state.applied_log_index, publication.id().log_index().get());
                    assert_eq!(publication.application(NodeId::new(node)), Applied::Applied);
                    assert_eq!(
                        members(&i)
                            .iter()
                            .filter(|(_, index, _)| *index == state.applied_log_index)
                            .count(),
                        position + 1
                    );
                }
                let mut expected = None;
                for member in 0..5 {
                    let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
                    let pg = node.get_pg(section.pg_id().get()).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    let owner = sql::load(&pg.conn, section.pg_id(), &i.request.session_id)
                        .unwrap()
                        .unwrap();
                    let session = pg.get_stream_upload(&i.request.session_id).unwrap();
                    snapshot.finish().unwrap();
                    assert_eq!(owner.subject.id.introduction, publication.id());
                    let expected_target = match &i.upload {
                        Some(upload) => StagingTarget::UploadPart {
                            upload_id: upload.upload_id.clone(),
                            upload_generation: upload.object_generation_id,
                            part_number: match i.request.target {
                                crate::StreamUploadTarget::UploadPart { part_number, .. } => {
                                    part_number
                                }
                                _ => unreachable!(),
                            },
                        },
                        None => StagingTarget::StreamPut,
                    };
                    assert_eq!(owner.subject.target, expected_target);
                    assert_eq!(owner.subject.bucket, i.request.bucket);
                    assert_eq!(owner.subject.key, i.request.key);
                    assert_eq!(owner.lifecycle, StagingLifecycle::Active);
                    assert_eq!(owner.windows.len(), 1);
                    assert!(owner.references.is_empty());
                    assert_eq!(
                        owner.resources.finalization,
                        ResourceResponsibility::NoResource
                    );
                    let resource = StagingBucketResource::capture(
                        &i.proof,
                        PgId::new(topology().bucket_pg_for(&i.proof.bucket)),
                    );
                    assert_eq!(
                        owner.resources.creation,
                        if matches!(target, StagingTarget::StreamPut) {
                            ResourceResponsibility::Live(resource)
                        } else {
                            ResourceResponsibility::ReleaseDue(resource)
                        }
                    );
                    assert_eq!(session.session_id, i.request.session_id);
                    assert_eq!(session.target, i.request.target);
                    assert_eq!(session.encryption, i.request.encryption);
                    assert_eq!(session.state, crate::StreamUploadState::InProgress);
                    assert_eq!(session.cleanup_after, Some(50_000));
                    let generation: u64 = pg.conn.query_row("SELECT generation_id FROM object_generation_reservations WHERE reservation_id = ?1",
                    [&i.request.session_id], |r| r.get(0)).unwrap();
                    assert_eq!(generation, owner.subject.payload_generation.get());
                    let current = (owner, session);
                    if let Some(expected) = &expected {
                        assert_eq!(&current, expected);
                    } else {
                        expected = Some(current);
                    }
                }
                assert_eq!(publication.confirmed_members().unwrap(), 5);
                assert!(started(&i), "completion retired pending custody");
                assert_eq!(publication.test_retained_bounds(), bounds);
                let completed = members(&i);
                for node in [0, 4, 2, 3, 1] {
                    publication.apply(NodeId::new(node)).unwrap();
                }
                assert_eq!(members(&i), completed, "confirmed apply repeated SQL");
                clock.set(302_001);
                assert!(publication.confirmed_members().is_err());
                assert!(publication.apply(NodeId::new(0)).is_err());
                assert_eq!(publication.application(NodeId::new(0)), Applied::Applied);
                drop(publication);
                assert_eq!(members(&i), completed, "Drop performed terminal cleanup");
            }
        );
    }
}

#[test]
fn staging_stream_introduction_publication_lost_marker_and_application_confirmations_retry_exactly()
{
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let clock = crate::clock::test_time_override_guard(2_000);
        captured!(
            target,
            Instant::now() + Duration::from_secs(600),
            |i, section, captured| {
                captured.install().unwrap();
                let mut publication = captured
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = publication.test_retained_bounds();
                for point in ["before-marker", "before-commit", "after-commit", "unwind"] {
                    let before = members(&i);
                    let mut reached = false;
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        publication.test_publish(|at| {
                            if at == point || (point == "unwind" && at == "after-commit") {
                                reached = true;
                                if point == "unwind" {
                                    panic!("lost marker confirmation");
                                }
                                return Err(injected());
                            }
                            Ok(())
                        })
                    }));
                    assert!(reached);
                    if point == "unwind" {
                        assert!(result.is_err());
                    } else {
                        assert!(result.unwrap().is_err());
                    }
                    assert_eq!(publication.publication(), Published::Unconfirmed);
                    assert_eq!(started(&i), matches!(point, "after-commit" | "unwind"));
                    for (after, before) in members(&i).iter().zip(&before) {
                        assert_eq!(after.0, before.0);
                        assert_eq!(after.1, before.1);
                    }
                }
                publication.publish().unwrap();
                for (node, point) in [
                    (0, "after-commit"),
                    (4, "before-commit"),
                    (2, "unwind"),
                    (3, "none"),
                    (1, "none"),
                ] {
                    if point != "none" {
                        let before = members(&i);
                        let mut reached = false;
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            publication.test_apply(NodeId::new(node), |at| {
                                if at == point || (point == "unwind" && at == "after-commit") {
                                    reached = true;
                                    if point == "unwind" {
                                        panic!("lost application confirmation");
                                    }
                                    return Err(injected());
                                }
                                Ok(())
                            })
                        }));
                        assert!(reached);
                        if point == "unwind" {
                            assert!(result.is_err());
                        } else {
                            assert!(result.unwrap().is_err());
                        }
                        assert_eq!(
                            publication.application(NodeId::new(node)),
                            Applied::Unconfirmed
                        );
                        assert!(publication.confirmed_members().is_err());
                        let after = members(&i);
                        if point == "before-commit" {
                            assert_eq!(after[node as usize].0, before[node as usize].0);
                            assert_eq!(after[node as usize].1, 0);
                        } else {
                            assert_eq!(after[node as usize].1, publication.id().log_index().get());
                        }
                        if node == 0 {
                            assert!(publication.apply(NodeId::new(4)).is_err());
                        }
                        clock.set(302_001);
                        assert!(publication.apply(NodeId::new(node)).is_err());
                        assert_eq!(
                            publication.application(NodeId::new(node)),
                            Applied::Unconfirmed
                        );
                        assert_eq!(members(&i), after);
                        // Test-only rewind permits the same exact attempt, not renewed authority.
                        clock.set(2_000);
                    }
                    publication.apply(NodeId::new(node)).unwrap();
                    assert_eq!(publication.application(NodeId::new(node)), Applied::Applied);
                    assert_eq!(publication.test_retained_bounds(), bounds);
                }
                assert_eq!(publication.confirmed_members().unwrap(), 5);
                assert!(started(&i));
                let before = members(&i);
                drop(publication);
                assert_eq!(members(&i), before);
            }
        );
    }
}

#[test]
fn staging_stream_introduction_publication_checks_captured_cutoff_at_marker_and_apply_commit() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for apply in [false, true] {
            let clock = crate::clock::test_time_override_guard(2_000);
            let i = inputs(target.clone());
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route
                .lock_until(Instant::now() + Duration::from_secs(600))
                .unwrap();
            // Model time spent after minting the five-minute window, before
            // binding it once to Instant. This leaves three real seconds of
            // window authority, independently of the ten-minute held section.
            let mut captured = section
                .test_prepare_stream_introduction(
                    &i.request,
                    &i.precondition(),
                    Some(50_000),
                    &i.proof,
                    |point| {
                        if point == "after window capture" {
                            clock.set(299_000);
                        }
                    },
                )
                .unwrap();
            captured.install().unwrap();
            let original_fence = section.staging_capture_fence().unwrap();
            let mut publication = captured
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            if apply {
                publication.publish().unwrap();
            }
            let (until, portable, _) = publication.test_retained_bounds();
            assert_eq!(portable.portable_wall_valid_until_ms, 302_000);
            assert!(until < section.deadline());
            let before = members(&i);
            let mut reached = false;
            let hook = |at| {
                if at == "before-commit" {
                    reached = true;
                    std::thread::sleep(until.saturating_duration_since(Instant::now()));
                    section.require_effect().unwrap();
                    original_fence.require_valid_for(section.epoch()).unwrap();
                }
                Ok(())
            };
            let error = if apply {
                publication.test_apply(NodeId::new(0), hook).unwrap_err()
            } else {
                publication.test_publish(hook).unwrap_err()
            };
            assert!(reached, "{error}");
            assert!(
                error.to_string().contains("deadline") || error.to_string().contains("expired"),
                "{error}"
            );
            for (after, before) in members(&i).iter().zip(&before) {
                assert_eq!(after.0, before.0);
                assert_eq!(after.1, before.1);
            }
            assert_eq!(started(&i), apply);
            if apply {
                assert_eq!(
                    publication.application(NodeId::new(0)),
                    Applied::Unconfirmed
                );
            } else {
                assert_eq!(publication.publication(), Published::Unconfirmed);
            }
            let after = members(&i);
            assert!(publication.publish().is_err());
            assert!(publication.apply(NodeId::new(0)).is_err());
            assert_eq!(members(&i), after);
        }
    }
}
