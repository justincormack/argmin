// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real creation reservations, owning request installation, and closed terminal
//! handoff. Metadata-only fixtures: no physical writer is authorized here.
use super::*;
use crate::node_runtime::pg_store::{
    StreamIntroductionInstallation as Installed, TerminalReservationObservation as Released,
    TerminalSlotRetirementObservation as Retired,
};
use crate::MetadataError;

#[path = "payload_staging_stream_introduction_contender_tests.rs"]
mod contender;
#[path = "payload_staging_stream_introduction_decision_tests.rs"]
mod decision;
#[path = "payload_staging_stream_introduction_finish_tests.rs"]
mod finish;
#[path = "payload_staging_stream_introduction_window_tests.rs"]
mod window;

fn seed(i: &Inputs) {
    for member in 0..5 {
        let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node
            .get_pg(topology().bucket_pg_for(&i.proof.bucket))
            .unwrap();
        terminal_release::seed_pg_reservations(&pg, &i.proof, None);
    }
}
fn reservations(i: &Inputs) -> Vec<crate::BucketWriteReservationRecord> {
    i.f.map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(topology().bucket_pg_for(&i.request.bucket))
        .unwrap()
        .durable_bucket_write_reservations(&i.request.bucket)
        .unwrap()
}
fn with_scope<T>(
    i: &Inputs,
    admission: &crate::StorageClusterRouteAdmission,
    action: impl FnOnce(&mut crate::cluster::StreamIntroductionScope<'_>) -> Result<T, String>,
) -> Result<Result<T, String>, crate::BucketSnapshotLoadError> {
    match i.request.target {
        crate::StreamUploadTarget::PutObject => admission
            .active_put_object_route(&i.request.bucket, &i.request.key)
            .unwrap()
            .with_stream_introduction_scope(&i.request, action),
        crate::StreamUploadTarget::UploadPart { .. } => admission
            .active_multipart_object_route(&i.request.bucket, &i.request.key)
            .unwrap()
            .with_stream_introduction_scope(&i.request, action),
    }
}

#[test]
fn staging_stream_introduction_request_scope_releases_only_definitively_unaccepted_proofs() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for exit in [
            "unprepared",
            "prepared",
            "error",
            "unwind",
            "rejected",
            "uncertain",
            "installed",
        ] {
            let _clock =
                crate::clock::test_time_override_guard(crate::clock::current_time_millis());
            let i = inputs(target.clone());
            seed(&i);
            let before = reservations(&i);
            let admission = i.f.handle.admit_current_route().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_scope(&i, &admission, |scope| {
                    let held = reservations(&i);
                    assert_eq!(held.len(), before.len() + 1);
                    if exit == "unprepared" {
                        return Ok(());
                    }
                    let route = admission
                        .embedded_publication_route(
                            NodeId::new(4),
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let mut captured = section
                        .prepare_request_stream_introduction(scope, &i.precondition(), Some(50_000))
                        .unwrap();
                    let id = captured.id();
                    if exit == "unwind" {
                        panic!("request leaves before installation");
                    }
                    if exit == "uncertain" {
                        PgStore::test_with_before_pending_slot_finish_hook(
                            |_| panic!("lost installation outcome"),
                            || captured.install(),
                        )
                        .unwrap();
                    } else if exit == "rejected" {
                        installation::with_pg(&i, |pg| {
                            pg.conn.execute_batch("CREATE TEMP TRIGGER reject_stream_intro BEFORE INSERT ON metadata_command_pending_slot BEGIN SELECT RAISE(ABORT, 'reject stream introduction'); END;").unwrap()
                        });
                        assert!(captured
                            .install()
                            .unwrap_err()
                            .to_string()
                            .contains("reject stream introduction"));
                        assert_eq!(captured.installation(), Installed::NoAcceptanceObserved);
                        let failure = captured.into_publication().err().expect("unaccepted");
                        assert!(failure
                            .error()
                            .to_string()
                            .contains("confirmed installation"));
                        captured = failure.into_introduction();
                        assert_eq!(captured.id(), id);
                    } else if exit == "installed" {
                        captured.install().unwrap();
                        assert_eq!(captured.installation(), Installed::Installed);
                    }
                    drop(captured);
                    assert!(
                        section
                            .prepare_request_stream_introduction(scope, &i.precondition(), None)
                            .is_err(),
                        "scope minted duplicate custody"
                    );
                    assert_eq!(reservations(&i), held);
                    if exit == "error" {
                        Err("request rejected".into())
                    } else {
                        Ok(())
                    }
                })
            }));
            if matches!(exit, "unwind" | "uncertain") {
                assert!(result.is_err());
            } else if exit == "error" {
                assert_eq!(result.unwrap().unwrap(), Err("request rejected".into()));
            } else {
                result.unwrap().unwrap().unwrap();
            }
            let after = reservations(&i);
            if matches!(exit, "uncertain" | "installed") {
                assert_eq!(
                    after.len(),
                    before.len() + 1,
                    "{exit}: released command-owned proof"
                );
                assert!(before.iter().all(|record| after.contains(record)));
            } else {
                assert_eq!(after, before, "{exit}: leaked or crossed release");
            }
        }
    }
}

#[test]
fn staging_stream_introduction_request_rejects_foreign_admission_before_claiming_proof() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = inputs(target);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        let other = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = other
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let state = i.observe();
            let error = section
                .inspect_request_stream_introduction_contender(scope)
                .err()
                .expect("foreign contender admission");
            assert!(
                error
                    .to_string()
                    .contains("original admitted primary section"),
                "{error}"
            );
            assert_eq!(i.observe(), state);
            let error = section
                .prepare_request_stream_introduction(scope, &i.precondition(), None)
                .err()
                .expect("foreign admission");
            assert!(
                error
                    .to_string()
                    .contains("original admitted primary section"),
                "{error}"
            );
            assert_eq!(i.observe(), state);
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(reservations(&i), before);
    }
}

#[test]
fn staging_stream_introduction_request_rejects_crossed_subject_before_reserving() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = inputs(target);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        for field in ["bucket", "key", "target"] {
            let mut crossed = i.request.clone();
            match field {
                "bucket" => crossed.bucket = crate::tests::bucket_name("crossed-creation-bucket"),
                "key" => crossed.key = crate::tests::object_key("crossed-creation-key"),
                _ => {
                    crossed.target = match i.request.target {
                        crate::StreamUploadTarget::PutObject => {
                            crate::StreamUploadTarget::UploadPart {
                                upload_id: crate::tests::multipart_upload_id("crossed-upload"),
                                part_number: 1,
                            }
                        }
                        crate::StreamUploadTarget::UploadPart { .. } => {
                            crate::StreamUploadTarget::PutObject
                        }
                    }
                }
            }
            let action =
                |_: &mut crate::cluster::StreamIntroductionScope<'_>| -> Result<(), String> {
                    panic!("crossed scope reached callback")
                };
            let result = match i.request.target {
                crate::StreamUploadTarget::PutObject => admission
                    .active_put_object_route(&i.request.bucket, &i.request.key)
                    .unwrap()
                    .with_stream_introduction_scope(&crossed, action),
                crate::StreamUploadTarget::UploadPart { .. } => admission
                    .active_multipart_object_route(&i.request.bucket, &i.request.key)
                    .unwrap()
                    .with_stream_introduction_scope(&crossed, action),
            };
            let error = result.unwrap_err();
            assert!(
                matches!(
                    error,
                    crate::BucketSnapshotLoadError::Store(
                        StoreError::RouteCapabilitySubjectMismatch {
                            operation: "PUT stream creation scope target"
                                | "UploadPart stream creation scope target"
                        }
                    )
                ),
                "{error:?}"
            );
            assert_eq!(reservations(&i), before);
        }
    }
}

#[test]
fn staging_stream_introduction_request_reports_release_failure_before_request_error() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = inputs(target);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        let error = with_scope(&i, &admission, |_| {
            let node = i.f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(topology().bucket_pg_for(&i.request.bucket)).unwrap();
            pg.conn.execute_batch("CREATE TEMP TRIGGER fail_creation_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'injected creation release failure'); END;").unwrap();
            Err::<(), _>("original request error".into())
        }).unwrap_err();
        let crate::BucketSnapshotLoadError::Metadata(MetadataError::Db { context, source }) = error
        else {
            panic!("unexpected release error: {error:?}");
        };
        assert_eq!(
            context,
            "release metadata command durable bucket write reservation"
        );
        assert!(source
            .to_string()
            .contains("injected creation release failure"));
        let after = reservations(&i);
        assert_eq!(after.len(), before.len() + 1);
        assert!(before.iter().all(|record| after.contains(record)));
    }
}

#[test]
fn staging_stream_introduction_terminal_preserves_put_proof_and_releases_only_part_creation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = inputs(target);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let held = reservations(&i);
            let proof = BucketWriteReservationProof::from(
                held.iter().find(|r| !before.contains(r)).unwrap(),
            );
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let mut captured = section
                .prepare_request_stream_introduction(scope, &i.precondition(), Some(50_000))
                .unwrap();
            captured.install().unwrap();
            let id = captured.id();
            let mut publication = captured
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish().unwrap();
            for member in [0, 4, 2, 3, 1] {
                let failure = publication.into_terminal().err().expect("missing member");
                assert!(failure.error().to_string().contains("confirmed"));
                publication = failure.into_publication();
                publication.apply(NodeId::new(member)).unwrap();
            }
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.id(), id);
            let is_part = matches!(
                i.request.target,
                crate::StreamUploadTarget::UploadPart { .. }
            );
            assert_eq!(
                terminal.release(),
                if is_part {
                    Released::NoAttemptObserved
                } else {
                    Released::NotRequired
                }
            );
            if is_part {
                assert!(
                    terminal.retire().is_err(),
                    "retired before creation release"
                );
                assert!(matches!(
                    terminal.test_lose_release_reply(),
                    Err(crate::BucketSnapshotLoadError::Store(
                        StoreError::OperationDeadlineExceeded {
                            context: "terminal reservation release reply lost"
                        }
                    ))
                ));
                assert_eq!(terminal.release(), Released::Unconfirmed);
                assert_eq!(reservations(&i), before);
                assert!(terminal.retire().is_err());
            }
            terminal.release_creation_proof().unwrap();
            assert_eq!(
                terminal.release(),
                if is_part {
                    Released::Released
                } else {
                    Released::NotRequired
                }
            );
            assert_eq!(
                reservations(&i),
                if is_part {
                    before.clone()
                } else {
                    held.clone()
                }
            );
            terminal.release_creation_proof().unwrap();
            let mut reached = false;
            let error = terminal
                .test_retire(|at| {
                    if at == "after-commit" {
                        reached = true;
                        return Err(StoreError::RouteCapabilitySubjectMismatch {
                            operation: "lost stream retirement reply",
                        });
                    }
                    Ok(())
                })
                .unwrap_err();
            assert!(reached, "{error}");
            assert_eq!(terminal.retirement(), Retired::Unconfirmed);
            terminal.retire().unwrap();
            assert_eq!(terminal.retirement(), Retired::Retired);
            let retired = i.observe();
            terminal.retire().unwrap();
            assert_eq!(i.observe(), retired);
            // Slot retirement must retain the live session, initial window and
            // exact creation obligation on every original replica.
            for member in 0..5 {
                let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
                let pg = node.get_pg(section.pg_id().get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                let owner = sql::load(&pg.conn, section.pg_id(), &i.request.session_id)
                    .unwrap()
                    .unwrap();
                let session = pg.get_stream_upload(&i.request.session_id).unwrap();
                snapshot.finish().unwrap();
                assert_eq!(owner.subject.id.introduction, id);
                assert_eq!(owner.windows.len(), 1);
                assert_eq!(owner.lifecycle, StagingLifecycle::Active);
                let resource = StagingBucketResource::capture(
                    &proof,
                    PgId::new(topology().bucket_pg_for(&proof.bucket)),
                );
                assert_eq!(
                    owner.resources.creation,
                    if is_part {
                        ResourceResponsibility::ReleaseDue(resource)
                    } else {
                        ResourceResponsibility::Live(resource)
                    }
                );
                assert_eq!(
                    owner.resources.finalization,
                    ResourceResponsibility::NoResource
                );
                assert_eq!(
                    session.bucket_write_reservation,
                    if is_part { None } else { Some(proof.clone()) }
                );
            }
            clock.set(u64::MAX);
            assert!(terminal.retire().is_err());
            assert_eq!(terminal.retirement(), Retired::Retired);
            drop(terminal);
            assert_eq!(i.observe(), retired, "Drop changed retained custody");
            Ok(())
        })
        .unwrap()
        .unwrap();
        let after = reservations(&i);
        if matches!(i.request.target, crate::StreamUploadTarget::PutObject) {
            assert_eq!(after.len(), before.len() + 1);
        } else {
            assert_eq!(after, before);
        }
    }
}
