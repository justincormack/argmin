// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bounded request-owned terminal progression; no live frontend selection.
use super::*;

macro_rules! logical_preparation {
    ($f:expr, $owner:expr, $scope:expr, $section:expr, $window:expr) => {{
        let (_, _, expected) = allocation::inputs(&$f, multipart_target());
        let snapshot = $window
            .prepare_stream_part_embedded($section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let mut input = input(&$owner);
        input.total_size = snapshot.logical().staged_size;
        input.payload_crc64 = snapshot.logical().staged_payload_crc64;
        snapshot
            .prepare_terminal_in_scope($section, &input, None, $scope)
            .unwrap_or_else(|e| panic!("{}", e.error()))
    }};
}

#[derive(Debug)]
struct LogicalValue(u64);

#[derive(Debug)]
struct CountedValue(std::rc::Rc<std::cell::Cell<usize>>);
impl Drop for CountedValue {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

fn pending(f: &Setup) -> bool {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap();
    pg.conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM metadata_command_pending_slot)",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn applied(f: &Setup, node: u32) -> u64 {
    f.map
        .node(NodeId::new(node))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .metadata_command_replica_state()
        .unwrap()
        .applied_log_index
}

#[test]
fn staging_stream_part_finish_preserves_exact_result_and_nonclone_logical_value() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        let (f, owner) = setup_count(count);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let (retained, _, _) = allocation::inputs(&f, multipart_target());
                let held = reservations(&f, &owner);
                let prepared = logical_preparation!(f, owner, scope, &section, window);
                let command = prepared.test_command();
                let value = Box::new(LogicalValue(37));
                let identity = std::ptr::from_ref(value.as_ref());
                let result = prepared
                    .finish_embedded(&section, value)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(std::ptr::from_ref(result.value.as_ref()), identity);
                assert_eq!(result.value.0, 37);
                assert_eq!(result.last_modified, timestamp(&command));
                assert_parts(&f, &retained, &command);
                assert!(!pending(&f));
                let proof = command
                    .payload()
                    .primary_bucket_write_reservation_proof()
                    .unwrap();
                assert_eq!(
                    reservations(&f, &owner),
                    held.into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect::<Vec<_>>()
                );
                assert!(scope.bind(&section, &input(&owner)).is_err());
            }
        );
    }
}

#[test]
fn staging_stream_part_finish_replacement_preserves_displaced_owner_and_storage_timestamp() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let (f, old, prior, manifest) = stream_part_terminal::replacement_setup();
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (retained, _, _) = allocation::inputs(&f, multipart_target());
            let prepared = logical_preparation!(f, owner, scope, &section, window);
            let command = prepared.test_command();
            let MetadataCommandPayload::CommitStreamPart(commit) = command.payload() else {
                unreachable!()
            };
            assert_eq!(commit.existing_part.as_ref(), Some(&prior));
            assert_eq!(commit.displaced_segments, vec![manifest]);
            assert_eq!(commit.part.generation, prior.generation + 1);
            assert_eq!(commit.part.last_modified, now);
            let result = prepared
                .finish_embedded(&section, ())
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(result.last_modified, now);
            assert_parts(&f, &retained, &command);
            assert!(!pending(&f));
            let mut retired = old.clone();
            retired.lifecycle =
                StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            retired.references.clear();
            for member in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(old.subject.object_pg.get())
                    .unwrap();
                let tx = pg.command_build_snapshot().unwrap();
                assert_eq!(append::load(&pg, &old), retired);
                tx.finish().unwrap();
            }
        }
    );
}

#[test]
fn staging_stream_part_finish_stops_at_first_failure_and_retries_same_phase() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (phase, point, retained_phase) in [
        ("installation", "before", "installation"),
        ("marker", "before-commit", "publication"),
        ("marker", "after-commit", "publication"),
        ("application", "before-commit", "publication"),
        ("application", "after-commit", "publication"),
        ("release", "before", "terminal"),
        ("retirement", "before-delete", "terminal"),
        ("retirement", "after-commit", "terminal"),
        ("result", "before", "terminal"),
    ] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let (retained, _, _) = allocation::inputs(&f, multipart_target());
                let prepared = prepared!(f, owner, scope, &section, window);
                let command = prepared.test_command();
                let value = Box::new(LogicalValue(93));
                let identity = std::ptr::from_ref(value.as_ref());
                let mut reached = false;
                let failure = prepared
                    .test_finish_embedded(&section, value, |stage, at| {
                        assert!(!reached, "must stop at the first failure");
                        if (stage, at) == (phase, point) {
                            reached = true;
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "injected part finish failure",
                            });
                        }
                        Ok(())
                    })
                    .expect_err("injected failure");
                assert!(reached, "{phase}/{point}");
                assert_eq!(failure.test_phase(), retained_phase);
                let expected = match phase {
                    "marker" | "application" => "publication",
                    _ => phase,
                };
                assert!(
                    failure
                        .error()
                        .to_string()
                        .starts_with(&format!("stream UploadPart {expected}:")),
                    "{}",
                    failure.error()
                );
                if phase == "release" {
                    let source = std::error::Error::source(failure.error())
                        .unwrap()
                        .downcast_ref::<crate::BucketSnapshotLoadError>()
                        .unwrap();
                    assert!(matches!(
                        source,
                        crate::BucketSnapshotLoadError::Store(
                            StoreError::OperationDeadlineExceeded {
                                context: "injected part finish failure"
                            }
                        )
                    ));
                } else {
                    assert!(
                        format!("{:?}", failure.error()).contains("injected part finish failure"),
                        "{phase}/{point}: {:?}",
                        failure.error()
                    );
                }
                let result = failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(std::ptr::from_ref(result.value.as_ref()), identity);
                assert_eq!(result.last_modified, timestamp(&command));
                assert_parts(&f, &retained, &command);
                assert!(!pending(&f));
            }
        );
    }
}

#[test]
fn staging_stream_part_finish_skips_confirmed_work_after_partial_apply() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let prepared = prepared!(f, owner, scope, &section, window);
            let command = prepared.test_command();
            let mut applied_count = 0;
            let failure = prepared
                .test_finish_embedded(&section, (), |stage, point| {
                    if (stage, point) == ("application", "after-commit") {
                        applied_count += 1;
                        if applied_count == 2 {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "part primary reply lost",
                            });
                        }
                    }
                    Ok(())
                })
                .expect_err("primary reply lost");
            assert_eq!(applied_count, 2);
            assert_eq!(applied(&f, 0), command.id().log_index().get());
            assert_eq!(applied(&f, 4), command.id().log_index().get());
            assert!(applied(&f, 1) < command.id().log_index().get());
            let cutoff = failure.test_publication_cutoff();
            let state = observe(&f);
            let failure =
                crate::clock::with_time_override(cutoff.1, || failure.retry_embedded(&section))
                    .expect_err("expired retry");
            assert_eq!(failure.test_phase(), "publication");
            assert_eq!(failure.test_publication_cutoff(), cutoff);
            assert_eq!(observe(&f), state);
            failure
                .test_retry(&section, |stage, _| {
                    assert_ne!(stage, "installation");
                    assert_ne!(stage, "marker");
                    Ok(())
                })
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(!pending(&f));
        }
    );
}

#[test]
fn staging_stream_part_finish_lost_install_confirmation_preserves_custody_on_retry_or_drop() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for retry in [false, true] {
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        let drops = std::rc::Rc::new(std::cell::Cell::new(0));
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let prepared = prepared!(f, owner, scope, &section, window);
                let failure = PgStore::test_with_lost_complete_install_confirmation(|| {
                    prepared.finish_embedded(&section, CountedValue(drops.clone()))
                })
                .expect_err("lost installation reply");
                assert_eq!(failure.test_phase(), "installation");
                assert!(failure
                    .error()
                    .to_string()
                    .starts_with("stream UploadPart installation:"));
                assert!(pending(&f));
                assert!(!marker(&f));
                assert_eq!(drops.get(), 0);
                if retry {
                    let result = failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(drops.get(), 0);
                    drop(result);
                    assert!(!pending(&f));
                } else {
                    let state = observe(&f);
                    drop(failure);
                    assert_eq!(observe(&f), state);
                }
                assert!(scope.bind(&section, &input(&owner)).is_err());
            }
        );
        assert_eq!(drops.get(), 1);
        assert_eq!(
            reservations(&f, &owner).len(),
            before.len() + usize::from(!retry)
        );
    }
}

#[test]
fn staging_stream_part_finish_terminal_expiry_reports_next_unconfirmed_stage() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for selected in ["release", "retirement", "result"] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let prepared = prepared!(f, owner, scope, &section, window);
                let mut reached = false;
                let failure = prepared
                    .test_finish_embedded(&section, (), |stage, _| {
                        if stage == selected {
                            reached = true;
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "stop before terminal stage",
                            });
                        }
                        Ok(())
                    })
                    .expect_err("terminal stage stop");
                assert!(reached);
                let state = (observe(&f), reservations(&f, &owner));
                let failure =
                    crate::clock::with_time_override(u64::MAX, || failure.retry_embedded(&section))
                        .expect_err("expired terminal stage");
                assert_eq!(failure.test_phase(), "terminal");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .starts_with(&format!("stream UploadPart {selected}:")),
                    "{}",
                    failure.error()
                );
                assert_eq!((observe(&f), reservations(&f, &owner)), state);
                failure
                    .test_retry(&section, |stage, _| {
                        assert!(!["installation", "marker", "application"].contains(&stage));
                        if selected != "release" {
                            assert_ne!(stage, "release");
                        }
                        if selected == "result" {
                            assert_ne!(stage, "retirement");
                        }
                        Ok(())
                    })
                    .unwrap_or_else(|e| panic!("{}", e.error()));
            }
        );
    }
}

#[test]
fn staging_stream_part_finish_unwind_drops_logical_value_once_without_releasing_uncertain_proof() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (phase, point, retained) in [
        ("installation", "before", false),
        ("marker", "after-commit", true),
        ("application", "after-commit", true),
        ("release", "before", true),
        ("retirement", "after-commit", false),
    ] {
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        let drops = std::rc::Rc::new(std::cell::Cell::new(0));
        let mut reached = false;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let prepared = prepared!(f, owner, scope, &section, window);
                    let _ = prepared.test_finish_embedded(
                        &section,
                        CountedValue(drops.clone()),
                        |stage, at| {
                            if (stage, at) == (phase, point) {
                                reached = true;
                                panic!("injected part finish unwind");
                            }
                            Ok(())
                        },
                    );
                }
            );
        }));
        assert!(reached);
        assert!(result.is_err());
        assert_eq!(drops.get(), 1);
        assert_eq!(
            reservations(&f, &owner).len(),
            before.len() + usize::from(retained)
        );
        for reservation in before {
            assert!(reservations(&f, &owner).contains(&reservation));
        }
    }
}

#[test]
fn staging_stream_part_finish_foreign_section_rejects_before_install_and_keeps_value() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (foreign, _) = setup();
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let prepared = prepared!(f, owner, scope, &section, window);
            let id = prepared.id();
            let admission = foreign.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                .unwrap();
            let foreign_section = route.lock_until(deadline()).unwrap();
            let state = (observe(&f), observe(&foreign));
            let drops = std::rc::Rc::new(std::cell::Cell::new(0));
            let failure = prepared
                .finish_embedded(&foreign_section, CountedValue(drops.clone()))
                .expect_err("foreign section");
            assert_eq!(failure.test_phase(), "installation");
            assert_eq!((observe(&f), observe(&foreign)), state);
            assert_eq!(drops.get(), 0);
            let result = failure
                .retry_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drops.get(), 0);
            drop(result);
            assert_eq!(drops.get(), 1);
        }
    );
}
