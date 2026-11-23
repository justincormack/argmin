// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only bounded driver, not live frontend or payload readback evidence.
use super::*;

#[derive(Debug)]
struct LogicalValue(u64);

#[derive(Debug)]
struct CountedValue(std::rc::Rc<std::cell::Cell<usize>>);
impl Drop for CountedValue {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn staging_stream_put_finish_reinspection_invalidates_only_unaccepted_logical_preparation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for uncertain in [false, true] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            seed_reservations(&f, &command);
            let drops = std::rc::Rc::new(std::cell::Cell::new(0));
            let value = CountedValue(drops.clone());
            let failure = if uncertain {
                PgStore::test_with_lost_complete_install_confirmation(|| {
                    prepared.finish_embedded(section, value)
                })
            } else {
                prepared.test_finish_embedded(section, value, |stage, _| {
                    assert_eq!(stage, "installation");
                    Err(StoreError::OperationDeadlineExceeded {
                        context: "before acceptance",
                    })
                })
            }
            .expect_err("install stopped");
            assert_eq!(drops.get(), 0);
            let before = (observe(&f), reservations(&f, &command));
            if uncertain {
                let failure = failure
                    .into_reinspection()
                    .err()
                    .expect("uncertain cannot reset");
                assert_eq!(drops.get(), 0);
                assert_eq!((observe(&f), reservations(&f, &command)), before);
                let outcome = failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(drops.get(), 0);
                drop(outcome);
                assert_eq!(drops.get(), 1);
            } else {
                let owner = failure
                    .into_reinspection()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(drops.get(), 1, "stale logical decision is discarded");
                let snapshot = owner
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(snapshot.existing_etag(), None);
                assert_eq!((observe(&f), reservations(&f, &command)), before);
            }
        });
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

fn applied_index(f: &Setup, member: u32) -> u64 {
    f.map
        .node(NodeId::new(member))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap()
        .metadata_command_replica_state()
        .unwrap()
        .applied_log_index
}

#[test]
fn staging_stream_put_finish_preserves_logical_value_and_exact_response() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        let f = setup_segments(count);
        allocation::with_confirmed(&f, "uncertain", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            seed_reservations(&f, &command);
            // Non-Clone logical preparation value survives the entire handoff.
            let value = Box::new(LogicalValue(37));
            let identity = std::ptr::from_ref(value.as_ref());
            let result = prepared
                .finish_embedded(section, value)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(std::ptr::from_ref(result.value.as_ref()), identity);
            assert_eq!(result.value.0, 37);
            let commit = object::payload(&command);
            assert_eq!(result.version_id, commit.object.version_id);
            assert_eq!(result.encryption, commit.object.encryption);
            assert_eq!(result.live_size, commit.object.size);
            assert_eq!(result.live_last_modified, commit.last_modified_millis);
            assert_eq!(result.live_tags, commit.object.tags);
            assert_eq!(result.stale_generation_id, None);
            assert!(!pending(&f));
            assert_objects(&f, &owner, &command);
            assert_eq!(
                reservations(&f, &command).1.len(),
                1,
                "independent bucket reservation remains"
            );
        });
    }
}

#[test]
fn staging_stream_put_finish_stops_at_first_failure_and_retries_same_phase() {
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
    ] {
        let f = setup_segments(2);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            seed_reservations(&f, &command);
            let value = Box::new(93);
            let identity = std::ptr::from_ref(value.as_ref());
            let mut failed = false;
            let failure = prepared
                .test_finish_embedded(section, value, |stage, at| {
                    assert!(!failed, "driver must stop at first failure");
                    if (stage, at) == (phase, point) {
                        failed = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "stream driver injected failure",
                        });
                    }
                    Ok(())
                })
                .expect_err("injected failure");
            assert!(failed, "{phase}/{point} hook must be reached");
            if phase == "release" {
                let source = std::error::Error::source(failure.error())
                    .unwrap()
                    .downcast_ref::<crate::BucketSnapshotLoadError>()
                    .unwrap();
                assert!(matches!(
                    source,
                    crate::BucketSnapshotLoadError::Store(StoreError::OperationDeadlineExceeded {
                        context: "stream driver injected failure"
                    })
                ));
            } else {
                assert!(
                    format!("{:?}", failure.error()).contains("stream driver injected failure"),
                    "{phase}/{point}: {:?}",
                    failure.error()
                );
            }
            assert_eq!(failure.test_phase(), retained_phase);
            let result = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(std::ptr::from_ref(result.value.as_ref()), identity);
            assert!(!pending(&f));
            assert_objects(&f, &owner, &command);
        });
    }
}

#[test]
fn staging_stream_put_finish_skips_confirmed_work_after_partial_apply() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let prepared = prepared!(window, section, &expected);
        let command = prepared.test_command();
        seed_reservations(&f, &command);
        let mut applied = 0;
        let failure = prepared
            .test_finish_embedded(section, (), |stage, point| {
                if (stage, point) == ("application", "after-commit") {
                    applied += 1;
                    if applied == 2 {
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "primary committed reply lost",
                        });
                    }
                }
                Ok(())
            })
            .expect_err("primary lost reply");
        assert_eq!(applied, 2);
        // Witness and primary are durable; trailing peers remain untouched.
        assert_eq!(applied_index(&f, 0), command.id().log_index().get());
        assert_eq!(applied_index(&f, 4), command.id().log_index().get());
        assert!(applied_index(&f, 1) < command.id().log_index().get());
        failure
            .test_retry(section, |stage, _| {
                assert_ne!(stage, "installation");
                assert_ne!(stage, "marker");
                Ok(())
            })
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_objects(&f, &owner, &command);
    });
}

#[test]
fn staging_stream_put_finish_retry_never_renews_cutoff_or_changes_domain() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let foreign = setup_segments(1);
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let prepared = prepared!(window, section, &expected);
        let command = prepared.test_command();
        seed_reservations(&f, &command);
        let failure = prepared
            .test_finish_embedded(section, Box::new(12), |stage, point| {
                if (stage, point) == ("marker", "after-commit") {
                    return Err(StoreError::OperationDeadlineExceeded {
                        context: "retain marker uncertainty",
                    });
                }
                Ok(())
            })
            .expect_err("lost marker");
        let cutoff = failure.test_publication_cutoff();
        let admission = foreign.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                command.id().pg_id(),
                command.id().cluster_epoch(),
            )
            .unwrap();
        let foreign_section = route.lock_until(deadline()).unwrap();
        let before = (observe(&f), observe(&foreign), reservations(&f, &command));
        let failure = failure
            .retry_embedded(&foreign_section)
            .expect_err("foreign domain");
        assert_eq!(failure.test_phase(), "publication");
        let failure = crate::clock::with_time_override(cutoff.1, || {
            section.require_effect().unwrap();
            failure.retry_embedded(section)
        })
        .expect_err("original cutoff");
        assert_eq!(failure.test_phase(), "publication");
        assert_eq!(failure.test_publication_cutoff(), cutoff);
        assert_eq!(
            (observe(&f), observe(&foreign), reservations(&f, &command)),
            before
        );
        let result = failure
            .retry_embedded(section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(*result.value, 12);
    });
}

#[test]
fn staging_stream_put_finish_lost_install_reply_keeps_custody_until_exact_retry() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let prepared = prepared!(window, section, &expected);
        let command = prepared.test_command();
        seed_reservations(&f, &command);
        let failure = PgStore::test_with_lost_complete_install_confirmation(|| {
            prepared.finish_embedded(section, Box::new(LogicalValue(71)))
        })
        .expect_err("successful install reply lost");
        assert_eq!(failure.test_phase(), "installation");
        assert!(pending(&f));
        assert!(!marker(&f));
        retained(&f, &owner);
        assert_eq!(reservations(&f, &command).1.len(), 2);
        let result = failure
            .retry_embedded(section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(result.value.0, 71);
        assert_objects(&f, &owner, &command);
        assert!(!pending(&f));
    });
}

#[test]
fn staging_stream_put_finish_drop_keeps_failed_phase_durable_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for stage in ["installation", "marker", "release", "retirement"] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            seed_reservations(&f, &command);
            let failure = prepared
                .test_finish_embedded(section, (), |at, _| {
                    if at == stage {
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "driver drop boundary",
                        });
                    }
                    Ok(())
                })
                .expect_err("stop at phase");
            let before = (observe(&f), reservations(&f, &command));
            drop(failure);
            assert_eq!((observe(&f), reservations(&f, &command)), before);
        });
    }
}
