// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete pending-slot installation only: no apply, frontend proof release or
//! physical effects. Both targets retain exact command custody across failures.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionInstallation as Observed;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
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

pub(super) fn with_pg<T>(i: &Inputs, action: impl FnOnce(&PgStore) -> T) -> T {
    let node = i.f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
    action(&pg)
}

#[test]
fn staging_stream_introduction_installation_is_exact_and_confirmation_never_regresses() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let clock = crate::clock::test_time_override_guard(2_000);
        captured!(target, deadline(), |i, section, captured| {
            let original = captured.id();
            let before = with_pg(&i, |pg| {
                (
                    introduction::state(pg),
                    pg.metadata_command_replica_state().unwrap(),
                )
            });
            assert_eq!(captured.installation(), Observed::NoAcceptanceObserved);
            captured.install().unwrap();
            assert_eq!(captured.installation(), Observed::Installed);
            assert_eq!(captured.id(), original);
            with_pg(&i, |pg| {
                assert!(pg
                    .pending_staging_protection(&topology())
                    .unwrap()
                    .unwrap()
                    .window
                    .is_some());
                assert_eq!(
                    pg.pending_metadata_command_route_references(4)
                        .unwrap()
                        .unwrap()
                        .id,
                    original
                );
                assert_eq!(
                    pg.conn
                        .query_row(
                            "SELECT scope_bucket FROM metadata_command_pending_slot",
                            [],
                            |row| row.get::<_, String>(0)
                        )
                        .unwrap(),
                    i.request.bucket.as_str()
                );
                assert_eq!(
                    (
                        introduction::state(pg),
                        pg.metadata_command_replica_state().unwrap()
                    ),
                    before,
                    "installation must not apply the session or retained owner"
                );
            });
            let installed = i.observe();
            captured.install().unwrap();
            assert_eq!(i.observe(), installed, "confirmed retry wrote SQL");
            with_pg(&i, |pg| {
                pg.conn
                    .execute(
                        "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
                        [],
                    )
                    .unwrap();
            });
            let damaged = i.observe();
            captured.install().unwrap();
            assert_eq!(captured.installation(), Observed::Installed);
            assert_eq!(
                i.observe(),
                damaged,
                "historical confirmation repaired corruption"
            );
            clock.set(u64::MAX);
            assert!(captured.install().is_err());
            assert_eq!(captured.installation(), Observed::Installed);
            drop(captured);
            assert_eq!(i.observe(), damaged, "Drop performed cleanup");
        });
    }
}

#[test]
fn staging_stream_introduction_installation_uncertainty_survives_rejection_and_exact_retry() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for unwind in [false, true] {
            let _clock = crate::clock::test_time_override_guard(2_000);
            captured!(target.clone(), deadline(), |i, section, captured| {
                let original = captured.id();
                let before = with_pg(&i, |pg| {
                    (introduction::state(pg), complete_pending::observe(pg))
                });
                let pending = Arc::new(Mutex::new(None));
                let saved = Arc::clone(&pending);
                if !unwind {
                    with_pg(&i, |pg| {
                        pg.conn.execute_batch("CREATE TEMP TABLE deferred_failure (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES deferred_failure(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER fail_pending AFTER INSERT ON metadata_command_pending_staging_protection BEGIN INSERT INTO deferred_failure VALUES (1, 2); END;").unwrap();
                    });
                }
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    PgStore::test_with_before_pending_slot_finish_hook(
                        move |pg| {
                            *saved.lock().unwrap() = Some(complete_pending::observe(pg));
                            assert!(!unwind, "interrupted stream introduction installation");
                        },
                        || captured.install(),
                    )
                }));
                if unwind {
                    assert!(result.is_err());
                } else {
                    let error = result.unwrap().unwrap_err();
                    assert!(
                        error
                            .to_string()
                            .contains("commit pending metadata command slot transaction"),
                        "{error}"
                    );
                }
                assert!(
                    pending.lock().unwrap().is_some(),
                    "did not reach side-index writes"
                );
                assert_eq!(captured.installation(), Observed::Unconfirmed);
                with_pg(&i, |pg| {
                    assert!(pg.conn.is_autocommit());
                    assert_eq!(
                        (introduction::state(pg), complete_pending::observe(pg)),
                        before
                    );
                    pg.conn.execute_batch("DROP TRIGGER IF EXISTS fail_pending; CREATE TEMP TRIGGER fail_pending BEFORE INSERT ON metadata_command_pending_slot BEGIN SELECT RAISE(ABORT, 'definitive later rejection'); END;").unwrap();
                });
                let before_rejection = i.observe();
                assert!(captured
                    .install()
                    .unwrap_err()
                    .to_string()
                    .contains("definitive later rejection"));
                assert_eq!(captured.installation(), Observed::Unconfirmed);
                assert_eq!(i.observe(), before_rejection);
                with_pg(&i, |pg| {
                    pg.conn.execute_batch("DROP TRIGGER fail_pending").unwrap();
                });
                captured.install().unwrap();
                assert_eq!(captured.installation(), Observed::Installed);
                assert_eq!(captured.id(), original);
                with_pg(&i, |pg| {
                    assert_eq!(
                        complete_pending::observe(pg),
                        *pending.lock().unwrap().as_ref().unwrap(),
                        "retry changed the complete command or indexes"
                    );
                    assert_eq!(introduction::state(pg), before.0);
                });
                let installed = i.observe();
                drop(captured);
                assert_eq!(i.observe(), installed);
            });
        }
    }
}

#[test]
fn staging_stream_introduction_installation_original_bounds_reach_sqlite_effect() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for work_deadline in [false, true] {
            let clock = crate::clock::test_time_override_guard(2_000);
            // The macro evaluates its deadline after constructing the fixture.
            // Fixture creation is not part of the admitted operation being tested.
            captured!(
                target.clone(),
                Instant::now() + Duration::from_secs(if work_deadline { 3 } else { 600 }),
                |i, section, captured| {
                    let until = section.deadline();
                    let original_fence = section.staging_capture_fence().unwrap();
                    let epoch = section.epoch();
                    let before = i.observe();
                    let reached = Arc::new(AtomicBool::new(false));
                    let hit = Arc::clone(&reached);
                    let control = clock.control();
                    let error = PgStore::test_with_before_pending_slot_effect_hook(
                        move |in_transaction| {
                            assert!(in_transaction);
                            hit.store(true, Ordering::SeqCst);
                            if work_deadline {
                                // Freeze both override clocks; only the retained Instant
                                // deadline expires, not the portable effect fence.
                                std::thread::sleep(until.saturating_duration_since(Instant::now()));
                            } else {
                                // Five-minute stream window expires before the original
                                // ten-minute section fence. Pin the narrower authority.
                                control.set(302_001);
                            }
                            original_fence.require_valid_for(epoch).unwrap();
                        },
                        || captured.install(),
                    )
                    .unwrap_err();
                    assert!(reached.load(Ordering::SeqCst), "{error}");
                    assert_eq!(captured.installation(), Observed::NoAcceptanceObserved);
                    assert_eq!(
                        i.observe(),
                        before,
                        "expired installation advanced slot or sidecars"
                    );
                    assert!(captured.install().is_err(), "retry renewed authority");
                    assert_eq!(captured.installation(), Observed::NoAcceptanceObserved);
                    assert_eq!(i.observe(), before);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_installation_rejects_foreign_section_without_history_change() {
    let _clock = crate::clock::test_time_override_guard(2_000);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        captured!(target.clone(), deadline(), |i, section, captured| {
            let foreign = inputs(target);
            let admission = foreign.f.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(NodeId::new(4), section.pg_id(), section.epoch())
                .unwrap();
            let foreign_section = route.lock_until(deadline()).unwrap();
            for installed in [false, true] {
                if installed {
                    captured.install().unwrap();
                }
                let before = i.observe();
                let foreign_before = foreign.observe();
                let history = captured.installation();
                let error = foreign_section
                    .install_stream_introduction(&mut captured)
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("stream introduction original section"),
                    "{error}"
                );
                assert_eq!(captured.installation(), history);
                assert_eq!(i.observe(), before);
                assert_eq!(foreign.observe(), foreign_before);
            }
        });
    }
}
