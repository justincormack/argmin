// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate installation only: session/owner custody remains durable and no
//! object publication, shard write/deletion or reservation release is performed.
use super::*;
use crate::node_runtime::pg_store::StreamPutTerminalInstallationObservation as Observed;

macro_rules! prepared {
    ($window:expr, $section:expr, $expected:expr) => {{
        let snapshot = $window
            .prepare_stream_put_embedded($section, $expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let committed = evidence(snapshot.test_snapshot(), snapshot.encryption_subject());
        let input = input(snapshot.test_snapshot(), &committed);
        snapshot
            .prepare_terminal_embedded($section, &input, &committed)
            .unwrap_or_else(|e| panic!("{}", e.error()))
    }};
}

fn observe(f: &Setup) -> impl PartialEq + std::fmt::Debug {
    (0..5)
        .map(|member| {
            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        })
        .collect::<Vec<_>>()
}

#[path = "payload_staging_stream_put_terminal_publication_tests.rs"]
mod publication;

#[path = "payload_staging_stream_put_reinspection_tests.rs"]
mod reinspection;

#[path = "payload_staging_stream_put_contender_tests.rs"]
pub(super) mod contender;

fn retained(f: &Setup, owner: &StagingOwnerRecord) {
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, owner), *owner);
        assert_eq!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            )
            .unwrap(),
            owner.subject.payload_generation
        );
        assert_eq!(
            pg.get_stream_upload(&owner.subject.id.attempt)
                .unwrap()
                .next_segment_vid,
            owner.windows.last().unwrap().start
        );
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            f.context.id().log_index().get()
        );
        snapshot.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_terminal_installation_keeps_exact_command_and_confirmed_history() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        let f = setup_segments(count);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            let bounds = prepared.test_binding_state();
            let mut submission = prepared.into_submission();
            assert_eq!(submission.id(), command.id());
            assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
            submission.install_embedded(section).unwrap();
            assert_eq!(submission.installation(), Observed::Installed);
            assert_eq!(submission.test_binding_state(), bounds);
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            {
                let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                let (bytes, crc, scope): (Vec<u8>, i64, String) = pg.conn.query_row("SELECT command_bytes, command_checksum, scope_bucket FROM metadata_command_pending_slot", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
                ContextualCommand::decode_command(&bytes, crc as u64, &topology())
                    .unwrap()
                    .assert_command_for_test(&command);
                assert_eq!(scope, owner.subject.bucket);
                assert_eq!(
                    pg.pending_metadata_command_route_references(4)
                        .unwrap()
                        .unwrap()
                        .id,
                    command.id()
                );
                assert!(pg
                    .pending_staging_protection(&topology())
                    .unwrap()
                    .unwrap()
                    .window
                    .is_none());
            }
            let before = observe(&f);
            submission.install_embedded(section).unwrap();
            assert_eq!(observe(&f), before);
            node.get_pg(owner.subject.object_pg.get())
                .unwrap()
                .conn
                .execute_batch("DELETE FROM metadata_command_pending_staging_protection")
                .unwrap();
            let damaged = observe(&f);
            submission.install_embedded(section).unwrap();
            assert_eq!(submission.installation(), Observed::Installed);
            assert_eq!(observe(&f), damaged);
            crate::clock::with_time_override(owner.maximum_cutoff_ms, || {
                assert!(submission.install_embedded(section).is_err())
            });
            assert_eq!(submission.installation(), Observed::Installed);
            drop(submission);
            assert_eq!(observe(&f), damaged);
            retained(&f, &owner);
        });
    }
}

#[test]
fn staging_stream_put_terminal_installation_revalidates_retained_state_before_mutation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for fault in [
        "session",
        "cursor",
        "generation",
        "owner",
        "snapshot",
        "sequence",
    ] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let command = prepared.test_command();
            let bounds = prepared.test_binding_state();
            let mut submission = prepared.into_submission();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            {
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                match fault {
                    "session" => pg.conn.execute_batch("UPDATE stream_uploads SET created_at = created_at + 1").unwrap(),
                    "cursor" => pg.conn.execute_batch("UPDATE stream_uploads SET next_segment_vid = next_segment_vid + 1").unwrap(),
                    "generation" => pg.conn.execute_batch("UPDATE object_generation_reservations SET generation_id = generation_id + 1").unwrap(),
                    "owner" => pg.conn.execute_batch("DELETE FROM payload_staging_references").unwrap(),
                    "sequence" => pg.conn.execute_batch("UPDATE object_write_counters SET next_write_sequence = next_write_sequence + 1").unwrap(),
                    "snapshot" => {
                        let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else { unreachable!() };
                        pg.put_object_with_segments(&commit.object, &commit.segments).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
            let before = observe(&f);
            let error = submission.install_embedded(section).unwrap_err();
            assert!(
                error.to_string().contains(if fault == "sequence" {
                    "position/sequence"
                } else {
                    "retained snapshot"
                }),
                "{fault}: {error}"
            );
            assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
            assert_eq!(submission.test_binding_state(), bounds);
            assert_eq!(observe(&f), before);
            pending_install::assert_empty(&node.get_pg(command.id().pg_id().get()).unwrap());
            drop(submission);
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_terminal_installation_uncertainty_survives_commit_failure_and_unwind() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for unwind in [false, true] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "uncertain", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let bounds = prepared.test_binding_state();
            let mut submission = prepared.into_submission();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            if unwind {
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    PgStore::test_with_before_pending_slot_effect_hook(
                        |inside| {
                            assert!(inside);
                            panic!("interrupted stream PUT terminal installation");
                        },
                        || submission.install_embedded(section),
                    )
                }))
                .is_err());
            } else {
                node.get_pg(owner.subject.object_pg.get()).unwrap().conn.execute_batch("CREATE TEMP TABLE fail_commit (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES fail_commit(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER fail_commit_after_index AFTER INSERT ON metadata_command_pending_staging_protection BEGIN INSERT INTO fail_commit VALUES (1, 2); END;").unwrap();
                let error = submission.install_embedded(section).unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("commit pending metadata command slot transaction"),
                    "{error}"
                );
                node.get_pg(owner.subject.object_pg.get())
                    .unwrap()
                    .conn
                    .execute_batch("DROP TRIGGER fail_commit_after_index")
                    .unwrap();
            }
            assert_eq!(submission.installation(), Observed::Unconfirmed);
            {
                let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                pg.require_usable_connection().unwrap();
                pending_install::assert_empty(&pg);
            }
            // A later definitive SQL rejection must not reset prior ambiguity.
            node.get_pg(owner.subject.object_pg.get()).unwrap().conn.execute_batch("UPDATE object_write_counters SET next_write_sequence = next_write_sequence + 1").unwrap();
            let rejected = submission.install_embedded(section).unwrap_err();
            assert!(
                rejected.to_string().contains("position/sequence"),
                "{rejected}"
            );
            assert_eq!(submission.installation(), Observed::Unconfirmed);
            node.get_pg(owner.subject.object_pg.get()).unwrap().conn.execute_batch("UPDATE object_write_counters SET next_write_sequence = next_write_sequence - 1").unwrap();
            crate::clock::with_time_override(owner.maximum_cutoff_ms, || {
                assert!(submission.install_embedded(section).is_err())
            });
            assert_eq!(submission.installation(), Observed::Unconfirmed);
            assert_eq!(submission.test_binding_state(), bounds);
            submission.install_embedded(section).unwrap();
            assert_eq!(submission.installation(), Observed::Installed);
            let before = observe(&f);
            drop(submission);
            assert_eq!(observe(&f), before);
            retained(&f, &owner);
        });
    }
}

#[test]
fn staging_stream_put_terminal_installation_lost_confirmation_requires_exact_indexes_and_scope() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in [
        None,
        Some("DELETE FROM metadata_command_pending_route_dependencies"),
        Some("DELETE FROM metadata_command_pending_staging_protection"),
        Some("UPDATE metadata_command_pending_slot SET scope_bucket = NULL"),
        Some("UPDATE metadata_command_pending_slot SET scope_bucket = 'crossed'"),
    ] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let mut submission = prepared!(window, section, &expected).into_submission();
            let error = PgStore::test_with_lost_complete_install_confirmation(|| {
                submission.install_embedded(section)
            })
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("injected lost complete installation confirmation"),
                "{error}"
            );
            assert_eq!(submission.installation(), Observed::Unconfirmed);
            if let Some(sql) = damage {
                f.map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(owner.subject.object_pg.get())
                    .unwrap()
                    .conn
                    .execute_batch(sql)
                    .unwrap();
            }
            let before = observe(&f);
            let result = submission.install_embedded(section);
            if damage.is_some() {
                assert!(result.is_err(), "{damage:?}");
                assert_eq!(submission.installation(), Observed::Unconfirmed);
            } else {
                result.unwrap();
                assert_eq!(submission.installation(), Observed::Installed);
            }
            assert_eq!(observe(&f), before);
            drop(submission);
            assert_eq!(observe(&f), before);
            retained(&f, &owner);
        });
    }
}

#[test]
fn staging_stream_put_terminal_installation_checks_original_deadline_at_sql_boundary() {
    for monotonic in [false, true] {
        let now = crate::clock::current_time_millis();
        let clock = crate::clock::test_time_override_guard(now);
        let f = setup_segments(1);
        allocation::with_confirmed_duration(
            &f,
            "installed",
            1,
            Duration::from_secs(2),
            |section, mut windows| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let prepared = prepared!(windows.pop().unwrap(), section, &expected);
                let bounds = prepared.test_binding_state();
                assert!(owner.maximum_cutoff_ms > now + 4_000);
                let mut submission = prepared.into_submission();
                let control = clock.control();
                let before = observe(&f);
                let error = PgStore::test_with_before_pending_slot_effect_hook(
                    move |inside| {
                        assert!(inside);
                        if monotonic {
                            std::thread::sleep(bounds.0.saturating_duration_since(Instant::now()));
                        } else {
                            control.set(now + 4_000);
                        }
                    },
                    || submission.install_embedded(section),
                )
                .unwrap_err();
                assert!(
                    matches!(
                        error,
                        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                            crate::StoreError::OperationDeadlineExceeded { .. }
                        ) | crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                            crate::StoreError::RouteMapExpired { .. }
                        )
                    ),
                    "{error}"
                );
                assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                assert_eq!(submission.test_binding_state(), bounds);
                assert_eq!(observe(&f), before);
                pending_install::assert_empty(
                    &f.map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(owner.subject.object_pg.get())
                        .unwrap(),
                );
                drop(submission);
                assert_eq!(observe(&f), before);
                retained(&f, &owner);
            },
        );
    }
}

#[test]
fn staging_stream_put_terminal_installation_rejects_foreign_section_without_history_change() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    let foreign = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let mut submission = prepared!(window, section, &expected).into_submission();
        let admission = foreign.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                submission.id().pg_id(),
                submission.id().cluster_epoch(),
            )
            .unwrap();
        let foreign_section = route.lock_until(deadline()).unwrap();
        for installed in [false, true] {
            if installed {
                submission.install_embedded(section).unwrap();
            }
            let original = submission.installation();
            let before = [observe(&f), observe(&foreign)];
            assert!(submission.install_embedded(&foreign_section).is_err());
            assert_eq!(submission.installation(), original);
            assert_eq!([observe(&f), observe(&foreign)], before);
        }
        retained(&f, &owner);
    });
}
