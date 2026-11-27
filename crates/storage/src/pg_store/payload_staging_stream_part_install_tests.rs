// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate installation, not publication. Real reservation ownership, complete
//! slots and all side indexes; no part visibility or terminal release yet.
use super::*;
use crate::node_runtime::pg_store::StreamPartTerminalInstallationObservation as Observed;

macro_rules! scoped {
    ($f:expr, $owner:expr, $duration:expr, |$scope:ident, $section:ident, $window:ident| $body:block) => {
        scoped!(
            $f,
            $owner,
            $duration,
            |admission, $scope, $section, $window| $body
        )
    };
    ($f:expr, $owner:expr, $duration:expr, |$admission:ident, $scope:ident, $section:ident, $window:ident| $body:block) => {{
        let $admission = $f.handle.admit_current_route().unwrap();
        let route = $admission
            .active_multipart_object_route(&$owner.subject.bucket, &$owner.subject.key)
            .unwrap();
        route
            .with_stream_part_finalization_scope(&input(&$owner), |$scope| {
                allocation::with_confirmed_on_admission(
                    &$f,
                    "installed",
                    1,
                    $duration,
                    &$admission,
                    |_, $section, mut windows| {
                        let $window = windows.pop().unwrap();
                        $body
                    },
                );
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
    }};
}

macro_rules! prepared {
    ($f:expr, $owner:expr, $scope:expr, $section:expr, $window:expr) => {{
        let (_, _, expected) = allocation::inputs(&$f, multipart_target());
        $window
            .prepare_stream_part_embedded($section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()))
            .prepare_terminal_in_scope($section, &input(&$owner), None, $scope)
            .unwrap_or_else(|e| panic!("{}", e.error()))
    }};
}

fn observe(f: &Setup) -> impl PartialEq + std::fmt::Debug {
    (0..5)
        .map(|id| {
            let node = f.map.node(NodeId::new(id)).unwrap().test_node();
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        })
        .collect::<Vec<_>>()
}

#[path = "payload_staging_stream_part_contender_tests.rs"]
mod contender;
#[path = "payload_staging_stream_part_publication_tests.rs"]
mod publication;
#[path = "payload_staging_stream_part_reinspection_tests.rs"]
mod reinspection;

#[test]
fn staging_stream_part_installation_preserves_confirmed_custody_without_applying() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let mut terminal = prepared!(f, owner, scope, &section, window);
            let command = terminal.test_command();
            assert_eq!(terminal.installation(), Observed::NoAcceptanceObserved);
            terminal.install_embedded(&section).unwrap();
            assert_eq!(terminal.installation(), Observed::Installed);
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            {
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                let (bytes, crc, bucket): (Vec<u8>, i64, String) = pg.conn.query_row("SELECT command_bytes, command_checksum, scope_bucket FROM metadata_command_pending_slot", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
                ContextualCommand::decode_command(&bytes, crc as u64, &topology())
                    .unwrap()
                    .assert_command_for_test(&command);
                assert_eq!(bucket, owner.subject.bucket);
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
            let after = observe(&f);
            terminal.install_embedded(&section).unwrap();
            assert_eq!(observe(&f), after);
            node.get_pg(command.id().pg_id().get())
                .unwrap()
                .conn
                .execute_batch("DELETE FROM metadata_command_pending_staging_protection")
                .unwrap();
            let damaged = observe(&f);
            terminal.install_embedded(&section).unwrap();
            assert_eq!(terminal.installation(), Observed::Installed);
            assert_eq!(observe(&f), damaged);
            crate::clock::with_time_override(u64::MAX, || {
                assert!(terminal.install_embedded(&section).is_err());
            });
            assert_eq!(terminal.installation(), Observed::Installed);
            drop(terminal);
            assert!(
                scope.bind(&section, &input(&owner)).is_err(),
                "confirmed proof cannot be rebound to another command"
            );
            assert_eq!(observe(&f), damaged);
            for id in 0..5 {
                let node = f.map.node(NodeId::new(id)).unwrap().test_node();
                let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                assert_eq!(
                    pg.metadata_command_replica_state()
                        .unwrap()
                        .applied_log_index,
                    f.context.id().log_index().get()
                );
                assert_eq!(
                    pg.get_stream_upload(&owner.subject.id.attempt)
                        .unwrap()
                        .state,
                    crate::StreamUploadState::InProgress
                );
                assert!(matches!(
                    pg.get_multipart_part(input(&owner).upload_id, input(&owner).part_number),
                    Err(MetadataError::PartNotFound { .. })
                ));
            }
        }
    );
    let after = reservations(&f, &owner);
    assert_eq!(
        after.len(),
        before.len() + 1,
        "installed proof belongs to pending custody"
    );
    assert!(before.iter().all(|r| after.contains(r)));
}

#[test]
fn staging_stream_part_installation_revalidates_snapshot_before_effects_and_releases_rejection() {
    for fault in ["session", "upload", "cursor", "generation", "owner", "part"] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let mut terminal = prepared!(f, owner, scope, &section, window);
                let command = terminal.test_command();
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                {
                    let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                    match fault {
                        "session" => pg
                            .conn
                            .execute_batch("UPDATE stream_uploads SET created_at = created_at + 1")
                            .unwrap(),
                        "upload" => pg
                            .conn
                            .execute_batch(
                                "UPDATE multipart_uploads SET initiated_at = initiated_at + 1",
                            )
                            .unwrap(),
                        "cursor" => pg
                            .conn
                            .execute_batch(
                                "UPDATE stream_uploads SET next_segment_vid = next_segment_vid + 1",
                            )
                            .unwrap(),
                        "generation" => {
                            assert_eq!(pg.conn.execute("UPDATE object_generation_reservations SET generation_id = generation_id + 1 WHERE reservation_id = ?1 AND bucket = ?2 AND key = ?3", rusqlite::params![owner.subject.id.attempt, owner.subject.bucket, owner.subject.key]).unwrap(), 1);
                        }
                        "owner" => pg
                            .conn
                            .execute_batch("DELETE FROM payload_staging_references")
                            .unwrap(),
                        "part" => {
                            let MetadataCommandPayload::CommitStreamPart(commit) =
                                command.payload()
                            else {
                                unreachable!()
                            };
                            pg.upsert_multipart_part_segments(&commit.part, &commit.segments)
                                .unwrap();
                        }
                        _ => unreachable!(),
                    }
                }
                let changed = observe(&f);
                let error = terminal.install_embedded(&section).unwrap_err();
                assert!(
                    error.to_string().contains("retained snapshot"),
                    "{fault}: {error}"
                );
                assert_eq!(terminal.installation(), Observed::NoAcceptanceObserved);
                assert_eq!(observe(&f), changed);
                pending_install::assert_empty(&node.get_pg(command.id().pg_id().get()).unwrap());
            }
        );
        assert_eq!(
            reservations(&f, &owner),
            before,
            "{fault}: definitive rejection must release"
        );
    }
}

fn ambiguous(fault: &str) {
    for exit in ["return", "unwind", "retry"] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let mut terminal = prepared!(f, owner, scope, &section, window);
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg_id = f.context.id().pg_id().get();
                    match fault {
                        "panic" => {
                            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                PgStore::test_with_before_pending_slot_effect_hook(
                                    |_| panic!("installation interrupted"),
                                    || terminal.install_embedded(&section),
                                )
                            }))
                            .is_err());
                        }
                        "commit" => {
                            node.get_pg(pg_id).unwrap().conn.execute_batch("CREATE TEMP TABLE fail_commit (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES fail_commit(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER fail_commit_after_index AFTER INSERT ON metadata_command_pending_staging_protection BEGIN INSERT INTO fail_commit VALUES (1, 2); END;").unwrap();
                            let error = terminal.install_embedded(&section).unwrap_err();
                            assert!(
                                error
                                    .to_string()
                                    .contains("commit pending metadata command slot transaction"),
                                "{error}"
                            );
                            node.get_pg(pg_id)
                                .unwrap()
                                .conn
                                .execute_batch("DROP TRIGGER fail_commit_after_index")
                                .unwrap();
                        }
                        "reply" => {
                            let error =
                                PgStore::test_with_lost_complete_install_confirmation(|| {
                                    terminal.install_embedded(&section)
                                })
                                .unwrap_err();
                            assert!(
                                error
                                    .to_string()
                                    .contains("injected lost complete installation confirmation"),
                                "{error}"
                            );
                        }
                        _ => unreachable!(),
                    }
                    assert_eq!(terminal.installation(), Observed::Unconfirmed);
                    node.get_pg(pg_id)
                        .unwrap()
                        .conn
                        .execute_batch("UPDATE stream_uploads SET created_at = created_at + 1")
                        .unwrap();
                    assert!(terminal.install_embedded(&section).is_err());
                    assert_eq!(terminal.installation(), Observed::Unconfirmed);
                    node.get_pg(pg_id)
                        .unwrap()
                        .conn
                        .execute_batch("UPDATE stream_uploads SET created_at = created_at - 1")
                        .unwrap();
                    if exit == "retry" {
                        terminal.install_embedded(&section).unwrap();
                        assert_eq!(terminal.installation(), Observed::Installed);
                    }
                    if exit == "unwind" {
                        panic!("request unwinds with uncertain custody");
                    }
                    drop(terminal);
                    assert!(
                        scope.bind(&section, &input(&owner)).is_err(),
                        "must not reset uncertainty with another preparation"
                    );
                }
            );
        }));
        if exit == "unwind" {
            assert!(result.is_err());
        } else {
            result.unwrap();
        }
        let after = reservations(&f, &owner);
        assert_eq!(
            after.len(),
            before.len() + 1,
            "{fault}/{exit}: lost proof custody"
        );
        assert!(before.iter().all(|r| after.contains(r)));
    }
}

#[test]
fn staging_stream_part_installation_unwind_keeps_reservation_history() {
    ambiguous("panic");
}
#[test]
fn staging_stream_part_installation_commit_failure_keeps_reservation_history() {
    ambiguous("commit");
}
#[test]
fn staging_stream_part_installation_lost_reply_keeps_reservation_history() {
    ambiguous("reply");
}

#[test]
fn staging_stream_part_installation_lost_reply_requires_exact_indexes_and_scope() {
    for sql in [
        "DELETE FROM metadata_command_pending_route_dependencies",
        "DELETE FROM metadata_command_pending_staging_protection",
        "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
        "UPDATE metadata_command_pending_slot SET scope_bucket = 'crossed'",
    ] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let mut terminal = prepared!(f, owner, scope, &section, window);
                PgStore::test_with_lost_complete_install_confirmation(|| {
                    terminal.install_embedded(&section)
                })
                .unwrap_err();
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                node.get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .conn
                    .execute_batch(sql)
                    .unwrap();
                let changed = observe(&f);
                assert!(terminal.install_embedded(&section).is_err(), "{sql}");
                assert_eq!(terminal.installation(), Observed::Unconfirmed);
                assert_eq!(observe(&f), changed);
            }
        );
        assert_eq!(reservations(&f, &owner).len(), before.len() + 1);
    }
}

#[test]
fn staging_stream_part_installation_checks_shorter_window_cutoff_beside_sql_insert() {
    for monotonic in [false, true] {
        let now = crate::clock::current_time_millis();
        let clock = crate::clock::test_time_override_guard(now);
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(2),
            |scope, section, window| {
                let (_, _, expected) = allocation::inputs(&f, multipart_target());
                let snapshot = window
                    .prepare_stream_part_embedded(&section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let cutoff = snapshot.test_binding_state().0;
                let original = scope.bind(&section, &input(&owner)).unwrap().fence();
                let mut terminal = snapshot
                    .prepare_terminal_in_scope(&section, &input(&owner), None, scope)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let changed = observe(&f);
                let control = clock.control();
                let error = PgStore::test_with_before_pending_slot_effect_hook(
                    move |inside| {
                        assert!(inside);
                        if monotonic {
                            std::thread::sleep(cutoff.saturating_duration_since(Instant::now()));
                        } else {
                            control.set(now + 4_000);
                        }
                        original
                            .require_valid_for(original.cluster_epoch())
                            .unwrap();
                    },
                    || terminal.install_embedded(&section),
                )
                .unwrap_err();
                assert!(
                    matches!(
                        error,
                        E::Store(
                            crate::StoreError::OperationDeadlineExceeded { .. }
                                | crate::StoreError::RouteMapExpired { .. }
                        )
                    ),
                    "{error}"
                );
                assert_eq!(terminal.installation(), Observed::NoAcceptanceObserved);
                assert_eq!(observe(&f), changed);
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                pending_install::assert_empty(&node.get_pg(f.context.id().pg_id().get()).unwrap());
            }
        );
        assert_eq!(reservations(&f, &owner), before);
    }
}
