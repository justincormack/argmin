// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn injected() -> StoreError {
    StoreError::OperationDeadlineExceeded {
        context: "injected remote part installation failure",
    }
}

#[test]
fn staging_remote_part_installation_keeps_history_and_atomically_replaces_exact_source() {
    for count in [0, 2] {
        for (case, at) in [
            ("healthy", "never"),
            ("rollback", "before-effect"),
            ("rollback", "after-slot"),
            ("rollback", "before-commit"),
            ("commit", "before-commit"),
            ("lost", "after-commit"),
            ("panic", "after-slot"),
            ("expiry-effect", "never"),
            ("expiry-commit", "never"),
            ("confirmed", "never"),
            ("damaged-replay", "after-commit"),
        ] {
            let dir = test_util::tempdir();
            let (map, handle, source, cleanup, ()) =
                abandonment_preparation::setup_with_seed(&dir, count, |_, _| ());
            let f =
                fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, false), (0, false)]);
            let server = &f.remote(NodeId::new(4)).unwrap().server;
            let node = f.node(NodeId::new(4));
            let encoded = f.context.encode_command().unwrap();
            let expected_cleanup = cleanup.encode_command().unwrap();
            let (before, state, log, prefix) = {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                pg.test_record_complete_command_abandoned(4, &encoded)
                    .unwrap();
                (
                    snapshot(&pg),
                    introduction::state(&pg),
                    complete_maintenance::log_state(&pg),
                    pg.metadata_command_replica_state().unwrap(),
                )
            };
            let mut seen = false;
            let mut damaged = None;
            let mut committed = None;
            server.test_remote_part_installation(
                (f.context.id(), encoded.checksum_crc64(), encoded.bytes()),
                case,
                |pg, phase| {
                    if phase == at {
                        seen = true;
                        if case == "commit" {
                            pg.fail_next_metadata_txn_commit
                                .store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        if case == "panic" {
                            panic!("injected installation unwind");
                        }
                        return Err(injected());
                    }
                    if phase == "after-attempt" {
                        assert!(pg.conn.is_autocommit());
                        pg.require_usable_connection().unwrap();
                        let accepted =
                            matches!(case, "healthy" | "confirmed" | "lost" | "damaged-replay");
                        assert_eq!(snapshot(pg) != before, accepted, "{count}/{case}/{at}");
                        if accepted {
                            let bytes: Vec<u8> = pg
                                .conn
                                .query_row(
                                    "SELECT command_bytes FROM metadata_command_pending_slot",
                                    [],
                                    |row| row.get(0),
                                )
                                .unwrap();
                            assert_eq!(bytes, expected_cleanup.bytes());
                            let pending = pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .unwrap();
                            assert_eq!(pending.id, cleanup.id());
                            assert!(!pending.publication_started);
                            committed = Some((snapshot(pg), pg.conn.total_changes()));
                        }
                        if matches!(case, "confirmed" | "damaged-replay") {
                            pg.conn
                                .execute_batch(
                                    "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
                                )
                                .unwrap();
                            damaged = Some((snapshot(pg), pg.conn.total_changes()));
                        }
                    }
                    if phase == "finished" {
                        assert_eq!(
                            introduction::state(pg),
                            state,
                            "no resource release/owner transition"
                        );
                        assert_eq!(complete_maintenance::log_state(pg), log);
                        assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
                        if let Some(damaged) = &damaged {
                            assert_eq!(
                                &(snapshot(pg), pg.conn.total_changes()),
                                damaged,
                                "retry must not repair damaged indexes"
                            );
                        } else if case.starts_with("expiry-") {
                            assert_eq!(snapshot(pg), before);
                        } else {
                            let bytes: Vec<u8> = pg
                                .conn
                                .query_row(
                                    "SELECT command_bytes FROM metadata_command_pending_slot",
                                    [],
                                    |row| row.get(0),
                                )
                                .unwrap();
                            assert_eq!(bytes, expected_cleanup.bytes());
                            let pending = pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .unwrap();
                            assert_eq!(pending.id, cleanup.id());
                            if let Some(committed) = &committed {
                                assert_eq!(
                                    &(snapshot(pg), pg.conn.total_changes()),
                                    committed,
                                    "exact retry must not rewrite protection"
                                );
                            }
                        }
                    }
                    Ok(())
                },
            );
            assert_eq!(seen, at != "never", "{case}/{at}");
        }
    }
}

#[test]
fn staging_remote_part_installation_rederives_closure_under_the_replacement_transaction() {
    let dir = test_util::tempdir();
    let (map, handle, source, _, (append, next)) =
        abandonment_preparation::setup_with_seed(&dir, 0, |pg, owner| {
            (append::command(owner), append::next(pg, owner))
        });
    let f = fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, false), (0, false)]);
    let node = f.node(NodeId::new(4));
    let encoded = f.context.encode_command().unwrap();
    {
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        pg.test_record_complete_command_abandoned(4, &encoded)
            .unwrap();
    }
    let mut after_append = None;
    f.remote(NodeId::new(4))
        .unwrap()
        .server
        .test_remote_part_installation(
            (f.context.id(), encoded.checksum_crc64(), encoded.bytes()),
            "changed",
            |pg, phase| {
                if phase == "prepared" {
                    let prefix = pg.metadata_command_replica_state().unwrap();
                    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                    super::super::super::descriptor::apply_append_for_test(
                        pg,
                        &topology(),
                        &append,
                        &next,
                    )
                    .unwrap();
                    pg.conn.execute_batch("COMMIT").unwrap();
                    assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
                    after_append = Some((snapshot(pg), pg.conn.total_changes()));
                } else if matches!(phase, "after-attempt" | "finished") {
                    assert_eq!(
                        &(snapshot(pg), pg.conn.total_changes()),
                        after_append.as_ref().unwrap()
                    );
                } else {
                    panic!("changed closure reached mutation hook {phase}");
                }
                Ok(())
            },
        );
}
