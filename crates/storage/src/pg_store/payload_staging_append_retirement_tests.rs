// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only custody of a nonzero append, including later owner transfers.
use super::super::{candidate::DescribedStagingCommand, descriptor::AppendDescriptor};
use super::*;
use crate::node_runtime::pg_store::PgStore;

fn prepare(pg: &PgStore, target: StagingTarget, transition: u8) -> ContextualCommand {
    let mut owner = append::initialize(pg, target.clone());
    let mut retained = None;
    for index in 0..3 {
        let command = append::command(&owner);
        let next = append::next(pg, &owner);
        let descriptor =
            AppendDescriptor::capture(&owner.validate(&topology()).unwrap(), next.clone()).unwrap();
        let context = ContextualCommand::from_described(
            DescribedStagingCommand::decode_descriptor_field(
                command.clone(),
                &descriptor.encode().unwrap(),
                &topology(),
            )
            .unwrap(),
        );
        assert!(
            context.require_slot_retirement_custody(pg, 0).is_err(),
            "unapplied next window"
        );
        super::super::descriptor::apply_append_for_test(pg, &topology(), &command, &next).unwrap();
        context.require_slot_retirement_custody(pg, 0).unwrap();
        if index == 1 {
            retained = Some(context);
        }
        owner = append::load(pg, &owner);
    }
    if transition == 1 || transition >= 3 {
        if matches!(target, StagingTarget::UploadPart { .. }) {
            part::apply(pg, &part::command(pg, &owner)).unwrap();
        } else {
            object::apply(pg, &object::command(pg, &owner, crate::VersionId::Null)).unwrap();
        }
        if transition >= 3 {
            if matches!(target, StagingTarget::UploadPart { .. }) {
                completion::apply(pg, &completion::command(pg, &owner, crate::VersionId::Null))
                    .unwrap();
            }
            if transition >= 4 {
                let deletion = delete::command(
                    pg,
                    &owner,
                    crate::VersionId::Null,
                    crate::metadata_command::DeleteObjectVersionMode::Specific,
                );
                delete::apply(pg, &deletion).unwrap();
                if transition == 5 {
                    super::super::reclaim::apply_in_open_transaction(
                        pg,
                        &topology(),
                        &reclaim::completion_from_delete(&deletion),
                    )
                    .unwrap();
                }
            }
        }
    } else if transition == 2 {
        super::super::close::apply_in_open_transaction(
            pg,
            &topology(),
            &close::command(pg, &owner),
        )
        .unwrap();
    }
    retained.unwrap()
}

#[test]
fn staging_append_retirement_preserves_exact_windows_through_transfers_and_restart() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for transition in 0..6 {
            let dir = test_util::tempdir();
            let pg_id = fixture(target.clone()).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            let context = prepare(&pg, target.clone(), transition);
            assert!(context.terminal_work().is_quiescent());
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            context.require_slot_retirement_custody(&pg, 0).unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            assert!(context.require_slot_retirement_custody(&pg, 0).is_err());
            let snapshot = pg.command_build_snapshot().unwrap();
            context.require_slot_retirement_custody(&pg, 0).unwrap();
            snapshot.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), 0);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}

#[test]
fn staging_append_retirement_rejects_independent_retained_record_damage() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for transition in 0..3 {
            for damage in [
                "DELETE FROM payload_staging_owners",
                "UPDATE payload_staging_owners SET issuer_lifetime = zeroblob(16)",
                "DELETE FROM payload_staging_windows WHERE window_index = 1",
                "DELETE FROM payload_staging_windows WHERE window_index = 2",
                "UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1 WHERE window_index = 2",
                "UPDATE payload_staging_windows SET placement_epoch = placement_epoch + 1 WHERE window_index = 1",
                "DELETE FROM payload_staging_participants WHERE window_index = 1 AND shard_index = 0",
                "DELETE FROM payload_staging_participants WHERE window_index = 2 AND shard_index = 0",
                "DELETE FROM payload_staging_resources WHERE role = 0",
                "UPDATE payload_staging_owners SET generation_state = 3 - generation_state",
                "DELETE FROM object_write_counters",
            ] {
                let dir = test_util::tempdir();
                let pg = PgStore::open(dir.path(), fixture(target.clone()).subject.object_pg.get()).unwrap();
                let context = prepare(&pg, target.clone(), transition);
                context.require_slot_retirement_custody(&pg, 0).unwrap();
                pg.conn.execute_batch(damage).unwrap();
                let before = introduction::state(&pg);
                let changes = pg.conn.total_changes();
                assert!(context.require_slot_retirement_custody(&pg, 0).is_err(), "{transition}: {damage}");
                assert_eq!(pg.conn.total_changes(), changes);
                assert_eq!(introduction::state(&pg), before);
            }
        }
    }
}

#[test]
fn staging_append_retirement_requires_selected_reference_until_explicit_unreferenced_state() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for transition in [0, 1, 3, 4] {
            for damage in [
                "DELETE FROM payload_staging_references WHERE window_index = 1",
                "UPDATE payload_staging_references SET logical_size = logical_size + 1 WHERE window_index = 1",
                "UPDATE payload_staging_references SET stored_size = stored_size + 1 WHERE window_index = 1",
                "UPDATE payload_staging_references SET physical_vid = physical_vid + 1 WHERE window_index = 1",
            ] {
                let dir = test_util::tempdir();
                let pg = PgStore::open(dir.path(), fixture(target.clone()).subject.object_pg.get()).unwrap();
                let context = prepare(&pg, target.clone(), transition);
                context.require_slot_retirement_custody(&pg, 0).unwrap();
                assert_eq!(pg.conn.execute(damage, []).unwrap(), 1);
                let before = introduction::state(&pg);
                let changes = pg.conn.total_changes();
                assert!(context.require_slot_retirement_custody(&pg, 0).is_err(), "{transition}: {damage}");
                assert_eq!(pg.conn.total_changes(), changes);
                assert_eq!(introduction::state(&pg), before);
            }
        }
    }
}
