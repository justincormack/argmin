// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bounded creation custody across real metadata-only lifecycle transitions.
use super::super::candidate::DescribedStagingCommand;
use super::super::descriptor::IntroductionDescriptor;
use super::*;
use crate::node_runtime::pg_store::PgStore;

fn prepare(pg: &PgStore, target: StagingTarget, transition: u8) -> ContextualCommand {
    let initial = append::initialize(pg, target.clone());
    let descriptor =
        IntroductionDescriptor::capture(&initial.validate(&topology()).unwrap()).unwrap();
    let creation = ContextualCommand::from_described(
        DescribedStagingCommand::decode_descriptor_field(
            introduction::command(&initial),
            &descriptor.encode().unwrap(),
            &topology(),
        )
        .unwrap(),
    );
    creation.require_slot_retirement_custody(pg, 0).unwrap();
    if transition > 0 && target != StagingTarget::DirectPut {
        super::super::descriptor::apply_append_for_test(
            pg,
            &topology(),
            &append::command(&initial),
            &append::next(pg, &initial),
        )
        .unwrap();
    }
    let owner = append::load(pg, &initial);
    if transition == 2 {
        if matches!(target, StagingTarget::UploadPart { .. }) {
            part::apply(pg, &part::command(pg, &owner)).unwrap();
        } else {
            object::apply(pg, &object::command(pg, &owner, crate::VersionId::Null)).unwrap();
        }
    } else if transition == 3 {
        super::super::close::apply_in_open_transaction(
            pg,
            &topology(),
            &close::command(pg, &owner),
        )
        .unwrap();
    }
    creation
}

#[test]
fn staging_put_creation_retirement_preserves_custody_after_append_publish_close_and_restart() {
    for target in [
        StagingTarget::DirectPut,
        StagingTarget::StreamPut,
        multipart_target(),
    ] {
        for transition in 0..4 {
            let dir = test_util::tempdir();
            let pg_id = fixture(target.clone()).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            let creation = prepare(&pg, target.clone(), transition);
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            creation.require_slot_retirement_custody(&pg, 0).unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            assert!(creation.require_slot_retirement_custody(&pg, 0).is_err());
            let snapshot = pg.command_build_snapshot().unwrap();
            creation.require_slot_retirement_custody(&pg, 0).unwrap();
            snapshot.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), 0);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}

#[test]
fn staging_put_creation_retirement_rejects_independent_custody_and_lifecycle_damage() {
    for transition in 0..4 {
        for damage in [
            "DELETE FROM payload_staging_owners",
            "UPDATE payload_staging_owners SET incarnation = incarnation + 1",
            "DELETE FROM payload_staging_windows WHERE window_index = 0",
            "UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1 WHERE window_index = 0",
            "DELETE FROM payload_staging_participants WHERE window_index = 0 AND shard_index = 0",
            "DELETE FROM payload_staging_resources WHERE role = 0",
            "UPDATE payload_staging_resources SET owner_token = owner_token || '-crossed' WHERE role = 0",
            "UPDATE payload_staging_resources SET release_pg = release_pg + 1 WHERE role = 0",
            "UPDATE payload_staging_resources SET state = 3 - state WHERE role = 0",
            "UPDATE payload_staging_owners SET generation_state = 3 - generation_state",
            "DELETE FROM object_write_counters",
            "UPDATE object_write_counters SET max_committed_generation = 1",
        ] {
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(StagingTarget::StreamPut).subject.object_pg.get()).unwrap();
            let creation = prepare(&pg, StagingTarget::StreamPut, transition);
            creation.require_slot_retirement_custody(&pg, 0).unwrap();
            pg.conn.execute_batch(damage).unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(creation.require_slot_retirement_custody(&pg, 0).is_err(), "{transition}: {damage}");
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}
