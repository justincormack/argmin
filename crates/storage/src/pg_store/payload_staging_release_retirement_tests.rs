// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Closing a generation is not retirement of its physical cleanup owner.
use super::super::close::{apply_in_open_transaction, require_direct_retirement};
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload as P};
use crate::node_runtime::pg_store::PgStore;

fn prepare(pg: &PgStore) -> (StagingOwnerRecord, MetadataCommandEnvelope) {
    let owner = object::initialize(pg, StagingTarget::DirectPut, 1);
    let command = close::command(pg, &owner);
    assert!(require_direct_retirement(pg, &topology(), &command).is_err());
    apply_in_open_transaction(pg, &topology(), &command).unwrap();
    (owner, command)
}

#[test]
fn staging_direct_release_retirement_retains_closed_owner_through_restart() {
    let dir = test_util::tempdir();
    let pg_id = fixture(StagingTarget::DirectPut).subject.object_pg.get();
    let pg = PgStore::open(dir.path(), pg_id).unwrap();
    let (owner, command) = prepare(&pg);
    let closed = append::load(&pg, &owner);
    assert_eq!(
        closed.lifecycle,
        StagingLifecycle::Retiring(StagingRetirement::Unpublished)
    );
    assert_eq!(closed.windows, owner.windows);
    assert!(closed.references.is_empty());
    assert!(matches!(
        closed.resources.generation,
        ResourceResponsibility::ReleaseDue(_)
    ));
    assert!(matches!(
        closed.resources.creation,
        ResourceResponsibility::ReleaseDue(_)
    ));
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert!(context.terminal_work().is_quiescent());
    context.require_slot_retirement_custody(&pg, 0).unwrap();
    let expected = introduction::state(&pg);
    pg.conn.execute_batch("COMMIT").unwrap();
    drop(pg);
    let pg = PgStore::open(dir.path(), pg_id).unwrap();
    assert!(require_direct_retirement(&pg, &topology(), &command).is_err());
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    let changes = pg.conn.total_changes();
    context.require_slot_retirement_custody(&pg, 0).unwrap();
    assert_eq!(pg.conn.total_changes(), changes);
    assert_eq!(introduction::state(&pg), expected);
}

#[test]
fn staging_direct_release_retirement_rejects_damaged_custody_without_mutation() {
    for damage in [
        "DELETE FROM payload_staging_owners",
        "DELETE FROM payload_staging_windows",
        "DELETE FROM payload_staging_participants WHERE shard_index = 0",
        "DELETE FROM payload_staging_resources WHERE role = 0",
        "UPDATE payload_staging_resources SET state = 1 WHERE role = 0",
        "UPDATE payload_staging_resources SET release_pg = release_pg + 1 WHERE role = 0",
        "UPDATE payload_staging_owners SET lifecycle = 0",
        "UPDATE payload_staging_owners SET generation_state = 1",
        "DELETE FROM object_write_counters",
        "UPDATE object_write_counters SET max_committed_generation = 1",
    ] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(StagingTarget::DirectPut).subject.object_pg.get(),
        )
        .unwrap();
        let (owner, command) = prepare(&pg);
        assert!(owner.subject.payload_generation.get() > 1);
        require_direct_retirement(&pg, &topology(), &command).unwrap();
        pg.conn.execute_batch(damage).unwrap();
        let before = introduction::state(&pg);
        let changes = pg.conn.total_changes();
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        assert!(
            context.require_slot_retirement_custody(&pg, 0).is_err(),
            "{damage}"
        );
        assert_eq!(pg.conn.total_changes(), changes);
        assert_eq!(introduction::state(&pg), before);
    }
}

#[test]
fn staging_direct_release_retirement_rejects_crossed_subject_and_order() {
    let dir = test_util::tempdir();
    let pg = PgStore::open(
        dir.path(),
        fixture(StagingTarget::DirectPut).subject.object_pg.get(),
    )
    .unwrap();
    let (owner, original) = prepare(&pg);
    let P::ReleaseObjectGeneration(command) = original.payload() else {
        unreachable!()
    };
    for field in ["bucket", "key", "attempt", "pg", "order"] {
        let mut command = command.clone();
        let mut id = original.id();
        match field {
            "bucket" => command.bucket = BucketName::new("crossed-bucket").unwrap(),
            "key" => command.key = ObjectKey::new("crossed-key").unwrap(),
            "attempt" => {
                command.reservation_id = crate::tests::stream_session_id("crossed-attempt")
            }
            "pg" => {
                id = MetadataCommandId::new(
                    id.cluster_epoch(),
                    PgId::new(id.pg_id().get() + 1),
                    id.log_index(),
                )
            }
            "order" => id = owner.subject.id.introduction,
            _ => unreachable!(),
        }
        let crossed = MetadataCommandEnvelope::new(id, P::ReleaseObjectGeneration(command));
        let before = introduction::state(&pg);
        let changes = pg.conn.total_changes();
        assert!(
            require_direct_retirement(&pg, &topology(), &crossed).is_err(),
            "{field}"
        );
        assert_eq!(pg.conn.total_changes(), changes);
        assert_eq!(introduction::state(&pg), before);
    }
}
