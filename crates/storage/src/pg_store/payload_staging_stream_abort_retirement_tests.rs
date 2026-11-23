// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata custody after ordinary abort, not physical deletion permission.
use super::super::close::{apply_in_open_transaction, require_stream_retirement};
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload as P};
use crate::node_runtime::pg_store::PgStore;

fn prepare(
    pg: &PgStore,
    part: bool,
    count: usize,
) -> (StagingOwnerRecord, MetadataCommandEnvelope) {
    let owner = if part {
        part::initialize(pg, count)
    } else {
        object::initialize(pg, StagingTarget::StreamPut, count)
    };
    let command = close::command(pg, &owner);
    assert!(require_stream_retirement(pg, &topology(), &command).is_err());
    apply_in_open_transaction(pg, &topology(), &command).unwrap();
    require_stream_retirement(pg, &topology(), &command).unwrap();
    (owner, command)
}

#[test]
fn staging_stream_abort_retirement_preserves_closed_custody_across_restart() {
    for part in [false, true] {
        for count in [0, 2] {
            let dir = test_util::tempdir();
            let id = fixture(StagingTarget::StreamPut).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), id).unwrap();
            let (owner, command) = prepare(&pg, part, count);
            let retained = append::load(&pg, &owner);
            assert_eq!(
                retained.lifecycle,
                StagingLifecycle::Retiring(StagingRetirement::Unpublished)
            );
            assert_eq!(retained.windows, owner.windows);
            assert_eq!(retained.windows.len(), count + 1);
            assert!(retained.references.is_empty());
            assert!(matches!(
                retained.resources.creation,
                ResourceResponsibility::ReleaseDue(_)
            ));
            assert!(matches!(
                retained.resources.generation,
                ResourceResponsibility::ReleaseDue(_)
            ));
            assert_eq!(
                retained.resources.finalization,
                ResourceResponsibility::NoResource
            );
            let context =
                ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
            assert_eq!(context.terminal_slot_work(), TerminalSlotWork::StreamAbort);
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), id).unwrap();
            assert!(require_stream_retirement(&pg, &topology(), &command).is_err());
            pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            context.require_slot_retirement_custody(&pg, 0).unwrap();
            assert_eq!(append::load(&pg, &owner), retained);
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_stream_abort_retirement_rejects_damaged_owner_without_mutation() {
    for part in [false, true] {
        for count in [0, 2] {
            for damage in [
                "DELETE FROM payload_staging_owners",
                "DELETE FROM payload_staging_windows",
                "DELETE FROM payload_staging_participants WHERE shard_index = 0",
                "DELETE FROM payload_staging_resources WHERE role = 0",
                "UPDATE payload_staging_resources SET state = 1 WHERE role = 0",
                "UPDATE payload_staging_owners SET lifecycle = 0",
                "DELETE FROM object_write_counters",
                "INSERT INTO object_generation_reservations SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners",
                "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0",
            ] {
                if count == 0 && damage.contains("segment_hash") { continue; }
                let dir = test_util::tempdir();
                let pg = PgStore::open(dir.path(), fixture(StagingTarget::StreamPut).subject.object_pg.get()).unwrap();
                let (_, command) = prepare(&pg, part, count);
                pg.conn.execute_batch(damage).unwrap();
                let before = introduction::state(&pg);
                let changes = pg.conn.total_changes();
                assert!(require_stream_retirement(&pg, &topology(), &command).is_err(), "{part}/{count}: {damage}");
                assert_eq!(introduction::state(&pg), before);
                assert_eq!(pg.conn.total_changes(), changes);
            }
        }
    }
}

#[test]
fn staging_stream_abort_retirement_binds_every_selected_segment_and_creation_proof() {
    for part in [false, true] {
        for count in [0, 2] {
            let dir = test_util::tempdir();
            let pg = PgStore::open(
                dir.path(),
                fixture(StagingTarget::StreamPut).subject.object_pg.get(),
            )
            .unwrap();
            let (owner, original) = prepare(&pg, part, count);
            let P::AbortStreamUpload(abort) = original.payload() else {
                unreachable!()
            };
            for field in [
                "bucket",
                "key",
                "session",
                "proof",
                "missing-proof",
                "count",
                "empty",
                "index",
                "segment-session",
                "hash",
                "vid",
                "placement",
                "ec",
                "size",
            ] {
                if count == 0
                    && matches!(
                        field,
                        "count"
                            | "empty"
                            | "index"
                            | "segment-session"
                            | "hash"
                            | "vid"
                            | "placement"
                            | "ec"
                            | "size"
                    )
                {
                    continue;
                }
                let mut abort = abort.clone();
                match field {
                    "bucket" => abort.bucket = crate::tests::bucket_name("crossed"),
                    "key" => abort.key = crate::tests::object_key("crossed"),
                    "session" => abort.session_id = crate::tests::stream_session_id("crossed"),
                    "proof" => {
                        let mut proof = proof(&owner.subject, owner.subject.creation_operation());
                        proof.owner_token.push_str("-crossed");
                        abort.stream_create_bucket_write_reservation = Some(proof);
                    }
                    "missing-proof" if part => continue,
                    "missing-proof" => abort.stream_create_bucket_write_reservation = None,
                    "count" => {
                        abort.staged_segments.pop();
                    }
                    "empty" => abort.staged_segments.clear(),
                    // Each row is individually valid for its window; only
                    // exact prefix ordering catches this duplicate/omission.
                    "index" => abort.staged_segments[0] = abort.staged_segments[1].clone(),
                    "segment-session" => {
                        abort.staged_segments[0].session_id =
                            crate::tests::stream_session_id("crossed")
                    }
                    "hash" => abort.staged_segments[0].segment_okh[0] ^= 1,
                    "vid" => {
                        abort.staged_segments[0].segment_vid =
                            GenerationId::new(abort.staged_segments[0].segment_vid.get() + 1)
                                .unwrap()
                    }
                    "placement" => {
                        abort.staged_segments[0].placement_cluster_epoch =
                            ClusterEpoch::new(99).unwrap()
                    }
                    "ec" => abort.staged_segments[0].ec_m += 1,
                    "size" => abort.staged_segments[0].size = u64::MAX,
                    _ => unreachable!(),
                }
                let crossed =
                    MetadataCommandEnvelope::new(original.id(), P::AbortStreamUpload(abort));
                let before = introduction::state(&pg);
                let changes = pg.conn.total_changes();
                assert!(
                    require_stream_retirement(&pg, &topology(), &crossed).is_err(),
                    "{part}/{count}: {field}"
                );
                assert_eq!(introduction::state(&pg), before);
                assert_eq!(pg.conn.total_changes(), changes);
            }
        }
    }
}
