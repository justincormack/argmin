// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Selected-object custody and its integration into full completion retirement.
use super::super::multipart::completion_retirement::require_selected_custody;
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, MetadataCommandEnvelope, MetadataCommandPayload as P,
};
use crate::node_runtime::pg_store::PgStore;
use crate::VersionId;

fn prepare(
    pg: &PgStore,
    count: usize,
    transition: u8,
    version: VersionId,
) -> MetadataCommandEnvelope {
    let owners = completion::setup(pg, count);
    let command = completion::command(pg, &owners[0], version);
    assert!(require_selected_custody(pg, &topology(), &command).is_err());
    completion::apply(pg, &command).unwrap();
    if transition == 1 {
        pg.conn
            .execute_batch("UPDATE payload_staging_owners SET lifecycle = 3 WHERE lifecycle = 1")
            .unwrap();
    } else if transition >= 2 {
        let deletion = delete::command(pg, &owners[0], version, DeleteObjectVersionMode::Specific);
        delete::apply(pg, &deletion).unwrap();
        if transition == 3 {
            super::super::reclaim::apply_in_open_transaction(
                pg,
                &topology(),
                &reclaim::completion_from_delete(&deletion),
            )
            .unwrap();
        }
    }
    require_selected_custody(pg, &topology(), &command).unwrap();
    command
}

#[test]
fn staging_completion_selected_custody_survives_restart_and_reference_transfers() {
    for count in [0, 2] {
        for transition in 0..4 {
            for version in [VersionId::Null, VersionId::from_u64(42)] {
                let dir = test_util::tempdir();
                let pg_id = fixture(multipart_target()).subject.object_pg.get();
                let pg = PgStore::open(dir.path(), pg_id).unwrap();
                let command = prepare(&pg, count, transition, version);
                let expected = introduction::state(&pg);
                pg.conn.execute_batch("COMMIT").unwrap();
                drop(pg);
                let pg = PgStore::open(dir.path(), pg_id).unwrap();
                assert!(require_selected_custody(&pg, &topology(), &command).is_err());
                pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                let changes = pg.conn.total_changes();
                require_selected_custody(&pg, &topology(), &command).unwrap();
                assert_eq!(introduction::state(&pg), expected);
                assert_eq!(pg.conn.total_changes(), changes);
                let context =
                    ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                assert_eq!(
                    context.terminal_slot_work(),
                    TerminalSlotWork::MultipartCompletion
                );
                context.require_slot_retirement_custody(&pg, 0).unwrap();
            }
        }
    }
}

#[test]
fn staging_completion_selected_custody_rejects_durable_corruption_without_mutation() {
    for count in [0, 2] {
        for transition in [0, 2, 3] {
            for damage in [
                "DELETE FROM payload_staging_owners WHERE part_number = 11",
                "DELETE FROM payload_staging_windows WHERE attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 11)",
                "DELETE FROM payload_staging_participants WHERE shard_index = 0",
                "DELETE FROM payload_staging_resources WHERE role = 1",
                "UPDATE payload_staging_owners SET generation_state = 1",
                "DELETE FROM object_write_counters",
                "UPDATE payload_staging_owners SET upload_generation = upload_generation + 1",
                "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0; UPDATE payload_staging_references SET segment_hash = zeroblob(16) WHERE window_index = 0",
                "UPDATE payload_staging_references SET logical_size = logical_size + 1, stored_size = stored_size + 1",
            ] {
                if count == 0 && (damage.contains("segment_hash") || damage.contains("logical_size")) { continue; }
                if transition == 3 && damage.contains("logical_size") { continue; }
                let dir = test_util::tempdir();
                let pg = PgStore::open(dir.path(), fixture(multipart_target()).subject.object_pg.get()).unwrap();
                let command = prepare(&pg, count, transition, VersionId::Null);
                let changes = pg.conn.total_changes();
                pg.conn.execute_batch(damage).unwrap();
                assert!(pg.conn.total_changes() > changes, "fault must change rows");
                let before = introduction::state(&pg);
                let changes = pg.conn.total_changes();
                assert!(require_selected_custody(&pg, &topology(), &command).is_err(), "{count}/{transition}: {damage}");
                assert_eq!(introduction::state(&pg), before);
                assert_eq!(pg.conn.total_changes(), changes);
            }
        }
    }
}

#[test]
fn staging_completion_selected_custody_rejects_split_atomic_destinations() {
    for count in [0, 2] {
        for unreferenced in [false, true] {
            // With no reference rows, retained empty parts deliberately cannot
            // distinguish Object from Reclaim; unreferencing is still explicit.
            if count == 0 && !unreferenced {
                continue;
            }
            let dir = test_util::tempdir();
            let pg = PgStore::open(
                dir.path(),
                fixture(multipart_target()).subject.object_pg.get(),
            )
            .unwrap();
            let command = prepare(&pg, count, 0, VersionId::Null);
            pg.conn.execute_batch(if unreferenced {
                "DELETE FROM payload_staging_references WHERE attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 11);
                 UPDATE payload_staging_owners SET lifecycle = 4 WHERE part_number = 11"
            } else {
                "UPDATE payload_staging_references SET destination = 3 WHERE attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 11);
                 UPDATE payload_staging_owners SET lifecycle = 3 WHERE part_number = 11"
            }).unwrap();
            let P::CommitMultipartObject(commit) = command.payload() else {
                unreachable!()
            };
            for owner in
                sql::owners_for_upload(&pg.conn, PgId::new(pg.pg_id), &commit.upload_id).unwrap()
            {
                owner.validate(&topology()).unwrap();
            }
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_selected_custody(&pg, &topology(), &command).is_err());
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_completion_selected_custody_binds_exact_manifest_after_reference_removal() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(multipart_target()).subject.object_pg.get(),
        )
        .unwrap();
        let original = prepare(&pg, count, 3, VersionId::Null);
        for field in [
            "upload",
            "object-generation",
            "object-ec",
            "object-size",
            "part-vid",
            "part-size",
            "part-epoch",
            "part-ec",
            "part-pg",
            "part-version",
            "part-key",
            "part-order",
            "orphan",
            "empty",
            "segment-order",
            "hash",
            "vid",
            "epoch",
            "size",
            "version",
            "segment-upload",
            "witness",
        ] {
            if count == 0
                && matches!(
                    field,
                    "orphan"
                        | "empty"
                        | "segment-order"
                        | "hash"
                        | "vid"
                        | "epoch"
                        | "size"
                        | "version"
                        | "segment-upload"
                        | "witness"
                )
            {
                continue;
            }
            let P::CommitMultipartObject(mut command) = original.payload().clone() else {
                unreachable!()
            };
            match field {
                "upload" => command.upload_id = crate::tests::multipart_upload_id("crossed"),
                "object-generation" => {
                    command.object.generation_id = GenerationId::new(9999).unwrap()
                }
                "object-ec" => command.object.ec = EcShape { k: 1, m: 0 },
                "object-size" => command.object.size += 1,
                "part-vid" => command.parts[0].part_vid = GenerationId::new(9999).unwrap(),
                "part-size" => {
                    command.parts[0].size += 1;
                    command.object.size += 1;
                }
                "part-epoch" => {
                    command.parts[0].placement_cluster_epoch = ClusterEpoch::new(99).unwrap()
                }
                "part-ec" => command.parts[0].ec_m += 1,
                "part-pg" => command.parts[0].data_pg_id = (command.parts[0].data_pg_id + 1) % 8,
                "part-version" => command.parts[0].version_id = VersionId::from_u64(99),
                "part-key" => command.parts[0].key = crate::tests::object_key("crossed"),
                "part-order" => command.parts.swap(0, 1),
                "orphan" => command.selected_streaming_segments[0].part_number = 999,
                "empty" => command.selected_streaming_segments.clear(),
                "segment-order" => command.selected_streaming_segments.swap(0, 1),
                "hash" => command.selected_streaming_segments[0].segment_okh[0] ^= 1,
                "vid" => {
                    command.selected_streaming_segments[0].segment_vid =
                        GenerationId::new(9999).unwrap()
                }
                "epoch" => {
                    command.selected_streaming_segments[0].placement_cluster_epoch =
                        ClusterEpoch::new(99).unwrap()
                }
                "size" => {
                    command.selected_streaming_segments[0].size += 1;
                    command.parts[0].size += 1;
                    command.object.size += 1;
                }
                "version" => command.selected_streaming_segments[0].version_id = 99,
                "segment-upload" => {
                    command.selected_streaming_segments[0].upload_id =
                        crate::tests::multipart_upload_id("crossed")
                }
                "witness" => command.selected_streaming_segments[0].shard_integrity = None,
                _ => unreachable!(),
            }
            let bad =
                MetadataCommandEnvelope::new(original.id(), P::CommitMultipartObject(command));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_selected_custody(&pg, &topology(), &bad).is_err(),
                "{count}/{field}"
            );
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}
