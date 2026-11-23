// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only custody, not physical cleanup or live request activation.
use super::super::part::{require_first_retirement, require_replacement_retirement};
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, MetadataCommandEnvelope, MetadataCommandPayload as P,
};
use crate::node_runtime::pg_store::PgStore;
use crate::VersionId;

fn prepare(pg: &PgStore, count: usize, transition: u8) -> MetadataCommandEnvelope {
    let owner = part::initialize(pg, count);
    let original = part::command(pg, &owner);
    part::apply(pg, &original).unwrap();
    if transition == 1 {
        let next = part::next_attempt(pg, &owner, count);
        part::apply(pg, &part::command(pg, &next)).unwrap();
    } else if transition >= 2 {
        let other = completion::new_attempt(pg, &owner, 1, 11, count);
        part::apply(pg, &part::command(pg, &other)).unwrap();
        completion::apply(pg, &completion::command(pg, &owner, VersionId::Null)).unwrap();
        if transition >= 3 {
            let deletion = delete::command(
                pg,
                &owner,
                VersionId::Null,
                DeleteObjectVersionMode::Specific,
            );
            delete::apply(pg, &deletion).unwrap();
            if transition == 4 {
                super::super::reclaim::apply_in_open_transaction(
                    pg,
                    &topology(),
                    &reclaim::completion_from_delete(&deletion),
                )
                .unwrap();
            }
        }
    }
    original
}

fn prepare_replacement(
    pg: &PgStore,
    old_count: usize,
    new_count: usize,
) -> (StagingOwnerRecord, MetadataCommandEnvelope) {
    let old = part::initialize(pg, old_count);
    part::apply(pg, &part::command(pg, &old)).unwrap();
    let next = part::next_attempt(pg, &old, new_count);
    let command = part::command(pg, &next);
    part::apply(pg, &command).unwrap();
    (old, command)
}

#[test]
fn staging_replacement_part_retirement_retains_both_owners_and_reopens() {
    for old_count in [0, 2] {
        for new_count in [0, 2] {
            let dir = test_util::tempdir();
            let pg_id = fixture(multipart_target()).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            let (old, command) = prepare_replacement(&pg, old_count, new_count);
            require_replacement_retirement(&pg, &topology(), &command).unwrap();
            let retained = append::load(&pg, &old);
            assert_eq!(
                retained.lifecycle,
                StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
            );
            assert!(retained.references.is_empty());
            assert_eq!(retained.windows, old.windows);
            assert_eq!(retained.resources.creation, old.resources.creation);
            assert!(matches!(
                retained.resources.finalization,
                ResourceResponsibility::ReleaseDue(_)
            ));
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            assert!(require_replacement_retirement(&pg, &topology(), &command).is_err());
            pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            require_replacement_retirement(&pg, &topology(), &command).unwrap();
            assert_eq!(append::load(&pg, &old), retained);
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_replacement_part_retirement_rejects_missing_or_crossed_displaced_custody() {
    for count in [0, 2] {
        for mutation in [
            "DELETE FROM payload_staging_owners WHERE attempt = ?1",
            "DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = 0",
            "DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = 1",
            "UPDATE payload_staging_owners SET lifecycle = 1 WHERE attempt = ?1",
            "UPDATE payload_staging_owners SET incarnation = incarnation + 1 WHERE attempt = ?1",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE attempt = ?1 AND window_index = 0",
            "DELETE FROM payload_staging_windows WHERE attempt = ?1",
            "UPDATE object_write_counters SET max_committed_generation = NULL WHERE EXISTS (SELECT 1 FROM payload_staging_owners WHERE attempt = ?1)",
        ] {
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(multipart_target()).subject.object_pg.get()).unwrap();
            let (old, command) = prepare_replacement(&pg, count, 2);
            require_replacement_retirement(&pg, &topology(), &command).unwrap();
            // A zero-segment manifest does not authenticate a never-selected
            // lookahead hash. Its exact owner/window/resource presence is still required.
            if count == 0 && mutation.contains("zeroblob") { continue; }
            pg.conn.execute(mutation, [&old.subject.id.attempt]).unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_replacement_retirement(&pg, &topology(), &command).is_err(), "{count}: {mutation}");
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_replacement_part_retirement_rejects_crossed_old_part_manifest_and_geometry() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(multipart_target()).subject.object_pg.get(),
        )
        .unwrap();
        let (_, command) = prepare_replacement(&pg, count, 2);
        let P::CommitStreamPart(source) = command.payload() else {
            unreachable!()
        };
        for field in [
            "missing",
            "upload",
            "part",
            "generation",
            "counter",
            "size",
            "ec",
            "epoch",
            "segments",
            "hash",
            "segment-subject",
        ] {
            if count == 0 && matches!(field, "segments" | "hash" | "segment-subject") {
                continue;
            }
            let mut crossed = source.clone();
            let old = crossed.existing_part.as_mut().unwrap();
            match field {
                "missing" => crossed.existing_part = None,
                "upload" => old.upload_id = crate::tests::multipart_upload_id("crossed"),
                "part" => old.part_number += 1,
                "generation" => old.part_vid = crossed.part.part_vid,
                "counter" => old.generation += 1,
                "size" => old.size += 1,
                "ec" => old.ec_m += 1,
                "epoch" => old.placement_cluster_epoch = ClusterEpoch::new(99).unwrap(),
                "segments" => {
                    crossed.displaced_segments.pop();
                }
                "hash" => crossed.displaced_segments[0].segment_okh[0] ^= 1,
                "segment-subject" => {
                    crossed.displaced_segments[0].key = crate::tests::object_key("crossed")
                }
                _ => unreachable!(),
            }
            let crossed = MetadataCommandEnvelope::new(command.id(), P::CommitStreamPart(crossed));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_replacement_retirement(&pg, &topology(), &crossed).is_err(),
                "{count}: {field}"
            );
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_first_part_retirement_retains_manifest_through_transfers_and_restart() {
    for count in [0, 2] {
        for transition in 0..5 {
            let dir = test_util::tempdir();
            let pg_id = fixture(multipart_target()).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            let original = prepare(&pg, count, transition);
            require_first_retirement(&pg, &topology(), &original).unwrap();
            let context =
                ContextualCommand::decode_field(original.clone(), &[1, 0, 0], &topology()).unwrap();
            assert_eq!(
                context.terminal_slot_work(),
                TerminalSlotWork::FirstPartPublication
            );
            assert_eq!(
                context.terminal_work().payload,
                TerminalPayloadWork::PartReplacement { segments: 0 }
            );
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), pg_id).unwrap();
            assert!(
                require_first_retirement(&pg, &topology(), &original).is_err(),
                "must retain the transaction boundary"
            );
            pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            require_first_retirement(&pg, &topology(), &original).unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}

#[test]
fn staging_first_part_retirement_rejects_corruption_before_slot_mutation() {
    for transition in 0..5 {
        for mutation in [
            "DELETE FROM payload_staging_owners",
            "DELETE FROM payload_staging_resources WHERE role = 0",
            "DELETE FROM payload_staging_resources WHERE role = 1",
            "UPDATE payload_staging_resources SET owner_token = owner_token || '-crossed' WHERE role = 1",
            "DELETE FROM object_write_counters",
            "UPDATE payload_staging_windows SET placement_epoch = placement_epoch + 1 WHERE window_index = 0",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16); UPDATE payload_staging_references SET segment_hash = zeroblob(16)",
        ] {
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(multipart_target()).subject.object_pg.get()).unwrap();
            let original = prepare(&pg, 2, transition);
            require_first_retirement(&pg, &topology(), &original).unwrap();
            pg.conn.execute_batch(mutation).unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_first_retirement(&pg, &topology(), &original).is_err(), "{transition}: {mutation}");
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
    }
}

#[test]
fn staging_first_part_retirement_rejects_crossed_command_fields_and_empty_replacement() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(multipart_target()).subject.object_pg.get(),
        )
        .unwrap();
        let owner = part::initialize(&pg, count);
        let original = part::command(&pg, &owner);
        part::apply(&pg, &original).unwrap();
        let P::CommitStreamPart(command) = original.payload() else {
            unreachable!()
        };
        for field in [
            "operation",
            "bucket",
            "key",
            "epoch",
            "proof",
            "session",
            "upload-generation",
            "part-number",
            "payload-generation",
            "size",
            "ec",
            "placement",
            "segments",
        ] {
            let mut crossed = command.clone();
            match field {
                "operation" => {
                    crossed.bucket_write_reservation.operation_kind =
                        "put-object-direct-commit".into()
                }
                "bucket" => {
                    crossed.bucket_write_reservation.bucket = crate::tests::bucket_name("crossed")
                }
                "key" => crossed.bucket_write_reservation.target_context = Some("crossed".into()),
                "epoch" => {
                    crossed.bucket_write_reservation.cluster_epoch = ClusterEpoch::new(99).unwrap()
                }
                "proof" => crossed
                    .bucket_write_reservation
                    .owner_token
                    .push_str("-crossed"),
                "session" => crossed.session_id = crate::tests::stream_session_id("crossed"),
                "upload-generation" => {
                    crossed.upload.object_generation_id = GenerationId::new(999).unwrap()
                }
                "part-number" => {
                    crossed.part.part_number += 1;
                    for s in &mut crossed.segments {
                        s.part_number += 1;
                    }
                }
                "payload-generation" => crossed.part.part_vid = GenerationId::new(999).unwrap(),
                "size" => crossed.part.size += 1,
                "ec" => crossed.part.ec_m += 1,
                "placement" => {
                    crossed.part.placement_cluster_epoch = ClusterEpoch::new(99).unwrap()
                }
                "segments" if count > 0 => {
                    crossed.segments.pop();
                }
                "segments" => continue,
                _ => unreachable!(),
            }
            let bad = MetadataCommandEnvelope::new(original.id(), P::CommitStreamPart(crossed));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_first_retirement(&pg, &topology(), &bad).is_err(),
                "{count}: {field}"
            );
            if matches!(field, "operation" | "bucket" | "key" | "epoch") {
                let context =
                    ContextualCommand::decode_field(bad, &[1, 0, 0], &topology()).unwrap();
                assert_eq!(context.terminal_slot_work(), TerminalSlotWork::Gated);
            }
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(introduction::state(&pg), before);
        }
        let next = part::next_attempt(&pg, &owner, count);
        let replacement = part::command(&pg, &next);
        part::apply(&pg, &replacement).unwrap();
        let context =
            ContextualCommand::decode_field(replacement.clone(), &[1, 0, 0], &topology()).unwrap();
        assert_eq!(
            context.terminal_slot_work(),
            TerminalSlotWork::PartReplacementPublication,
            "empty displaced parts still require their independent owner"
        );
        assert!(require_first_retirement(&pg, &topology(), &replacement).is_err());
        require_replacement_retirement(&pg, &topology(), &replacement).unwrap();
        require_first_retirement(&pg, &topology(), &original).unwrap();
    }
}
