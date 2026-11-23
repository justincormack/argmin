// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-upload custody, not physical deletion or permission to retire owners.
use super::super::multipart::{apply_in_open_transaction, require_abort_retirement};
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload as P};
use crate::node_runtime::pg_store::PgStore;

fn prepare(pg: &PgStore, count: usize) -> MetadataCommandEnvelope {
    let owners = completion::setup(pg, count);
    let command = abort::command(pg, &owners[0]);
    assert!(require_abort_retirement(pg, &topology(), &command).is_err());
    apply_in_open_transaction(pg, &topology(), &command).unwrap();
    require_abort_retirement(pg, &topology(), &command).unwrap();
    command
}

#[test]
fn staging_multipart_abort_retirement_preserves_all_owners_across_restart() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let id = fixture(multipart_target()).subject.object_pg.get();
        let pg = PgStore::open(dir.path(), id).unwrap();
        let command = prepare(&pg, count);
        let retained = introduction::state(&pg);
        pg.conn.execute_batch("COMMIT").unwrap();
        drop(pg);
        let pg = PgStore::open(dir.path(), id).unwrap();
        assert!(require_abort_retirement(&pg, &topology(), &command).is_err());
        pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        let changes = pg.conn.total_changes();
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        assert_eq!(
            context.terminal_slot_work(),
            TerminalSlotWork::MultipartAbort
        );
        context.require_slot_retirement_custody(&pg, 0).unwrap();
        assert_eq!(introduction::state(&pg), retained);
        assert_eq!(pg.conn.total_changes(), changes);
    }
}

#[test]
fn staging_multipart_abort_retirement_without_attempts_still_requires_upload_generation_fence() {
    let dir = test_util::tempdir();
    let mut template = fixture(multipart_target());
    let pg = PgStore::open(dir.path(), template.subject.object_pg.get()).unwrap();
    introduction::seed_upload(&pg, &mut template);
    let command = abort::command(&pg, &template);
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(require_abort_retirement(&pg, &topology(), &command).is_err());
    apply_in_open_transaction(&pg, &topology(), &command).unwrap();
    require_abort_retirement(&pg, &topology(), &command).unwrap();
    pg.conn
        .execute_batch("DELETE FROM object_write_counters")
        .unwrap();
    let before = introduction::state(&pg);
    assert!(require_abort_retirement(&pg, &topology(), &command).is_err());
    assert_eq!(introduction::state(&pg), before);
}

#[test]
fn staging_multipart_abort_retirement_rejects_damaged_custody_without_mutation() {
    for count in [0, 2] {
        for damage in [
            "DELETE FROM payload_staging_owners WHERE part_number = 11",
            "DELETE FROM payload_staging_owners WHERE part_number = 15",
            "DELETE FROM payload_staging_windows WHERE window_index = 0",
            "DELETE FROM payload_staging_participants WHERE shard_index = 0",
            "DELETE FROM payload_staging_resources WHERE role = 0",
            "DELETE FROM payload_staging_resources WHERE role = 1",
            "UPDATE payload_staging_owners SET generation_state = 1",
            "UPDATE payload_staging_owners SET lifecycle = 0 WHERE part_number = 20",
            "DELETE FROM object_write_counters",
            "UPDATE object_write_counters SET max_committed_generation = 1",
            "INSERT INTO object_generation_reservations SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0",
        ] {
            if count == 0 && damage.contains("segment_hash") { continue; }
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(multipart_target()).subject.object_pg.get()).unwrap();
            let command = prepare(&pg, count);
            let changes = pg.conn.total_changes();
            pg.conn.execute_batch(damage).unwrap();
            assert!(pg.conn.total_changes() > changes, "fault did not mutate rows: {damage}");
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_abort_retirement(&pg, &topology(), &command).is_err(), "{count}: {damage}");
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_multipart_abort_retirement_binds_parts_sessions_and_all_segment_rows() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(multipart_target()).subject.object_pg.get(),
        )
        .unwrap();
        let original = prepare(&pg, count);
        let P::AbortMultipartUpload(original_abort) = original.payload() else {
            unreachable!()
        };
        for field in [
            "part-vid",
            "part-size",
            "part-ec",
            "part-epoch",
            "duplicate-part",
            "session",
            "session-target",
            "session-encryption",
            "duplicate-session",
            "part-hash",
            "part-orphan",
            "part-empty",
            "part-order",
            "stream-hash",
            "stream-orphan",
            "stream-empty",
            "stream-order",
        ] {
            if count == 0
                && matches!(
                    field,
                    "part-hash"
                        | "part-orphan"
                        | "part-empty"
                        | "part-order"
                        | "stream-hash"
                        | "stream-orphan"
                        | "stream-empty"
                        | "stream-order"
                )
            {
                continue;
            }
            let mut crossed = original_abort.clone();
            let cleanup = &mut crossed.cleanup;
            match field {
                "part-vid" => cleanup.parts[0].part_vid = GenerationId::new(9999).unwrap(),
                "part-size" => cleanup.parts[0].size += 1,
                "part-ec" => cleanup.parts[0].ec_m += 1,
                "part-epoch" => {
                    cleanup.parts[0].placement_cluster_epoch = ClusterEpoch::new(99).unwrap()
                }
                "duplicate-part" => cleanup.parts.push(cleanup.parts[0].clone()),
                "session" => {
                    cleanup.stream_uploads[0].session_id =
                        crate::tests::stream_session_id("crossed")
                }
                "session-target" => {
                    cleanup.stream_uploads[0].target = crate::StreamUploadTarget::PutObject
                }
                "session-encryption" => {
                    let crate::ObjectEncryption::SseS3(state) =
                        &mut cleanup.stream_uploads[0].encryption
                    else {
                        unreachable!()
                    };
                    let mut nonce = *state.wrap_nonce();
                    nonce[0] ^= 1;
                    *state = crate::SseS3ObjectState::new(
                        state.wrapping_key_id(),
                        nonce,
                        *state.wrapped_dek(),
                        *state.segment_nonce_prefix(),
                    );
                }
                "duplicate-session" => cleanup
                    .stream_uploads
                    .push(cleanup.stream_uploads[0].clone()),
                "part-hash" => cleanup.streaming_segments[0].segment_okh[0] ^= 1,
                "part-orphan" => cleanup.streaming_segments[0].part_number = 999,
                "part-empty" => cleanup.streaming_segments.clear(),
                "part-order" => cleanup.streaming_segments.swap(0, 1),
                "stream-hash" => cleanup.stream_upload_segments[0].segment_okh[0] ^= 1,
                "stream-orphan" => {
                    cleanup.stream_upload_segments[0].session_id =
                        crate::tests::stream_session_id("crossed")
                }
                "stream-empty" => cleanup.stream_upload_segments.clear(),
                "stream-order" => cleanup.stream_upload_segments.swap(0, 1),
                _ => unreachable!(),
            }
            let command =
                MetadataCommandEnvelope::new(original.id(), P::AbortMultipartUpload(crossed));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_abort_retirement(&pg, &topology(), &command).is_err(),
                "{count}: {field}"
            );
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}
