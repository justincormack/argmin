// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::super::multipart::require_completion_retirement;
use super::*;
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, MetadataCommandEnvelope,
    MetadataCommandPayload as P,
};
use crate::node_runtime::pg_store::PgStore;
use crate::VersionId;

#[test]
fn staging_completion_terminal_customer_encryption_retains_exact_provisional_or_committed_lineage()
{
    for retain_provisional in [false, true] {
        let dir = test_util::tempdir();
        let mut template = fixture(multipart_target());
        let pg = PgStore::open(dir.path(), template.subject.object_pg.get()).unwrap();
        let encryption = crate::ObjectEncryption::SseCustomer(crate::SseCustomerObjectState::new(
            8,
            [9; crate::SSE_C_VALIDATOR_SALT_LEN],
            [10; crate::SSE_C_VALIDATOR_HMAC_LEN],
            [11; crate::SSE_C_WRAP_SALT_LEN],
            [12; crate::SSE_C_WRAP_NONCE_LEN],
            [13; crate::SSE_C_WRAPPED_DEK_LEN],
            [14; crate::SSE_C_SEGMENT_NONCE_PREFIX_LEN],
        ));
        introduction::seed_upload_with_encryption(&pg, &mut template, encryption.clone());
        pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        let selected = completion::new_attempt(&pg, &template, 1, 3, 1);
        part::apply(&pg, &part::command(&pg, &selected)).unwrap();
        completion::new_attempt(&pg, &template, 2, 15, 1);
        let original = completion::command(&pg, &selected, VersionId::Null);
        let P::CommitMultipartObject(mut command) = original.payload().clone() else {
            unreachable!()
        };
        if retain_provisional {
            command.object.encryption = encryption;
        }
        let command =
            MetadataCommandEnvelope::new(original.id(), P::CommitMultipartObject(command));
        completion::apply(&pg, &command).unwrap();
        require_completion_retirement(&pg, &topology(), &command).unwrap();
        let P::CommitMultipartObject(mut crossed) = command.payload().clone() else {
            unreachable!()
        };
        crossed.stream_uploads[0].encryption = crate::tests::metadata_only_test_encryption();
        let crossed = MetadataCommandEnvelope::new(command.id(), P::CommitMultipartObject(crossed));
        let before = introduction::state(&pg);
        assert!(require_completion_retirement(&pg, &topology(), &crossed).is_err());
        assert_eq!(introduction::state(&pg), before);
    }
}

fn prepare(pg: &PgStore, count: usize) -> MetadataCommandEnvelope {
    let owners = completion::setup(pg, count);
    let command = completion::command(pg, &owners[0], VersionId::Null);
    assert!(require_completion_retirement(pg, &topology(), &command).is_err());
    completion::apply(pg, &command).unwrap();
    require_completion_retirement(pg, &topology(), &command).unwrap();
    command
}

#[test]
fn staging_completion_terminal_rejects_missing_cleanup_without_mutation() {
    for count in [0, 2] {
        for damage in [
            "DELETE FROM payload_staging_owners WHERE part_number = 7",
            "DELETE FROM payload_staging_owners WHERE part_number = 15",
            "DELETE FROM payload_staging_resources WHERE role = 1 AND attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 7)",
            "DELETE FROM payload_staging_resources WHERE role = 0 AND attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 15)",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0 AND attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 7)",
            "UPDATE payload_staging_owners SET lifecycle = 0, generation_state = 1 WHERE part_number = 15",
            "INSERT INTO object_generation_reservations SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners WHERE part_number = 20",
            "UPDATE multipart_part_segments SET version_id = -1 WHERE part_number = 3",
        ] {
            if count == 0 && (damage.contains("segment_hash") || damage.contains("multipart_part_segments")) { continue; }
            let dir = test_util::tempdir();
            let pg = PgStore::open(dir.path(), fixture(multipart_target()).subject.object_pg.get()).unwrap();
            let command = prepare(&pg, count);
            let changes = pg.conn.total_changes();
            pg.conn.execute_batch(damage).unwrap();
            assert!(pg.conn.total_changes() > changes);
            if damage.starts_with("DELETE FROM payload_staging_owners") {
                super::super::multipart::completion_retirement::require_selected_custody(&pg, &topology(), &command).unwrap();
            }
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(require_completion_retirement(&pg, &topology(), &command).is_err(), "{count}/{damage}");
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_completion_terminal_rejects_crossed_omitted_and_session_manifests() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let pg = PgStore::open(
            dir.path(),
            fixture(multipart_target()).subject.object_pg.get(),
        )
        .unwrap();
        let original = prepare(&pg, count);
        for field in [
            "part-epoch",
            "part-vid",
            "duplicate-part",
            "selected-part",
            "part-orphan",
            "part-empty",
            "part-order",
            "session-id",
            "session-key",
            "session-encryption",
            "duplicate-session",
            "stream-orphan",
            "stream-empty",
            "stream-order",
        ] {
            if count == 0
                && matches!(
                    field,
                    "part-orphan"
                        | "part-empty"
                        | "part-order"
                        | "stream-orphan"
                        | "stream-empty"
                        | "stream-order"
                )
            {
                continue;
            }
            let P::CommitMultipartObject(mut command) = original.payload().clone() else {
                unreachable!()
            };
            match field {
                "part-epoch" => {
                    command.omitted_parts[0].placement_cluster_epoch =
                        ClusterEpoch::new(99).unwrap()
                }
                "part-vid" => command.omitted_parts[0].part_vid = GenerationId::new(9999).unwrap(),
                "duplicate-part" => command.omitted_parts.push(command.omitted_parts[0].clone()),
                "selected-part" => {
                    command.omitted_parts[0].part_number = command.parts[0].part_number
                }
                "part-orphan" => command.omitted_streaming_segments[0].part_number = 999,
                "part-empty" => command.omitted_streaming_segments.clear(),
                "part-order" => command.omitted_streaming_segments.swap(0, 1),
                "session-id" => {
                    command.stream_uploads[0].session_id =
                        crate::tests::stream_session_id("crossed")
                }
                "session-key" => {
                    command.stream_uploads[0].key = crate::tests::object_key("crossed")
                }
                "session-encryption" => {
                    let crate::ObjectEncryption::SseS3(state) =
                        &mut command.stream_uploads[0].encryption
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
                "duplicate-session" => command
                    .stream_uploads
                    .push(command.stream_uploads[0].clone()),
                "stream-orphan" => {
                    command.stream_upload_segments[0].session_id =
                        crate::tests::stream_session_id("crossed")
                }
                "stream-empty" => command.stream_upload_segments.clear(),
                "stream-order" => command.stream_upload_segments.swap(0, 1),
                _ => unreachable!(),
            }
            let command =
                MetadataCommandEnvelope::new(original.id(), P::CommitMultipartObject(command));
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            assert!(
                require_completion_retirement(&pg, &topology(), &command).is_err(),
                "{count}/{field}"
            );
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
        }
    }
}

#[test]
fn staging_completion_terminal_retains_displaced_standard_and_multipart_after_reclaim_and_restart()
{
    for kind in [0, 1, 3, 4] {
        for consumed in [false, true] {
            let dir = test_util::tempdir();
            let id = fixture(multipart_target()).subject.object_pg.get();
            let pg = PgStore::open(dir.path(), id).unwrap();
            let old = delete::source(&pg, kind, VersionId::Null);
            let deletion = delete::command(
                &pg,
                &old[0],
                VersionId::Null,
                DeleteObjectVersionMode::Specific,
            );
            let P::DeleteObjectVersion(delete) = deletion.payload() else {
                unreachable!()
            };
            let DeleteObjectVersionTarget::Live { payload, .. } = &delete.target else {
                unreachable!()
            };
            let incoming = completion_overwrite::incoming_upload(&pg, &old[0], 2);
            let command = completion_overwrite::command(
                &pg,
                &incoming,
                VersionId::Null,
                Some(payload.clone()),
            );
            completion::apply(&pg, &command).unwrap();
            if consumed {
                super::super::reclaim::apply_in_open_transaction(
                    &pg,
                    &topology(),
                    &reclaim::completion_from_delete(&deletion),
                )
                .unwrap();
            }
            require_completion_retirement(&pg, &topology(), &command).unwrap();
            pg.conn.execute_batch("COMMIT").unwrap();
            drop(pg);
            let pg = PgStore::open(dir.path(), id).unwrap();
            pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            let before = introduction::state(&pg);
            let changes = pg.conn.total_changes();
            require_completion_retirement(&pg, &topology(), &command).unwrap();
            assert_eq!(introduction::state(&pg), before);
            assert_eq!(pg.conn.total_changes(), changes);
            assert!(
                pg.conn
                    .execute(
                        "DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = 0",
                        [&old[0].subject.id.attempt]
                    )
                    .unwrap()
                    > 0
            );
            let before = introduction::state(&pg);
            assert!(
                require_completion_retirement(&pg, &topology(), &command).is_err(),
                "{kind}/{consumed}"
            );
            assert_eq!(introduction::state(&pg), before);
        }
    }
}
