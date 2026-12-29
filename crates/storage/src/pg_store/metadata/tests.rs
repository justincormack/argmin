// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::{CanonicalStateDigest, MetadataCommandLogHash};
use crate::metadata_command::{
    decode_metadata_command_envelope, MetadataCommandId, MetadataCommandLogIndex,
    MetadataTransferCommand, PendingMetadataCommandInspection,
};
use crate::node_runtime::traits::PgMetadataStore;
use crate::tests::metadata_only_test_encryption;
use crate::PgTopology;

#[path = "publication_model.rs"]
mod publication_model;

#[path = "reclaim_route_model.rs"]
mod reclaim_route_model;

#[path = "atomic_stream_creation_tests.rs"]
mod atomic_stream_creation;

#[path = "direct_put_introduction_evidence_tests.rs"]
mod direct_put_introduction_evidence;

#[path = "bucket_reservation_transfer_evidence_tests.rs"]
mod bucket_reservation_transfer_evidence;

fn test_owner() -> OwnerIdentity {
    OwnerIdentity::from_principal("owner")
}

#[test]
fn multipart_object_identity_rejects_negative_sql_values() {
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    for (kind, version, value) in [(1_i64, -1_i64, 1_i64), (1, 0, -1), (2, -1, 1), (2, 0, -1)] {
        let result =
            connection.query_row("SELECT ?1, ?2, ?3", params![kind, version, value], |row| {
                PgStore::parse_multipart_object_identity(row, 0, 1, 2)
            });
        assert!(
            matches!(result, Err(rusqlite::Error::FromSqlConversionFailure(..))),
            "kind={kind}, version={version}, value={value} unexpectedly decoded as {result:?}"
        );
    }
}

#[test]
fn multipart_upload_schema_rejects_invalid_identity_values() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("identity-schema-bucket");
    let key = trusted_object_key("object");
    let upload_id = crate::tests::multipart_upload_id("identity-schema-upload");
    PgMetadataStore::create_bucket(
        &store,
        &bucket,
        "owner",
        &CanonicalUserId::from_principal("owner"),
        &AclGrants::default(),
        false,
        false,
    )
    .unwrap();
    PgMetadataStore::create_multipart_upload(
        &store,
        &CreateMultipartUploadReq {
            upload_id: upload_id.clone(),
            bucket,
            key,
            tags: None,
            metadata_blob: SerializedMetadataBlob::default(),
            system_metadata_blob: SerializedSystemMetadataBlob::default(),
            initiator: test_owner(),
            owner: test_owner(),
            acl_grants: AclGrants::default(),
            public_read: false,
            object_lock: ObjectLockState::default(),
            checksum: None,
            encryption: metadata_only_test_encryption(),
        },
    )
    .unwrap();

    for (kind, version, value) in [(1_i64, -1_i64, 1_i64), (1, 0, -1), (2, -1, 1), (2, 0, -1)] {
        let result = store.conn.execute(
            "UPDATE multipart_uploads SET initiated_object_kind = ?1, \
             initiated_object_version_id = ?2, \
             initiated_object_generation_or_write_sequence = ?3 \
             WHERE upload_id = ?4",
            params![kind, version, value, upload_id.as_str()],
        );
        assert!(
            matches!(result, Err(rusqlite::Error::SqliteFailure(error, _)) if error.code == rusqlite::ErrorCode::ConstraintViolation),
            "kind={kind}, version={version}, value={value} unexpectedly passed schema validation: {result:?}"
        );
    }
}

#[test]
fn current_pg_schema_v22_checksum_tags_match_frozen_owner_encoding_and_require_version_bump() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    assert_eq!(
        store
            .conn
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap(),
        22
    );
    let bucket = trusted_bucket_name("checksum-tag-schema-bucket");
    let upload_id = crate::tests::multipart_upload_id("checksum-tag-schema-upload");
    PgMetadataStore::create_bucket(
        &store,
        &bucket,
        "owner",
        &CanonicalUserId::from_principal("owner"),
        &AclGrants::default(),
        false,
        false,
    )
    .unwrap();

    let checksum =
        MultipartChecksumConfig::new(ChecksumAlgorithm::Crc64nvme, Some(ChecksumType::FullObject))
            .unwrap();
    PgMetadataStore::create_multipart_upload(
        &store,
        &CreateMultipartUploadReq {
            upload_id: upload_id.clone(),
            bucket,
            key: trusted_object_key("object"),
            tags: None,
            metadata_blob: SerializedMetadataBlob::default(),
            system_metadata_blob: SerializedSystemMetadataBlob::default(),
            initiator: test_owner(),
            owner: test_owner(),
            acl_grants: AclGrants::default(),
            public_read: false,
            object_lock: ObjectLockState::default(),
            checksum: Some(checksum),
            encryption: metadata_only_test_encryption(),
        },
    )
    .unwrap();

    let stored_tags = store
        .conn
        .query_row(
            "SELECT checksum_algorithm, checksum_type FROM multipart_uploads WHERE upload_id = ?1",
            params![upload_id.as_str()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap();
    assert_eq!(stored_tags, (4, 1));
    assert_eq!(
        store.get_multipart_upload(&upload_id).unwrap().checksum,
        Some(checksum)
    );
}

fn create_bucket_probe_command(
    pg_id: u32,
    log_index: u64,
    bucket: BucketName,
    bucket_execution_generation: u64,
) -> MetadataCommandEnvelope {
    let owner = test_owner();
    let config = CreateBucketConfig {
        name: bucket.as_str(),
        owner_principal: &owner.principal,
        owner_canonical_id: &owner.canonical_id,
        acl_grants: &AclGrants::default(),
        public_read: false,
        public_write: false,
        versioning: BucketVersioningState::Disabled,
        object_lock: BucketObjectLockConfig::default(),
        ownership_controls: crate::BucketOwnershipControls {
            object_ownership: crate::BucketObjectOwnership::ObjectWriter,
        },
    };
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(pg_id),
            MetadataCommandLogIndex::new(log_index).unwrap(),
        ),
        MetadataCommandPayload::CreateBucket(
            CreateBucketCommand::from_config_for_test(&config, 123, bucket_execution_generation)
                .unwrap(),
        ),
    )
}

fn mark_bucket_deleting_probe_command(
    store: &PgStore,
    log_index: u64,
    bucket: &BucketName,
) -> MetadataCommandEnvelope {
    let current = store.head_bucket_record_raw(bucket).unwrap();
    let deleting_generation = store.next_bucket_execution_generation_candidate().unwrap();
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(store.pg_id),
            MetadataCommandLogIndex::new(log_index).unwrap(),
        ),
        MetadataCommandPayload::MarkBucketDeleting(MarkBucketDeletingCommand::from_bucket(
            current.with_execution_generation(deleting_generation),
        )),
    )
}

fn delete_finalized_bucket_probe_command(
    store: &PgStore,
    log_index: u64,
    bucket: &BucketName,
) -> MetadataCommandEnvelope {
    let deleting = store.head_bucket_record_raw(bucket).unwrap();
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(store.pg_id),
            MetadataCommandLogIndex::new(log_index).unwrap(),
        ),
        MetadataCommandPayload::DeleteFinalizedBucket(DeleteFinalizedBucketCommand::new(
            bucket.clone(),
            deleting.bucket_execution_generation,
            deleting.bucket_incarnation_generation,
        )),
    )
}

fn apply_delete_finalized_bucket_probe_command(
    store: &PgStore,
    node_id: u32,
    log_index: u64,
    bucket: &BucketName,
) -> MetadataCommandReplicaState {
    let command = delete_finalized_bucket_probe_command(store, log_index, bucket);
    store
        .apply_metadata_command_and_record(node_id, &command)
        .unwrap()
}

fn rebase_probe_commands(
    cluster_epoch: ClusterEpoch,
    pg_id: PgId,
    commands: &[MetadataCommandEnvelope],
) -> Vec<MetadataCommandEnvelope> {
    commands
        .iter()
        .map(|command| {
            MetadataCommandEnvelope::new(
                MetadataCommandId::new(cluster_epoch, pg_id, command.id().log_index()),
                command.payload().clone(),
            )
        })
        .collect()
}

fn metadata_transfer_commands(
    commands: Vec<MetadataCommandEnvelope>,
    post_state_digests: &[u64],
) -> Vec<MetadataTransferCommand> {
    assert_eq!(commands.len(), post_state_digests.len());
    commands
        .into_iter()
        .zip(post_state_digests.iter().copied())
        .map(|(command, post_state_digest)| MetadataTransferCommand {
            command,
            pre_state_digest: CanonicalStateDigest::for_test(0),
            post_state_digest: CanonicalStateDigest::for_test(post_state_digest),
        })
        .collect()
}

fn test_bucket_write_reservation_proof(
    bucket: &BucketName,
    key: &ObjectKey,
    operation_kind: &str,
) -> BucketWriteReservationProof {
    BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: format!("{operation_kind}-proof"),
        owner_token: format!("{operation_kind}-proof-owner"),
        cluster_epoch: ClusterEpoch::INITIAL,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: operation_kind.to_string(),
        created_at: 1,
        lease_deadline: 2,
        target_context: Some(key.as_str().to_string()),
    }
}

fn create_probe_bucket_direct(store: &PgStore, bucket: &BucketName) {
    let owner = test_owner();
    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &AclGrants::default(),
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();
}

fn put_probe_lifecycle_direct(store: &PgStore, bucket: &BucketName) {
    store
        .put_bucket_subresource(
            bucket,
            PutBucketSubresource {
                kind: BucketSubresourceKind::Lifecycle,
                body: "<LifecycleConfiguration/>",
                aux: BucketSubresourceAux::None,
            },
        )
        .unwrap();
}

fn put_probe_bucket_tags_direct(store: &PgStore, bucket: &BucketName) {
    let tags = SerializedBucketTagSet::from_tag_set(
        s3_types::TagSet::from_pairs(
            vec![("key".to_string(), "value".to_string())],
            s3_types::MAX_BUCKET_TAGS,
        )
        .unwrap(),
    )
    .unwrap();
    store
        .put_bucket_subresource(bucket, PutBucketSubresource::tagging(&tags))
        .unwrap();
}

#[test]
fn create_bucket_with_config_persists_required_ownership_controls() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("raw-create-ownership");
    let owner = test_owner();
    let acl_grants = AclGrants::default();
    let ownership_controls = crate::BucketOwnershipControls {
        object_ownership: crate::BucketObjectOwnership::BucketOwnerPreferred,
    };

    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls,
        })
        .unwrap();

    assert_eq!(
        store
            .head_bucket_record_raw(&bucket)
            .unwrap()
            .ownership_controls,
        Some(ownership_controls)
    );
}

#[test]
fn lifecycle_sweep_claim_is_bucket_incarnation_owner_and_expires() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("lifecycle-claim-bucket");
    create_probe_bucket_direct(&store, &bucket);
    put_probe_lifecycle_direct(&store, &bucket);
    let record = store.head_bucket_record_raw(&bucket).unwrap();

    let first = store
        .acquire_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("active bucket should be lifecycle-claimable");
    assert_eq!(first.claim_id, "claim-a");
    assert_eq!(first.pg_id, 12);
    assert_eq!(first.claimed_at, 10);
    assert_eq!(first.heartbeat_at, 10);
    assert_eq!(first.attempt_count, 1);

    assert!(
        store
            .acquire_lifecycle_sweep_claim(
                &bucket,
                record.bucket_incarnation_generation,
                "claim-b",
                "owner-b",
                ClusterEpoch::INITIAL,
                11,
                Some(30),
                11,
            )
            .unwrap()
            .is_none(),
        "non-expired lifecycle claim must block another owner"
    );

    let idempotent = store
        .acquire_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            12,
            Some(40),
            12,
        )
        .unwrap()
        .expect("same owner should reacquire idempotently");
    assert_eq!(idempotent, first);

    let heartbeat = store
        .heartbeat_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            15,
            Some(25),
        )
        .unwrap();
    assert_eq!(heartbeat.claim_id, "claim-a");
    assert_eq!(heartbeat.heartbeat_at, 15);
    assert_eq!(heartbeat.lease_deadline, Some(25));

    let errored = store
        .record_lifecycle_sweep_claim_error(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            "candidate scan failed",
        )
        .unwrap();
    assert_eq!(errored.claim_id, "claim-a");
    assert_eq!(errored.last_error.as_deref(), Some("candidate scan failed"));

    let stale_error_record = store
        .record_lifecycle_sweep_claim_error(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-b",
            ClusterEpoch::INITIAL,
            "wrong owner",
        )
        .unwrap_err();
    assert!(matches!(
        stale_error_record,
        MetadataError::ReclaimClaimConflict { .. }
    ));

    let stolen = store
        .acquire_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            26,
            Some(40),
            26,
        )
        .unwrap()
        .expect("expired lifecycle claim should be stealable");
    assert_eq!(stolen.claim_id, "claim-b");
    assert_eq!(stolen.attempt_count, 2);
    assert_eq!(
        stolen.last_error.as_deref(),
        Some("candidate scan failed"),
        "stealing an expired lifecycle claim should preserve retry context"
    );

    let stale_release = store
        .release_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        stale_release,
        MetadataError::ReclaimClaimConflict { .. }
    ));

    store
        .release_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
    let missing_release = store
        .release_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        missing_release,
        MetadataError::ReclaimClaimNotFound { .. }
    ));
}

#[test]
fn lifecycle_sweep_claim_rejects_deleting_or_drained_bucket() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let drained = trusted_bucket_name("lifecycle-drained-bucket");
    let deleting = trusted_bucket_name("lifecycle-deleting-bucket");
    create_probe_bucket_direct(&store, &drained);
    create_probe_bucket_direct(&store, &deleting);
    put_probe_lifecycle_direct(&store, &drained);
    put_probe_lifecycle_direct(&store, &deleting);
    let drained_record = store.head_bucket_record_raw(&drained).unwrap();
    store
        .begin_durable_bucket_write_drain(
            &drained,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            10,
            30,
        )
        .unwrap();

    assert!(
        store
            .acquire_lifecycle_sweep_claim(
                &drained,
                drained_record.bucket_incarnation_generation,
                "claim",
                "owner",
                ClusterEpoch::INITIAL,
                11,
                Some(30),
                11,
            )
            .unwrap()
            .is_none(),
        "active delete drains must fence lifecycle claims"
    );

    store.mark_bucket_deleting(&deleting).unwrap();
    let deleting_record = store.head_bucket_record_raw(&deleting).unwrap();
    assert!(
        store
            .acquire_lifecycle_sweep_claim(
                &deleting,
                deleting_record.bucket_incarnation_generation,
                "claim",
                "owner",
                ClusterEpoch::INITIAL,
                11,
                Some(30),
                11,
            )
            .unwrap()
            .is_none(),
        "Deleting buckets must not be lifecycle-claimable"
    );
}

#[test]
fn bucket_delete_attempt_outcome_records_last_state() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("delete-attempt-outcome-bucket");
    create_probe_bucket_direct(&store, &bucket);

    let drain = store
        .begin_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            10,
            100,
        )
        .unwrap();
    let first = BucketDeleteAttemptOutcomeRecord {
        bucket: bucket.clone(),
        drain_id: drain.drain_id.clone(),
        cluster_epoch: drain.cluster_epoch,
        bucket_execution_generation: drain.bucket_execution_generation,
        outcome: BucketDeleteAttemptOutcomeKind::Retryable,
        phase: BucketDeleteAttemptPhase::PostReservationObjectDrain,
        detail: "route expired".to_string(),
        post_reservation_next_object_pg_id: Some(7),
        stream_cleanup_next_object_pg_id: Some(8),
        stream_cleanup_next_session_id_marker: Some(SessionId::try_from("ab".repeat(16)).unwrap()),
        stream_cleanup_aborted_uploads: true,
        final_visibility_next_object_pg_id: Some(9),
        finalizer_next_object_pg_id: Some(9),
        updated_at: 11,
    };
    store.record_bucket_delete_attempt_outcome(&first).unwrap();
    assert_eq!(
        store.bucket_delete_attempt_outcome(&bucket).unwrap(),
        Some(first.clone())
    );

    let second = BucketDeleteAttemptOutcomeRecord {
        outcome: BucketDeleteAttemptOutcomeKind::MarkDeleting,
        phase: BucketDeleteAttemptPhase::MarkDeleting,
        detail: "mark bucket deleting applied".to_string(),
        updated_at: 12,
        ..first
    };
    store.record_bucket_delete_attempt_outcome(&second).unwrap();
    assert_eq!(
        store.bucket_delete_attempt_outcome(&bucket).unwrap(),
        Some(second)
    );
}

#[test]
fn bucket_write_drain_heartbeat_fences_stale_delete_owner() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("delete-drain-heartbeat-bucket");
    let expired_bucket = trusted_bucket_name("expired-delete-drain-heartbeat-bucket");
    create_probe_bucket_direct(&store, &bucket);
    create_probe_bucket_direct(&store, &expired_bucket);

    let record = store
        .begin_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            10,
            100,
        )
        .unwrap();
    let renewed = store
        .heartbeat_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            record.bucket_execution_generation,
            200,
            50,
        )
        .unwrap();
    assert_eq!(renewed.lease_deadline, 200);
    let stale_clear = store.clear_durable_bucket_write_drain(
        &bucket,
        &record.drain_id,
        &record.owner_token,
        record.cluster_epoch,
        record.bucket_execution_generation,
        record.lease_deadline,
    );
    assert!(matches!(
        stale_clear,
        Err(MetadataError::BucketWriteDrainNotFound { .. })
    ));
    assert_eq!(
        store
            .durable_bucket_write_drain(&bucket)
            .unwrap()
            .map(|drain| drain.lease_deadline),
        Some(200),
        "stale clear must not remove a renewed live delete drain"
    );

    let wrong_owner = store
        .heartbeat_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "other-owner",
            ClusterEpoch::INITIAL,
            record.bucket_execution_generation,
            300,
            60,
        )
        .unwrap_err();
    assert!(matches!(
        wrong_owner,
        MetadataError::BucketWriteDrainConflict { .. }
    ));

    let expired = store
        .begin_durable_bucket_write_drain(
            &expired_bucket,
            "expired-delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            10,
            20,
        )
        .unwrap();
    let expired_heartbeat = store
        .heartbeat_durable_bucket_write_drain(
            &expired_bucket,
            "expired-delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            expired.bucket_execution_generation,
            200,
            20,
        )
        .unwrap_err();
    assert!(matches!(
        expired_heartbeat,
        MetadataError::BucketWriteDrainConflict { .. }
    ));

    store.mark_bucket_deleting(&bucket).unwrap();
    let inactive_bucket = store
        .heartbeat_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            record.bucket_execution_generation,
            400,
            70,
        )
        .unwrap_err();
    assert!(matches!(
        inactive_bucket,
        MetadataError::BucketWriteDrainConflict { .. }
    ));
}

#[test]
fn pending_bucket_command_atomically_protects_explicit_and_expired_drain_clear() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("pending-command-protected-delete-drain");
    create_probe_bucket_direct(&store, &bucket);
    let now = crate::clock::current_time_millis();
    let lease_deadline = now.saturating_add(60_000);
    let drain = store
        .begin_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            now,
            lease_deadline,
        )
        .unwrap();
    let current = store.head_bucket_record_raw(&bucket).unwrap();
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(12),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::MarkBucketDeleting(MarkBucketDeletingCommand::from_bucket(
            current.with_execution_generation(
                store.next_bucket_execution_generation_candidate().unwrap(),
            ),
        )),
    );
    store
        .record_bucket_delete_attempt_outcome(&BucketDeleteAttemptOutcomeRecord {
            bucket: bucket.clone(),
            drain_id: drain.drain_id.clone(),
            cluster_epoch: drain.cluster_epoch,
            bucket_execution_generation: drain.bucket_execution_generation,
            outcome: BucketDeleteAttemptOutcomeKind::Retryable,
            phase: BucketDeleteAttemptPhase::FinalVisibilityProven,
            detail: "final visibility proven".to_string(),
            post_reservation_next_object_pg_id: None,
            stream_cleanup_next_object_pg_id: None,
            stream_cleanup_next_session_id_marker: None,
            stream_cleanup_aborted_uploads: false,
            final_visibility_next_object_pg_id: None,
            finalizer_next_object_pg_id: None,
            updated_at: 15,
        })
        .unwrap();
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();

    store
        .clear_durable_bucket_write_drain(
            &bucket,
            &drain.drain_id,
            &drain.owner_token,
            drain.cluster_epoch,
            drain.bucket_execution_generation,
            drain.lease_deadline,
        )
        .unwrap();
    assert_eq!(
        store.durable_bucket_write_drain(&bucket).unwrap(),
        Some(drain.clone()),
        "an explicit rollback must not clear a drain protected by a pending command"
    );
    assert!(
        store
            .clear_expired_durable_bucket_write_drain(&bucket, lease_deadline.saturating_add(1))
            .unwrap()
            .is_none(),
        "lease expiry must not clear a drain protected by a pending command"
    );
    assert_eq!(
        store.durable_bucket_write_drain(&bucket).unwrap(),
        Some(drain.clone())
    );

    assert!(store.test_clear_pending_metadata_command_slot().unwrap());
    store
        .clear_durable_bucket_write_drain(
            &bucket,
            &drain.drain_id,
            &drain.owner_token,
            drain.cluster_epoch,
            drain.bucket_execution_generation,
            drain.lease_deadline,
        )
        .unwrap();
    assert!(store.durable_bucket_write_drain(&bucket).unwrap().is_none());
}

#[test]
fn cleared_bucket_drain_atomically_rejects_late_mark_pending_install() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("cleared-before-mark-install");
    create_probe_bucket_direct(&store, &bucket);
    let drain = store
        .begin_durable_bucket_write_drain(
            &bucket,
            "delete-drain",
            "delete-owner",
            ClusterEpoch::INITIAL,
            10,
            crate::clock::current_time_millis().saturating_add(60_000),
        )
        .unwrap();
    store
        .record_bucket_delete_attempt_outcome(&BucketDeleteAttemptOutcomeRecord {
            bucket: bucket.clone(),
            drain_id: drain.drain_id.clone(),
            cluster_epoch: drain.cluster_epoch,
            bucket_execution_generation: drain.bucket_execution_generation,
            outcome: BucketDeleteAttemptOutcomeKind::Retryable,
            phase: BucketDeleteAttemptPhase::FinalVisibilityProven,
            detail: "final visibility proven".to_string(),
            post_reservation_next_object_pg_id: None,
            stream_cleanup_next_object_pg_id: None,
            stream_cleanup_next_session_id_marker: None,
            stream_cleanup_aborted_uploads: false,
            final_visibility_next_object_pg_id: None,
            finalizer_next_object_pg_id: None,
            updated_at: 15,
        })
        .unwrap();
    let current = store.head_bucket_record_raw(&bucket).unwrap();
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(12),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::MarkBucketDeleting(MarkBucketDeletingCommand::from_bucket(
            current.with_execution_generation(
                store.next_bucket_execution_generation_candidate().unwrap(),
            ),
        )),
    );

    store
        .clear_durable_bucket_write_drain(
            &bucket,
            &drain.drain_id,
            &drain.owner_token,
            drain.cluster_epoch,
            drain.bucket_execution_generation,
            drain.lease_deadline,
        )
        .unwrap();
    let error = store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap_err();

    assert!(matches!(
        error,
        StoreError::MetadataCommandContention {
            context: "mark bucket deleting drain authorization changed before pending install"
        }
    ));
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_none(),
        "a mark command must not become recoverable after its drain was cleared"
    );
    assert_eq!(
        store.head_bucket_record_raw(&bucket).unwrap().state,
        BucketState::Active
    );
}

#[test]
fn lifecycle_sweep_roots_include_expired_claim_before_earlier_bucket() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket_a = trusted_bucket_name("lifecycle-root-a");
    let bucket_b = trusted_bucket_name("lifecycle-root-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    put_probe_lifecycle_direct(&store, &bucket_b);
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    store
        .acquire_lifecycle_sweep_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("later lifecycle bucket should be claimable");

    put_probe_lifecycle_direct(&store, &bucket_a);
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    assert_eq!(
        store.get_lifecycle_sweep_roots(21, 16).unwrap(),
        vec![
            LifecycleSweepRoot {
                bucket: bucket_b.clone(),
                bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::ExpiredClaim,
            },
            LifecycleSweepRoot {
                bucket: bucket_a,
                bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::LifecycleConfig,
            },
        ],
        "expired lifecycle claim work must be rediscovered before unrelated roots"
    );
    assert_eq!(
        store.get_lifecycle_sweep_roots(21, 1).unwrap(),
        vec![LifecycleSweepRoot {
            bucket: bucket_b,
            bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
            source: LifecycleSweepRootSource::ExpiredClaim,
        }],
        "claim recovery must not be hidden by an earlier lifecycle bucket"
    );
}

#[test]
fn lifecycle_sweep_roots_skip_busy_null_deadline_claim() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket_a = trusted_bucket_name("lifecycle-null-root-a");
    let bucket_b = trusted_bucket_name("lifecycle-null-root-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    put_probe_lifecycle_direct(&store, &bucket_b);
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    store
        .acquire_lifecycle_sweep_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            10,
            None,
            10,
        )
        .unwrap()
        .expect("later lifecycle bucket should be claimable");

    assert_eq!(
        store.get_lifecycle_sweep_roots(21, 16).unwrap(),
        vec![LifecycleSweepRoot {
            bucket: bucket_b.clone(),
            bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
            source: LifecycleSweepRootSource::BusyClaim,
        }],
        "non-expiring lifecycle claims should surface as busy work, not disappear from the scan"
    );

    put_probe_lifecycle_direct(&store, &bucket_a);
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    assert_eq!(
        store.get_lifecycle_sweep_roots(21, 16).unwrap(),
        vec![
            LifecycleSweepRoot {
                bucket: bucket_b,
                bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::BusyClaim,
            },
            LifecycleSweepRoot {
                bucket: bucket_a,
                bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::LifecycleConfig,
            },
        ],
        "busy claimed buckets should not hide unrelated unclaimed lifecycle roots"
    );
}

#[test]
fn lifecycle_sweep_old_incarnation_busy_claim_does_not_block_current_incarnation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let bucket = trusted_bucket_name("lifecycle-recreated-bucket");
    create_probe_bucket_direct(&store, &bucket);
    put_probe_lifecycle_direct(&store, &bucket);
    let record = store.head_bucket_record_raw(&bucket).unwrap();
    let old_incarnation = record.bucket_incarnation_generation.saturating_sub(1);

    store
        .test_insert_lifecycle_sweep_claim(
            &bucket,
            old_incarnation,
            "old-claim",
            "old-owner",
            ClusterEpoch::INITIAL,
            None,
        )
        .unwrap();

    assert_eq!(
        store.get_lifecycle_sweep_roots(10, 16).unwrap(),
        vec![LifecycleSweepRoot {
            bucket: bucket.clone(),
            bucket_incarnation_generation: record.bucket_incarnation_generation,
            source: LifecycleSweepRootSource::LifecycleConfig,
        }],
        "non-expiring old-incarnation claims must not hide the current lifecycle root"
    );

    let current_claim = store
        .acquire_lifecycle_sweep_claim(
            &bucket,
            record.bucket_incarnation_generation,
            "current-claim",
            "current-owner",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("current incarnation must be claimable despite stale old-incarnation claim");
    assert_eq!(current_claim.claim_id, "current-claim");
}

#[test]
fn lifecycle_sweep_roots_clear_expired_stale_claims_before_limit() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 12).unwrap();
    let stale_bucket = trusted_bucket_name("lifecycle-stale-claim");
    let recreated_bucket = trusted_bucket_name("lifecycle-recreated-expired");
    let valid_bucket = trusted_bucket_name("lifecycle-valid-root");
    create_probe_bucket_direct(&store, &stale_bucket);
    create_probe_bucket_direct(&store, &recreated_bucket);
    create_probe_bucket_direct(&store, &valid_bucket);
    put_probe_lifecycle_direct(&store, &recreated_bucket);
    put_probe_lifecycle_direct(&store, &valid_bucket);
    let stale_record = store.head_bucket_record_raw(&stale_bucket).unwrap();
    let recreated_record = store.head_bucket_record_raw(&recreated_bucket).unwrap();
    let valid_record = store.head_bucket_record_raw(&valid_bucket).unwrap();

    store
        .test_insert_lifecycle_sweep_claim(
            &stale_bucket,
            stale_record.bucket_incarnation_generation,
            "stale-no-work",
            "owner",
            ClusterEpoch::INITIAL,
            Some(10),
        )
        .unwrap();
    store
        .test_insert_lifecycle_sweep_claim(
            &recreated_bucket,
            recreated_record
                .bucket_incarnation_generation
                .saturating_sub(1),
            "stale-incarnation",
            "owner",
            ClusterEpoch::INITIAL,
            Some(10),
        )
        .unwrap();

    assert_eq!(
        store.get_lifecycle_sweep_roots(11, 1).unwrap(),
        vec![LifecycleSweepRoot {
            bucket: recreated_bucket.clone(),
            bucket_incarnation_generation: recreated_record.bucket_incarnation_generation,
            source: LifecycleSweepRootSource::LifecycleConfig,
        }],
        "stale expired lifecycle claims must not fill the expired-root scan limit"
    );
    assert_eq!(
        store.get_lifecycle_sweep_roots(11, 16).unwrap(),
        vec![
            LifecycleSweepRoot {
                bucket: recreated_bucket,
                bucket_incarnation_generation: recreated_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::LifecycleConfig,
            },
            LifecycleSweepRoot {
                bucket: valid_bucket,
                bucket_incarnation_generation: valid_record.bucket_incarnation_generation,
                source: LifecycleSweepRootSource::LifecycleConfig,
            },
        ],
    );
    assert!(
        store
            .acquire_lifecycle_sweep_claim(
                &stale_bucket,
                stale_record.bucket_incarnation_generation,
                "new-claim",
                "owner",
                ClusterEpoch::INITIAL,
                12,
                Some(20),
                12,
            )
            .unwrap()
            .is_none(),
        "active buckets without lifecycle or aborting uploads should not be claimable"
    );
}

#[test]
fn object_payload_reclaim_claim_is_single_owner_and_expires() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 9).unwrap();
    let bucket = trusted_bucket_name("claim-bucket");
    let key = trusted_object_key("object");
    let generation_id = GenerationId::new(11).unwrap();

    assert!(
        store
            .acquire_object_payload_reclaim_claim(
                &bucket,
                3,
                &key,
                generation_id,
                ObjectPayloadReclaimKind::ObjectSegments,
                "claim-a",
                "owner-a",
                ClusterEpoch::INITIAL,
                AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
                10,
                Some(20),
                10,
            )
            .unwrap()
            .is_none(),
        "claim must not be acquired without a durable reclaim root"
    );

    store
        .put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 1,
            segments: Vec::new(),
        })
        .unwrap();

    let first = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("first worker should acquire claim");
    assert_eq!(first.claim_id, "claim-a");
    assert_eq!(first.pg_id, 9);
    assert_eq!(first.attempt_count, 1);

    assert!(
        store
            .acquire_object_payload_reclaim_claim(
                &bucket,
                3,
                &key,
                generation_id,
                ObjectPayloadReclaimKind::ObjectSegments,
                "claim-b",
                "owner-b",
                ClusterEpoch::INITIAL,
                AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
                11,
                Some(30),
                11,
            )
            .unwrap()
            .is_none(),
        "non-expired claim must block another owner"
    );

    let idempotent = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            12,
            Some(40),
            12,
        )
        .unwrap()
        .expect("same owner should reacquire idempotently");
    assert_eq!(idempotent.claim_id, "claim-a");
    assert_eq!(idempotent.owner_token, "owner-a");
    assert_eq!(idempotent.claimed_at, 12);
    assert_eq!(idempotent.lease_deadline, Some(40));
    assert_eq!(idempotent.attempt_count, 1);

    let adopted = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-c",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            13,
            Some(50),
            13,
        )
        .unwrap()
        .expect("same owner should adopt its exact retained claim");
    assert_eq!(adopted.claim_id, "claim-a");
    assert_eq!(adopted.owner_token, "owner-a");
    assert_eq!(adopted.claimed_at, 13);
    assert_eq!(adopted.lease_deadline, Some(50));
    assert_eq!(adopted.attempt_count, 1);

    let stolen = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            51,
            Some(70),
            51,
        )
        .unwrap()
        .expect("expired claim should be stealable");
    assert_eq!(stolen.claim_id, "claim-b");
    assert_eq!(stolen.attempt_count, 2);

    let stale_release = store
        .release_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        stale_release,
        MetadataError::ReclaimClaimConflict { .. }
    ));

    store
        .release_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
    let missing_release = store
        .release_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        missing_release,
        MetadataError::ReclaimClaimNotFound { .. }
    ));
}

#[test]
fn object_payload_reclaim_claim_expiry_before_replacement_preserves_existing_claim() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 9).unwrap();
    let bucket = trusted_bucket_name("claim-effect-expiry-bucket");
    let key = trusted_object_key("object");
    let generation_id = GenerationId::new(11).unwrap();
    store
        .put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 1,
            segments: Vec::new(),
        })
        .unwrap();

    let original = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            1_000,
            Some(1_500),
            1_000,
        )
        .unwrap()
        .expect("initial worker should acquire claim");

    let clock = crate::clock::test_time_override_guard(1_000);
    let hook_clock = clock.control();
    store.test_install_before_object_payload_reclaim_claim_effect_check_hook(move || {
        hook_clock.set(4_500);
    });
    let error = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            3,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::bounded(ClusterEpoch::INITIAL, 5_000, 4_000),
            2_000,
            Some(3_000),
            2_000,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        MetadataError::RouteEffectRejected {
            source: StoreError::RouteMapExpired { .. }
        }
    ));
    assert_eq!(
        store.object_payload_reclaim_claim().unwrap(),
        Some(original),
        "expiry after reading an expired claim must roll back before deleting it"
    );
}

#[test]
fn object_payload_reclaim_claim_release_is_bucket_incarnation_fenced() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 10).unwrap();
    let bucket = trusted_bucket_name("claim-incarnation-bucket");
    let key = trusted_object_key("object");
    let generation_id = GenerationId::new(12).unwrap();
    store
        .put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
            bucket: bucket.clone(),
            key: key.clone(),
            generation_id,
            created_at: 1,
            segments: Vec::new(),
        })
        .unwrap();

    store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            7,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim",
            "owner",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            10,
            None,
            10,
        )
        .unwrap()
        .expect("claim should be acquired");

    let wrong_incarnation = store
        .release_object_payload_reclaim_claim(
            &bucket,
            8,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim",
            "owner",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        wrong_incarnation,
        MetadataError::ReclaimClaimConflict { .. }
    ));

    store
        .release_object_payload_reclaim_claim(
            &bucket,
            7,
            &key,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim",
            "owner",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
}

#[test]
fn object_payload_reclaim_claim_does_not_clear_expired_different_root() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 10).unwrap();
    let bucket = trusted_bucket_name("claim-different-root-bucket");
    let key_a = trusted_object_key("object-a");
    let key_b = trusted_object_key("object-b");
    let generation_id = GenerationId::new(12).unwrap();
    for key in [&key_a, &key_b] {
        store
            .put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 1,
                segments: Vec::new(),
            })
            .unwrap();
    }

    let first = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            7,
            &key_a,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("first root should be claimable");
    assert_eq!(first.claim_id, "claim-a");

    assert!(
        store
            .acquire_object_payload_reclaim_claim(
                &bucket,
                7,
                &key_b,
                generation_id,
                ObjectPayloadReclaimKind::ObjectSegments,
                "claim-b",
                "owner-b",
                ClusterEpoch::INITIAL,
                AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
                21,
                Some(40),
                21,
            )
            .unwrap()
            .is_none(),
        "expired different-root claim must remain the PG work-class owner"
    );

    let still_owned = store
        .acquire_object_payload_reclaim_claim(
            &bucket,
            7,
            &key_a,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::INITIAL),
            22,
            Some(50),
            22,
        )
        .unwrap()
        .expect("original claim identity must remain visible");
    assert_eq!(still_owned.claim_id, first.claim_id);
    assert_eq!(still_owned.owner_token, first.owner_token);
    assert_eq!(still_owned.claimed_at, 22);
    assert_eq!(still_owned.lease_deadline, Some(50));
    assert_eq!(still_owned.attempt_count, first.attempt_count);

    store
        .release_object_payload_reclaim_claim(
            &bucket,
            7,
            &key_a,
            generation_id,
            ObjectPayloadReclaimKind::ObjectSegments,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
}

#[test]
fn bucket_delete_finalize_claim_requires_deleting_bucket_and_incarnation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket = trusted_bucket_name("finalize-claim-bucket");
    create_probe_bucket_direct(&store, &bucket);
    let active = store.head_bucket_record_raw(&bucket).unwrap();

    assert!(
        store
            .acquire_bucket_delete_finalize_claim(
                &bucket,
                active.bucket_incarnation_generation,
                "claim-a",
                "owner-a",
                ClusterEpoch::INITIAL,
                10,
                Some(20),
                10,
            )
            .unwrap()
            .is_none(),
        "active buckets must not be finalizer-claimable"
    );

    store.mark_bucket_deleting(&bucket).unwrap();
    let deleting = store.head_bucket_record_raw(&bucket).unwrap();
    let first = store
        .acquire_bucket_delete_finalize_claim(
            &bucket,
            deleting.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("deleting bucket should be finalizer-claimable");
    assert_eq!(first.claim_id, "claim-a");
    assert_eq!(first.pg_id, 11);
    assert_eq!(first.attempt_count, 1);

    assert!(
        store
            .acquire_bucket_delete_finalize_claim(
                &bucket,
                deleting.bucket_incarnation_generation,
                "claim-b",
                "owner-b",
                ClusterEpoch::INITIAL,
                11,
                Some(30),
                11,
            )
            .unwrap()
            .is_none(),
        "non-expired finalizer claim must block another owner"
    );

    let wrong_incarnation = store
        .release_bucket_delete_finalize_claim(
            &bucket,
            deleting.bucket_incarnation_generation + 1,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        wrong_incarnation,
        MetadataError::ReclaimClaimNotFound { .. }
    ));

    let stolen = store
        .acquire_bucket_delete_finalize_claim(
            &bucket,
            deleting.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            21,
            Some(40),
            21,
        )
        .unwrap()
        .expect("expired finalizer claim should be stealable");
    assert_eq!(stolen.claim_id, "claim-b");
    assert_eq!(stolen.attempt_count, 2);

    store
        .release_bucket_delete_finalize_claim(
            &bucket,
            deleting.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
}

#[test]
fn delete_finalized_bucket_clears_finalizer_claim() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-claim-clear-a");
    let bucket_b = trusted_bucket_name("finalize-claim-clear-b");
    let create_a = create_bucket_probe_command(11, 1, bucket_a.clone(), 1);
    store
        .apply_metadata_command_and_record(0, &create_a)
        .unwrap();
    let mark_a = mark_bucket_deleting_probe_command(&store, 2, &bucket_a);
    store.apply_metadata_command_and_record(0, &mark_a).unwrap();
    let deleting_a = store.head_bucket_record_raw(&bucket_a).unwrap();
    store
        .acquire_bucket_delete_finalize_claim(
            &bucket_a,
            deleting_a.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            10,
            Some(70_000),
            10,
        )
        .unwrap()
        .expect("deleting bucket should be finalizer-claimable");

    apply_delete_finalized_bucket_probe_command(&store, 0, 3, &bucket_a);
    let released = store
        .release_bucket_delete_finalize_claim(
            &bucket_a,
            deleting_a.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap_err();
    assert!(matches!(
        released,
        MetadataError::ReclaimClaimNotFound { .. }
    ));

    let create_b = create_bucket_probe_command(11, 4, bucket_b.clone(), 4);
    store
        .apply_metadata_command_and_record(0, &create_b)
        .unwrap();
    let mark_b = mark_bucket_deleting_probe_command(&store, 5, &bucket_b);
    store.apply_metadata_command_and_record(0, &mark_b).unwrap();
    let deleting_b = store.head_bucket_record_raw(&bucket_b).unwrap();
    assert!(
        store
            .acquire_bucket_delete_finalize_claim(
                &bucket_b,
                deleting_b.bucket_incarnation_generation,
                "claim-b",
                "owner-b",
                ClusterEpoch::INITIAL,
                11,
                Some(70_000),
                11,
            )
            .unwrap()
            .is_some(),
        "finalized bucket deletion must clear its exact finalizer claim"
    );
}

#[test]
fn delete_finalized_bucket_command_advances_metadata_command_log() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket = trusted_bucket_name("finalize-command-log");
    let create = create_bucket_probe_command(11, 1, bucket.clone(), 1);
    store.apply_metadata_command_and_record(0, &create).unwrap();

    let mark = mark_bucket_deleting_probe_command(&store, 2, &bucket);
    store.apply_metadata_command_and_record(0, &mark).unwrap();
    let before_delete = store.metadata_command_replica_state().unwrap();
    let delete = delete_finalized_bucket_probe_command(&store, 3, &bucket);

    let after_delete = store.apply_metadata_command_and_record(0, &delete).unwrap();
    assert_eq!(after_delete.applied_log_index, 3);
    assert_ne!(
        after_delete.applied_log_hash,
        before_delete.applied_log_hash
    );
    assert_eq!(
        after_delete.state_digest,
        store.cached_metadata_state_digest().unwrap()
    );
    assert_eq!(
        after_delete.state_digest,
        store.metadata_state_digest().unwrap()
    );
    assert!(matches!(
        store.head_bucket_record_raw(&bucket),
        Err(MetadataError::BucketNotFound { .. })
    ));
}

#[test]
fn stale_delete_finalized_bucket_command_does_not_delete_recreated_bucket() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket = trusted_bucket_name("finalize-command-stale");
    let create = create_bucket_probe_command(11, 1, bucket.clone(), 1);
    store.apply_metadata_command_and_record(0, &create).unwrap();

    let mark = mark_bucket_deleting_probe_command(&store, 2, &bucket);
    store.apply_metadata_command_and_record(0, &mark).unwrap();
    let old_deleting = store.head_bucket_record_raw(&bucket).unwrap();
    apply_delete_finalized_bucket_probe_command(&store, 0, 3, &bucket);

    let recreate = create_bucket_probe_command(
        11,
        4,
        bucket.clone(),
        old_deleting.bucket_execution_generation + 1,
    );
    store
        .apply_metadata_command_and_record(0, &recreate)
        .unwrap();
    let recreated = store.head_bucket_record_raw(&bucket).unwrap();
    assert_eq!(recreated.state, BucketState::Active);
    assert_ne!(
        recreated.bucket_execution_generation,
        old_deleting.bucket_execution_generation
    );
    let stale_delete = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(11),
            MetadataCommandLogIndex::new(5).unwrap(),
        ),
        MetadataCommandPayload::DeleteFinalizedBucket(DeleteFinalizedBucketCommand::new(
            bucket.clone(),
            old_deleting.bucket_execution_generation,
            old_deleting.bucket_incarnation_generation,
        )),
    );

    let after_stale = store
        .apply_metadata_command_and_record(0, &stale_delete)
        .unwrap();
    assert_eq!(after_stale.applied_log_index, 5);
    assert_eq!(store.head_bucket_record_raw(&bucket).unwrap(), recreated);
}

#[test]
fn delete_finalized_bucket_command_commit_failure_invalidates_clean_digest_revision() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket = trusted_bucket_name("finalize-command-rollback");
    let create = create_bucket_probe_command(11, 1, bucket.clone(), 1);
    store.apply_metadata_command_and_record(0, &create).unwrap();

    let mark = mark_bucket_deleting_probe_command(&store, 2, &bucket);
    store.apply_metadata_command_and_record(0, &mark).unwrap();
    store.refresh_metadata_command_state_digest().unwrap();
    assert_ne!(
        store.clean_metadata_digest_revision.load(Ordering::Relaxed),
        UNCLEAN_METADATA_DIGEST_REVISION
    );

    store.fail_next_metadata_txn_commit();
    let delete = delete_finalized_bucket_probe_command(&store, 3, &bucket);
    let err = store
        .apply_metadata_command_and_record(0, &delete)
        .unwrap_err();
    assert!(matches!(
        err,
        BucketSnapshotLoadError::Store(_)
            | BucketSnapshotLoadError::Metadata(MetadataError::Db { .. })
    ));
    assert_eq!(
        store.clean_metadata_digest_revision.load(Ordering::Relaxed),
        UNCLEAN_METADATA_DIGEST_REVISION
    );
    assert_eq!(
        store.head_bucket_record_raw(&bucket).unwrap().state,
        BucketState::Deleting
    );
}

#[test]
fn fail_next_metadata_txn_commit_rolls_back_common_metadata_transaction() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("generic-commit-failure");

    store.fail_next_metadata_txn_commit();
    let err = PgMetadataStore::create_bucket(
        &store,
        &bucket,
        "owner",
        &CanonicalUserId::from_principal("owner"),
        &AclGrants::default(),
        false,
        false,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        MetadataError::Db {
            context: "create bucket (commit txn)",
            ..
        }
    ));
    assert!(
        matches!(
            store.head_bucket_record_raw(&bucket),
            Err(MetadataError::BucketNotFound { .. })
        ),
        "injected commit failure must roll back the metadata transaction"
    );
    assert_eq!(
        store.clean_metadata_digest_revision.load(Ordering::Relaxed),
        UNCLEAN_METADATA_DIGEST_REVISION
    );
}

#[test]
fn get_bucket_delete_finalize_roots_returns_deleting_buckets_in_order() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-root-a");
    let bucket_b = trusted_bucket_name("finalize-root-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);

    assert!(
        store
            .get_bucket_delete_finalize_roots(10, 16)
            .unwrap()
            .is_empty(),
        "active buckets are not finalizer roots"
    );

    store.mark_bucket_deleting(&bucket_b).unwrap();
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();
    assert_eq!(
        store.get_bucket_delete_finalize_roots(10, 16).unwrap(),
        vec![BucketDeleteFinalizeRoot {
            bucket: bucket_b.clone(),
            bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
        }]
    );

    store.mark_bucket_deleting(&bucket_a).unwrap();
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    assert_eq!(
        store.get_bucket_delete_finalize_roots(10, 16).unwrap(),
        vec![
            BucketDeleteFinalizeRoot {
                bucket: bucket_a,
                bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
            },
            BucketDeleteFinalizeRoot {
                bucket: bucket_b,
                bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
            }
        ],
        "scan roots should be deterministic when multiple deleting buckets exist"
    );
    assert_eq!(
        store.get_bucket_delete_finalize_roots(10, 1).unwrap(),
        vec![BucketDeleteFinalizeRoot {
            bucket: trusted_bucket_name("finalize-root-a"),
            bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
        }],
        "scan root limit should bound work per pass"
    );
}

#[test]
fn bucket_delete_finalize_claims_are_independent_between_buckets() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-claim-bucket-a");
    let bucket_b = trusted_bucket_name("finalize-claim-bucket-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    store.mark_bucket_deleting(&bucket_a).unwrap();
    store.mark_bucket_deleting(&bucket_b).unwrap();
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    let first = store
        .acquire_bucket_delete_finalize_claim(
            &bucket_a,
            bucket_a_record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            10,
            Some(40),
            10,
        )
        .unwrap()
        .expect("first bucket finalizer should be claimable");
    assert_eq!(first.claim_id, "claim-a");

    let second = store
        .acquire_bucket_delete_finalize_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            11,
            Some(40),
            11,
        )
        .unwrap()
        .expect("a different bucket in the same PG must be independently claimable");
    assert_eq!(second.claim_id, "claim-b");
    assert_eq!(
        store.bucket_delete_finalize_claim(&bucket_a).unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store.bucket_delete_finalize_claim(&bucket_b).unwrap(),
        Some(second.clone())
    );

    let still_owned = store
        .acquire_bucket_delete_finalize_claim(
            &bucket_a,
            bucket_a_record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            12,
            Some(40),
            12,
        )
        .unwrap()
        .expect("original finalizer claim identity must remain visible");
    assert_eq!(still_owned, first);

    store
        .release_bucket_delete_finalize_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
    assert_eq!(
        store.bucket_delete_finalize_claim(&bucket_a).unwrap(),
        Some(first.clone()),
        "releasing another bucket's claim must not affect this root"
    );

    store
        .release_bucket_delete_finalize_claim(
            &bucket_a,
            bucket_a_record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
        )
        .unwrap();
}

#[test]
fn bucket_delete_finalize_claim_ignores_non_deleting_different_bucket_claim() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-stale-claim-a");
    let bucket_b = trusted_bucket_name("finalize-stale-claim-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    store.mark_bucket_deleting(&bucket_a).unwrap();
    store.mark_bucket_deleting(&bucket_b).unwrap();
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    store
        .acquire_bucket_delete_finalize_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("later bucket finalizer should be claimable");
    store
        .conn
        .execute(
            "UPDATE buckets SET state = ?1 WHERE name = ?2",
            params![BucketState::Active as u8, &bucket_b],
        )
        .unwrap();
    let claimed_a = store
        .acquire_bucket_delete_finalize_claim(
            &bucket_a,
            bucket_a_record.bucket_incarnation_generation,
            "claim-a",
            "owner-a",
            ClusterEpoch::INITIAL,
            21,
            Some(40),
            21,
        )
        .unwrap()
        .expect("another bucket's stale claim must not block this exact root");
    assert_eq!(claimed_a.bucket, bucket_a);
    assert_eq!(claimed_a.claim_id, "claim-a");
    assert_eq!(claimed_a.attempt_count, 1);

    store
        .release_bucket_delete_finalize_claim(
            &claimed_a.bucket,
            claimed_a.bucket_incarnation_generation,
            &claimed_a.claim_id,
            &claimed_a.owner_token,
            claimed_a.cluster_epoch,
        )
        .unwrap();
}

#[test]
fn bucket_delete_finalize_roots_include_expired_claim_before_earlier_bucket() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-claim-root-a");
    let bucket_b = trusted_bucket_name("finalize-claim-root-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    store.mark_bucket_deleting(&bucket_b).unwrap();
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    store
        .acquire_bucket_delete_finalize_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            10,
            Some(20),
            10,
        )
        .unwrap()
        .expect("later deleting bucket should be claimable");

    store.mark_bucket_deleting(&bucket_a).unwrap();
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    assert_eq!(
        store.get_bucket_delete_finalize_roots(21, 16).unwrap(),
        vec![
            BucketDeleteFinalizeRoot {
                bucket: bucket_b.clone(),
                bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
            },
            BucketDeleteFinalizeRoot {
                bucket: bucket_a,
                bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
            },
        ],
        "expired exact-claim work must be rediscovered before unclaimed roots"
    );
    assert_eq!(
        store.get_bucket_delete_finalize_roots(21, 1).unwrap(),
        vec![BucketDeleteFinalizeRoot {
            bucket: bucket_b,
            bucket_incarnation_generation: bucket_b_record.bucket_incarnation_generation,
        }],
        "claim recovery must not be hidden by an earlier deleting bucket"
    );
}

#[test]
fn bucket_delete_finalize_roots_skip_busy_null_deadline_claim() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 11).unwrap();
    let bucket_a = trusted_bucket_name("finalize-null-claim-root-a");
    let bucket_b = trusted_bucket_name("finalize-null-claim-root-b");
    create_probe_bucket_direct(&store, &bucket_a);
    create_probe_bucket_direct(&store, &bucket_b);
    store.mark_bucket_deleting(&bucket_b).unwrap();
    let bucket_b_record = store.head_bucket_record_raw(&bucket_b).unwrap();

    store
        .acquire_bucket_delete_finalize_claim(
            &bucket_b,
            bucket_b_record.bucket_incarnation_generation,
            "claim-b",
            "owner-b",
            ClusterEpoch::INITIAL,
            10,
            None,
            10,
        )
        .unwrap()
        .expect("later deleting bucket should be claimable");

    assert!(
        store
            .get_bucket_delete_finalize_roots(21, 16)
            .unwrap()
            .is_empty(),
        "non-expiring finalizer claims should remain busy, not expired scan work"
    );

    store.mark_bucket_deleting(&bucket_a).unwrap();
    let bucket_a_record = store.head_bucket_record_raw(&bucket_a).unwrap();
    assert_eq!(
        store.get_bucket_delete_finalize_roots(21, 16).unwrap(),
        vec![BucketDeleteFinalizeRoot {
            bucket: bucket_a,
            bucket_incarnation_generation: bucket_a_record.bucket_incarnation_generation,
        }],
        "busy claimed buckets should not hide unrelated unclaimed deleting roots"
    );
}

fn assert_metadata_state_digest_mismatch(err: StoreError) {
    assert!(
        matches!(err, StoreError::MetadataStateDigestMismatch { .. }),
        "expected metadata state digest mismatch, got {err:?}"
    );
}

fn assert_metadata_state_digest_covers_mutation(
    setup: impl FnOnce(&PgStore),
    mutate: impl FnOnce(&PgStore),
) {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    setup(&store);
    store.refresh_metadata_command_state_digest().unwrap();
    mutate(&store);

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

fn assert_cached_metadata_digest_matches_materialized(store: &PgStore) {
    for table in crate::node_runtime::pg_store::command_log::METADATA_DIGEST_TABLES {
        let cached = store.cached_metadata_table_digest(table).unwrap();
        let materialized = store.metadata_table_digest(table).unwrap();
        assert_eq!(
            cached, materialized,
            "cached digest for {} should match materialized rows",
            table.name
        );
    }
    let cached = store.cached_metadata_state_digest().unwrap();
    let materialized = store.metadata_state_digest().unwrap();
    assert_eq!(cached, materialized);
}

fn assert_pg_recovery_invariants_after_commit_failure(
    store: &PgStore,
    case_name: &str,
) -> MetadataCommandReplicaState {
    assert_cached_metadata_digest_matches_materialized(store);
    let state = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_or_else(|err| panic!("{case_name}: replay validation failed: {err:?}"));
    assert_eq!(
        state.state_digest,
        store.metadata_state_digest().unwrap(),
        "{case_name}: replica state digest should match materialized rows"
    );
    assert!(
        store
            .pending_metadata_command_slot_any_epoch(0)
            .unwrap()
            .is_none(),
        "{case_name}: recovered PG should not retain a pending slot"
    );
    state
}

fn assert_pg_accepts_next_command_after_recovery(
    store: &PgStore,
    case_name: &str,
    state: &MetadataCommandReplicaState,
) {
    let next_bucket = trusted_bucket_name(format!("recovered-next-{case_name}"));
    let next_command = create_bucket_probe_command(
        1,
        state
            .applied_log_index
            .checked_add(1)
            .expect("test command log index can advance"),
        next_bucket,
        10_000 + state.applied_log_index,
    );
    assert_eq!(
        store
            .metadata_command_acceptance(0, &next_command)
            .unwrap_or_else(|err| {
                panic!("{case_name}: next metadata command acceptance failed: {err:?}")
            }),
        MetadataCommandAcceptance::Apply,
        "{case_name}: recovered PG should accept the next command without retry or drain"
    );
    store
        .record_metadata_command_applied(0, &next_command)
        .unwrap_or_else(|err| panic!("{case_name}: next metadata command failed: {err:?}"));
    assert_cached_metadata_digest_matches_materialized(store);
}

fn assert_commit_failure_recovers_for_metadata_mutator(
    case_name: &str,
    setup: impl FnOnce(&PgStore),
    mutate: impl FnOnce(&PgStore) -> Result<(), MetadataError>,
) {
    let tmp = test_util::tempdir();
    {
        let store = PgStore::open(tmp.path(), 1).unwrap();
        setup(&store);
        store.refresh_metadata_command_state_digest().unwrap();
        assert_pg_recovery_invariants_after_commit_failure(&store, case_name);

        store.fail_next_metadata_txn_commit();
        let err = match mutate(&store) {
            Ok(()) => panic!("{case_name}: injected commit failure was not used"),
            Err(err) => err,
        };
        assert!(
            matches!(err, MetadataError::Db { .. }),
            "{case_name}: expected injected commit failure DB error, got {err:?}"
        );
        assert_eq!(
            store.clean_metadata_digest_revision.load(Ordering::Relaxed),
            UNCLEAN_METADATA_DIGEST_REVISION,
            "{case_name}: injected commit failure should invalidate the clean digest marker"
        );
    }

    let recovered = PgStore::open(tmp.path(), 1).unwrap();
    recovered
        .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
            0,
        )))
        .unwrap_or_else(|err| panic!("{case_name}: recovery failed: {err:?}"));
    let state = assert_pg_recovery_invariants_after_commit_failure(&recovered, case_name);
    assert_pg_accepts_next_command_after_recovery(&recovered, case_name, &state);
}

fn test_live_object(bucket: BucketName, key: ObjectKey, generation_id: u64) -> PutLiveObjectReq {
    let generation_id = GenerationId::new(generation_id).unwrap();
    let encryption = committed_metadata_test_encryption(
        &metadata_only_test_encryption(),
        &bucket,
        &key,
        generation_id,
    );
    PutLiveObjectReq {
        bucket,
        key,
        version_id: VersionId::Null,
        owner: test_owner(),
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id,
        size: 64,
        etag: ObjectEtag::single_part(generation_id.get()),
        ec: EcShape { k: 2, m: 1 },
        layout: ObjectLayout::Standard,
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption,
    }
}

fn committed_metadata_test_encryption(
    provisional: &ObjectEncryption,
    bucket: &BucketName,
    key: &ObjectKey,
    generation_id: GenerationId,
) -> ObjectEncryption {
    let subject =
        ObjectEncryptionSubject::standard_object(1, bucket, key, generation_id, provisional);
    provisional
        .bind_committed_object_ciphertexts(
            &subject,
            [0x31; OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0xB3; OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .unwrap()
}

fn test_object_segment(
    bucket: BucketName,
    key: ObjectKey,
    version_id: VersionId,
    segment_index: u32,
) -> ObjectSegmentRecord {
    let ec = EcShape { k: 2, m: 1 };
    let stored_size = SegmentPayloadProfile::SseS3Cobblestone256SegmentV1
        .stored_size(64)
        .unwrap();
    let (segment_crc64, shard_integrity) =
        crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(ec, stored_size);
    ObjectSegmentRecord {
        shard_integrity: Some(shard_integrity),
        bucket,
        key,
        version_id,
        segment_index,
        size: 64,
        segment_crc64,
        segment_okh: [segment_index as u8; 16],
        segment_vid: GenerationId::new(u64::from(segment_index) + 1).unwrap(),
        data_pg_id: segment_index + 1,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: ec.k,
        ec_m: ec.m,
    }
}

fn cobblestone_test_encryption() -> ObjectEncryption {
    let ObjectEncryption::SseS3(state) = metadata_only_test_encryption() else {
        panic!("metadata fixture must use SSE-S3");
    };
    ObjectEncryption::SseS3(SseS3ObjectState::new(
        state.wrapping_key_id(),
        *state.wrap_nonce(),
        *state.wrapped_dek(),
        *state.segment_nonce_prefix(),
    ))
}

fn test_encryption_profiles() -> [(SegmentPayloadProfile, ObjectEncryption); 2] {
    [
        (
            SegmentPayloadProfile::SseCustomerCobblestone256SegmentV1,
            ObjectEncryption::SseCustomer(SseCustomerObjectState::new(
                8,
                [9; SSE_C_VALIDATOR_SALT_LEN],
                [10; SSE_C_VALIDATOR_HMAC_LEN],
                [11; SSE_C_WRAP_SALT_LEN],
                [12; SSE_C_WRAP_NONCE_LEN],
                [13; SSE_C_WRAPPED_DEK_LEN],
                [14; SSE_C_SEGMENT_NONCE_PREFIX_LEN],
            )),
        ),
        (
            SegmentPayloadProfile::SseS3Cobblestone256SegmentV1,
            ObjectEncryption::SseS3(SseS3ObjectState::new(
                15,
                [16; SSE_S3_WRAP_NONCE_LEN],
                [17; SSE_S3_WRAPPED_DEK_LEN],
                [18; SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
            )),
        ),
    ]
}

fn test_segment_integrity_record(
    codec: SegmentPayloadCodec,
    logical_size: u64,
    ec: EcShape,
) -> (u64, SegmentShardIntegrityRecord) {
    let stored_size = codec.stored_size(logical_size).unwrap();
    let bytes = vec![0; usize::try_from(stored_size).unwrap()];
    let segment_crc64 = checksum::crc64::checksum(&bytes);
    let shard_size = stored_size.div_ceil(u64::from(ec.k));
    let mut padded = bytes;
    padded.resize(usize::try_from(shard_size * u64::from(ec.k)).unwrap(), 0);
    let mut encoded = vec![1];
    encoded.extend_from_slice(&shard_size.to_be_bytes());
    encoded.extend_from_slice(&u16::from(ec.k + ec.m).to_be_bytes());
    for shard in padded.chunks_exact(usize::try_from(shard_size).unwrap()) {
        encoded.extend_from_slice(&checksum::crc64::checksum(shard).to_be_bytes());
    }
    for _ in 0..ec.m {
        encoded.extend_from_slice(&0_u64.to_be_bytes());
    }
    let record = SegmentShardIntegrityRecord::decode(&encoded).unwrap();
    record.validate(ec, stored_size, segment_crc64).unwrap();
    (segment_crc64, record)
}

#[test]
fn cobblestone_direct_put_apply_rejects_missing_or_crossed_shard_integrity_without_mutation() {
    let bucket = trusted_bucket_name("cobblestone-witness-apply");
    let key = trusted_object_key("object");
    let ec = EcShape { k: 2, m: 1 };
    for (profile, encryption) in test_encryption_profiles()
        .into_iter()
        .filter(|(profile, _)| profile.requires_shard_integrity_witness())
    {
        let encryption =
            committed_metadata_test_encryption(&encryption, &bucket, &key, GenerationId::MIN);
        let (segment_crc64, shard_integrity) =
            test_segment_integrity_record(encryption.payload_codec(), 64, ec);
        let base_segment = ObjectSegmentRecord {
            shard_integrity: Some(shard_integrity),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            segment_index: 0,
            size: 64,
            segment_crc64,
            segment_okh: [0x61; 16],
            segment_vid: GenerationId::MIN,
            data_pg_id: 1,
            placement_cluster_epoch: ClusterEpoch::INITIAL,
            ec_k: ec.k,
            ec_m: ec.m,
        };

        for (case, segment) in [
            (
                "missing",
                ObjectSegmentRecord {
                    shard_integrity: None,
                    ..base_segment.clone()
                },
            ),
            (
                "crossed",
                ObjectSegmentRecord {
                    segment_crc64: segment_crc64.wrapping_add(1),
                    ..base_segment.clone()
                },
            ),
        ] {
            let tmp = test_util::tempdir();
            let store = PgStore::open(tmp.path(), 1).unwrap();
            let reservation_id = SessionId::try_from("93".repeat(16)).unwrap();
            let command = MetadataCommandEnvelope::new(
                MetadataCommandId::new(
                    ClusterEpoch::INITIAL,
                    PgId::new(1),
                    MetadataCommandLogIndex::new(1).unwrap(),
                ),
                MetadataCommandPayload::CommitDirectPutObject(Box::new(
                    CommitDirectPutObjectCommand {
                        staging: None,
                        object: PutLiveObjectReq {
                            bucket: bucket.clone(),
                            key: key.clone(),
                            version_id: VersionId::Null,
                            owner: test_owner(),
                            acl_grants: AclGrants::default(),
                            public_read: false,
                            generation_id: GenerationId::MIN,
                            size: 64,
                            etag: ObjectEtag::single_part(1),
                            ec,
                            layout: ObjectLayout::Standard,
                            tags: None,
                            metadata_blob: Some(SerializedMetadataBlob::default()),
                            system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                            object_lock: ObjectLockState::default(),
                            encryption: encryption.clone(),
                        },
                        segments: vec![segment],
                        generation_reservation_id: reservation_id,
                        write_sequence: 1,
                        last_modified_millis: 1,
                        stale_payload: None,
                        bucket_write_reservation: direct_put_terminal_cleanup_proof(&bucket, &key),
                    },
                )),
            );

            let error = store.apply_metadata_command(&command).unwrap_err();
            assert!(matches!(
                error,
                MetadataError::InvariantViolation {
                    context: "commit direct put command shard integrity witness",
                    ..
                }
            ));
            let row_count: i64 = store
                .conn
                .query_row("SELECT count(*) FROM objects", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                row_count, 0,
                "{profile:?} {case} witness mutated object state"
            );
            assert_eq!(
                store
                    .metadata_command_replica_state()
                    .unwrap()
                    .applied_log_index,
                0
            );
        }
    }
}

#[test]
fn payload_profile_cross_product_survives_command_decode_apply_and_restart() {
    let ec = EcShape { k: 2, m: 1 };
    let logical_size = 64;

    for (ordinal, (profile, provisional_encryption)) in
        test_encryption_profiles().into_iter().enumerate()
    {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let bucket = trusted_bucket_name(format!("profile-restart-{ordinal}"));
        let key = trusted_object_key("object");
        let encryption = committed_metadata_test_encryption(
            &provisional_encryption,
            &bucket,
            &key,
            GenerationId::MIN,
        );
        let reservation_id = SessionId::try_from(format!("{:032}", ordinal + 1)).unwrap();
        let (segment_crc64, shard_integrity) =
            test_segment_integrity_record(profile.payload_codec(), logical_size, ec);
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
                staging: None,
                object: PutLiveObjectReq {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    version_id: VersionId::Null,
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    generation_id: GenerationId::MIN,
                    size: logical_size,
                    etag: ObjectEtag::single_part(u64::try_from(ordinal + 1).unwrap()),
                    ec,
                    layout: ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: Some(SerializedMetadataBlob::default()),
                    system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                    object_lock: ObjectLockState::default(),
                    encryption: encryption.clone(),
                },
                segments: vec![ObjectSegmentRecord {
                    shard_integrity: Some(shard_integrity),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    version_id: VersionId::Null,
                    segment_index: 0,
                    size: logical_size,
                    segment_crc64,
                    segment_okh: [u8::try_from(ordinal + 1).unwrap(); 16],
                    segment_vid: GenerationId::MIN,
                    data_pg_id: 1,
                    placement_cluster_epoch: ClusterEpoch::INITIAL,
                    ec_k: ec.k,
                    ec_m: ec.m,
                }],
                generation_reservation_id: reservation_id.clone(),
                write_sequence: 1,
                last_modified_millis: 1,
                stale_payload: None,
                bucket_write_reservation: direct_put_terminal_cleanup_proof(&bucket, &key),
            })),
        );

        let current_state = encryption.encode_state().unwrap();
        let mut malformed_command_bytes = command.command_bytes();
        let state_offset = malformed_command_bytes
            .windows(current_state.len())
            .position(|window| window == current_state)
            .expect("direct PUT command must contain its exact encryption state");
        assert_eq!(
            malformed_command_bytes
                .windows(current_state.len())
                .filter(|window| *window == current_state)
                .count(),
            1,
            "{profile:?} command must carry one exact encryption state"
        );
        malformed_command_bytes[state_offset + 1] = 0;
        let malformed_tmp = test_util::tempdir();
        let malformed_store = PgStore::open(malformed_tmp.path(), 1).unwrap();
        malformed_store
            .test_insert_raw_pending_metadata_command_slot(
                command.id(),
                checksum::crc64::checksum(&malformed_command_bytes),
                &malformed_command_bytes,
                Some(&bucket),
            )
            .unwrap();
        drop(malformed_store);
        let malformed_reopened = PgStore::open(malformed_tmp.path(), 1).unwrap();
        assert!(
            matches!(
                malformed_reopened.pending_metadata_command_slot_any_epoch(0),
                Err(StoreError::MetadataCommandLogConflict { .. })
            ),
            "{profile:?} malformed restored pending command unexpectedly decoded"
        );
        assert_eq!(
            malformed_reopened
                .metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            0
        );
        let object_count: i64 = malformed_reopened
            .conn
            .query_row("SELECT count(*) FROM objects", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            object_count, 0,
            "{profile:?} malformed command mutated objects"
        );
        let pending_count: i64 = malformed_reopened
            .conn
            .query_row(
                "SELECT count(*) FROM metadata_command_pending_slot",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(pending_count, 1, "{profile:?} malformed slot was consumed");

        let decoded = decode_metadata_command_envelope(
            &command.command_bytes(),
            &crate::node_runtime::MetadataCommandDecodeAuthority::new_for_test(),
        )
        .unwrap();
        assert_eq!(
            decoded, command,
            "{profile:?} command codec changed profile"
        );
        insert_direct_put_terminal_staging_with_encryption(
            &store,
            &bucket,
            &key,
            &reservation_id,
            &provisional_encryption,
        );
        store.apply_metadata_command(&decoded).unwrap();
        drop(store);

        let recovered = PgStore::open(tmp.path(), 1).unwrap();
        let stored = recovered
            .get_object_version(&bucket, &key, VersionId::Null)
            .unwrap();
        assert_eq!(stored.as_live().unwrap().encryption, encryption);
        let segments = recovered
            .get_object_segments(&bucket, &key, VersionId::Null)
            .unwrap();
        let snapshot = ObjectReadSnapshot::from_records(stored, segments, Vec::new(), Vec::new())
            .unwrap_or_else(|error| panic!("{profile:?} failed snapshot construction: {error}"));
        assert_eq!(
            snapshot
                .stored
                .as_live()
                .unwrap()
                .encryption
                .payload_profile(),
            profile
        );
    }
}

fn test_multipart_part(upload_id: UploadId, part_number: u32) -> MultipartPartRecord {
    MultipartPartRecord {
        upload_id,
        part_number,
        generation: 0,
        size: 64,
        payload_crc64: 0x5678 + u64::from(part_number),
        etag: format!("part-{part_number}").into_bytes(),
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(u64::from(part_number) + 10).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 2,
        ec_m: 1,
        last_modified: 42 + u64::from(part_number),
        checksum: None,

        published_segment_cutoff: None,
    }
}

fn test_object_part(
    bucket: BucketName,
    key: ObjectKey,
    version_id: VersionId,
    part_number: u32,
) -> ObjectPartRecord {
    ObjectPartRecord {
        bucket,
        key,
        version_id,
        part_number,
        size: 64,
        payload_crc64: 0xabcd + u64::from(part_number),
        etag: format!("object-part-{part_number}").into_bytes(),
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::new(u64::from(part_number) + 30).unwrap(),
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 2,
        ec_m: 1,
        data_pg_id: part_number,
        checksum: None,
    }
}

fn test_commit_multipart_req(bucket: BucketName, key: ObjectKey) -> CommitMultipartReq {
    CommitMultipartReq {
        bucket,
        key,
        version_id: VersionId::Null,
        owner: test_owner(),
        acl_grants: AclGrants::default(),
        public_read: false,
        generation_id: GenerationId::MIN,
        size: 64,
        etag_crc64: [0x44, 0, 0, 0, 0, 0, 0, 0],
        ec: EcShape { k: 2, m: 1 },
        tags: None,
        metadata_blob: Some(SerializedMetadataBlob::default()),
        system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
        object_lock: ObjectLockState::default(),
        encryption: metadata_only_test_encryption(),
    }
}

fn test_multipart_part_segment(
    bucket: BucketName,
    key: ObjectKey,
    upload_id: UploadId,
    part_number: u32,
    segment_index: u32,
) -> MultipartPartSegmentRecord {
    MultipartPartSegmentRecord {
        shard_integrity: None,
        bucket,
        key,
        upload_id,
        version_id: PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
        part_number,
        segment_index,
        size: 64,
        segment_crc64: 0x9abc + u64::from(segment_index),
        segment_okh: [segment_index as u8; 16],
        segment_vid: GenerationId::new(u64::from(segment_index) + 20).unwrap(),
        data_pg_id: segment_index + 1,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 2,
        ec_m: 1,
    }
}

#[test]
fn metadata_txn_commit_failure_recovers_representative_mutators() {
    assert_commit_failure_recovers_for_metadata_mutator(
        "create-bucket",
        |_| {},
        |store| {
            let bucket = trusted_bucket_name("commit-fail-create-bucket");
            PgMetadataStore::create_bucket(
                store,
                &bucket,
                "owner",
                &CanonicalUserId::from_principal("owner"),
                &AclGrants::default(),
                false,
                false,
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-versioning",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-versioning")),
        |store| {
            PgMetadataStore::put_bucket_versioning(
                store,
                &trusted_bucket_name("commit-fail-versioning"),
                BucketVersioningState::Enabled,
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-acl",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-acl")),
        |store| {
            PgMetadataStore::put_bucket_acl(
                store,
                &trusted_bucket_name("commit-fail-acl"),
                &AclGrants::default(),
                BucketAclSummary {
                    public_read: true,
                    public_write: false,
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "mark-bucket-deleting",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete")),
        |store| store.mark_bucket_deleting(&trusted_bucket_name("commit-fail-delete")),
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "release-metadata-command-bucket-reservation",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-reservation"));
            PgMetadataStore::acquire_durable_bucket_write_reservation(
                store,
                crate::node_runtime::traits::DurableBucketWriteReservationAcquire {
                    name: &trusted_bucket_name("commit-fail-reservation"),
                    reservation_id: "reservation-id",
                    owner_token: "owner-token",
                    cluster_epoch: ClusterEpoch::INITIAL,
                    operation_kind: "test",
                    created_at: 10,
                    lease_deadline: 100,
                    target_context: None,
                },
            )
            .unwrap();
        },
        |store| {
            let reservation = PgMetadataStore::durable_bucket_write_reservation(
                store,
                &trusted_bucket_name("commit-fail-reservation"),
                "reservation-id",
            )
            .unwrap()
            .expect("test setup should create reservation");
            let proof = crate::BucketWriteReservationProof::from(&reservation);
            PgMetadataStore::release_metadata_command_bucket_write_reservation(store, &proof)
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "clear-expired-durable-bucket-drain",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-clear-drain"));
            PgMetadataStore::begin_durable_bucket_write_drain(
                store,
                &trusted_bucket_name("commit-fail-clear-drain"),
                "drain-id",
                "owner-token",
                ClusterEpoch::INITIAL,
                10,
                20,
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::clear_expired_durable_bucket_write_drain(
                store,
                &trusted_bucket_name("commit-fail-clear-drain"),
                21,
            )
            .map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "heartbeat-durable-bucket-drain",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-heartbeat-drain"));
            PgMetadataStore::begin_durable_bucket_write_drain(
                store,
                &trusted_bucket_name("commit-fail-heartbeat-drain"),
                "drain-id",
                "owner-token",
                ClusterEpoch::INITIAL,
                10,
                30,
            )
            .unwrap();
        },
        |store| {
            let drain = PgMetadataStore::durable_bucket_write_drain(
                store,
                &trusted_bucket_name("commit-fail-heartbeat-drain"),
            )
            .unwrap()
            .expect("test setup should create drain");
            PgMetadataStore::heartbeat_durable_bucket_write_drain(
                store,
                &drain.bucket,
                &drain.drain_id,
                &drain.owner_token,
                drain.cluster_epoch,
                drain.bucket_execution_generation,
                40,
                20,
            )
            .map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "create-multipart-upload",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-mpu")),
        |store| {
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("commit-fail-mpu-upload"),
                    bucket: trusted_bucket_name("commit-fail-mpu"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "upsert-multipart-part",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-upsert-part"));
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("commit-fail-upsert-part-upload"),
                    bucket: trusted_bucket_name("commit-fail-upsert-part"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            let upload_id = crate::tests::multipart_upload_id("commit-fail-upsert-part-upload");
            PgMetadataStore::upsert_multipart_part(store, &test_multipart_part(upload_id, 1))
                .map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-encryption",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-encryption")),
        |store| {
            PgMetadataStore::put_bucket_encryption(
                store,
                &trusted_bucket_name("commit-fail-encryption"),
                BucketEncryptionConfig {
                    default_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
                    sse_c_blocked: true,
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-object-lock",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-lock"));
            PgMetadataStore::put_bucket_versioning(
                store,
                &trusted_bucket_name("commit-fail-lock"),
                BucketVersioningState::Enabled,
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::put_bucket_object_lock(
                store,
                &trusted_bucket_name("commit-fail-lock"),
                BucketObjectLockConfig {
                    enabled: true,
                    default_retention: Some(ObjectLockDefaultRetention {
                        mode: ObjectLockMode::Governance,
                        period: RetentionPeriod::days(7).unwrap(),
                    }),
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-public-access-block",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-pab")),
        |store| {
            PgMetadataStore::put_bucket_public_access_block(
                store,
                &trusted_bucket_name("commit-fail-pab"),
                PublicAccessBlockConfig {
                    block_public_acls: true,
                    ignore_public_acls: true,
                    block_public_policy: true,
                    restrict_public_buckets: true,
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-bucket-public-access-block",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete-pab"));
            PgMetadataStore::put_bucket_public_access_block(
                store,
                &trusted_bucket_name("commit-fail-delete-pab"),
                PublicAccessBlockConfig {
                    block_public_acls: true,
                    ignore_public_acls: false,
                    block_public_policy: true,
                    restrict_public_buckets: false,
                },
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_bucket_public_access_block(
                store,
                &trusted_bucket_name("commit-fail-delete-pab"),
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-ownership-controls",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-ownership")),
        |store| {
            PgMetadataStore::put_bucket_ownership_controls(
                store,
                &trusted_bucket_name("commit-fail-ownership"),
                BucketOwnershipControls {
                    object_ownership: BucketObjectOwnership::BucketOwnerEnforced,
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-bucket-ownership-controls",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete-ownership"));
            PgMetadataStore::put_bucket_ownership_controls(
                store,
                &trusted_bucket_name("commit-fail-delete-ownership"),
                BucketOwnershipControls {
                    object_ownership: BucketObjectOwnership::BucketOwnerPreferred,
                },
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_bucket_ownership_controls(
                store,
                &trusted_bucket_name("commit-fail-delete-ownership"),
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-abac-enabled",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-abac")),
        |store| {
            PgMetadataStore::put_bucket_abac_enabled(
                store,
                &trusted_bucket_name("commit-fail-abac"),
                true,
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-bucket-subresource",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-subresource")),
        |store| {
            PgMetadataStore::put_bucket_subresource(
                store,
                &trusted_bucket_name("commit-fail-subresource"),
                PutBucketSubresource {
                    kind: BucketSubresourceKind::Policy,
                    body: r#"{"Statement":[]}"#,
                    aux: BucketSubresourceAux::policy(true),
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-bucket-subresource",
        |store| {
            create_probe_bucket_direct(
                store,
                &trusted_bucket_name("commit-fail-delete-subresource"),
            );
            PgMetadataStore::put_bucket_subresource(
                store,
                &trusted_bucket_name("commit-fail-delete-subresource"),
                PutBucketSubresource {
                    kind: BucketSubresourceKind::Policy,
                    body: r#"{"Statement":[]}"#,
                    aux: BucketSubresourceAux::policy(false),
                },
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_bucket_subresource(
                store,
                &trusted_bucket_name("commit-fail-delete-subresource"),
                BucketSubresourceKind::Policy,
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-object-meta",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-object-meta")),
        |store| {
            let bucket = trusted_bucket_name("commit-fail-object-meta");
            let key = trusted_object_key("object");
            PgMetadataStore::put_object_meta(
                store,
                &PutObjectReq::Live(test_live_object(bucket, key, 1)),
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-object-version",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete-version"));
            let bucket = trusted_bucket_name("commit-fail-delete-version");
            let key = trusted_object_key("object");
            PgMetadataStore::put_object_meta(
                store,
                &PutObjectReq::Live(test_live_object(bucket, key, 1)),
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_object_version(
                store,
                &trusted_bucket_name("commit-fail-delete-version"),
                &trusted_object_key("object"),
                VersionId::Null,
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "reserve-object-generation",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-reserve")),
        |store| {
            PgMetadataStore::reserve_object_generation(
                store,
                &trusted_bucket_name("commit-fail-reserve"),
                &trusted_object_key("object"),
                &SessionId::try_from("a1".repeat(16)).unwrap(),
            )
            .map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-object-with-segments",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-segment-object"));
        },
        |store| {
            let bucket = trusted_bucket_name("commit-fail-segment-object");
            let key = trusted_object_key("object");
            let object = test_live_object(bucket.clone(), key.clone(), 2);
            let segments = vec![test_object_segment(bucket, key, VersionId::Null, 0)];
            PgMetadataStore::put_object_with_segments(store, &object, &segments)
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-object-segments-reclaim",
        |store| create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-reclaim")),
        |store| {
            let bucket = trusted_bucket_name("commit-fail-reclaim");
            let key = trusted_object_key("object");
            PgMetadataStore::put_object_segments_reclaim(
                store,
                &ObjectSegmentsReclaimRecord {
                    bucket,
                    key,
                    generation_id: GenerationId::new(3).unwrap(),
                    created_at: 50,
                    segments: vec![ObjectSegmentsReclaimSegmentRecord {
                        segment_index: 0,
                        segment_okh: [3; 16],
                        segment_vid: GenerationId::new(4).unwrap(),
                        data_pg_id: 1,
                        placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                        ec: EcShape { k: 2, m: 1 },
                    }],
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "put-multipart-reclaim",
        |store| {
            create_probe_bucket_direct(
                store,
                &trusted_bucket_name("commit-fail-multipart-reclaim"),
            );
        },
        |store| {
            PgMetadataStore::put_multipart_reclaim(
                store,
                &MultipartReclaimRecord {
                    bucket: trusted_bucket_name("commit-fail-multipart-reclaim"),
                    key: trusted_object_key("object"),
                    generation_id: GenerationId::new(5).unwrap(),
                    created_at: 51,
                    parts: vec![MultipartReclaimPartRecord {
                        part_number: 1,
                        segments: Vec::new(),
                    }],
                },
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-multipart-upload",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete-mpu"));
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("commit-fail-delete-mpu-upload"),
                    bucket: trusted_bucket_name("commit-fail-delete-mpu"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_multipart_upload(
                store,
                &crate::tests::multipart_upload_id("commit-fail-delete-mpu-upload"),
            )
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "commit-object-parts",
        |_| {},
        |store| {
            let bucket = trusted_bucket_name("commit-fail-object-parts");
            let key = trusted_object_key("object");
            let part = test_object_part(bucket, key, VersionId::from_u64(1), 1);
            PgMetadataStore::commit_object_parts(store, std::slice::from_ref(&part))
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "complete-multipart-commit",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-complete-mpu"));
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("commit-fail-complete-mpu-upload"),
                    bucket: trusted_bucket_name("commit-fail-complete-mpu"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("commit-fail-complete-mpu");
            let key = trusted_object_key("object");
            let upload_id = crate::tests::multipart_upload_id("commit-fail-complete-mpu-upload");
            let obj = test_commit_multipart_req(bucket.clone(), key.clone());
            let parts = vec![test_object_part(bucket, key, VersionId::Null, 1)];
            PgMetadataStore::complete_multipart_commit(store, &upload_id, &obj, &parts).map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "upsert-multipart-part-segments",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-part-segments"));
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id(
                        "commit-fail-part-segments-upload",
                    ),
                    bucket: trusted_bucket_name("commit-fail-part-segments"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            let upload_id = crate::tests::multipart_upload_id("commit-fail-part-segments-upload");
            let bucket = trusted_bucket_name("commit-fail-part-segments");
            let key = trusted_object_key("object");
            let part = MultipartPartRecord {
                ..test_multipart_part(upload_id.clone(), 1)
            };
            let segments = vec![test_multipart_part_segment(bucket, key, upload_id, 1, 0)];
            PgMetadataStore::upsert_multipart_part_segments(store, &part, &segments).map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "commit-stream-part",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-stream-part"));
            PgMetadataStore::create_multipart_upload(
                store,
                &CreateMultipartUploadReq {
                    upload_id: crate::tests::multipart_upload_id("commit-fail-stream-part-upload"),
                    bucket: trusted_bucket_name("commit-fail-stream-part"),
                    key: trusted_object_key("object"),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: test_owner(),
                    owner: test_owner(),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
            PgMetadataStore::create_stream_upload(
                store,
                &CreateStreamUploadReq {
                    session_id: SessionId::try_from("c1".repeat(16)).unwrap(),
                    bucket: trusted_bucket_name("commit-fail-stream-part"),
                    key: trusted_object_key("object"),
                    target: StreamUploadTarget::UploadPart {
                        upload_id: crate::tests::multipart_upload_id(
                            "commit-fail-stream-part-upload",
                        ),
                        part_number: 1,
                    },
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            let upload_id = crate::tests::multipart_upload_id("commit-fail-stream-part-upload");
            let bucket = trusted_bucket_name("commit-fail-stream-part");
            let key = trusted_object_key("object");
            let part = test_multipart_part(upload_id.clone(), 1);
            let segments = vec![test_multipart_part_segment(bucket, key, upload_id, 1, 0)];
            PgMetadataStore::commit_stream_part(
                store,
                &SessionId::try_from("c1".repeat(16)).unwrap(),
                &part,
                &segments,
            )
            .map(|_| ())
        },
    );

    assert_commit_failure_recovers_for_metadata_mutator(
        "delete-stream-upload",
        |store| {
            create_probe_bucket_direct(store, &trusted_bucket_name("commit-fail-delete-stream"));
            PgMetadataStore::create_stream_upload(
                store,
                &CreateStreamUploadReq {
                    session_id: SessionId::try_from("d1".repeat(16)).unwrap(),
                    bucket: trusted_bucket_name("commit-fail-delete-stream"),
                    key: trusted_object_key("object"),
                    target: StreamUploadTarget::PutObject,
                    encryption: metadata_only_test_encryption(),
                },
            )
            .unwrap();
        },
        |store| {
            PgMetadataStore::delete_stream_upload(
                store,
                &SessionId::try_from("d1".repeat(16)).unwrap(),
            )
        },
    );
}

#[test]
fn metadata_digest_cache_tracks_row_changes_incrementally() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");

    assert_cached_metadata_digest_matches_materialized(&store);
    store
        .conn
        .execute(
            "INSERT INTO object_version_counters \
             (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
            params![bucket.as_str(), key.as_str(), 2_i64],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "UPDATE object_version_counters SET next_version_id = ?1 \
             WHERE bucket = ?2 AND key = ?3",
            params![3_i64, bucket.as_str(), key.as_str()],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "INSERT OR REPLACE INTO object_version_counters \
             (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
            params![bucket.as_str(), key.as_str(), 4_i64],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "DELETE FROM object_version_counters WHERE bucket = ?1 AND key = ?2",
            params![bucket.as_str(), key.as_str()],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "INSERT INTO object_write_counters \
             (bucket, key, next_write_sequence, max_committed_generation) \
             VALUES (?1, ?2, ?3, ?4)",
            params![bucket.as_str(), key.as_str(), 2_i64, 1_i64],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "UPDATE object_write_counters \
             SET next_write_sequence = ?1, max_committed_generation = ?2 \
             WHERE bucket = ?3 AND key = ?4",
            params![3_i64, 2_i64, bucket.as_str(), key.as_str()],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    store
        .conn
        .execute(
            "DELETE FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
            params![bucket.as_str(), key.as_str()],
        )
        .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);
}

#[test]
fn metadata_digest_cache_tracks_multipart_upload_create() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-mpu-bucket");
    let key = trusted_object_key("object");
    PgMetadataStore::create_bucket(
        &store,
        &bucket,
        "owner",
        &CanonicalUserId::from_principal("owner"),
        &AclGrants::default(),
        false,
        false,
    )
    .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);

    PgMetadataStore::create_multipart_upload(
        &store,
        &CreateMultipartUploadReq {
            upload_id: crate::tests::multipart_upload_id("digest-mpu-upload"),
            bucket: bucket.clone(),
            key,
            tags: None,
            metadata_blob: SerializedMetadataBlob::default(),
            system_metadata_blob: SerializedSystemMetadataBlob::default(),
            initiator: test_owner(),
            owner: OwnerIdentity::from_principal("owner"),
            acl_grants: AclGrants::default(),
            public_read: false,
            object_lock: ObjectLockState::default(),
            checksum: None,
            encryption: metadata_only_test_encryption(),
        },
    )
    .unwrap();
    assert_cached_metadata_digest_matches_materialized(&store);
}

#[test]
fn metadata_command_apply_tracks_multipart_upload_create_digest() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-mpu-command-bucket");
    let key = trusted_object_key("object");
    PgMetadataStore::create_bucket(
        &store,
        &bucket,
        "owner",
        &CanonicalUserId::from_principal("owner"),
        &AclGrants::default(),
        false,
        false,
    )
    .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    let create = CreateMultipartUploadReq {
        upload_id: crate::tests::multipart_upload_id("digest-mpu-command-upload"),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: test_owner(),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: metadata_only_test_encryption(),
    };
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CreateMultipartUpload(Box::new(
            CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                create,
                GenerationId::new(1).unwrap(),
                Some(MultipartObjectIdentity::Live {
                    version_id: VersionId::from_u64(7),
                    generation_id: GenerationId::new(6).unwrap(),
                }),
                123,
                test_bucket_write_reservation_proof(&bucket, &key, "create-multipart-upload"),
            ),
        )),
    );
    store
        .apply_metadata_command_and_record(7, &command)
        .unwrap();

    assert_cached_metadata_digest_matches_materialized(&store);
    let before_reopen: Vec<(&'static str, u64, u64)> =
        crate::node_runtime::pg_store::command_log::METADATA_DIGEST_TABLES
            .iter()
            .map(|table| {
                (
                    table.name,
                    store.cached_metadata_table_digest(table).unwrap(),
                    store.metadata_table_digest(table).unwrap(),
                )
            })
            .collect();
    let state_before_reopen = store.metadata_state_digest().unwrap();
    store
        .validate_metadata_command_replay_state(7, ClusterEpoch::INITIAL)
        .unwrap();
    drop(store);

    let reopened = PgStore::open(tmp.path(), 1).unwrap();
    assert_cached_metadata_digest_matches_materialized(&reopened);
    for (table_name, cached_before, materialized_before) in before_reopen {
        let table = crate::node_runtime::pg_store::command_log::METADATA_DIGEST_TABLES
            .iter()
            .find(|table| table.name == table_name)
            .unwrap();
        assert_eq!(
            cached_before,
            reopened.cached_metadata_table_digest(table).unwrap(),
            "cached digest for {table_name} changed across reopen"
        );
        assert_eq!(
            materialized_before,
            reopened.metadata_table_digest(table).unwrap(),
            "materialized digest for {table_name} changed across reopen"
        );
    }
    assert_eq!(
        state_before_reopen,
        reopened.metadata_state_digest().unwrap(),
        "materialized state digest changed across reopen"
    );
    reopened
        .validate_metadata_command_replay_state(7, ClusterEpoch::INITIAL)
        .unwrap();
}

#[test]
fn metadata_command_acceptance_detects_dirty_cached_digest() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    store
        .conn
        .execute(
            "INSERT INTO object_version_counters \
				 (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
            params![bucket.as_str(), key.as_str(), 2_i64],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    store
        .conn
        .execute(
            "UPDATE object_version_counters SET next_version_id = ?1 \
				 WHERE bucket = ?2 AND key = ?3",
            params![3_i64, bucket.as_str(), key.as_str()],
        )
        .unwrap();

    let command = create_bucket_probe_command(store.pg_id, 1, trusted_bucket_name("new-bucket"), 1);
    let err = store.metadata_command_acceptance(0, &command).unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn metadata_command_acceptance_detects_cross_connection_dirty_cached_digest() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    store
        .conn
        .execute(
            "INSERT INTO object_version_counters \
				 (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
            params![bucket.as_str(), key.as_str(), 2_i64],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    let other_store = PgStore::open(tmp.path(), 1).unwrap();
    other_store
        .conn
        .execute(
            "UPDATE object_version_counters SET next_version_id = ?1 \
				 WHERE bucket = ?2 AND key = ?3",
            params![3_i64, bucket.as_str(), key.as_str()],
        )
        .unwrap();

    let command = create_bucket_probe_command(store.pg_id, 1, trusted_bucket_name("new-bucket"), 1);
    let err = store.metadata_command_acceptance(0, &command).unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn rolled_back_command_record_does_not_mark_digest_revision_clean() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    store
        .conn
        .execute(
            "INSERT INTO object_version_counters \
             (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
            params![bucket.as_str(), key.as_str(), 2_i64],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();
    let clean_revision = store.clean_metadata_digest_revision.load(Ordering::Relaxed);

    let command = create_bucket_probe_command(store.pg_id, 1, trusted_bucket_name("new-bucket"), 1);
    store.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    store.apply_metadata_command(&command).unwrap();
    store.record_metadata_command_applied(0, &command).unwrap();
    let transaction_revision = store.metadata_digest_revision().unwrap();
    assert_ne!(clean_revision, transaction_revision);
    store.conn.execute_batch("ROLLBACK").unwrap();

    assert_eq!(
        clean_revision,
        store.clean_metadata_digest_revision.load(Ordering::Relaxed),
        "recording inside an uncommitted transaction must not advance the clean revision"
    );

    let other_store = PgStore::open(tmp.path(), 1).unwrap();
    other_store
        .conn
        .execute(
            "UPDATE object_version_counters SET next_version_id = ?1 \
             WHERE bucket = ?2 AND key = ?3",
            params![3_i64, bucket.as_str(), key.as_str()],
        )
        .unwrap();

    let err = store.metadata_command_acceptance(0, &command).unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn pg_store_open_rejects_missing_metadata_digest_trigger() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    {
        let store = PgStore::open(tmp.path(), 1).unwrap();
        store
            .conn
            .execute(
                "INSERT INTO object_version_counters \
                 (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
                params![bucket.as_str(), key.as_str(), 2_i64],
            )
            .unwrap();
        assert_cached_metadata_digest_matches_materialized(&store);

        store
            .conn
            .execute_batch(
                "DROP TRIGGER metadata_digest_object_version_counters_ad; \
                 DROP TRIGGER metadata_digest_object_version_counters_au;",
            )
            .unwrap();
    }

    let error = match PgStore::open(tmp.path(), 1) {
        Ok(_) => panic!("store with a missing metadata digest trigger should be rejected"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        StoreError::MetadataDigestBootstrapInvalid { .. }
    ));
    assert!(error
        .to_string()
        .contains("missing digest trigger for table object_version_counters"));
}

#[test]
fn pg_store_open_rejects_missing_metadata_digest_bootstrap_marker() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    {
        let store = PgStore::open(tmp.path(), 1).unwrap();
        store
            .conn
            .execute(
                "INSERT INTO object_version_counters \
                 (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
                params![bucket.as_str(), key.as_str(), 2_i64],
            )
            .unwrap();
        assert_cached_metadata_digest_matches_materialized(&store);

        store
            .conn
            .execute("DELETE FROM metadata_digest_bootstrap_state", [])
            .unwrap();
    }

    let error = match PgStore::open(tmp.path(), 1) {
        Ok(_) => panic!("store with a missing metadata digest marker should be rejected"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        StoreError::MetadataDigestBootstrapInvalid { .. }
    ));
    assert!(error.to_string().contains("missing singleton marker"));
}

#[test]
fn pg_store_recovery_repairs_cache_only_table_digest_drift() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("cache-drift-first");
    let first_command = create_bucket_probe_command(store.pg_id, 1, first_bucket.clone(), 1);
    store
        .apply_metadata_command_and_record(0, &first_command)
        .unwrap();

    let state_before_drift = store.metadata_command_replica_state().unwrap();
    let materialized_before_drift = store.metadata_state_digest().unwrap();
    assert_eq!(state_before_drift.state_digest, materialized_before_drift);
    assert!(
        store
            .test_metadata_digest_table_mismatches()
            .unwrap()
            .is_empty(),
        "test setup should start with cached table digests matching materialized rows"
    );

    store
        .conn
        .execute(
            "UPDATE metadata_table_digests \
             SET table_digest = table_digest + 1, row_hash_sum = row_hash_sum + 1 \
             WHERE table_name = ?1",
            params!["buckets"],
        )
        .unwrap();
    assert_eq!(
        store.metadata_command_replica_state().unwrap().state_digest,
        materialized_before_drift,
        "cache-only drift must not change the durable replica-state digest"
    );
    assert_eq!(
        store.metadata_state_digest().unwrap(),
        materialized_before_drift,
        "cache-only drift must not change materialized rows"
    );
    assert!(
        !store
            .test_metadata_digest_table_mismatches()
            .unwrap()
            .is_empty(),
        "test setup must create cached-vs-materialized table digest drift"
    );

    drop(store);
    let recovered = PgStore::open(tmp.path(), 1).unwrap();
    recovered
        .recover(super::super::PgStoreRecoveryContext::for_node(
            placement::NodeId::new(0),
        ))
        .unwrap();
    assert!(
        recovered
            .test_metadata_digest_table_mismatches()
            .unwrap()
            .is_empty(),
        "recovery should refresh cache-only per-table digest drift"
    );
    assert_eq!(
        recovered.cached_metadata_state_digest().unwrap(),
        recovered.metadata_state_digest().unwrap(),
        "cached state digest should match materialized rows after recovery"
    );
    recovered
        .metadata_command_replica_state_for_heartbeat(0, ClusterEpoch::INITIAL)
        .unwrap();

    let second_bucket = trusted_bucket_name("cache-drift-second");
    let second_command = create_bucket_probe_command(recovered.pg_id, 2, second_bucket.clone(), 2);
    recovered
        .metadata_command_acceptance(0, &second_command)
        .expect("recovery should leave the cached digest clean for the next command");
    recovered
        .apply_metadata_command_and_record(0, &second_command)
        .unwrap();
    let final_state = recovered.metadata_command_replica_state().unwrap();
    assert_eq!(
        final_state.state_digest,
        recovered.metadata_state_digest().unwrap()
    );
    assert!(
        recovered
            .test_metadata_digest_table_mismatches()
            .unwrap()
            .is_empty(),
        "later metadata command should not recreate cached table digest drift"
    );
}

fn insert_digest_multipart_upload(store: &PgStore, upload_id: &UploadId) {
    let owner = test_owner();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    let encryption = metadata_only_test_encryption();
    let encryption_state = encryption.encode_state();
    store
        .conn
        .execute(
            "INSERT INTO multipart_uploads \
             (upload_id, bucket, key, initiated_at, state, tags, metadata_blob, \
              system_metadata_blob, owner_principal, owner_canonical_id, \
              initiator_principal, initiator_canonical_id, checksum_algorithm, checksum_type, \
              encryption_type, encryption_state, acl_grants, public_read, object_generation_id, \
              object_lock_retention_mode, object_lock_retain_until_ms, object_lock_legal_hold) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22)",
            params![
                upload_id.as_str(),
                bucket.as_str(),
                key.as_str(),
                101_i64,
                UploadState::InProgress as u8,
                Option::<&str>::None,
                b"meta".as_slice(),
                b"system".as_slice(),
                owner.principal.as_str(),
                owner.canonical_id.as_str(),
                owner.principal.as_str(),
                owner.canonical_id.as_str(),
                Option::<u8>::None,
                Option::<u8>::None,
                encryption.encryption_type() as u8,
                encryption_state.as_deref(),
                PgStore::serialize_acl_grants(&AclGrants::default()),
                0_i64,
                1_i64,
                Option::<i64>::None,
                Option::<i64>::None,
                StoredLegalHoldStatus::NotSet as u8,
            ],
        )
        .unwrap();
}

#[test]
fn metadata_state_digest_and_checkpoint_table_inventories_are_explicit() {
    let tables: Vec<_> = METADATA_DIGEST_TABLES
        .iter()
        .map(|table| (table.name, table.filter))
        .collect();
    assert_eq!(
        tables,
        vec![
            ("bucket_subresources", MetadataDigestFilter::AllRows),
            ("buckets", MetadataDigestFilter::AllRows),
            ("multipart_part_segments", MetadataDigestFilter::AllRows),
            ("multipart_parts", MetadataDigestFilter::AllRows),
            (
                "multipart_reclaim_part_segments",
                MetadataDigestFilter::AllRows
            ),
            ("multipart_reclaim_parts", MetadataDigestFilter::AllRows),
            ("multipart_reclaims", MetadataDigestFilter::AllRows),
            ("multipart_uploads", MetadataDigestFilter::AllRows),
            (
                "object_generation_reservations",
                MetadataDigestFilter::AllRows
            ),
            ("object_version_counters", MetadataDigestFilter::AllRows),
            ("object_write_counters", MetadataDigestFilter::AllRows),
            ("object_parts", MetadataDigestFilter::AllRows),
            (
                "object_segment_reclaim_segments",
                MetadataDigestFilter::AllRows
            ),
            ("object_segments", MetadataDigestFilter::AllRows),
            ("object_segments_reclaims", MetadataDigestFilter::AllRows),
            ("objects", MetadataDigestFilter::AllRows),
            ("pg_counters", MetadataDigestFilter::AllRows),
            ("stream_upload_segments", MetadataDigestFilter::AllRows),
            ("stream_uploads", MetadataDigestFilter::AllRows),
        ]
    );

    for table in METADATA_DIGEST_TABLES {
        assert!(
            !table.columns.is_empty(),
            "{} must have explicit digest columns",
            table.name
        );
    }
    assert_eq!(
        crate::node_runtime::pg_store::command_log::STREAM_UPLOAD_CHECKPOINT_COLUMNS,
        [
            "session_id",
            "bucket",
            "key",
            "op_kind",
            "upload_id",
            "part_number",
            "state",
            "created_at",
            "bucket_incarnation_generation",
            "cleanup_after",
            "encryption_type",
            "encryption_state",
            "next_segment_vid",
            "allocation_issuer_node",
            "allocation_issuer_lifetime",
            "allocation_epoch",
            "allocation_ec_k",
            "allocation_ec_m",
            "bucket_write_reservation_id",
            "bucket_write_owner_token",
            "bucket_write_cluster_epoch",
            "bucket_write_execution_generation",
            "bucket_write_incarnation_generation",
            "bucket_write_operation_kind",
            "bucket_write_created_at",
            "bucket_write_lease_deadline",
            "bucket_write_target_context",
            "published_segment_cutoff",
        ]
    );

    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let mut inventory_mismatches = Vec::new();
    for table in METADATA_DIGEST_TABLES {
        let physical_columns = store
            .conn
            .prepare(&format!("PRAGMA table_info({})", table.name))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let checkpoint_columns =
            crate::node_runtime::pg_store::command_log::metadata_checkpoint_columns(table);
        let missing = physical_columns
            .iter()
            .filter(|column| !checkpoint_columns.contains(&column.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let unknown = checkpoint_columns
            .iter()
            .filter(|column| !physical_columns.iter().any(|actual| actual == **column))
            .copied()
            .collect::<Vec<_>>();
        let local_columns: &[&str] = if table.name == "stream_uploads" {
            &[
                "prepared_segment_index",
                "prepared_segment_vid",
                "prepared_data_pg_id",
                "prepared_placement_cluster_epoch",
                "prepared_ec_k",
                "prepared_ec_m",
                "prepared_authority_valid_until_ms",
            ]
        } else {
            &[]
        };
        assert!(local_columns
            .iter()
            .all(|column| !table.columns.contains(column)));
        if missing != local_columns || !unknown.is_empty() {
            inventory_mismatches.push((table.name, missing, unknown));
        }
    }
    assert!(
        inventory_mismatches.is_empty(),
        "checkpoint inventory mismatch: {inventory_mismatches:?}"
    );
}

#[test]
fn canonical_metadata_value_encoding_is_typed() {
    fn digest_for(value: ValueRef<'_>) -> u64 {
        let mut hasher = checksum::crc64::Hasher::new();
        PgStore::digest_canonical_sql_value(&mut hasher, value);
        hasher.finalize()
    }

    assert_ne!(digest_for(ValueRef::Null), digest_for(ValueRef::Text(b"")));
    assert_ne!(
        digest_for(ValueRef::Integer(12)),
        digest_for(ValueRef::Text(b"12"))
    );
    assert_ne!(
        digest_for(ValueRef::Text(b"bytes")),
        digest_for(ValueRef::Blob(b"bytes"))
    );
    assert_ne!(
        digest_for(ValueRef::Integer(-1)),
        digest_for(ValueRef::Integer(1))
    );
}

#[test]
fn canonical_metadata_variable_length_encoding_is_prefix_free() {
    fn digest_values(values: &[ValueRef<'_>]) -> u64 {
        let mut hasher = checksum::crc64::Hasher::new();
        for value in values {
            PgStore::digest_canonical_sql_value(&mut hasher, *value);
        }
        hasher.finalize()
    }

    fn digest_names(names: &[&[u8]]) -> u64 {
        let mut hasher = checksum::crc64::Hasher::new();
        for name in names {
            digest_len_prefixed_bytes(&mut hasher, name);
        }
        hasher.finalize()
    }

    assert_ne!(
        digest_values(&[ValueRef::Blob(b"\x04"), ValueRef::Blob(b"")]),
        digest_values(&[ValueRef::Blob(b""), ValueRef::Blob(b"\x04")])
    );
    assert_ne!(
        digest_values(&[ValueRef::Text(b"a"), ValueRef::Text(b"bc")]),
        digest_values(&[ValueRef::Text(b"ab"), ValueRef::Text(b"c")])
    );
    assert_ne!(
        digest_names(&[b"table", b"_range"]),
        digest_names(&[b"table_", b"range"])
    );
}

// ── prefix_end ────────────────────────────────────────────────────

#[test]
fn key_prefix_upper_bound_basic() {
    assert_eq!(key_prefix_upper_bound("foo"), Some("fop".to_string()));
}

#[test]
fn key_prefix_upper_bound_empty() {
    assert_eq!(key_prefix_upper_bound(""), None);
}

#[test]
fn key_prefix_upper_bound_del_char() {
    assert_eq!(key_prefix_upper_bound("\x7f"), Some("\u{80}".to_string()));
}

#[test]
fn key_prefix_upper_bound_trailing_del() {
    assert_eq!(
        key_prefix_upper_bound("abc\x7f"),
        Some("abc\u{80}".to_string())
    );
}

#[test]
fn key_prefix_upper_bound_tilde() {
    assert_eq!(key_prefix_upper_bound("~"), Some("\x7f".to_string()));
}

// ── pg_id accessor ────────────────────────────────────────────────

#[test]
fn pg_id_accessor() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 42).unwrap();
    assert_eq!(store.pg_id(), 42);
}

#[test]
fn metadata_command_apply_and_record_rolls_back_metadata_on_record_conflict() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("rollback-bucket");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    let conflicting_command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("conflict-bucket"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                conflicting_command.checksum_crc64() as i64,
                conflicting_command.command_bytes(),
            ],
        )
        .unwrap();

    let err = store
        .apply_metadata_command_and_record(0, &command)
        .unwrap_err();
    assert!(
        matches!(
            err,
            BucketSnapshotLoadError::Store(StoreError::MetadataCommandLogConflict { .. })
        ),
        "expected log conflict, got {err:?}"
    );
    assert!(
        matches!(
            store.head_bucket_raw(&bucket).unwrap_err(),
            MetadataError::BucketNotFound { .. }
        ),
        "bucket creation must roll back when log recording fails"
    );
}

#[test]
fn metadata_command_apply_and_record_rolls_back_log_on_metadata_failure() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("rollback-log-bucket");
    let first = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    let conflicting_create = create_bucket_probe_command(1, 2, bucket, 2);

    store.apply_metadata_command_and_record(0, &first).unwrap();
    let err = store
        .apply_metadata_command_and_record(0, &conflicting_create)
        .unwrap_err();
    assert!(
        matches!(
            err,
            BucketSnapshotLoadError::Metadata(MetadataError::BucketAlreadyExists)
        ),
        "expected metadata conflict, got {err:?}"
    );

    let log_entry_count: u64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM metadata_command_log WHERE log_index = 2",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        log_entry_count, 0,
        "failed metadata mutation must not leave a command-log record"
    );
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 1);
}

#[test]
fn metadata_command_acceptance_rejects_non_contiguous_log_index_before_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("contiguous-first");
    let gap_bucket = trusted_bucket_name("contiguous-gap");
    let first = create_bucket_probe_command(1, 1, first_bucket, 1);
    let gap = create_bucket_probe_command(1, 3, gap_bucket.clone(), 2);

    store.apply_metadata_command_and_record(0, &first).unwrap();

    let acceptance_error = store.metadata_command_acceptance(0, &gap).unwrap_err();
    assert!(
        matches!(
            acceptance_error,
            StoreError::MetadataCommandLogGap {
                node_id: 0,
                pg_id: 1,
                cluster_epoch,
                log_index: 3,
                expected_log_index: 2,
            } if cluster_epoch == ClusterEpoch::INITIAL
        ),
        "expected non-contiguous command rejection, got {acceptance_error:?}"
    );

    let apply_error = store
        .apply_metadata_command_and_record(0, &gap)
        .unwrap_err();
    assert!(
        matches!(
            apply_error,
            BucketSnapshotLoadError::Store(StoreError::MetadataCommandLogGap {
                node_id: 0,
                pg_id: 1,
                cluster_epoch,
                log_index: 3,
                expected_log_index: 2,
            }) if cluster_epoch == ClusterEpoch::INITIAL
        ),
        "expected apply to fail before mutation, got {apply_error:?}"
    );
    assert!(
        matches!(
            store.head_bucket_raw(&gap_bucket).unwrap_err(),
            MetadataError::BucketNotFound { .. }
        ),
        "gap command must not create materialized bucket rows"
    );
    let gap_log_count: u64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM metadata_command_log WHERE log_index = 3",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(gap_log_count, 0, "gap command must not insert a log row");
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.cluster_epoch, ClusterEpoch::INITIAL);
    assert_eq!(state.applied_log_index, 1);
}

#[test]
fn metadata_command_apply_rejects_stale_epoch_without_rewinding_replica_state() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("epoch-first"), 1);
    store.apply_metadata_command_and_record(0, &first).unwrap();

    let epoch_two = ClusterEpoch::new(2).unwrap();
    let epoch_two_bucket = trusted_bucket_name("epoch-two");
    let epoch_two_command = rebase_probe_commands(
        epoch_two,
        PgId::new(1),
        &[create_bucket_probe_command(1, 1, epoch_two_bucket, 2)],
    )
    .pop()
    .unwrap();
    store
        .apply_metadata_command_and_record(0, &epoch_two_command)
        .unwrap();
    let epoch_two_state = store.metadata_command_replica_state().unwrap();
    assert_eq!(epoch_two_state.cluster_epoch, epoch_two);
    assert_eq!(epoch_two_state.applied_log_index, 1);

    let stale_bucket = trusted_bucket_name("epoch-stale");
    let stale = create_bucket_probe_command(1, 2, stale_bucket.clone(), 3);
    let err = store
        .apply_metadata_command_and_record(0, &stale)
        .unwrap_err();
    assert!(
        matches!(
            err,
            BucketSnapshotLoadError::Store(StoreError::StaleMetadataCommand {
                node_id: 0,
                pg_id: 1,
                command_epoch,
                current_epoch,
            }) if command_epoch == ClusterEpoch::INITIAL && current_epoch == epoch_two
        ),
        "expected stale epoch command rejection, got {err:?}"
    );
    assert!(
        matches!(
            store.head_bucket_raw(&stale_bucket).unwrap_err(),
            MetadataError::BucketNotFound { .. }
        ),
        "stale epoch command must not mutate materialized rows"
    );
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        epoch_two_state
    );
}

#[test]
fn local_recovery_preserves_older_epoch_pending_slot() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("old-slot-first"), 1);
    store.apply_metadata_command_and_record(0, &first).unwrap();

    let epoch_two = ClusterEpoch::new(2).unwrap();
    let epoch_two_command = rebase_probe_commands(
        epoch_two,
        PgId::new(1),
        &[create_bucket_probe_command(
            1,
            1,
            trusted_bucket_name("old-slot-epoch-two"),
            2,
        )],
    )
    .pop()
    .unwrap();
    store
        .apply_metadata_command_and_record(0, &epoch_two_command)
        .unwrap();
    let epoch_two_state = store.metadata_command_replica_state().unwrap();
    assert_eq!(epoch_two_state.cluster_epoch, epoch_two);

    let old_bucket = trusted_bucket_name("old-slot-pending");
    let old_slot = create_bucket_probe_command(1, 2, old_bucket.clone(), 3);
    store
        .try_insert_pending_metadata_command_slot(0, &old_slot, Some(&old_bucket))
        .unwrap();
    assert!(store
        .pending_metadata_command_slot_any_epoch(0)
        .unwrap()
        .is_some());

    store
        .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
            0,
        )))
        .unwrap();
    assert!(store
        .pending_metadata_command_slot_any_epoch(0)
        .unwrap()
        .is_some());
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        epoch_two_state
    );
}

#[test]
fn local_recovery_rejects_future_epoch_pending_slot_without_cleanup() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let future_epoch = ClusterEpoch::new(2).unwrap();
    let future_bucket = trusted_bucket_name("future-slot-pending");
    let future_slot = rebase_probe_commands(
        future_epoch,
        PgId::new(1),
        &[create_bucket_probe_command(1, 1, future_bucket.clone(), 1)],
    )
    .pop()
    .unwrap();
    store
        .try_insert_pending_metadata_command_slot(0, &future_slot, Some(&future_bucket))
        .unwrap();

    let err = store
        .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
            0,
        )))
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::StaleMetadataOperation {
                pg_id: 1,
                operation_epoch,
                current_epoch,
            } if operation_epoch == ClusterEpoch::INITIAL && current_epoch == future_epoch
        ),
        "future-epoch pending slot must fail closed, got {err:?}"
    );
    let stored = store
        .pending_metadata_command_slot_any_epoch(0)
        .unwrap()
        .expect("future-epoch pending slot must remain durable");
    assert_eq!(stored.id, future_slot.id());
    assert_eq!(stored.command_checksum, future_slot.checksum_crc64());
    assert_eq!(stored.command_bytes, future_slot.command_bytes());
    assert_eq!(stored.scope_bucket, Some(future_bucket));
}

#[test]
fn metadata_command_acceptance_rejects_missing_already_applied_log_entry() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("missing-old-first");
    let second_bucket = trusted_bucket_name("missing-old-second");
    let first = create_bucket_probe_command(1, 1, first_bucket.clone(), 1);
    let second = create_bucket_probe_command(1, 2, second_bucket, 2);

    store.apply_metadata_command_and_record(0, &first).unwrap();
    store.apply_metadata_command_and_record(0, &second).unwrap();
    store
        .conn
        .execute(
            "DELETE FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
            params![ClusterEpoch::INITIAL.get() as i64, 1_i64, 1_i64],
        )
        .unwrap();

    let acceptance_error = store.metadata_command_acceptance(0, &first).unwrap_err();
    assert!(
        matches!(
            acceptance_error,
            StoreError::MetadataCommandLogConflict {
                node_id: 0,
                pg_id: 1,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 1,
            }
        ),
        "missing old log row must fail closed, got {acceptance_error:?}"
    );
    let apply_error = store
        .apply_metadata_command_and_record(0, &first)
        .unwrap_err();
    assert!(
        matches!(
            apply_error,
            BucketSnapshotLoadError::Store(StoreError::MetadataCommandLogConflict {
                node_id: 0,
                pg_id: 1,
                cluster_epoch: ClusterEpoch::INITIAL,
                log_index: 1,
            })
        ),
        "missing old log row must fail before reapplying, got {apply_error:?}"
    );
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 2);
    let info = store.head_bucket_raw(&first_bucket).unwrap();
    assert_eq!(info.name, first_bucket);
}

#[test]
fn retained_metadata_command_log_entries_returns_applied_payloads() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("retained-entry-applied");
    let command = create_bucket_probe_command(1, 1, bucket, 1);

    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();

    let entries = store
        .retained_metadata_command_log_entries(
            0,
            ClusterEpoch::INITIAL,
            MetadataCommandLogIndex::new(1).unwrap(),
            MetadataCommandLogIndex::new(1).unwrap(),
        )
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].log_index, 1);
    assert_eq!(entries[0].previous_log_hash, 0);
    match &entries[0].kind {
        MetadataCommandLogRangeEntryKind::Applied(decoded) => {
            assert_eq!(decoded.command_bytes(), command.command_bytes());
        }
        other => panic!("expected applied command entry, got {other:?}"),
    }
}

#[test]
fn adopt_metadata_transfer_state_installs_rebased_log_over_matching_materialized_state() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("adopt-transfer-first");
    let second_bucket = trusted_bucket_name("adopt-transfer-second");
    let commands = vec![
        create_bucket_probe_command(1, 1, first_bucket.clone(), 1),
        create_bucket_probe_command(1, 2, second_bucket.clone(), 2),
    ];
    let mut post_state_digests = Vec::new();
    for command in &commands {
        let state = store.apply_metadata_command_and_record(0, command).unwrap();
        post_state_digests.push(state.state_digest.value());
    }
    let source_state = store.metadata_command_replica_state().unwrap();
    assert_eq!(source_state.cluster_epoch, ClusterEpoch::INITIAL);

    let destination_epoch = ClusterEpoch::new(7).unwrap();
    let rebased = metadata_transfer_commands(
        rebase_probe_commands(destination_epoch, PgId::new(1), &commands),
        &post_state_digests,
    );
    let mut expected_log_hash = MetadataCommandLogHash::genesis();
    for transfer_command in &rebased {
        let command = &transfer_command.command;
        expected_log_hash = metadata_command_log_hash(
            destination_epoch,
            PgId::new(1),
            command.id().log_index(),
            expected_log_hash.value(),
            command.checksum_crc64(),
        );
    }

    let adopted = store
        .adopt_metadata_transfer_state_from_rebased_commands(
            0,
            destination_epoch,
            &rebased,
            source_state.state_digest,
        )
        .unwrap();
    assert_eq!(adopted.cluster_epoch, destination_epoch);
    assert_eq!(adopted.applied_log_index, 2);
    assert_eq!(adopted.applied_log_hash, expected_log_hash);
    assert_eq!(adopted.state_digest, source_state.state_digest);
    assert!(store.head_bucket_raw(&first_bucket).is_ok());
    assert!(store.head_bucket_raw(&second_bucket).is_ok());

    let stats = store.metadata_command_log_stats(destination_epoch).unwrap();
    assert_eq!(stats.retained_entries, 2);
    assert_eq!(stats.applied_log_index, 2);
    assert_eq!(stats.missing_applied_prefix_entries, 0);
    assert_eq!(stats.pending_tail_entries, 0);

    let retried = store
        .adopt_metadata_transfer_state_from_rebased_commands(
            0,
            destination_epoch,
            &rebased,
            source_state.state_digest,
        )
        .unwrap();
    assert_eq!(retried, adopted);
}

#[test]
fn adopt_metadata_transfer_state_rejects_dirty_materialized_state() {
    let tmp = test_util::tempdir();
    let source = PgStore::open(&tmp.path().join("source"), 1).unwrap();
    let source_bucket = trusted_bucket_name("adopt-transfer-source");
    let source_command = create_bucket_probe_command(1, 1, source_bucket, 1);
    source
        .apply_metadata_command_and_record(0, &source_command)
        .unwrap();
    let source_state = source.metadata_command_replica_state().unwrap();

    let destination = PgStore::open(&tmp.path().join("destination"), 1).unwrap();
    let dirty_bucket = trusted_bucket_name("adopt-transfer-dirty");
    let dirty_command = create_bucket_probe_command(1, 1, dirty_bucket, 1);
    destination
        .apply_metadata_command_and_record(0, &dirty_command)
        .unwrap();
    let rebased = metadata_transfer_commands(
        rebase_probe_commands(
            ClusterEpoch::new(8).unwrap(),
            PgId::new(1),
            std::slice::from_ref(&source_command),
        ),
        &[source_state.state_digest.value()],
    );

    let err = destination
        .adopt_metadata_transfer_state_from_rebased_commands(
            0,
            ClusterEpoch::new(8).unwrap(),
            &rebased,
            source_state.state_digest,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataStateDigestMismatch { pg_id: 1, .. }
    ));
    assert_eq!(
        destination
            .metadata_command_replica_state()
            .unwrap()
            .cluster_epoch,
        ClusterEpoch::INITIAL
    );
}

#[test]
fn adopt_metadata_transfer_state_rejects_empty_command_list() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("adopt-transfer-empty");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let source_state = store.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(10).unwrap();

    let err = store
        .adopt_metadata_transfer_state_from_rebased_commands(
            0,
            destination_epoch,
            &[],
            source_state.state_digest,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataTransferEmpty {
            pg_id: 1,
            cluster_epoch,
        } if cluster_epoch == destination_epoch
    ));
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        source_state,
        "empty adoption must not move the replica to a new epoch"
    );
}

#[test]
fn initialize_metadata_transfer_empty_state_moves_canonical_empty_replica() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let source_state = store.metadata_command_replica_state().unwrap();
    assert_eq!(source_state.applied_log_index, 0);
    assert_eq!(source_state.applied_log_hash, 0);
    assert_eq!(
        source_state.state_digest,
        PgStore::canonical_empty_metadata_state_digest()
    );

    let destination_epoch = ClusterEpoch::new(11).unwrap();
    let initialized = store
        .initialize_metadata_transfer_empty_state(0, destination_epoch, source_state.state_digest)
        .unwrap();
    assert_eq!(initialized.cluster_epoch, destination_epoch);
    assert_eq!(initialized.applied_log_index, 0);
    assert_eq!(initialized.applied_log_hash, 0);
    assert_eq!(initialized.state_digest, source_state.state_digest);
    assert_eq!(store.metadata_command_replica_state().unwrap(), initialized);
}

#[test]
fn initialize_metadata_transfer_empty_state_rejects_nonempty_destination() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("initialize-empty-transfer-dirty");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let before = store.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(12).unwrap();

    let err = store
        .initialize_metadata_transfer_empty_state(0, destination_epoch, before.state_digest)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandReplicaStateMissing { pg_id: 1 }
    ));
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        before,
        "failed empty-state initialization must not move a non-empty replica"
    );
}

#[test]
fn initialize_metadata_transfer_matching_state_moves_matching_nonempty_replica() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("initialize-matching-transfer");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let source_state = store.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(13).unwrap();

    let initialized = store
        .initialize_metadata_transfer_matching_state(
            0,
            destination_epoch,
            0,
            MetadataCommandLogHash::genesis(),
            source_state.state_digest,
        )
        .unwrap();
    assert_eq!(initialized.cluster_epoch, destination_epoch);
    assert_eq!(initialized.applied_log_index, 0);
    assert_eq!(initialized.applied_log_hash, 0);
    assert_eq!(initialized.state_digest, source_state.state_digest);
    assert_eq!(store.metadata_command_replica_state().unwrap(), initialized);
    assert_eq!(
        store
            .head_bucket_raw(&trusted_bucket_name("initialize-matching-transfer"))
            .unwrap()
            .name,
        trusted_bucket_name("initialize-matching-transfer")
    );
}

#[test]
fn initialize_metadata_transfer_matching_state_rejects_dirty_digest() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("initialize-matching-transfer-dirty");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let before = store.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(14).unwrap();

    let err = store
        .initialize_metadata_transfer_matching_state(
            0,
            destination_epoch,
            0,
            MetadataCommandLogHash::genesis(),
            CanonicalStateDigest::for_test(before.state_digest.value().wrapping_add(1)),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataStateDigestMismatch { pg_id: 1, .. }
    ));
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        before,
        "failed matching-state initialization must not move the replica"
    );
}

#[test]
fn initialize_metadata_transfer_matching_state_rejects_unproven_log_tuple() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("initialize-matching-transfer-forged-proof");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let before = store.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(15).unwrap();

    let err = store
        .initialize_metadata_transfer_matching_state(
            0,
            destination_epoch,
            7,
            MetadataCommandLogHash::for_test(0x1234),
            before.state_digest,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataTransferUnsupportedProof {
            pg_id: 1,
            applied_log_index: 7,
            applied_log_hash: 0x1234,
            ..
        }
    ));
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        before,
        "failed matching-state initialization must not forge a proof tuple"
    );
}

#[test]
fn metadata_command_checkpoint_exports_checked_table_digest_summary() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("metadata-checkpoint-first");
    let first_command = create_bucket_probe_command(1, 1, first_bucket, 1);
    store
        .apply_metadata_command_and_record(0, &first_command)
        .unwrap();

    let checkpoint = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(checkpoint.cluster_epoch, state.cluster_epoch);
    assert_eq!(checkpoint.applied_log_index, state.applied_log_index);
    assert_eq!(checkpoint.applied_log_hash, state.applied_log_hash);
    assert_eq!(checkpoint.state_digest, state.state_digest);
    assert_eq!(
        checkpoint.state_digest.encoding_version(),
        METADATA_CANONICAL_STATE_ENCODING_VERSION
    );
    assert_eq!(checkpoint.table_digests.len(), METADATA_DIGEST_TABLES.len());
    assert_eq!(checkpoint.table_blocks.len(), METADATA_DIGEST_TABLES.len());
    assert_ne!(checkpoint.checkpoint_crc64, 0);
    checkpoint.verify().unwrap();
    assert_eq!(
        checkpoint
            .table_digests
            .iter()
            .map(|table| table.table_name.as_str())
            .collect::<Vec<_>>(),
        METADATA_DIGEST_TABLES
            .iter()
            .map(|table| table.name)
            .collect::<Vec<_>>()
    );
    assert!(checkpoint
        .table_digests
        .iter()
        .any(|table| table.table_name == "buckets" && table.row_count == 1));
    let bucket_block = checkpoint
        .table_blocks
        .iter()
        .find(|table| table.table_name == "buckets")
        .unwrap();
    assert_eq!(bucket_block.row_count, 1);
    assert_eq!(bucket_block.rows.len(), 1);
    assert_eq!(
        bucket_block.table_digest,
        checkpoint
            .table_digests
            .iter()
            .find(|table| table.table_name == "buckets")
            .unwrap()
            .table_digest
    );

    let second_bucket = trusted_bucket_name("metadata-checkpoint-second");
    let second_command = create_bucket_probe_command(1, 2, second_bucket, 2);
    store
        .apply_metadata_command_and_record(0, &second_command)
        .unwrap();
    let updated = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_ne!(updated.state_digest, checkpoint.state_digest);
    assert_ne!(updated.checkpoint_crc64, checkpoint.checkpoint_crc64);
    assert!(updated
        .table_digests
        .iter()
        .any(|table| table.table_name == "buckets" && table.row_count == 2));
    updated.verify().unwrap();
}

#[test]
fn metadata_command_checkpoint_catalogue_persists_and_lists_newest_valid_candidates() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first_bucket = trusted_bucket_name("metadata-checkpoint-catalogue-first");
    let second_bucket = trusted_bucket_name("metadata-checkpoint-catalogue-second");
    let first_command = create_bucket_probe_command(1, 1, first_bucket, 1);
    store
        .apply_metadata_command_and_record(0, &first_command)
        .unwrap();
    let first_checkpoint = store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    let second_command = create_bucket_probe_command(1, 2, second_bucket, 2);
    store
        .apply_metadata_command_and_record(0, &second_command)
        .unwrap();
    let second_checkpoint = store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let candidates = store
        .metadata_command_checkpoint_candidates(ClusterEpoch::INITIAL, u64::MAX, 8)
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|checkpoint| checkpoint.applied_log_index)
            .collect::<Vec<_>>(),
        vec![
            second_checkpoint.applied_log_index,
            first_checkpoint.applied_log_index
        ]
    );
    drop(store);

    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bounded_candidates = store
        .metadata_command_checkpoint_candidates(
            ClusterEpoch::INITIAL,
            second_checkpoint.applied_log_index - 1,
            8,
        )
        .unwrap();
    assert_eq!(bounded_candidates, vec![first_checkpoint.clone()]);

    let replica_state_before_rejections = store.metadata_command_replica_state().unwrap();
    for format in [
        "corrupt",
        "unframed-v1",
        "framed-v1",
        "framed-v2",
        "framed-v3",
        "framed-v4",
        "framed-v5",
        "framed-v6",
        "framed-v7",
        "framed-v8",
        "framed-v9",
    ] {
        let (checkpoint_crc64, checkpoint_bytes) = if format == "corrupt" {
            (second_checkpoint.checkpoint_crc64, vec![0])
        } else {
            let encoding_version = match format {
                "framed-v2" => 2,
                "framed-v3" => 3,
                "framed-v4" => 4,
                "framed-v5" => 5,
                "framed-v6" => 6,
                "framed-v7" => 7,
                "framed-v8" => 8,
                "framed-v9" => 9,
                _ => 1,
            };
            let mut unsupported = second_checkpoint.clone();
            PgStore::test_reseal_metadata_command_checkpoint_for_encoding_version(
                &mut unsupported,
                encoding_version,
            );
            let mut bytes =
                crate::storage_rpc::encode_metadata_command_checkpoint_payload(&unsupported)
                    .unwrap();
            bytes[8..10].copy_from_slice(&encoding_version.to_be_bytes());
            if format == "unframed-v1" {
                bytes.drain(..10);
            }
            (unsupported.checkpoint_crc64, bytes)
        };
        store
            .conn
            .execute(
                "UPDATE metadata_command_checkpoints \
                 SET checkpoint_crc64 = ?1, checkpoint_bytes = ?2 \
                 WHERE cluster_epoch = ?3 AND pg_id = ?4 AND applied_log_index = ?5",
                rusqlite::params![
                    checkpoint_crc64 as i64,
                    checkpoint_bytes,
                    ClusterEpoch::INITIAL.get() as i64,
                    1_i64,
                    second_checkpoint.applied_log_index as i64,
                ],
            )
            .unwrap();
        let candidates = store
            .metadata_command_checkpoint_candidates(ClusterEpoch::INITIAL, u64::MAX, 8)
            .unwrap();
        assert_eq!(
            candidates,
            vec![first_checkpoint.clone()],
            "format={format}"
        );
        assert_eq!(
            store.metadata_command_replica_state().unwrap(),
            replica_state_before_rejections,
            "format={format} mutated replica state"
        );
    }
}

#[test]
fn metadata_command_checkpoint_catalogue_prunes_old_epochs() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();

    let initial_state = store.metadata_command_replica_state().unwrap();
    let state_digest = initial_state.state_digest;
    for epoch_value in 1..=6 {
        let cluster_epoch = ClusterEpoch::new(epoch_value).unwrap();
        if cluster_epoch != initial_state.cluster_epoch {
            store
                .initialize_metadata_transfer_matching_state(
                    0,
                    cluster_epoch,
                    0,
                    MetadataCommandLogHash::genesis(),
                    state_digest,
                )
                .unwrap();
        }
        store
            .record_current_metadata_command_checkpoint(0, cluster_epoch)
            .unwrap();
    }

    let retained_epochs = (3..=6).collect::<Vec<_>>();
    let mut observed_retained_epochs = Vec::new();
    for epoch_value in 1..=6 {
        let cluster_epoch = ClusterEpoch::new(epoch_value).unwrap();
        let candidates = store
            .metadata_command_checkpoint_candidates(cluster_epoch, u64::MAX, 8)
            .unwrap();
        if candidates.is_empty() {
            assert!(epoch_value < 3, "newer epoch {epoch_value} was pruned");
        } else {
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].cluster_epoch, cluster_epoch);
            observed_retained_epochs.push(epoch_value);
        }
    }

    assert_eq!(observed_retained_epochs, retained_epochs);
}

#[test]
fn cluster_map_history_reference_summary_reports_all_durable_route_epochs() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 7).unwrap();
    assert_eq!(
        store.cluster_map_history_reference_summary().unwrap(),
        PgClusterMapHistoryReferenceSummary::default()
    );

    store
        .conn
        .execute(
            "INSERT INTO object_segments \
             (bucket, key, version_id, segment_index, size, segment_crc64, segment_okh, \
              segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, 1, 0, 1024, ?3, ?4, 10, 7, ?5, 4, 2)",
            rusqlite::params![
                "history-floor-bucket",
                "segment-object",
                0x1234_i64,
                [0x11_u8; 16].as_slice(),
                6_i64,
            ],
        )
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO object_parts \
             (bucket, key, version_id, part_number, object_offset_start, size, payload_crc64, \
              etag, etag_kind, part_vid, placement_cluster_epoch, ec_k, ec_m, data_pg_id) \
             VALUES (?1, ?2, 1, 1, 0, 2048, ?3, ?4, 0, 11, ?5, 4, 2, 7)",
            rusqlite::params![
                "history-floor-bucket",
                "multipart-object",
                0x5678_i64,
                [0x22_u8; 16].as_slice(),
                4_i64,
            ],
        )
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO multipart_part_segments \
             (bucket, key, upload_id, version_id, part_number, segment_index, size, segment_crc64, \
              segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, 1, 1, 0, 2048, ?4, ?5, 11, 7, ?6, 4, 2)",
            rusqlite::params![
                "history-floor-bucket",
                "multipart-object",
                "u".repeat(128),
                0x5678_i64,
                [0x22_u8; 16].as_slice(),
                4_i64,
            ],
        )
        .unwrap();

    let backfill = PlacedSegmentShardBackfillWorkItem {
        request: SegmentStoredBytesRequest {
            data_pg_id: 7,
            segment_okh: [0x44; 16],
            segment_vid: GenerationId::new(12).unwrap(),
            stored_size: 4096,
            segment_crc64: 0x9abc,
            ec: EcShape { k: 4, m: 2 },
        },
        source_cluster_epoch: ClusterEpoch::new(3).unwrap(),
        desired_cluster_epoch: ClusterEpoch::new(9).unwrap(),
    };
    store
        .record_placed_segment_shard_backfill(&backfill, backfill.request.ec.m, None)
        .unwrap();
    let pending_bucket = trusted_bucket_name("history-floor-pending-command");
    let pending_payload = create_bucket_probe_command(7, 1, pending_bucket.clone(), 2)
        .payload()
        .clone();
    let pending = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::new(2).unwrap(),
            PgId::new(7),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        pending_payload,
    );
    store
        .try_insert_pending_metadata_command_slot(0, &pending, Some(&pending_bucket))
        .unwrap();
    let reclaim_bucket = trusted_bucket_name("history-floor-reclaim-claim");
    let reclaim_key = trusted_object_key("reclaim-object");
    let reclaim_generation = GenerationId::new(31).unwrap();
    store
        .put_object_segments_reclaim(&ObjectSegmentsReclaimRecord {
            bucket: reclaim_bucket.clone(),
            key: reclaim_key.clone(),
            generation_id: reclaim_generation,
            created_at: 1,
            segments: Vec::new(),
        })
        .unwrap();
    store
        .acquire_object_payload_reclaim_claim(
            &reclaim_bucket,
            1,
            &reclaim_key,
            reclaim_generation,
            ObjectPayloadReclaimKind::ObjectSegments,
            "history-floor-reclaim-claim",
            "history-floor-reclaim-owner",
            ClusterEpoch::new(1).unwrap(),
            AdmittedRouteEffectFence::unbounded(ClusterEpoch::new(1).unwrap()),
            1,
            None,
            1,
        )
        .unwrap()
        .expect("durable reclaim root must be claimable");

    let summary = store.cluster_map_history_reference_summary().unwrap();
    assert_eq!(
        summary.oldest_live_placement_epoch,
        Some(ClusterEpoch::new(4).unwrap())
    );
    assert_eq!(
        summary.oldest_durable_backfill_epoch,
        Some(ClusterEpoch::new(3).unwrap())
    );
    assert_eq!(
        summary.oldest_metadata_command_resource_epoch,
        Some(ClusterEpoch::new(2).unwrap())
    );
    assert_eq!(
        summary.oldest_object_payload_reclaim_claim_epoch,
        Some(ClusterEpoch::new(1).unwrap())
    );
    assert_eq!(
        summary.oldest_required_epoch(),
        Some(ClusterEpoch::new(1).unwrap())
    );

    let topology = PgTopology::new(&[7, 8, 9]).unwrap();
    let references = store
        .cluster_map_history_route_references(&topology)
        .unwrap();
    let mut expected = vec![
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::LivePlacement,
            ClusterEpoch::new(4).unwrap(),
            PgId::new(7),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::LivePlacement,
            ClusterEpoch::new(6).unwrap(),
            PgId::new(7),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::DurableBackfillSource,
            ClusterEpoch::new(3).unwrap(),
            PgId::new(7),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::DurableBackfillDesired,
            ClusterEpoch::new(9).unwrap(),
            PgId::new(7),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::MetadataCommandResource,
            ClusterEpoch::new(2).unwrap(),
            PgId::new(7),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::ObjectPayloadReclaimClaim,
            ClusterEpoch::new(1).unwrap(),
            PgId::new(7),
        ),
    ];
    expected.sort_unstable();
    assert_eq!(references.iter().collect::<Vec<_>>(), expected);
    assert_eq!(references.summary(), summary);
}

#[test]
fn durable_reclaim_segments_retain_historical_data_routes_until_retirement() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 7).unwrap();
    let bucket = trusted_bucket_name("reclaim-history");
    let key = trusted_object_key("object");
    let standard = ObjectSegmentsReclaimRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id: GenerationId::new(11).unwrap(),
        created_at: 1,
        segments: vec![ObjectSegmentsReclaimSegmentRecord {
            segment_index: 0,
            segment_okh: [0x11; 16],
            segment_vid: GenerationId::new(12).unwrap(),
            data_pg_id: 8,
            placement_cluster_epoch: ClusterEpoch::new(2).unwrap(),
            ec: EcShape { k: 2, m: 1 },
        }],
    };
    let multipart = MultipartReclaimRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id: GenerationId::new(13).unwrap(),
        created_at: 2,
        parts: vec![MultipartReclaimPartRecord {
            part_number: 1,
            segments: vec![MultipartReclaimPartSegmentRecord {
                part_number: 1,
                segment_index: 0,
                segment_okh: [0x22; 16],
                segment_vid: GenerationId::new(14).unwrap(),
                data_pg_id: 9,
                placement_cluster_epoch: ClusterEpoch::new(3).unwrap(),
                ec: EcShape { k: 2, m: 1 },
            }],
        }],
    };
    store.put_object_segments_reclaim(&standard).unwrap();
    store.put_multipart_reclaim(&multipart).unwrap();
    let topology = PgTopology::new(&[7, 8, 9]).unwrap();
    let expected = [
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::LivePlacement,
            ClusterEpoch::new(2).unwrap(),
            PgId::new(8),
        ),
        PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::LivePlacement,
            ClusterEpoch::new(3).unwrap(),
            PgId::new(9),
        ),
    ];
    let references = store
        .cluster_map_history_route_references(&topology)
        .unwrap();
    for reference in expected {
        assert!(references.iter().any(|actual| actual == reference));
    }
    assert_eq!(
        store
            .cluster_map_history_reference_summary()
            .unwrap()
            .oldest_live_placement_epoch,
        Some(ClusterEpoch::new(2).unwrap())
    );
    store
        .delete_object_segments_reclaim(&bucket, &key, standard.generation_id)
        .unwrap();
    store
        .delete_multipart_reclaim(&bucket, &key, multipart.generation_id)
        .unwrap();
    assert!(store
        .cluster_map_history_route_references(&topology)
        .unwrap()
        .is_empty());
}

#[test]
fn pending_reclaim_command_retains_historical_route_after_root_removal() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 7).unwrap();
    let bucket = trusted_bucket_name("pending-reclaim-history");
    let key = trusted_object_key("object");
    let generation_id = GenerationId::new(21).unwrap();
    let placement_epoch = ClusterEpoch::new(2).unwrap();
    let reclaim = ObjectSegmentsReclaimRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id,
        created_at: 1,
        segments: vec![ObjectSegmentsReclaimSegmentRecord {
            segment_index: 0,
            segment_okh: [0x31; 16],
            segment_vid: GenerationId::new(22).unwrap(),
            data_pg_id: 8,
            placement_cluster_epoch: placement_epoch,
            ec: EcShape { k: 2, m: 1 },
        }],
    };
    store.put_object_segments_reclaim(&reclaim).unwrap();
    let command_epoch = ClusterEpoch::new(4).unwrap();
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            command_epoch,
            PgId::new(7),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::DeleteObjectPayloadReclaim(Box::new(
            crate::metadata_command::DeleteObjectPayloadReclaimCommand::new(
                bucket.clone(),
                key.clone(),
                generation_id,
                ObjectPayloadReclaimCommand::Segments(reclaim),
                crate::metadata_command::ObjectPayloadReclaimClaimProof {
                    bucket_incarnation_generation: 1,
                    reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
                    claim_id: "reclaim-claim".into(),
                    owner_token: "owner".into(),
                    cluster_epoch: command_epoch,
                },
            ),
        )),
    );
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();
    // Apply can remove the reclaim root before a failed physical delete is
    // retried. The pending command then owns the only remaining route reference.
    store
        .delete_object_segments_reclaim(&bucket, &key, generation_id)
        .unwrap();
    assert!(store
        .get_object_segments_reclaim(&bucket, &key, generation_id)
        .unwrap()
        .is_none());
    let topology = PgTopology::new(&[7, 8]).unwrap();
    let references = store
        .cluster_map_history_route_references(&topology)
        .unwrap();
    assert!(references.iter().any(|reference| reference
        == PgClusterMapHistoryRouteReference::new(
            PgClusterMapHistoryRouteReferenceKind::MetadataCommandResource,
            placement_epoch,
            PgId::new(8),
        )));
    assert_eq!(
        store
            .cluster_map_history_reference_summary()
            .unwrap()
            .oldest_metadata_command_resource_epoch,
        Some(placement_epoch)
    );
}

#[test]
fn cluster_map_history_route_references_fail_closed_at_collection_bound() {
    let epoch = ClusterEpoch::INITIAL;
    let error = PgClusterMapHistoryRouteReferences::try_from_iter(
        (0..=MAX_PG_CLUSTER_MAP_HISTORY_ROUTE_REFERENCES).map(|pg_id| {
            PgClusterMapHistoryRouteReference::new(
                PgClusterMapHistoryRouteReferenceKind::LivePlacement,
                epoch,
                PgId::new(pg_id as u32),
            )
        }),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        PgClusterMapHistoryRouteReferenceLimitError {
            count,
            max: MAX_PG_CLUSTER_MAP_HISTORY_ROUTE_REFERENCES,
        } if count == MAX_PG_CLUSTER_MAP_HISTORY_ROUTE_REFERENCES + 1
    ));
}

#[test]
fn pending_command_route_dependencies_are_bounded_and_integrity_bound_without_envelope_decode() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let topology = PgTopology::new(&[1, 2]).unwrap();
    let bucket = (0..10_000)
        .find_map(|candidate| {
            let bucket = BucketName::new(format!("route-sidecar-{candidate}")).ok()?;
            (topology.bucket_pg_for(&bucket) == 2).then_some(bucket)
        })
        .unwrap();
    let key = trusted_object_key("object");
    let command = direct_put_terminal_cleanup_command(
        &bucket,
        &key,
        &SessionId::try_from("cd".repeat(16)).unwrap(),
    );
    store
        .try_insert_pending_metadata_command_slot(1, &command, Some(&bucket))
        .unwrap();

    let expected_dependency = PgClusterMapHistoryRouteReference::new(
        PgClusterMapHistoryRouteReferenceKind::MetadataCommandResource,
        ClusterEpoch::INITIAL,
        PgId::new(2),
    );
    assert!(store
        .cluster_map_history_route_references(&topology)
        .unwrap()
        .iter()
        .any(|reference| reference == expected_dependency));

    store
        .test_set_pending_metadata_command_bytes(&vec![0xa5; 2 * 1024 * 1024])
        .unwrap();
    assert!(store
        .cluster_map_history_route_references(&topology)
        .unwrap()
        .iter()
        .any(|reference| reference == expected_dependency));

    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_slot SET log_index = log_index + 1 WHERE singleton = 0",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.cluster_map_history_route_references(&topology),
        Err(StoreError::MetadataCommandLogConflict { .. })
    ));
    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_slot SET log_index = log_index - 1 WHERE singleton = 0",
            [],
        )
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_slot SET cluster_epoch = cluster_epoch + 1 WHERE singleton = 0",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.cluster_map_history_route_references(&topology),
        Err(StoreError::MetadataCommandLogConflict { .. })
    ));
    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_slot SET cluster_epoch = cluster_epoch - 1 WHERE singleton = 0",
            [],
        )
        .unwrap();

    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_route_dependencies \
             SET dependency_checksum = dependency_checksum + 1 WHERE singleton = 0",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.cluster_map_history_route_references(&topology),
        Err(StoreError::MetadataCommandLogConflict { .. })
    ));
    store
        .conn
        .execute(
            "UPDATE metadata_command_pending_route_dependencies \
             SET dependency_checksum = dependency_checksum - 1, \
                 cleanup_routes = zeroblob(12) WHERE singleton = 0",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.cluster_map_history_route_references(&topology),
        Err(StoreError::MetadataCommandLogConflict { .. })
    ));
}

#[test]
fn metadata_command_checkpoint_verification_rejects_tampered_row_payload() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-tamper");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();

    let mut checkpoint = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    let bucket_block = checkpoint
        .table_blocks
        .iter_mut()
        .find(|table| table.table_name == "buckets")
        .unwrap();
    match &mut bucket_block.rows[0].values[0] {
        MetadataCheckpointValue::Text(value) => value.extend_from_slice(b"-tampered"),
        value => panic!("expected bucket name text value, got {value:?}"),
    }

    let err = checkpoint.verify().unwrap_err();
    assert!(matches!(
        err,
        MetadataCommandCheckpointValidationError::RowDigestMismatch {
            table_name,
            row_index: 0,
            ..
        } if table_name == "buckets"
    ));
}

#[test]
fn metadata_command_checkpoint_export_rejects_noncanonical_bucket_tags() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-invalid-tags");
    create_probe_bucket_direct(&store, &bucket);
    put_probe_bucket_tags_direct(&store, &bucket);

    store
        .conn
        .execute(
            "UPDATE bucket_subresources SET body = ?1 WHERE bucket_name = ?2 AND kind = ?3",
            params![
                "<Tagging><TagSet><Tag><Key>key</Key><Value>value</Value></Tag></TagSet></Tagging>",
                bucket,
                BucketSubresourceKind::Tagging as u8 as i64,
            ],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    let err = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCheckpointInvalid { reason, .. }
            if reason == "InvalidBucketTagRow { row_index: 0 }"
    ));
}

#[test]
fn metadata_command_checkpoint_export_rejects_bucket_tag_aux_for_live_and_tombstone_rows() {
    for tombstone in [false, true] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let bucket = trusted_bucket_name(if tombstone {
            "metadata-checkpoint-invalid-tag-tombstone-aux"
        } else {
            "metadata-checkpoint-invalid-live-tag-aux"
        });
        create_probe_bucket_direct(&store, &bucket);
        put_probe_bucket_tags_direct(&store, &bucket);
        if tombstone {
            PgMetadataStore::delete_bucket_subresource(
                &store,
                &bucket,
                BucketSubresourceKind::Tagging,
            )
            .unwrap();
        }

        store
            .conn
            .execute(
                "UPDATE bucket_subresources SET aux_int_1 = 0 \
                 WHERE bucket_name = ?1 AND kind = ?2",
                params![bucket, BucketSubresourceKind::Tagging as u8 as i64,],
            )
            .unwrap();
        store.refresh_metadata_command_state_digest().unwrap();

        let err = store
            .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
            .unwrap_err();
        assert!(matches!(
            err,
            StoreError::MetadataCheckpointInvalid { reason, .. }
                if reason == "InvalidBucketTagRow { row_index: 0 }"
        ));
    }
}

#[test]
fn metadata_command_checkpoint_acl_inventory_covers_every_persisted_acl_table() {
    assert_eq!(
        METADATA_DIGEST_TABLES
            .iter()
            .filter(|table| table.columns.contains(&"acl_grants"))
            .map(|table| table.name)
            .collect::<Vec<_>>(),
        vec!["buckets", "multipart_uploads", "objects"]
    );
}

#[test]
fn metadata_command_checkpoint_export_rejects_noncanonical_acl_grants() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-invalid-acl");
    create_probe_bucket_direct(&store, &bucket);
    store
        .conn
        .execute(
            "UPDATE buckets SET acl_grants = ?1 WHERE name = ?2",
            params!["group:all_users:READ", bucket],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    let err = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCheckpointInvalid { reason, .. }
            if reason == "InvalidAclGrantsRow { table_name: \"buckets\", row_index: 0 }"
    ));
}

#[test]
fn metadata_command_checkpoint_exports_blob_backed_metadata_rows() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-blob");
    let key = trusted_object_key("object");
    let okh = [7_u8; 16];
    store
        .conn
        .execute(
            "INSERT INTO object_segments \
             (bucket, key, version_id, segment_index, size, segment_crc64, \
              segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                bucket.as_str(),
                key.as_str(),
                1_i64,
                0_i64,
                32_i64,
                99_i64,
                okh.as_slice(),
                1_i64,
                1_i64,
                1_i64,
                4_i64,
                2_i64,
            ],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();

    let checkpoint = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    checkpoint.verify().unwrap();
    let segment_block = checkpoint
        .table_blocks
        .iter()
        .find(|table| table.table_name == "object_segments")
        .unwrap();
    assert_eq!(segment_block.row_count, 1);
    assert!(segment_block.rows[0]
        .values
        .iter()
        .any(|value| matches!(value, MetadataCheckpointValue::Blob(bytes) if bytes == &okh)));
}

#[test]
fn install_metadata_transfer_checkpoint_base_restores_materialized_rows() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-install");
    let key = trusted_object_key("object");
    let okh = [9_u8; 16];
    source
        .conn
        .execute(
            "INSERT INTO object_segments \
             (bucket, key, version_id, segment_index, size, segment_crc64, \
              segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                bucket.as_str(),
                key.as_str(),
                1_i64,
                0_i64,
                32_i64,
                99_i64,
                okh.as_slice(),
                1_i64,
                1_i64,
                1_i64,
                4_i64,
                2_i64,
            ],
        )
        .unwrap();
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let destination_epoch = ClusterEpoch::new(19).unwrap();
    let state = destination
        .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
        .unwrap();
    assert_eq!(state.cluster_epoch, destination_epoch);
    assert_eq!(state.applied_log_index, 0);
    assert_eq!(state.applied_log_hash, 0);
    assert_eq!(state.state_digest, checkpoint.state_digest);

    let restored = destination
        .metadata_command_checkpoint(2, destination_epoch)
        .unwrap();
    assert_eq!(restored.state_digest, checkpoint.state_digest);
    restored.verify().unwrap();
    let segment_block = restored
        .table_blocks
        .iter()
        .find(|table| table.table_name == "object_segments")
        .unwrap();
    assert_eq!(segment_block.row_count, 1);
    assert!(segment_block.rows[0]
        .values
        .iter()
        .any(|value| matches!(value, MetadataCheckpointValue::Blob(bytes) if bytes == &okh)));
}

#[test]
fn install_metadata_transfer_checkpoint_base_restores_complete_stream_session() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-stream-session");
    let key = trusted_object_key("object");
    let session_id = SessionId::try_from("bc".repeat(16)).unwrap();
    let proof = test_bucket_write_reservation_proof(
        &bucket,
        &key,
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
    );
    let expected = StreamUploadRecord {
        session_id: session_id.clone(),
        bucket,
        key,
        target: StreamUploadTarget::PutObject,
        state: StreamUploadState::InProgress,
        created_at: 123,
        bucket_incarnation_generation: 1,
        cleanup_after: Some(456),
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::new(7).unwrap(),
        bucket_write_reservation: Some(proof),
    };
    source
        .create_stream_upload_explicit(
            &StreamUploadCommandRecord::from(&expected),
            expected.next_segment_vid,
            expected.cleanup_after,
            expected.bucket_write_reservation.as_ref(),
            &source
                .stream_allocation_issuer(crate::NodeId::new(0))
                .unwrap(),
            (ClusterEpoch::INITIAL, EcShape { k: 2, m: 1 }),
        )
        .unwrap();
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    destination
        .install_metadata_transfer_checkpoint_base(2, ClusterEpoch::new(19).unwrap(), &checkpoint)
        .unwrap();

    assert_eq!(
        destination.get_stream_upload(&session_id).unwrap(),
        expected
    );
}

fn checkpoint_with_every_object_encryption_carrier() -> MetadataCommandCheckpoint {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let encryption = metadata_only_test_encryption();
    let encryption_type = encryption.encryption_type() as u8;
    let encryption_state = encryption.encode_state().unwrap();
    let owner_id = CanonicalUserId::from_principal("owner");
    source
        .conn
        .execute(
            "INSERT INTO objects \
             (bucket, key, version_id, write_sequence, generation_id, size, etag, etag_kind, \
              last_modified, ec_k, ec_m, status, data_layout, encryption_type, encryption_state, \
              owner_principal, owner_canonical_id) \
             VALUES ('profile-checkpoint', 'object', 0, 1, 1, 0, X'', 0, 1, 1, 0, 0, 0, \
                     ?1, ?2, 'owner', ?3)",
            params![encryption_type, encryption_state, owner_id.as_str()],
        )
        .unwrap();

    let upload_id = crate::tests::multipart_upload_id("profile-checkpoint");
    insert_digest_multipart_upload(&source, &upload_id);

    let bucket = trusted_bucket_name("profile-checkpoint");
    let key = trusted_object_key("stream");
    let session_id = SessionId::try_from("cd".repeat(16)).unwrap();
    let proof = test_bucket_write_reservation_proof(
        &bucket,
        &key,
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
    );
    source
        .create_stream_upload_explicit(
            &StreamUploadCommandRecord::from(&StreamUploadRecord {
                session_id,
                bucket,
                key: key.clone(),
                target: StreamUploadTarget::PutObject,
                state: StreamUploadState::InProgress,
                created_at: 123,
                bucket_incarnation_generation: 1,
                cleanup_after: Some(456),
                encryption,
                next_segment_vid: GenerationId::new(7).unwrap(),
                bucket_write_reservation: Some(proof.clone()),
            }),
            GenerationId::new(7).unwrap(),
            Some(456),
            Some(&proof),
            &source
                .stream_allocation_issuer(crate::NodeId::new(0))
                .unwrap(),
            (ClusterEpoch::INITIAL, EcShape { k: 2, m: 1 }),
        )
        .unwrap();
    source.refresh_metadata_command_state_digest().unwrap();
    source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap()
}

#[test]
fn metadata_checkpoint_rejects_noncurrent_object_tags_before_install() {
    let base = checkpoint_with_every_object_encryption_carrier();
    for table in ["objects", "multipart_uploads"] {
        for frame in crate::types::noncurrent_tag_frames() {
            let mut checkpoint = base.clone();
            let block = checkpoint
                .table_blocks
                .iter_mut()
                .find(|block| block.table_name == table)
                .unwrap();
            let tags = block
                .columns
                .iter()
                .position(|column| column == "tags")
                .unwrap();
            block.rows[0].values[tags] = MetadataCheckpointValue::Text(frame.into_bytes());
            PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);
            assert_eq!(
                checkpoint.verify(),
                Err(
                    MetadataCommandCheckpointValidationError::InvalidObjectTagRow {
                        table_name: table.into(),
                        row_index: 0,
                    }
                )
            );
            let tmp = test_util::tempdir();
            let store = PgStore::open(tmp.path(), 1).unwrap();
            let before = store.metadata_command_replica_state().unwrap();
            assert!(matches!(
                store.install_metadata_transfer_checkpoint_base(
                    2,
                    ClusterEpoch::new(19).unwrap(),
                    &checkpoint
                ),
                Err(StoreError::MetadataCheckpointInvalid { .. })
            ));
            assert_eq!(store.metadata_command_replica_state().unwrap(), before);
            assert!(store
                .metadata_command_replica_state_can_initialize()
                .unwrap());
        }
    }
}

#[test]
fn metadata_checkpoint_rejects_malformed_payload_profiles_in_every_carrier_without_mutation() {
    let base = checkpoint_with_every_object_encryption_carrier();

    for table_name in ["objects", "multipart_uploads", "stream_uploads"] {
        for (case, state_offset, malformed_value) in [
            ("historical nested version", 0, 1),
            ("former plaintext codec", 1, 0),
            ("unknown codec", 1, 3),
        ] {
            let mut checkpoint = base.clone();
            let block = checkpoint
                .table_blocks
                .iter_mut()
                .find(|block| block.table_name == table_name)
                .unwrap();
            assert_eq!(block.rows.len(), 1, "{table_name} fixture row count");
            let state_index = block
                .columns
                .iter()
                .position(|column| column == "encryption_state")
                .unwrap();
            let MetadataCheckpointValue::Blob(state) = &mut block.rows[0].values[state_index]
            else {
                panic!("{table_name} fixture encryption state must be a blob");
            };
            state[state_offset] = malformed_value;
            PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);

            assert!(
                matches!(
                    checkpoint.verify(),
                    Err(MetadataCommandCheckpointValidationError::InvalidObjectEncryptionRow {
                        table_name: actual_table,
                        row_index: 0,
                    }) if actual_table == table_name
                ),
                "{table_name} {case} checkpoint unexpectedly verified"
            );

            let destination_tmp = test_util::tempdir();
            let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
            let before = destination.metadata_command_replica_state().unwrap();
            let destination_epoch = ClusterEpoch::new(19).unwrap();
            assert!(
                matches!(
                    destination.install_metadata_transfer_checkpoint_base(
                        2,
                        destination_epoch,
                        &checkpoint,
                    ),
                    Err(StoreError::MetadataCheckpointInvalid { .. })
                ),
                "{table_name} {case} checkpoint unexpectedly installed"
            );
            assert_eq!(
                destination.metadata_command_replica_state().unwrap(),
                before
            );
            assert!(destination
                .metadata_command_replica_state_can_initialize()
                .unwrap());
        }
    }
}

#[test]
fn checkpoint_stream_allocation_issuer_requires_exact_physical_shape_before_install() {
    let base = checkpoint_with_every_object_encryption_carrier();
    base.verify().unwrap();
    for (column, value) in [
        (
            "allocation_issuer_node",
            MetadataCheckpointValue::Integer(-1),
        ),
        (
            "allocation_issuer_node",
            MetadataCheckpointValue::Integer(i64::from(u32::MAX) + 1),
        ),
        ("allocation_issuer_node", MetadataCheckpointValue::Null),
        (
            "allocation_issuer_lifetime",
            MetadataCheckpointValue::Blob(vec![1; 15]),
        ),
        (
            "allocation_issuer_lifetime",
            MetadataCheckpointValue::Blob(vec![1; 17]),
        ),
        (
            "allocation_issuer_lifetime",
            MetadataCheckpointValue::Text(vec![1; 16]),
        ),
        ("allocation_issuer_lifetime", MetadataCheckpointValue::Null),
    ] {
        let mut checkpoint = base.clone();
        let block = checkpoint
            .table_blocks
            .iter_mut()
            .find(|block| block.table_name == "stream_uploads")
            .unwrap();
        let index = block
            .columns
            .iter()
            .position(|name| name == column)
            .unwrap();
        block.rows[0].values[index] = value;
        PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);
        assert_eq!(
            checkpoint.verify(),
            Err(
                MetadataCommandCheckpointValidationError::InvalidStreamAllocationIssuerRow {
                    row_index: 0
                }
            )
        );
        let dir = test_util::tempdir();
        let destination = PgStore::open(dir.path(), 1).unwrap();
        let before = destination.metadata_command_replica_state().unwrap();
        let changes = destination.conn.total_changes();
        assert!(matches!(
            destination.install_metadata_transfer_checkpoint_base(
                2,
                ClusterEpoch::new(19).unwrap(),
                &checkpoint
            ),
            Err(StoreError::MetadataCheckpointInvalid { .. })
        ));
        assert_eq!(destination.conn.total_changes(), changes);
        assert_eq!(
            destination.metadata_command_replica_state().unwrap(),
            before
        );
    }
}

#[test]
fn install_metadata_transfer_checkpoint_base_restores_multipart_listing_position() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let upload_id = crate::tests::multipart_upload_id("checkpoint-listing-position");
    insert_digest_multipart_upload(&source, &upload_id);
    source
        .conn
        .execute(
            "UPDATE multipart_uploads \
             SET listing_cluster_epoch = ?1, listing_log_index = ?2 \
             WHERE upload_id = ?3",
            params![17_i64, 29_i64, upload_id.as_str()],
        )
        .unwrap();
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    destination
        .install_metadata_transfer_checkpoint_base(2, ClusterEpoch::new(19).unwrap(), &checkpoint)
        .unwrap();

    assert_eq!(
        destination
            .conn
            .query_row(
                "SELECT listing_cluster_epoch, listing_log_index \
                 FROM multipart_uploads WHERE upload_id = ?1",
                params![upload_id.as_str()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .unwrap(),
        (17, 29)
    );
}

#[test]
fn checkpoint_based_transfer_replays_streamed_direct_put_commit() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-stream-commit");
    let key = trusted_object_key("object");
    let session_id = SessionId::try_from("bd".repeat(16)).unwrap();
    insert_direct_put_terminal_staging(&source, &bucket, &key, &session_id);
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let destination_epoch = ClusterEpoch::new(19).unwrap();
    destination
        .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
        .unwrap();
    let source_command = direct_put_terminal_cleanup_command(&bucket, &key, &session_id);
    let rebased = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            destination_epoch,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        source_command.payload().clone(),
    );

    destination
        .apply_metadata_command_and_record(2, &rebased)
        .unwrap();
    assert!(matches!(
        destination
            .get_object_version(&bucket, &key, VersionId::Null)
            .unwrap(),
        StoredObject::Live(_)
    ));
    assert!(matches!(
        destination.get_stream_upload(&session_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
}

#[test]
fn install_metadata_transfer_checkpoint_base_defers_foreign_keys_until_full_restore() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-install-fk");
    create_probe_bucket_direct(&source, &bucket);
    put_probe_lifecycle_direct(&source, &bucket);
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    let subresource_block = checkpoint
        .table_blocks
        .iter()
        .find(|table| table.table_name == "bucket_subresources")
        .unwrap();
    let buckets_block = checkpoint
        .table_blocks
        .iter()
        .find(|table| table.table_name == "buckets")
        .unwrap();
    assert_eq!(subresource_block.row_count, 1);
    assert_eq!(buckets_block.row_count, 1);

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let destination_epoch = ClusterEpoch::new(29).unwrap();
    destination
        .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
        .unwrap();

    assert_eq!(destination.head_bucket_raw(&bucket).unwrap().name, bucket);
    let lifecycle = PgMetadataStore::get_bucket_subresource(
        &destination,
        &bucket,
        BucketSubresourceKind::Lifecycle,
    )
    .unwrap()
    .expect("lifecycle subresource should restore after parent bucket");
    assert_eq!(lifecycle.body, "<LifecycleConfiguration/>");
}

#[test]
fn install_metadata_transfer_checkpoint_base_rejects_tampered_checkpoint_without_mutation() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-install-tamper");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    source
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let mut checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    let bucket_block = checkpoint
        .table_blocks
        .iter_mut()
        .find(|table| table.table_name == "buckets")
        .unwrap();
    match &mut bucket_block.rows[0].values[0] {
        MetadataCheckpointValue::Text(value) => value.extend_from_slice(b"-tampered"),
        value => panic!("expected bucket name text value, got {value:?}"),
    }

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let before = destination.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(23).unwrap();
    let err = destination
        .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCheckpointInvalid {
            pg_id: 1,
            cluster_epoch,
            ..
        } if cluster_epoch == destination_epoch
    ));
    assert_eq!(
        destination.metadata_command_replica_state().unwrap(),
        before
    );
    assert!(
        destination
            .metadata_command_replica_state_can_initialize()
            .unwrap(),
        "failed checkpoint install must leave destination empty"
    );
}

#[test]
fn metadata_command_replica_state_rejects_unsupported_carrier_encodings() {
    for (column, carrier, versions) in [
        (
            "applied_log_hash_encoding_version",
            "log-hash",
            &[0_u8, 2_u8][..],
        ),
        (
            "state_digest_encoding_version",
            "state-digest",
            &[
                6_u8, 7_u8, 8_u8, 9_u8, 10_u8, 11_u8, 12_u8, 13_u8, 14_u8, 15_u8, 16_u8, 18_u8,
            ][..],
        ),
    ] {
        for &version in versions {
            let tmp = test_util::tempdir();
            let store = PgStore::open(tmp.path(), 1).unwrap();
            store
                .conn
                .execute_batch("PRAGMA ignore_check_constraints = ON")
                .unwrap();
            store
                .conn
                .execute(
                    &format!(
                        "UPDATE metadata_command_replica_state SET {column} = ?1 WHERE singleton = 0"
                    ),
                    params![version],
                )
                .unwrap();
            store
                .conn
                .execute_batch("PRAGMA ignore_check_constraints = OFF")
                .unwrap();
            let err = store.metadata_command_replica_state().unwrap_err();
            assert!(matches!(
                err,
                StoreError::MetadataCommandReplicaStateEncodingVersion {
                    pg_id: 1,
                    carrier: actual_carrier,
                    actual,
                } if actual_carrier == carrier && actual == u64::from(version)
            ));
        }
    }
}

#[test]
fn install_metadata_transfer_checkpoint_base_rejects_resealed_noncanonical_bucket_tags() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-install-invalid-tags");
    create_probe_bucket_direct(&source, &bucket);
    put_probe_bucket_tags_direct(&source, &bucket);
    source.refresh_metadata_command_state_digest().unwrap();
    let base = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let unframed =
        "<Tagging><TagSet><Tag><Key>key</Key><Value>value</Value></Tag></TagSet></Tagging>";
    for body in std::iter::once(unframed.to_owned()).chain(crate::types::noncurrent_tag_frames()) {
        let mut checkpoint = base.clone();
        let tag_row = checkpoint
            .table_blocks
            .iter_mut()
            .find(|block| block.table_name == "bucket_subresources")
            .and_then(|block| {
                block.rows.iter_mut().find(|row| {
                    matches!(
                        row.values.get(1),
                        Some(MetadataCheckpointValue::Integer(kind))
                            if *kind == BucketSubresourceKind::Tagging as u8 as i64
                    )
                })
            })
            .expect("checkpoint must contain the bucket-tag row");
        tag_row.values[2] = MetadataCheckpointValue::Text(body.into_bytes());
        PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);
        assert_eq!(
            checkpoint.verify(),
            Err(MetadataCommandCheckpointValidationError::InvalidBucketTagRow { row_index: 0 })
        );

        let destination_tmp = test_util::tempdir();
        let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
        let before = destination.metadata_command_replica_state().unwrap();
        let destination_epoch = ClusterEpoch::new(31).unwrap();
        let err = destination
            .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
            .unwrap_err();
        assert!(matches!(
            err,
            StoreError::MetadataCheckpointInvalid {
                pg_id: 1,
                cluster_epoch,
                reason,
                ..
            } if cluster_epoch == destination_epoch
                && reason == "InvalidBucketTagRow { row_index: 0 }"
        ));
        assert_eq!(
            destination.metadata_command_replica_state().unwrap(),
            before
        );
        assert!(
            destination
                .metadata_command_replica_state_can_initialize()
                .unwrap(),
            "rejected checkpoint must leave the destination empty"
        );
    }
}

#[test]
fn install_metadata_transfer_checkpoint_base_rejects_resealed_bucket_tag_aux() {
    for tombstone in [false, true] {
        let source_tmp = test_util::tempdir();
        let source = PgStore::open(source_tmp.path(), 1).unwrap();
        let bucket = trusted_bucket_name(if tombstone {
            "metadata-checkpoint-install-tag-tombstone-aux"
        } else {
            "metadata-checkpoint-install-live-tag-aux"
        });
        create_probe_bucket_direct(&source, &bucket);
        put_probe_bucket_tags_direct(&source, &bucket);
        if tombstone {
            PgMetadataStore::delete_bucket_subresource(
                &source,
                &bucket,
                BucketSubresourceKind::Tagging,
            )
            .unwrap();
        }
        source.refresh_metadata_command_state_digest().unwrap();
        let mut checkpoint = source
            .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
            .unwrap();

        let tag_row = checkpoint
            .table_blocks
            .iter_mut()
            .find(|block| block.table_name == "bucket_subresources")
            .and_then(|block| {
                block.rows.iter_mut().find(|row| {
                    matches!(
                        row.values.get(1),
                        Some(MetadataCheckpointValue::Integer(kind))
                            if *kind == BucketSubresourceKind::Tagging as u8 as i64
                    )
                })
            })
            .expect("checkpoint must contain the bucket-tag row");
        assert_eq!(
            matches!(tag_row.values.get(2), Some(MetadataCheckpointValue::Null)),
            tombstone,
            "checkpoint row must represent the intended live/tombstone case"
        );
        tag_row.values[4] = MetadataCheckpointValue::Integer(0);
        PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);
        assert_eq!(
            checkpoint.verify(),
            Err(MetadataCommandCheckpointValidationError::InvalidBucketTagRow { row_index: 0 })
        );

        let destination_tmp = test_util::tempdir();
        let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
        let before = destination.metadata_command_replica_state().unwrap();
        let destination_epoch = ClusterEpoch::new(if tombstone { 33 } else { 32 }).unwrap();
        let err = destination
            .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
            .unwrap_err();
        assert!(matches!(
            err,
            StoreError::MetadataCheckpointInvalid {
                pg_id: 1,
                cluster_epoch,
                reason,
                ..
            } if cluster_epoch == destination_epoch
                && reason == "InvalidBucketTagRow { row_index: 0 }"
        ));
        assert_eq!(
            destination.metadata_command_replica_state().unwrap(),
            before
        );
        assert!(
            destination
                .metadata_command_replica_state_can_initialize()
                .unwrap(),
            "rejected checkpoint must leave the destination empty"
        );
    }
}

#[test]
fn install_metadata_transfer_checkpoint_base_rejects_resealed_noncanonical_acl_grants() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-install-invalid-acl");
    create_probe_bucket_direct(&source, &bucket);
    source.refresh_metadata_command_state_digest().unwrap();
    let mut checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let bucket_block = checkpoint
        .table_blocks
        .iter_mut()
        .find(|block| block.table_name == "buckets")
        .expect("checkpoint must contain the buckets table");
    let acl_column = bucket_block
        .columns
        .iter()
        .position(|column| column == "acl_grants")
        .expect("buckets checkpoint table must contain ACL grants");
    bucket_block.rows[0].values[acl_column] =
        MetadataCheckpointValue::Text(b"group:all_users:READ".to_vec());
    PgStore::test_reseal_metadata_command_checkpoint(&mut checkpoint);
    assert_eq!(
        checkpoint.verify(),
        Err(
            MetadataCommandCheckpointValidationError::InvalidAclGrantsRow {
                table_name: "buckets".to_string(),
                row_index: 0,
            }
        )
    );

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let before = destination.metadata_command_replica_state().unwrap();
    let destination_epoch = ClusterEpoch::new(34).unwrap();
    let err = destination
        .install_metadata_transfer_checkpoint_base(2, destination_epoch, &checkpoint)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCheckpointInvalid {
            pg_id: 1,
            cluster_epoch,
            reason,
            ..
        } if cluster_epoch == destination_epoch
            && reason == "InvalidAclGrantsRow { table_name: \"buckets\", row_index: 0 }"
    ));
    assert_eq!(
        destination.metadata_command_replica_state().unwrap(),
        before
    );
    assert!(
        destination
            .metadata_command_replica_state_can_initialize()
            .unwrap(),
        "rejected checkpoint must leave the destination empty"
    );
}

#[test]
fn install_metadata_transfer_checkpoint_base_rejects_current_epoch_dirty_zero_log_destination() {
    let source_tmp = test_util::tempdir();
    let source = PgStore::open(source_tmp.path(), 1).unwrap();
    let source_bucket = trusted_bucket_name("metadata-checkpoint-install-source-current-dirty");
    create_probe_bucket_direct(&source, &source_bucket);
    source.refresh_metadata_command_state_digest().unwrap();
    let checkpoint = source
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let destination_tmp = test_util::tempdir();
    let destination = PgStore::open(destination_tmp.path(), 1).unwrap();
    let dirty_bucket = trusted_bucket_name("metadata-checkpoint-install-dirty-current");
    destination.metadata_command_replica_state().unwrap();
    create_probe_bucket_direct(&destination, &dirty_bucket);
    destination.refresh_metadata_command_state_digest().unwrap();
    let before = destination.metadata_command_replica_state().unwrap();
    assert_eq!(before.cluster_epoch, ClusterEpoch::INITIAL);
    assert_eq!(before.applied_log_index, 0);
    assert_eq!(before.applied_log_hash, 0);
    assert!(!destination
        .metadata_command_replica_state_can_initialize()
        .unwrap());

    let err = destination
        .install_metadata_transfer_checkpoint_base(2, ClusterEpoch::INITIAL, &checkpoint)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandReplicaStateMissing { pg_id: 1 }
    ));
    assert_eq!(
        destination.metadata_command_replica_state().unwrap(),
        before
    );
    assert_eq!(
        destination.head_bucket_raw(&dirty_bucket).unwrap().name,
        dirty_bucket
    );
    assert!(destination.head_bucket_raw(&source_bucket).is_err());
}

#[test]
fn metadata_command_checkpoint_rejects_pending_command() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-checkpoint-pending");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();

    let err = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandContention {
            context: "export metadata command checkpoint with pending command"
        }
    ));
}

#[test]
fn metadata_command_checkpoint_rejects_stale_epoch() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let stale_epoch = ClusterEpoch::new(17).unwrap();

    let err = store
        .metadata_command_checkpoint(0, stale_epoch)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::StaleMetadataCommand {
            pg_id: 1,
            command_epoch: ClusterEpoch::INITIAL,
            current_epoch,
            ..
        } if current_epoch == stale_epoch
    ));
}

#[test]
fn metadata_command_checkpoint_rejects_abandoned_tail_without_recovery_side_effects() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("checkpoint-abandoned-tail"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.abandoned_log_checksum_crc64() as i64,
                command.abandoned_log_bytes(),
            ],
        )
        .unwrap();

    let before = store.metadata_command_replica_state().unwrap();
    let err = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandLogConflict {
            pg_id: 1,
            cluster_epoch: ClusterEpoch::INITIAL,
            log_index: 1,
            ..
        }
    ));
    assert_eq!(
        store.metadata_command_replica_state().unwrap(),
        before,
        "checkpoint export must not advance abandoned tails"
    );
    let (previous_log_hash, log_hash): (Option<i64>, Option<i64>) = store
        .conn
        .query_row(
            "SELECT previous_log_hash, log_hash \
             FROM metadata_command_log \
             WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
            params![ClusterEpoch::INITIAL.get() as i64, 1_i64, 1_i64],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(previous_log_hash, None);
    assert_eq!(log_hash, None);
}

#[test]
fn adopt_metadata_transfer_state_rejects_pending_command() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("adopt-transfer-pending");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    let source_state = store.metadata_command_replica_state().unwrap();
    let pending_bucket = trusted_bucket_name("adopt-transfer-pending-next");
    let pending = create_bucket_probe_command(1, 2, pending_bucket.clone(), 2);
    store
        .try_insert_pending_metadata_command_slot(0, &pending, Some(&pending_bucket))
        .unwrap();

    let destination_epoch = ClusterEpoch::new(9).unwrap();
    let rebased = metadata_transfer_commands(
        rebase_probe_commands(
            destination_epoch,
            PgId::new(1),
            std::slice::from_ref(&command),
        ),
        &[source_state.state_digest.value()],
    );
    let err = store
        .adopt_metadata_transfer_state_from_rebased_commands(
            0,
            destination_epoch,
            &rebased,
            source_state.state_digest,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandContention {
            context: "adopt metadata transfer state with pending command"
        }
    ));
    assert_eq!(
        store
            .metadata_command_replica_state()
            .unwrap()
            .cluster_epoch,
        ClusterEpoch::INITIAL
    );
}

#[test]
fn retained_metadata_command_log_entries_preserves_abandoned_tombstones() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("retained-entry-abandoned");
    let command = create_bucket_probe_command(1, 1, bucket, 1);

    store
        .record_metadata_command_abandoned(0, &command)
        .unwrap();

    let entries = store
        .retained_metadata_command_log_entries(
            0,
            ClusterEpoch::INITIAL,
            MetadataCommandLogIndex::new(1).unwrap(),
            MetadataCommandLogIndex::new(1).unwrap(),
        )
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].log_index, 1);
    assert_eq!(entries[0].previous_log_hash, 0);
    match entries[0].kind {
        MetadataCommandLogRangeEntryKind::Abandoned {
            original_command_checksum,
        } => {
            assert_eq!(original_command_checksum, command.checksum_crc64());
        }
        ref other => panic!("expected abandoned command entry, got {other:?}"),
    }
}

#[test]
fn metadata_command_log_contiguous_insert_uses_prefix_fast_path() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command = create_bucket_probe_command(1, 1, trusted_bucket_name("fast-path"), 1);
    let before = store
        .metadata_command_log_prefix_fast_path_hits
        .load(Ordering::Relaxed);

    let state = store.record_metadata_command_applied(0, &command).unwrap();

    assert!(
        store
            .metadata_command_log_prefix_fast_path_hits
            .load(Ordering::Relaxed)
            > before,
        "contiguous insert without a durable tail should take the prefix fast path"
    );
    let expected_log_hash = metadata_command_log_hash(
        ClusterEpoch::INITIAL,
        PgId::new(1),
        MetadataCommandLogIndex::new(1).unwrap(),
        0,
        command.checksum_crc64(),
    );
    assert_eq!(state.applied_log_index, 1);
    assert_eq!(state.applied_log_hash, expected_log_hash);

    let (previous_log_hash, log_hash): (Option<i64>, Option<i64>) = store
        .conn
        .query_row(
            "SELECT previous_log_hash, log_hash \
             FROM metadata_command_log WHERE log_index = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(previous_log_hash, Some(0));
    assert_eq!(log_hash, Some(expected_log_hash.value() as i64));
}

#[test]
fn pending_metadata_command_slot_is_pg_scoped_and_persistent() {
    let tmp = test_util::tempdir();
    let first_bucket = trusted_bucket_name("pending-slot-one");
    let second_bucket = trusted_bucket_name("pending-slot-two");
    let first_command = create_bucket_probe_command(1, 1, first_bucket.clone(), 1);
    let second_command = create_bucket_probe_command(1, 2, second_bucket.clone(), 2);

    {
        let store = PgStore::open(tmp.path(), 1).unwrap();
        assert_eq!(
            store
                .pending_metadata_command_inspection(0, ClusterEpoch::INITIAL)
                .unwrap(),
            PendingMetadataCommandInspection::Absent
        );
        store
            .try_insert_pending_metadata_command_slot(0, &first_command, Some(&first_bucket))
            .unwrap();
        assert_eq!(
            store
                .pending_metadata_command_inspection(0, ClusterEpoch::INITIAL)
                .unwrap(),
            PendingMetadataCommandInspection::Present {
                command: Box::new(first_command.clone()),
                publication_started: false,
            }
        );
        assert!(!store
            .pending_metadata_command_publication_started(0, &first_command)
            .unwrap());
        store
            .mark_pending_metadata_command_publication_started(0, &first_command)
            .unwrap();
        store
            .mark_pending_metadata_command_publication_started(0, &first_command)
            .unwrap();
        store
            .try_insert_pending_metadata_command_slot(0, &first_command, Some(&first_bucket))
            .unwrap();

        let err = store
            .try_insert_pending_metadata_command_slot(0, &second_command, Some(&second_bucket))
            .unwrap_err();
        assert!(matches!(
            err,
            StoreError::MetadataCommandPendingConflict {
                pg_id: 1,
                existing_log_index: 1,
                candidate_log_index: 2,
                ..
            }
        ));
    }

    let store = PgStore::open(tmp.path(), 1).unwrap();
    assert_eq!(
        store
            .pending_metadata_command_inspection(0, ClusterEpoch::INITIAL)
            .unwrap(),
        PendingMetadataCommandInspection::Present {
            command: Box::new(first_command.clone()),
            publication_started: true,
        }
    );
    let slot = store
        .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
        .unwrap()
        .expect("pending slot should persist across reopen");
    assert_eq!(slot.id, first_command.id());
    assert_eq!(slot.command_checksum, first_command.checksum_crc64());
    assert_eq!(slot.command_bytes, first_command.command_bytes());
    assert!(slot.publication_started);
    assert_eq!(slot.scope_bucket.as_ref(), Some(&first_bucket));
    assert!(store
        .pending_metadata_command_publication_started(0, &first_command)
        .unwrap());
    let reissued_first_command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        first_command.payload().clone(),
    );
    assert!(
        !store
            .replace_pending_metadata_command_slot_for_reissue(
                0,
                &first_command,
                &reissued_first_command,
                Some(&first_bucket),
            )
            .unwrap(),
        "publication-started commands must not be replaced"
    );
    let err = store
        .remove_pending_metadata_command_slot(0, &first_command)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandTerminalEntryPending { .. }),
        "slot removal before a terminal log row must fail, got {err:?}"
    );
    store
        .record_metadata_command_abandoned(0, &first_command)
        .unwrap();

    assert!(
        !store
            .remove_pending_metadata_command_slot(0, &second_command)
            .unwrap(),
        "non-matching command must not clear the durable slot"
    );
    assert!(
        store
            .remove_pending_metadata_command_slot(0, &first_command)
            .unwrap(),
        "matching command should clear the durable slot"
    );
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_none(),
        "slot should be empty after exact removal"
    );
}

#[test]
fn pending_metadata_command_reissue_rejects_existing_unscoped_slot() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("pending-slot-unscoped");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    let replacement = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        command.payload().clone(),
    );
    let store = PgStore::open(tmp.path(), 1).unwrap();
    store
        .try_insert_pending_metadata_command_slot(0, &command, None)
        .unwrap();

    let error = store
        .replace_pending_metadata_command_slot_for_reissue(0, &command, &replacement, Some(&bucket))
        .unwrap_err();
    assert!(matches!(
        error,
        crate::pg_store::PendingMetadataCommandSlotReplaceError::Definitive(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "replace pending metadata command existing bucket scope"
            }
        )
    ));
    let slot = store
        .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
        .unwrap()
        .unwrap();
    assert_eq!(slot.command_bytes, command.command_bytes());
    assert!(slot.scope_bucket.is_none());
}

#[test]
fn pending_slot_removal_rejects_divergent_terminal_row() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let pending_bucket = trusted_bucket_name("pending-slot-original");
    let divergent_bucket = trusted_bucket_name("pending-slot-divergent");
    let pending = create_bucket_probe_command(1, 1, pending_bucket.clone(), 1);
    let divergent = create_bucket_probe_command(1, 1, divergent_bucket, 2);

    store
        .try_insert_pending_metadata_command_slot(0, &pending, Some(&pending_bucket))
        .unwrap();
    store
        .record_metadata_command_abandoned(0, &divergent)
        .unwrap();

    let error = store
        .remove_pending_metadata_command_slot(0, &pending)
        .unwrap_err();
    assert!(matches!(
        error,
        StoreError::MetadataCommandLogConflict {
            node_id: 0,
            pg_id: 1,
            cluster_epoch: ClusterEpoch::INITIAL,
            log_index: 1,
        }
    ));
    assert!(store
        .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
        .unwrap()
        .is_some());
}

#[test]
fn pending_metadata_command_slot_rejects_terminal_log_index() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("pending-slot-terminal");
    let first_command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    let stale_command = create_bucket_probe_command(1, 1, bucket.clone(), 2);
    let next_command = create_bucket_probe_command(1, 2, bucket.clone(), 3);

    let store = PgStore::open(tmp.path(), 1).unwrap();
    store
        .apply_metadata_command_and_record(0, &first_command)
        .unwrap();

    let err = store
        .try_insert_pending_metadata_command_slot(0, &stale_command, Some(&bucket))
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandLogConflict {
            pg_id: 1,
            log_index: 1,
            ..
        }
    ));
    store
        .try_insert_pending_metadata_command_slot(0, &next_command, Some(&bucket))
        .unwrap();
}

#[test]
fn pending_metadata_command_slot_rejects_huge_repeated_count_before_allocation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("pending-slot-huge-count");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("52".repeat(16)).unwrap();
    let proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "pending-slot-proof".to_string(),
        owner_token: "pending-slot-owner".to_string(),
        cluster_epoch: ClusterEpoch::INITIAL,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: "direct-put-commit".to_string(),
        created_at: 1,
        lease_deadline: 2,
        target_context: Some(key.as_str().to_string()),
    };
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 0,
                etag: ObjectEtag::single_part(0),
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: Some(SerializedMetadataBlob::default()),
                system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                object_lock: ObjectLockState::default(),
                encryption: committed_metadata_test_encryption(
                    &metadata_only_test_encryption(),
                    &bucket,
                    &key,
                    GenerationId::MIN,
                ),
            },
            segments: Vec::new(),
            generation_reservation_id: reservation_id.clone(),
            write_sequence: 1,
            last_modified_millis: 2,
            stale_payload: None,
            bucket_write_reservation: proof,
        })),
    );
    let mut malformed_bytes = command.command_bytes();
    let reservation_id_bytes = reservation_id.as_str().as_bytes();
    let mut empty_segments_then_reservation = Vec::new();
    empty_segments_then_reservation.extend_from_slice(&0_u32.to_le_bytes());
    empty_segments_then_reservation
        .extend_from_slice(&(reservation_id_bytes.len() as u32).to_le_bytes());
    empty_segments_then_reservation.extend_from_slice(reservation_id_bytes);
    let segments_count_offset = malformed_bytes
        .windows(empty_segments_then_reservation.len())
        .position(|window| window == empty_segments_then_reservation)
        .expect("direct PUT command should encode empty segments before reservation id");
    malformed_bytes[segments_count_offset..segments_count_offset + 4]
        .copy_from_slice(&u32::MAX.to_le_bytes());
    let malformed_checksum = checksum::crc64::checksum(&malformed_bytes);

    store
        .conn
        .execute(
            "INSERT INTO metadata_command_pending_slot \
             (singleton, cluster_epoch, pg_id, log_index, command_checksum, command_bytes, \
              placed_segment_reference_count, scope_bucket) \
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 0, ?6)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                malformed_checksum as i64,
                malformed_bytes,
                bucket.as_str(),
            ],
        )
        .unwrap();

    let err = store
        .pending_metadata_command_envelope(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandLogConflict { .. }),
        "malformed repeated count must fail closed as command conflict, got {err:?}"
    );
}

#[test]
fn pending_metadata_command_slot_rejects_proofless_create_multipart_upload() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("pending-slot-proofless-mpu");
    let key = trusted_object_key("object");
    let upload_id = UploadId::try_from(format!("{}{}", "upload", ".".repeat(122))).unwrap();
    let proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "proofless-mpu-reservation".to_string(),
        owner_token: "owner-token".to_string(),
        cluster_epoch: ClusterEpoch::INITIAL,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: "create-multipart-upload".to_string(),
        created_at: 2,
        lease_deadline: 3,
        target_context: Some(key.as_str().to_string()),
    };
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CreateMultipartUpload(Box::new(
            CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                CreateMultipartUploadReq {
                    upload_id,
                    bucket: bucket.clone(),
                    key: key.clone(),
                    tags: None,
                    metadata_blob: SerializedMetadataBlob::default(),
                    system_metadata_blob: SerializedSystemMetadataBlob::default(),
                    initiator: OwnerIdentity::from_principal("initiator"),
                    owner: OwnerIdentity::from_principal("owner"),
                    acl_grants: AclGrants::default(),
                    public_read: false,
                    object_lock: ObjectLockState::default(),
                    checksum: None,
                    encryption: metadata_only_test_encryption(),
                },
                GenerationId::MIN,
                None,
                3,
                proof,
            ),
        )),
    );
    let mut proofless_bytes = command.command_bytes();
    let reservation_id_bytes = b"proofless-mpu-reservation";
    let reservation_id_offset = proofless_bytes
        .windows(reservation_id_bytes.len())
        .position(|window| window == reservation_id_bytes)
        .expect("proof reservation id should be encoded");
    let encoded_bucket_name = {
        let mut encoded = Vec::new();
        encoded.extend_from_slice(&(bucket.as_str().len() as u32).to_le_bytes());
        encoded.extend_from_slice(bucket.as_str().as_bytes());
        encoded
    };
    let proof_start = proofless_bytes[..reservation_id_offset]
        .windows(encoded_bucket_name.len())
        .rposition(|window| window == encoded_bucket_name)
        .expect("proof bucket name should be encoded before reservation id");
    proofless_bytes.truncate(proof_start);
    let proofless_checksum = checksum::crc64::checksum(&proofless_bytes);

    store
        .conn
        .execute(
            "INSERT INTO metadata_command_pending_slot \
             (singleton, cluster_epoch, pg_id, log_index, command_checksum, command_bytes, \
              placed_segment_reference_count, scope_bucket) \
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 0, ?6)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                proofless_checksum as i64,
                proofless_bytes,
                bucket.as_str(),
            ],
        )
        .unwrap();

    let err = store
        .pending_metadata_command_envelope(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandLogConflict { .. }),
        "proofless MPU-create command must fail closed as command conflict, got {err:?}"
    );
}

#[test]
fn pending_metadata_command_slot_validation_rejects_log_gap() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("pending-slot-gap");
    let command = create_bucket_probe_command(1, 2, bucket.clone(), 2);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandLogConflict { .. }),
        "pending slot ahead of applied prefix must fail validation, got {err:?}"
    );
}

#[test]
fn terminal_pending_metadata_command_slot_is_cleaned_on_validation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("terminal-pending-slot");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();
    store.record_metadata_command_applied(0, &command).unwrap();

    let state = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(state.applied_log_index, 1);
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_none(),
        "validation should clean a pending slot whose terminal record is already durable"
    );
}

#[test]
fn pg_store_recover_preserves_terminal_pending_metadata_command_slot() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("recover-terminal-pending-slot");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();
    store.record_metadata_command_applied(0, &command).unwrap();

    let state = store
        .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
            0,
        )))
        .unwrap();
    assert_eq!(state.applied_log_index, 1);
    let slot = store
        .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
        .unwrap()
        .expect("local recovery must preserve terminal pending slot until acting-set evidence");
    assert_eq!(slot.id, command.id());
    assert_eq!(slot.command_checksum, command.checksum_crc64());
}

#[test]
fn pending_slot_finalization_rejects_mismatched_scope_bucket() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("pending-slot-scope");
    let wrong_scope = trusted_bucket_name("pending-slot-wrong-scope");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store.record_metadata_command_applied(0, &command).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_pending_slot \
             (singleton, cluster_epoch, pg_id, log_index, command_checksum, command_bytes, \
              placed_segment_reference_count, scope_bucket) \
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 0, ?6)",
            params![
                command.id().cluster_epoch().get() as i64,
                command.id().pg_id().get() as i64,
                command.id().log_index().get() as i64,
                command.checksum_crc64() as i64,
                command.command_bytes(),
                wrong_scope.as_str(),
            ],
        )
        .unwrap();

    let err = store
        .remove_pending_metadata_command_slot(0, &command)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandPendingConflict { .. }),
        "mismatched scope bucket must fail closed during finalization, got {err:?}"
    );
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_some(),
        "failed finalization must not remove the mismatched scoped slot"
    );
}

#[test]
fn abandoned_pending_slot_with_unadvanced_replica_state_recovers_on_validation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("abandoned-pending-slot");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.abandoned_log_checksum_crc64() as i64,
                command.abandoned_log_bytes(),
            ],
        )
        .unwrap();

    let before = store.metadata_command_replica_state().unwrap();
    assert_eq!(before.applied_log_index, 0);

    let recovered = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(recovered.applied_log_index, 1);
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_none(),
        "validation should advance matching abandoned row and clean the pending slot"
    );
}

#[test]
fn abandoned_pending_slot_rejects_mismatched_scope_bucket_on_validation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("abandoned-pending-slot-scope");
    let wrong_scope = trusted_bucket_name("abandoned-pending-slot-wrong-scope");
    let command = create_bucket_probe_command(1, 1, bucket, 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&wrong_scope))
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.abandoned_log_checksum_crc64() as i64,
                command.abandoned_log_bytes(),
            ],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandLogConflict { .. }),
        "mismatched scope bucket must fail closed before abandoned cleanup, got {err:?}"
    );
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 0);
    assert!(
        store
            .pending_metadata_command_slot(0, ClusterEpoch::INITIAL)
            .unwrap()
            .is_some(),
        "failed abandoned cleanup must not remove the mismatched scoped slot"
    );
}

#[test]
fn abandoned_log_tail_without_pending_slot_recovers_on_validation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("abandoned-tail-without-slot"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.abandoned_log_checksum_crc64() as i64,
                command.abandoned_log_bytes(),
            ],
        )
        .unwrap();

    let before = store.metadata_command_replica_state().unwrap();
    assert_eq!(before.applied_log_index, 0);
    let recovered = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
    let expected_log_hash = metadata_command_log_hash(
        ClusterEpoch::INITIAL,
        PgId::new(1),
        MetadataCommandLogIndex::new(1).unwrap(),
        0,
        command.abandoned_log_checksum_crc64(),
    );
    assert_eq!(recovered.applied_log_index, 1);
    assert_eq!(recovered.applied_log_hash, expected_log_hash);
}

#[test]
fn recovery_rejects_resealed_unsupported_abandoned_command_versions_before_mutation() {
    for version in [0_u16, 2] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let command = create_bucket_probe_command(
            1,
            1,
            trusted_bucket_name(format!("unsupported-abandoned-v{version}")),
            1,
        );
        let mut command_bytes = command.abandoned_log_bytes();
        let version_offset = 4 + b"argmin-metadata-command-abandoned".len();
        command_bytes[version_offset..version_offset + 2].copy_from_slice(&version.to_le_bytes());
        let command_checksum = checksum::crc64::checksum(&command_bytes);
        store
            .conn
            .execute(
                "INSERT INTO metadata_command_log \
                 (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
                params![
                    ClusterEpoch::INITIAL.get() as i64,
                    1_i64,
                    1_i64,
                    command_checksum as i64,
                    command_bytes,
                ],
            )
            .unwrap();

        let replica_state_before = store.metadata_command_replica_state().unwrap();
        let state_digest_before = store.metadata_state_digest().unwrap();
        let log_row_before = store
            .conn
            .query_row(
                "SELECT command_checksum, command_bytes, previous_log_hash, log_hash \
                 FROM metadata_command_log WHERE cluster_epoch = 1 AND pg_id = 1 AND log_index = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                    ))
                },
            )
            .unwrap();

        let error = store
            .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
                0,
            )))
            .unwrap_err();
        assert!(
            matches!(error, StoreError::MetadataCommandLogConflict { .. }),
            "resealed abandoned command v{version} must fail as a format conflict, got {error:?}"
        );
        assert_eq!(
            store.metadata_command_replica_state().unwrap(),
            replica_state_before,
            "unsupported abandoned command v{version} must not advance replica state"
        );
        assert_eq!(
            store.metadata_state_digest().unwrap(),
            state_digest_before,
            "unsupported abandoned command v{version} must not mutate materialized state"
        );
        let log_row_after = store
            .conn
            .query_row(
                "SELECT command_checksum, command_bytes, previous_log_hash, log_hash \
                 FROM metadata_command_log WHERE cluster_epoch = 1 AND pg_id = 1 AND log_index = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            log_row_after, log_row_before,
            "unsupported abandoned command v{version} must not publish recovery hashes"
        );
    }
}

#[test]
fn recovery_rejects_resealed_unsupported_pending_command_versions_before_mutation() {
    for version in [7_u16, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 22] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let command = create_bucket_probe_command(
            1,
            1,
            trusted_bucket_name(format!("unsupported-pending-v{version}")),
            1,
        );
        let command_bytes = command.command_bytes_with_encoding_version_for_test(version);
        let command_checksum = checksum::crc64::checksum(&command_bytes);
        store
            .test_insert_raw_pending_metadata_command_slot(
                command.id(),
                command_checksum,
                &command_bytes,
                Some(command.bucket_name()),
            )
            .unwrap();

        let replica_state_before = store.metadata_command_replica_state().unwrap();
        let state_digest_before = store.metadata_state_digest().unwrap();
        let pending_row_before = store
            .conn
            .query_row(
                "SELECT cluster_epoch, pg_id, log_index, command_checksum, command_bytes, \
                        publication_started, placed_segment_reference_count, scope_bucket \
                 FROM metadata_command_pending_slot WHERE singleton = 0",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Vec<u8>>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, Option<String>>(7)?,
                    ))
                },
            )
            .unwrap();

        let error = store
            .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
                0,
            )))
            .unwrap_err();
        assert!(
            matches!(error, StoreError::MetadataCommandLogConflict { .. }),
            "resealed pending command v{version} must fail as a format conflict, got {error:?}"
        );
        assert_eq!(
            store.metadata_command_replica_state().unwrap(),
            replica_state_before,
            "unsupported pending command v{version} must not advance replica state"
        );
        assert_eq!(
            store.metadata_state_digest().unwrap(),
            state_digest_before,
            "unsupported pending command v{version} must not mutate materialized state"
        );
        let pending_row_after = store
            .conn
            .query_row(
                "SELECT cluster_epoch, pg_id, log_index, command_checksum, command_bytes, \
                        publication_started, placed_segment_reference_count, scope_bucket \
                 FROM metadata_command_pending_slot WHERE singleton = 0",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Vec<u8>>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, Option<String>>(7)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            pending_row_after, pending_row_before,
            "unsupported pending command v{version} must leave the durable slot unchanged"
        );
    }
}

#[test]
fn recovery_rejects_resealed_unsupported_applied_command_versions_before_mutation() {
    for version in [7_u16, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 22] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let command = create_bucket_probe_command(
            1,
            1,
            trusted_bucket_name(format!("unsupported-applied-v{version}")),
            1,
        );
        store
            .apply_metadata_command_and_record(0, &command)
            .unwrap();

        let command_bytes = command.command_bytes_with_encoding_version_for_test(version);
        let command_checksum = checksum::crc64::checksum(&command_bytes);
        let log_hash = metadata_command_log_hash(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            command.id().log_index(),
            0,
            command_checksum,
        );
        store
            .conn
            .execute(
                "UPDATE metadata_command_log \
                 SET command_checksum = ?1, command_bytes = ?2, log_hash = ?3 \
                 WHERE cluster_epoch = 1 AND pg_id = 1 AND log_index = 1",
                params![
                    command_checksum as i64,
                    command_bytes,
                    log_hash.value() as i64,
                ],
            )
            .unwrap();
        store
            .test_set_metadata_command_replica_applied_log_hash(log_hash.value())
            .unwrap();

        let replica_state_before = store.metadata_command_replica_state().unwrap();
        let state_digest_before = store.metadata_state_digest().unwrap();
        let log_row_before = store
            .conn
            .query_row(
                "SELECT command_checksum, command_bytes, abandoned, previous_log_hash, log_hash \
                 FROM metadata_command_log WHERE cluster_epoch = 1 AND pg_id = 1 AND log_index = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .unwrap();

        let error = store
            .recover(super::super::PgStoreRecoveryContext::for_node(NodeId::new(
                0,
            )))
            .unwrap_err();
        assert!(
            matches!(error, StoreError::MetadataCommandLogConflict { .. }),
            "resealed applied command v{version} must fail as a format conflict, got {error:?}"
        );
        assert_eq!(
            store.metadata_command_replica_state().unwrap(),
            replica_state_before,
            "unsupported applied command v{version} must not advance replica state"
        );
        assert_eq!(
            store.metadata_state_digest().unwrap(),
            state_digest_before,
            "unsupported applied command v{version} must not mutate materialized state"
        );
        let log_row_after = store
            .conn
            .query_row(
                "SELECT command_checksum, command_bytes, abandoned, previous_log_hash, log_hash \
                 FROM metadata_command_log WHERE cluster_epoch = 1 AND pg_id = 1 AND log_index = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            log_row_after, log_row_before,
            "unsupported applied command v{version} must leave the durable log unchanged"
        );
    }
}

#[test]
fn abandoned_log_tail_preserves_digest_and_rejects_materialized_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("abandoned-tail-materialized-mutation");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    create_probe_bucket_direct(&store, &bucket);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.abandoned_log_checksum_crc64() as i64,
                command.abandoned_log_bytes(),
            ],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 1);
    assert_ne!(state.state_digest, store.metadata_state_digest().unwrap());
}

#[test]
fn abandoned_pending_slot_preserves_digest_and_rejects_materialized_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("abandoned-pending-materialized-mutation");
    let command = create_bucket_probe_command(1, 1, bucket.clone(), 1);
    store
        .try_insert_pending_metadata_command_slot(0, &command, Some(&bucket))
        .unwrap();
    create_probe_bucket_direct(&store, &bucket);
    store
        .record_metadata_command_abandoned(0, &command)
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 1);
    assert_ne!(state.state_digest, store.metadata_state_digest().unwrap());
}

#[test]
fn applied_log_tail_without_advanced_state_fails_validation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("applied-tail-without-state"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command.checksum_crc64() as i64,
                command.command_bytes(),
            ],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MetadataCommandLogConflict { .. }),
        "unadvanced applied log tail must fail closed, got {err:?}"
    );
}

#[test]
fn abandoned_metadata_command_log_rows_match_original_command() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let abandoned_command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("abandoned-bucket"), 1);
    let different_command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("different-bucket"), 1);

    store
        .record_metadata_command_abandoned(0, &abandoned_command)
        .unwrap();

    assert_eq!(
        store
            .metadata_command_abandon_acceptance(0, &abandoned_command)
            .unwrap(),
        MetadataCommandAcceptance::AlreadyApplied
    );
    assert!(
        store
            .metadata_command_abandoned(0, &abandoned_command)
            .unwrap(),
        "abandoned row should match its original command"
    );
    assert!(
        !store
            .metadata_command_abandoned(0, &different_command)
            .unwrap(),
        "abandoned tombstones are tied to the original command checksum"
    );
    assert!(matches!(
        store
            .metadata_command_abandon_acceptance(0, &different_command)
            .unwrap_err(),
        StoreError::MetadataCommandLogConflict { .. }
    ));
}

#[test]
fn metadata_command_log_stats_include_retained_prefix_and_tail() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let applied_command =
        create_bucket_probe_command(1, 1, trusted_bucket_name("stats-applied"), 1);
    let abandoned_command =
        create_bucket_probe_command(1, 2, trusted_bucket_name("stats-abandoned"), 2);
    let tail_command = create_bucket_probe_command(1, 4, trusted_bucket_name("stats-tail"), 4);

    store
        .record_metadata_command_applied(0, &applied_command)
        .unwrap();
    store
        .record_metadata_command_abandoned(0, &abandoned_command)
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                4_i64,
                tail_command.checksum_crc64() as i64,
                tail_command.command_bytes(),
            ],
        )
        .unwrap();

    let stats = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(stats.cluster_epoch, ClusterEpoch::INITIAL);
    assert_eq!(stats.pg_id, PgId::new(1));
    assert_eq!(stats.min_log_index, Some(1));
    assert_eq!(stats.max_log_index, Some(4));
    assert_eq!(stats.applied_log_index, 2);
    assert_eq!(stats.retained_entries, 3);
    assert_eq!(stats.abandoned_entries, 1);
    assert_eq!(stats.pending_tail_entries, 1);
    assert_eq!(stats.missing_applied_prefix_entries, 0);
    assert_eq!(stats.compactable_before, None);
}

#[test]
fn metadata_command_log_compaction_without_checkpoint_is_noop() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("retain-first"), 1);
    let second = create_bucket_probe_command(1, 2, trusted_bucket_name("retain-second"), 2);

    store.record_metadata_command_applied(0, &first).unwrap();
    store.record_metadata_command_abandoned(0, &second).unwrap();

    let before = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(before.retained_entries, 2);

    let status = store
        .compact_metadata_command_log(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(
        status,
        MetadataCommandLogCompactionStatus::NoCheckpoint {
            retained_entries: 2
        }
    );

    let after = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(after, before);
}

#[test]
fn metadata_command_log_compaction_deletes_checkpoint_covered_prefix() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("compact-first"), 1);
    let second = create_bucket_probe_command(1, 2, trusted_bucket_name("compact-second"), 2);
    let third = create_bucket_probe_command(1, 3, trusted_bucket_name("compact-third"), 3);

    store.record_metadata_command_applied(0, &first).unwrap();
    store.record_metadata_command_applied(0, &second).unwrap();
    let checkpoint = store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(checkpoint.applied_log_index, 2);
    store.record_metadata_command_applied(0, &third).unwrap();

    let before = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(before.retained_entries, 3);
    assert_eq!(before.pending_tail_entries, 0);
    assert_eq!(before.missing_applied_prefix_entries, 0);
    assert_eq!(before.compactable_before, Some(3));

    let status = store
        .compact_metadata_command_log(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(
        status,
        MetadataCommandLogCompactionStatus::Compacted {
            deleted_entries: 2,
            compacted_before: 3,
        }
    );

    let after = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(after.min_log_index, Some(3));
    assert_eq!(after.max_log_index, Some(3));
    assert_eq!(after.retained_entries, 1);
    assert_eq!(after.pending_tail_entries, 0);
    assert_eq!(after.missing_applied_prefix_entries, 0);
    assert_eq!(after.compactable_before, Some(3));

    store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
    let next_checkpoint = store
        .metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(next_checkpoint.applied_log_index, 3);
}

#[test]
fn metadata_command_log_compaction_preserves_next_index_when_checkpoint_is_current() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("compact-current-first"), 1);
    let second =
        create_bucket_probe_command(1, 2, trusted_bucket_name("compact-current-second"), 2);

    store.record_metadata_command_applied(0, &first).unwrap();
    store.record_metadata_command_applied(0, &second).unwrap();
    store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();

    let status = store
        .compact_metadata_command_log(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(
        status,
        MetadataCommandLogCompactionStatus::Compacted {
            deleted_entries: 2,
            compacted_before: 3,
        }
    );

    let after = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(after.min_log_index, None);
    assert_eq!(after.max_log_index, None);
    assert_eq!(after.retained_entries, 0);
    assert_eq!(after.missing_applied_prefix_entries, 0);
    assert_eq!(after.compactable_before, Some(3));
    assert_eq!(
        store
            .max_metadata_command_log_index(ClusterEpoch::INITIAL)
            .unwrap(),
        2
    );

    assert!(matches!(
        store.try_insert_pending_metadata_command_slot(0, &first, Some(first.bucket_name())),
        Err(StoreError::MetadataCommandLogConflict { log_index: 1, .. })
    ));
    assert_eq!(
        store
            .applied_metadata_command_log_entry_hashes(0, &first)
            .unwrap(),
        Some((
            0,
            metadata_command_log_hash(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                first.id().log_index(),
                0,
                first.checksum_crc64(),
            )
            .value()
        ))
    );
    assert_eq!(
        store.record_metadata_command_applied(0, &first).unwrap(),
        store.metadata_command_replica_state().unwrap(),
        "an exact retry after checkpoint compaction must use its terminal receipt"
    );
    let divergent_first = create_bucket_probe_command(
        1,
        1,
        trusted_bucket_name("compact-current-divergent-first"),
        9,
    );
    assert!(matches!(
        store.applied_metadata_command_log_entry_hashes(0, &divergent_first),
        Err(StoreError::MetadataCommandLogConflict { log_index: 1, .. })
    ));
    assert!(matches!(
        store.record_metadata_command_applied(0, &divergent_first),
        Err(StoreError::MetadataCommandLogConflict { log_index: 1, .. })
    ));

    drop(store);
    let store = PgStore::open(tmp.path(), 1).unwrap();
    assert!(store
        .has_matching_applied_metadata_command_log_entry(0, &first, 0)
        .unwrap());
    store
        .conn
        .execute(
            "DELETE FROM metadata_command_terminal_receipts \
             WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
            params![ClusterEpoch::INITIAL.get() as i64, 1_i64, 1_i64],
        )
        .unwrap();
    assert!(
        matches!(
            store.try_insert_pending_metadata_command_slot(0, &first, Some(first.bucket_name())),
            Err(StoreError::MetadataCommandLogConflict { log_index: 1, .. })
        ),
        "a checkpoint-covered command outside the receipt window must fail closed"
    );

    let third = create_bucket_probe_command(1, 3, trusted_bucket_name("compact-current-third"), 3);
    store.record_metadata_command_applied(0, &third).unwrap();
    let final_state = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(final_state.applied_log_index, 3);
}

#[test]
fn metadata_command_terminal_receipt_retention_is_bounded_within_one_epoch() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("receipt-first"), 1);
    let second = create_bucket_probe_command(1, 2, trusted_bucket_name("receipt-second"), 2);
    let third = create_bucket_probe_command(1, 3, trusted_bucket_name("receipt-third"), 3);
    store.record_metadata_command_applied(0, &first).unwrap();
    store.record_metadata_command_applied(0, &second).unwrap();
    store.record_metadata_command_applied(0, &third).unwrap();
    store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(
        store
            .compact_metadata_command_log_with_receipt_retention(ClusterEpoch::INITIAL, 2)
            .unwrap(),
        MetadataCommandLogCompactionStatus::Compacted {
            deleted_entries: 3,
            compacted_before: 4,
        }
    );

    let (count, minimum): (i64, i64) = store
        .conn
        .query_row(
            "SELECT COUNT(*), MIN(log_index) FROM metadata_command_terminal_receipts \
             WHERE cluster_epoch = ?1 AND pg_id = ?2",
            params![ClusterEpoch::INITIAL.get() as i64, 1_i64],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(count, 2);
    assert_eq!(minimum, 2);
    assert!(matches!(
        store.try_insert_pending_metadata_command_slot(0, &first, Some(first.bucket_name())),
        Err(StoreError::MetadataCommandLogConflict { log_index: 1, .. })
    ));
}

#[test]
fn metadata_command_log_compaction_rejects_pending_command() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = create_bucket_probe_command(1, 1, trusted_bucket_name("compact-pending-base"), 1);
    let pending_bucket = trusted_bucket_name("compact-pending-next");
    let pending = create_bucket_probe_command(1, 2, pending_bucket.clone(), 2);

    store.record_metadata_command_applied(0, &first).unwrap();
    store
        .record_current_metadata_command_checkpoint(0, ClusterEpoch::INITIAL)
        .unwrap();
    store
        .try_insert_pending_metadata_command_slot(0, &pending, Some(&pending_bucket))
        .unwrap();

    let status = store
        .compact_metadata_command_log(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(
        status,
        MetadataCommandLogCompactionStatus::PendingCommand {
            retained_entries: 1
        }
    );

    let after = store
        .metadata_command_log_stats(ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(after.retained_entries, 1);
    assert_eq!(after.compactable_before, Some(2));
}

#[test]
fn metadata_command_log_stats_reject_stale_epoch() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let stale_epoch = ClusterEpoch::new(2).unwrap();

    let err = store.metadata_command_log_stats(stale_epoch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::StaleMetadataOperation {
            pg_id: 1,
            operation_epoch,
            current_epoch: ClusterEpoch::INITIAL,
        } if operation_epoch == stale_epoch
    ));

    let err = store.compact_metadata_command_log(stale_epoch).unwrap_err();
    assert!(matches!(
        err,
        StoreError::StaleMetadataOperation {
            pg_id: 1,
            operation_epoch,
            current_epoch: ClusterEpoch::INITIAL,
        } if operation_epoch == stale_epoch
    ));
}

#[test]
fn metadata_command_log_prefix_rejects_row_key_and_kind_mismatch() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command_with_wrong_embedded_index =
        create_bucket_probe_command(1, 2, trusted_bucket_name("wrong-index"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                command_with_wrong_embedded_index.checksum_crc64() as i64,
                command_with_wrong_embedded_index.command_bytes(),
            ],
        )
        .unwrap();
    let next_command = create_bucket_probe_command(1, 1, trusted_bucket_name("next"), 1);
    let err = store
        .record_metadata_command_applied(0, &next_command)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandLogConflict {
            pg_id: 1,
            log_index: 1,
            ..
        }
    ));

    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let applied_command = create_bucket_probe_command(1, 1, trusted_bucket_name("applied"), 1);
    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                applied_command.checksum_crc64() as i64,
                applied_command.command_bytes(),
            ],
        )
        .unwrap();
    let next_command = create_bucket_probe_command(1, 1, trusted_bucket_name("applied"), 1);
    let err = store
        .record_metadata_command_applied(0, &next_command)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandLogConflict {
            pg_id: 1,
            log_index: 1,
            ..
        }
    ));
}

#[test]
fn metadata_command_log_prefix_rejects_malformed_applied_bytes() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let command = create_bucket_probe_command(1, 1, trusted_bucket_name("malformed"), 1);
    let mut malformed_bytes = command.command_bytes();
    malformed_bytes.push(0);
    let malformed_checksum = checksum::crc64::checksum(&malformed_bytes);

    store
        .conn
        .execute(
            "INSERT INTO metadata_command_log \
             (cluster_epoch, pg_id, log_index, command_checksum, command_bytes, abandoned, previous_log_hash, log_hash) \
             VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, NULL)",
            params![
                ClusterEpoch::INITIAL.get() as i64,
                1_i64,
                1_i64,
                malformed_checksum as i64,
                malformed_bytes,
            ],
        )
        .unwrap();
    let next_command = create_bucket_probe_command(1, 1, trusted_bucket_name("malformed"), 1);
    let err = store
        .record_metadata_command_applied(0, &next_command)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MetadataCommandLogConflict {
            pg_id: 1,
            log_index: 1,
            ..
        }
    ));
}

#[test]
fn metadata_state_digest_covers_object_segments() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    let okh = [1_u8; 16];
    store
        .conn
        .execute(
            "INSERT INTO object_segments \
             (bucket, key, version_id, segment_index, size, segment_crc64, \
              segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                bucket.as_str(),
                key.as_str(),
                1_i64,
                0_i64,
                32_i64,
                99_i64,
                okh.as_slice(),
                1_i64,
                1_i64,
                1_i64,
                4_i64,
                2_i64,
            ],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();
    store
        .conn
        .execute(
            "UPDATE object_segments SET data_pg_id = ?1 \
             WHERE bucket = ?2 AND key = ?3 AND version_id = ?4",
            params![2_i64, bucket.as_str(), key.as_str(), 1_i64],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn metadata_state_digest_covers_multipart_part_segments() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    let upload_id = UploadId::new("u".repeat(UPLOAD_ID_LEN)).unwrap();
    let okh = [2_u8; 16];
    store
        .conn
        .execute(
            "INSERT INTO multipart_part_segments \
             (bucket, key, upload_id, version_id, part_number, segment_index, size, \
              segment_crc64, segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                bucket.as_str(),
                key.as_str(),
                upload_id.as_str(),
                1_i64,
                1_i64,
                0_i64,
                32_i64,
                99_i64,
                okh.as_slice(),
                1_i64,
                1_i64,
                1_i64,
                4_i64,
                2_i64,
            ],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();
    store
        .conn
        .execute(
            "UPDATE multipart_part_segments SET ec_m = ?1 \
             WHERE bucket = ?2 AND key = ?3 AND upload_id = ?4",
            params![3_i64, bucket.as_str(), key.as_str(), upload_id.as_str()],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn metadata_state_digest_covers_multipart_part_staging_segments() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("digest-bucket");
    let key = trusted_object_key("object");
    let upload_id = UploadId::new("u".repeat(UPLOAD_ID_LEN)).unwrap();
    let okh = [3_u8; 16];
    store
        .conn
        .execute(
            "INSERT INTO multipart_part_segments \
             (bucket, key, upload_id, version_id, part_number, segment_index, size, \
              segment_crc64, segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                bucket.as_str(),
                key.as_str(),
                upload_id.as_str(),
                PART_SEGMENT_STAGING_VERSION_ID.to_u64() as i64,
                1_i64,
                0_i64,
                32_i64,
                99_i64,
                okh.as_slice(),
                1_i64,
                1_i64,
                1_i64,
                4_i64,
                2_i64,
            ],
        )
        .unwrap();
    store.refresh_metadata_command_state_digest().unwrap();
    store
        .conn
        .execute(
            "UPDATE multipart_part_segments SET ec_m = ?1 \
             WHERE bucket = ?2 AND key = ?3 AND upload_id = ?4",
            params![3_i64, bucket.as_str(), key.as_str(), upload_id.as_str()],
        )
        .unwrap();

    let err = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap_err();
    assert_metadata_state_digest_mismatch(err);
}

#[test]
fn metadata_state_digest_covers_multipart_upload_and_part_state() {
    assert_metadata_state_digest_covers_mutation(
        |store| {
            let upload_id = UploadId::new("s".repeat(UPLOAD_ID_LEN)).unwrap();
            insert_digest_multipart_upload(store, &upload_id);
        },
        |store| {
            let upload_id = UploadId::new("s".repeat(UPLOAD_ID_LEN)).unwrap();
            store
                .conn
                .execute(
                    "UPDATE multipart_uploads SET state = ?1 WHERE upload_id = ?2",
                    params![UploadState::Aborting as u8, upload_id.as_str()],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let upload_id = UploadId::new("u".repeat(UPLOAD_ID_LEN)).unwrap();
            insert_digest_multipart_upload(store, &upload_id);
        },
        |store| {
            let upload_id = UploadId::new("u".repeat(UPLOAD_ID_LEN)).unwrap();
            store
                .conn
                .execute(
                    "UPDATE multipart_uploads SET metadata_blob = ?1 WHERE upload_id = ?2",
                    params![b"changed".as_slice(), upload_id.as_str()],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let upload_id = UploadId::new("p".repeat(UPLOAD_ID_LEN)).unwrap();
            insert_digest_multipart_upload(store, &upload_id);
            store
                .conn
                .execute(
                    "INSERT INTO multipart_parts \
                     (upload_id, part_number, generation, size, payload_crc64, etag, etag_kind, \
                      part_vid, placement_cluster_epoch, ec_k, ec_m, last_modified, checksum) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                    params![
                        upload_id.as_str(),
                        1_i64,
                        1_i64,
                        64_i64,
                        0x1234_i64,
                        b"etag".as_slice(),
                        EtagKind::Crc64 as u8,
                        1_i64,
                        1_i64,
                        4_i64,
                        2_i64,
                        102_i64,
                        Option::<&[u8]>::None,
                    ],
                )
                .unwrap();
        },
        |store| {
            let upload_id = UploadId::new("p".repeat(UPLOAD_ID_LEN)).unwrap();
            store
                .conn
                .execute(
                    "UPDATE multipart_parts SET checksum = ?1 WHERE upload_id = ?2",
                    params![b"checksum".as_slice(), upload_id.as_str()],
                )
                .unwrap();
        },
    );
}

#[test]
fn terminal_stream_upload_cleanup_record_excludes_allocator_floor() {
    let upload_id = UploadId::new("u".repeat(UPLOAD_ID_LEN)).unwrap();
    let session = StreamUploadRecord {
        session_id: SessionId::try_from("ab".repeat(16)).unwrap(),
        bucket: trusted_bucket_name("cleanup-bucket"),
        key: trusted_object_key("cleanup-key"),
        target: StreamUploadTarget::UploadPart {
            upload_id,
            part_number: 1,
        },
        state: StreamUploadState::InProgress,
        created_at: 123,
        bucket_incarnation_generation: 1,
        cleanup_after: None,
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::new(2).unwrap(),
        bucket_write_reservation: None,
    };
    let expected = TerminalStreamCleanupRecord::from(&session);
    let mut replica = session.clone();
    replica.next_segment_vid = GenerationId::MIN;
    assert!(PgStore::stream_upload_cleanup_records_match(
        &[replica.clone()],
        std::slice::from_ref(&expected),
    ));

    replica.state = StreamUploadState::Completing;
    assert!(!PgStore::stream_upload_cleanup_records_match(
        &[replica],
        &[expected],
    ));
}

#[test]
fn abort_stream_upload_command_binds_stable_reservation_identity() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("abort-stream-proof-bucket");
    let key = trusted_object_key("abort-stream-proof-key");
    let session_id = SessionId::try_from("ad".repeat(16)).unwrap();
    let proof = test_bucket_write_reservation_proof(
        &bucket,
        &key,
        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
    );
    let session = StreamUploadRecord {
        session_id: session_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        target: StreamUploadTarget::PutObject,
        state: StreamUploadState::InProgress,
        created_at: 123,
        bucket_incarnation_generation: 1,
        cleanup_after: None,
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::MIN,
        bucket_write_reservation: Some(proof.clone()),
    };
    store
        .create_stream_upload_explicit(
            &StreamUploadCommandRecord::from(&session),
            session.next_segment_vid,
            session.cleanup_after,
            session.bucket_write_reservation.as_ref(),
            &store
                .stream_allocation_issuer(crate::NodeId::new(0))
                .unwrap(),
            (ClusterEpoch::INITIAL, EcShape { k: 2, m: 1 }),
        )
        .unwrap();

    let mut substituted_proof = proof.clone();
    substituted_proof.reservation_id = "different-reservation".to_string();
    let substituted = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::AbortStreamUpload(Box::new(AbortStreamUploadCommand {
            published_segment_cutoff: None,
            bucket: bucket.clone(),
            key: key.clone(),
            session_id: session_id.clone(),
            staged_segments: Vec::new(),
            prepared_segment: None,
            stream_create_bucket_write_reservation: Some(substituted_proof),
        })),
    );
    assert!(matches!(
        store.try_insert_pending_metadata_command_slot(0, &substituted, Some(&bucket)),
        Err(StoreError::MetadataCommandPendingConflict {
            existing_log_index: 0,
            candidate_log_index: 1,
            ..
        })
    ));
    assert!(store
        .pending_metadata_command_slot_any_epoch(0)
        .unwrap()
        .is_none());
    assert!(matches!(
        store.apply_metadata_command(&substituted),
        Err(MetadataError::InvariantViolation {
            context: "abort stream upload command reservation mismatch",
            ..
        })
    ));
    assert_eq!(store.get_stream_upload(&session_id).unwrap(), session);

    let mut renewed_proof = proof;
    renewed_proof.lease_deadline += 1_000;
    let renewed = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::AbortStreamUpload(Box::new(AbortStreamUploadCommand {
            bucket,
            key,
            session_id: session_id.clone(),
            staged_segments: Vec::new(),
            prepared_segment: None,
            stream_create_bucket_write_reservation: Some(renewed_proof),
            published_segment_cutoff: None,
        })),
    );
    store.apply_metadata_command(&renewed).unwrap();
    assert!(matches!(
        store.get_stream_upload(&session_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
}

#[test]
fn abort_multipart_command_validates_cleanup_before_accepting_lagging_stream_allocator_floor() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let upload_id = UploadId::new("v".repeat(UPLOAD_ID_LEN)).unwrap();
    insert_digest_multipart_upload(&store, &upload_id);
    let upload = store.get_multipart_upload(&upload_id).unwrap();
    let session = StreamUploadRecord {
        session_id: SessionId::try_from("ac".repeat(16)).unwrap(),
        bucket: upload.bucket.clone(),
        key: upload.key.clone(),
        target: StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number: 1,
        },
        state: StreamUploadState::InProgress,
        created_at: 456,
        bucket_incarnation_generation: 1,
        cleanup_after: None,
        encryption: metadata_only_test_encryption(),
        next_segment_vid: GenerationId::MIN,
        bucket_write_reservation: None,
    };
    store
        .create_stream_upload_explicit(
            &StreamUploadCommandRecord::from(&session),
            session.next_segment_vid,
            None,
            None,
            &store
                .stream_allocation_issuer(crate::NodeId::new(0))
                .unwrap(),
            (ClusterEpoch::INITIAL, EcShape { k: 2, m: 1 }),
        )
        .unwrap();

    let bucket_write_reservation = BucketWriteReservationProof {
        bucket: upload.bucket.clone(),
        reservation_id: "abort-proof".to_string(),
        owner_token: "owner-token".to_string(),
        cluster_epoch: ClusterEpoch::INITIAL,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind: "abort-multipart-upload".to_string(),
        created_at: 456,
        lease_deadline: 789,
        target_context: Some(upload.key.as_str().to_string()),
    };
    let command = AbortMultipartUploadCommand {
        bucket: upload.bucket.clone(),
        key: upload.key.clone(),
        upload_id: upload_id.clone(),
        cleanup: AbortMultipartUploadCleanup {
            prepared_segments: Vec::new(),
            published_segment_cutoff: None,
            upload,
            parts: Vec::new(),
            streaming_segments: Vec::new(),
            stream_uploads: vec![TerminalStreamCleanupRecord::from(&session)],
            stream_upload_segments: Vec::new(),
        },
        bucket_write_reservation,
    };

    let mut mismatched_parts = command.clone();
    mismatched_parts.cleanup.parts.push(MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: 2,
        generation: 0,
        size: 1,
        payload_crc64: 1,
        etag: vec![1; 8],
        etag_kind: EtagKind::Crc64,
        part_vid: GenerationId::MIN,
        placement_cluster_epoch: ClusterEpoch::INITIAL,
        ec_k: 1,
        ec_m: 0,
        last_modified: 1,
        checksum: None,

        published_segment_cutoff: None,
    });
    assert!(matches!(
        store.apply_abort_multipart_upload_command(&mismatched_parts),
        Err(MetadataError::InvariantViolation {
            context: "abort multipart upload command (parts mismatch)",
            ..
        })
    ));
    assert_eq!(
        store.get_multipart_upload(&upload_id).unwrap(),
        command.cleanup.upload
    );
    assert_eq!(
        store.get_stream_upload(&session.session_id).unwrap(),
        session
    );

    let mut mismatched_segments = command.clone();
    mismatched_segments
        .cleanup
        .streaming_segments
        .push(MultipartPartSegmentRecord {
            shard_integrity: None,
            bucket: command.bucket.clone(),
            key: command.key.clone(),
            upload_id: upload_id.clone(),
            version_id: MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
            part_number: 2,
            segment_index: 0,
            size: 1,
            segment_crc64: 1,
            segment_okh: [1; 16],
            segment_vid: GenerationId::MIN,
            data_pg_id: 0,
            placement_cluster_epoch: ClusterEpoch::INITIAL,
            ec_k: 1,
            ec_m: 0,
        });
    assert!(matches!(
        store.apply_abort_multipart_upload_command(&mismatched_segments),
        Err(MetadataError::InvariantViolation {
            context: "abort multipart upload command (part segments mismatch)",
            ..
        })
    ));
    assert_eq!(
        store.get_multipart_upload(&upload_id).unwrap(),
        command.cleanup.upload
    );
    assert_eq!(
        store.get_stream_upload(&session.session_id).unwrap(),
        session
    );

    store
        .apply_abort_multipart_upload_command(&command)
        .unwrap();
    assert!(matches!(
        store.get_stream_upload(&session.session_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(matches!(
        store.get_multipart_upload(&upload_id),
        Err(MetadataError::NoSuchUpload { .. })
    ));
}

#[test]
fn metadata_state_digest_covers_stream_upload_state() {
    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            let encryption = metadata_only_test_encryption();
            let encryption_state = encryption.encode_state();
            store
                .conn
                .execute(
                    "INSERT INTO stream_uploads \
                     (session_id, bucket, key, op_kind, upload_id, part_number, state, \
                      created_at, bucket_incarnation_generation, encryption_type, encryption_state, allocation_issuer_node, allocation_issuer_lifetime, allocation_epoch, allocation_ec_k, allocation_ec_m) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, X'A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1', 1, 2, 1)",
                    params![
                        "session",
                        bucket.as_str(),
                        key.as_str(),
                        StreamUploadKind::PutObject as u8,
                        Option::<&str>::None,
                        Option::<i64>::None,
                        StreamUploadState::InProgress as u8,
                        104_i64,
                        1_i64,
                        encryption.encryption_type() as u8,
                        encryption_state.as_deref(),
                    ],
                )
                .unwrap();
        },
        |store| {
            store
                .conn
                .execute(
                    "UPDATE stream_uploads SET state = ?1 WHERE session_id = ?2",
                    params![StreamUploadState::Completing as u8, "session"],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            let okh = [5_u8; 16];
            let encryption = metadata_only_test_encryption();
            let encryption_state = encryption.encode_state();
            store
                .conn
                .execute(
                    "INSERT INTO stream_uploads \
                     (session_id, bucket, key, op_kind, upload_id, part_number, state, \
                      created_at, bucket_incarnation_generation, encryption_type, encryption_state, allocation_issuer_node, allocation_issuer_lifetime, allocation_epoch, allocation_ec_k, allocation_ec_m) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, X'A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1', 1, 2, 1)",
                    params![
                        "seg-session",
                        bucket.as_str(),
                        key.as_str(),
                        StreamUploadKind::PutObject as u8,
                        Option::<&str>::None,
                        Option::<i64>::None,
                        StreamUploadState::InProgress as u8,
                        105_i64,
                        1_i64,
                        encryption.encryption_type() as u8,
                        encryption_state.as_deref(),
                    ],
                )
                .unwrap();
            store
                .conn
                .execute(
                    "INSERT INTO stream_upload_segments \
                     (session_id, segment_index, size, segment_crc64, payload_crc64, segment_okh, \
                      segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        "seg-session",
                        0_i64,
                        64_i64,
                        99_i64,
                        99_i64,
                        okh.as_slice(),
                        1_i64,
                        1_i64,
                        1_i64,
                        4_i64,
                        2_i64,
                    ],
                )
                .unwrap();
        },
        |store| {
            store
                .conn
                .execute(
                    "UPDATE stream_upload_segments SET data_pg_id = ?1 WHERE session_id = ?2",
                    params![2_i64, "seg-session"],
                )
                .unwrap();
        },
    );
}

#[test]
fn metadata_state_digest_covers_reclaim_and_reservation_state() {
    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "INSERT INTO object_generation_reservations \
                     (reservation_id, bucket, key, generation_id, created_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params!["reservation", bucket.as_str(), key.as_str(), 1_i64, 106_i64],
                )
                .unwrap();
        },
        |store| {
            store
                .conn
                .execute(
                    "UPDATE object_generation_reservations SET created_at = ?1 WHERE reservation_id = ?2",
                    params![107_i64, "reservation"],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            let okh = [6_u8; 16];
            store
                .conn
                .execute(
                    "INSERT INTO object_segments_reclaims \
                     (bucket, key, generation_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 1_i64, 108_i64],
                )
                .unwrap();
            store
                .conn
                .execute(
                    "INSERT INTO object_segment_reclaim_segments \
                     (bucket, key, generation_id, segment_index, segment_okh, segment_vid, \
                      data_pg_id, placement_cluster_epoch, ec_k, ec_m) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        bucket.as_str(),
                        key.as_str(),
                        1_i64,
                        0_i64,
                        okh.as_slice(),
                        1_i64,
                        1_i64,
                        1_i64,
                        4_i64,
                        2_i64,
                    ],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE object_segment_reclaim_segments SET ec_m = ?1 \
                     WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4",
                    params![3_i64, bucket.as_str(), key.as_str(), 1_i64],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "INSERT INTO object_segments_reclaims \
                     (bucket, key, generation_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 2_i64, 110_i64],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE object_segments_reclaims SET created_at = ?1 \
                     WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4",
                    params![111_i64, bucket.as_str(), key.as_str(), 2_i64],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            let segment_okh = [8_u8; 16];
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaims \
                     (bucket, key, generation_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 1_i64, 109_i64],
                )
                .unwrap();
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaim_parts \
                     (bucket, key, generation_id, part_number) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 1_i64, 1_i64,],
                )
                .unwrap();
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaim_part_segments \
                     (bucket, key, generation_id, part_number, segment_index, segment_okh, \
                      segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        bucket.as_str(),
                        key.as_str(),
                        1_i64,
                        1_i64,
                        0_i64,
                        segment_okh.as_slice(),
                        1_i64,
                        1_i64,
                        1_i64,
                        4_i64,
                        2_i64,
                    ],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE multipart_reclaim_part_segments SET data_pg_id = ?1 \
                     WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4",
                    params![2_i64, bucket.as_str(), key.as_str(), 1_i64],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaims \
                     (bucket, key, generation_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 2_i64, 112_i64],
                )
                .unwrap();
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaim_parts \
                     (bucket, key, generation_id, part_number) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 2_i64, 1_i64,],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE multipart_reclaim_parts SET part_number = ?1 \
                     WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4",
                    params![2_i64, bucket.as_str(), key.as_str(), 2_i64],
                )
                .unwrap();
        },
    );

    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "INSERT INTO multipart_reclaims \
                     (bucket, key, generation_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![bucket.as_str(), key.as_str(), 3_i64, 113_i64],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE multipart_reclaims SET created_at = ?1 \
                     WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4",
                    params![114_i64, bucket.as_str(), key.as_str(), 3_i64],
                )
                .unwrap();
        },
    );
}

#[test]
fn metadata_state_digest_covers_object_version_counters() {
    assert_metadata_state_digest_covers_mutation(
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "INSERT INTO object_version_counters \
                     (bucket, key, next_version_id) VALUES (?1, ?2, ?3)",
                    params![bucket.as_str(), key.as_str(), 2_i64],
                )
                .unwrap();
        },
        |store| {
            let bucket = trusted_bucket_name("digest-bucket");
            let key = trusted_object_key("object");
            store
                .conn
                .execute(
                    "UPDATE object_version_counters SET next_version_id = ?1 \
                     WHERE bucket = ?2 AND key = ?3",
                    params![3_i64, bucket.as_str(), key.as_str()],
                )
                .unwrap();
        },
    );
}

#[test]
fn metadata_state_digest_covers_pg_counters() {
    assert_metadata_state_digest_covers_mutation(
        |_| {},
        |store| {
            store
                .conn
                .execute(
                    "UPDATE pg_counters SET next_bucket_execution_generation = ?1 \
                     WHERE singleton = 0",
                    params![3_i64],
                )
                .unwrap();
        },
    );
}

#[test]
fn durable_bucket_write_coordination_does_not_dirty_metadata_command_state() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("coordination-bucket");
    create_probe_bucket_direct(&store, &bucket);
    store.refresh_metadata_command_state_digest().unwrap();

    let initial_digest = store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap()
        .state_digest;

    let reservation = store
        .acquire_durable_bucket_write_reservation(
            crate::node_runtime::traits::DurableBucketWriteReservationAcquire {
                name: &bucket,
                reservation_id: "reservation-1",
                owner_token: "owner-token-1",
                cluster_epoch: ClusterEpoch::INITIAL,
                operation_kind: "put-object",
                created_at: 1,
                lease_deadline: 2,
                target_context: Some("key=a"),
            },
        )
        .unwrap();
    assert_eq!(
        store
            .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
            .unwrap()
            .state_digest,
        initial_digest
    );

    store
        .release_durable_bucket_write_reservation(&reservation)
        .unwrap();
    assert_eq!(
        store
            .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
            .unwrap()
            .state_digest,
        initial_digest
    );

    let drain = store
        .begin_durable_bucket_write_drain(
            &bucket,
            "drain-1",
            "owner-token-1",
            ClusterEpoch::INITIAL,
            3,
            4,
        )
        .unwrap();
    assert_eq!(
        store
            .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
            .unwrap()
            .state_digest,
        initial_digest
    );

    store
        .clear_durable_bucket_write_drain(
            &bucket,
            "drain-1",
            "owner-token-1",
            ClusterEpoch::INITIAL,
            drain.bucket_execution_generation,
            drain.lease_deadline,
        )
        .unwrap();
    assert_eq!(
        store
            .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
            .unwrap()
            .state_digest,
        initial_digest
    );
}

#[test]
fn metadata_command_bucket_write_release_is_idempotent_after_cleanup() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-command-release-idempotent");
    create_probe_bucket_direct(&store, &bucket);

    let reservation = store
        .acquire_durable_bucket_write_reservation(
            crate::node_runtime::traits::DurableBucketWriteReservationAcquire {
                name: &bucket,
                reservation_id: "reservation-1",
                owner_token: "owner-token-1",
                cluster_epoch: ClusterEpoch::INITIAL,
                operation_kind: "put-object",
                created_at: 1,
                lease_deadline: 2,
                target_context: Some("key=a"),
            },
        )
        .unwrap();

    let proof = crate::BucketWriteReservationProof::from(&reservation);
    store
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    assert!(store
        .durable_bucket_write_reservation(&bucket, "reservation-1")
        .unwrap()
        .is_none());

    store
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
}

#[test]
fn metadata_command_bucket_write_release_allows_heartbeated_lease() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("metadata-command-release-heartbeated");
    create_probe_bucket_direct(&store, &bucket);

    let reservation = store
        .acquire_durable_bucket_write_reservation(
            crate::node_runtime::traits::DurableBucketWriteReservationAcquire {
                name: &bucket,
                reservation_id: "reservation-1",
                owner_token: "owner-token-1",
                cluster_epoch: ClusterEpoch::INITIAL,
                operation_kind: "put-object",
                created_at: 1,
                lease_deadline: 10,
                target_context: Some("key=a"),
            },
        )
        .unwrap();
    let proof = crate::BucketWriteReservationProof::from(&reservation);

    store
        .heartbeat_durable_bucket_write_reservation(
            crate::node_runtime::traits::DurableBucketWriteReservationHeartbeat {
                name: &bucket,
                reservation_id: &reservation.reservation_id,
                owner_token: &reservation.owner_token,
                cluster_epoch: reservation.cluster_epoch,
                bucket_execution_generation: reservation.bucket_execution_generation,
                bucket_incarnation_generation: reservation.bucket_incarnation_generation,
                current_lease_deadline: reservation.lease_deadline,
                lease_deadline: 20,
                now: 2,
            },
        )
        .unwrap();

    store
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    assert!(store
        .durable_bucket_write_reservation(&bucket, "reservation-1")
        .unwrap()
        .is_none());
}

#[test]
fn bucket_execution_generation_candidate_advances_only_on_command_apply() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");

    let first = store.next_bucket_execution_generation_candidate().unwrap();
    assert_eq!(first, 1);
    assert_eq!(
        store.next_bucket_execution_generation_candidate().unwrap(),
        first
    );

    let command = create_bucket_probe_command(1, 1, bucket, first);
    store.apply_metadata_command(&command).unwrap();

    assert_eq!(
        store.next_bucket_execution_generation_candidate().unwrap(),
        first + 1
    );
}

#[test]
fn reserve_object_version_command_advances_counter_exactly() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("object");

    let first = PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap();
    assert_eq!(first, VersionId::from_u64(1));

    let reserve_first = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            key.clone(),
            first,
        )),
    );
    store.apply_metadata_command(&reserve_first).unwrap();
    assert_eq!(
        PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap(),
        VersionId::from_u64(2)
    );

    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            key.clone(),
            first,
        )),
    );
    let err = store.apply_metadata_command(&stale).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::ObjectVersionReservationConflict { version_id }
                if version_id == first
        ),
        "expected stale version reservation rejection, got {err:?}"
    );

    let second = PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap();
    let reserve_second = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            key.clone(),
            second,
        )),
    );
    store.apply_metadata_command(&reserve_second).unwrap();
    assert_eq!(
        PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap(),
        VersionId::from_u64(3)
    );

    let null_reservation = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(4).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket,
            key,
            VersionId::Null,
        )),
    );
    let err = store.apply_metadata_command(&null_reservation).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::InvariantViolation {
                context: "reserve object version command null version",
                ..
            }
        ),
        "expected null version reservation rejection, got {err:?}"
    );
}

#[test]
fn apply_metadata_command_and_record_rechecks_already_applied_before_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("already-applied-version-bucket");
    let key = trusted_object_key("object");
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            key.clone(),
            VersionId::from_u64(1),
        )),
    );

    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();

    assert_eq!(
        PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap(),
        VersionId::from_u64(2)
    );
    let state = store.metadata_command_replica_state().unwrap();
    assert_eq!(state.applied_log_index, 1);
}

#[test]
fn stale_delete_marker_delete_command_cannot_delete_newer_null_marker() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("stale-delete-marker-delete");
    let key = trusted_object_key("object");
    let owner = test_owner();

    let first_marker = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
            bucket_write_reservation: test_bucket_write_reservation_proof(
                &bucket,
                &key,
                "first-delete-marker",
            ),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner: owner.clone(),
            write_sequence: 1,
            last_modified_millis: 10,
            stale_payload: None,
        }),
    );
    store.apply_metadata_command(&first_marker).unwrap();

    let stale_delete = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
            bucket_write_reservation: test_bucket_write_reservation_proof(
                &bucket,
                &key,
                "stale-delete-marker-delete",
            ),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            mode: crate::metadata_command::DeleteObjectVersionMode::Specific,
            target: DeleteObjectVersionTarget::DeleteMarker { write_sequence: 1 },
        })),
    );

    let replacement_reservation_id = SessionId::try_from("75".repeat(16)).unwrap();
    let replacement_live = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: owner.clone(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 0,
                etag: ObjectEtag::single_part(0),
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: Some(SerializedMetadataBlob::default()),
                system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                object_lock: ObjectLockState::default(),
                encryption: committed_metadata_test_encryption(
                    &metadata_only_test_encryption(),
                    &bucket,
                    &key,
                    GenerationId::MIN,
                ),
            },
            segments: Vec::new(),
            generation_reservation_id: replacement_reservation_id.clone(),
            write_sequence: 2,
            last_modified_millis: 20,
            stale_payload: None,
            bucket_write_reservation: direct_put_terminal_cleanup_proof(&bucket, &key),
        })),
    );
    insert_direct_put_terminal_staging(&store, &bucket, &key, &replacement_reservation_id);
    store.apply_metadata_command(&replacement_live).unwrap();

    let newer_marker = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(4).unwrap(),
        ),
        MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
            bucket_write_reservation: test_bucket_write_reservation_proof(
                &bucket,
                &key,
                "newer-delete-marker",
            ),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner: owner.clone(),
            write_sequence: 3,
            last_modified_millis: 30,
            stale_payload: Some(ObjectPayloadReclaimCommand::Segments(
                ObjectSegmentsReclaimRecord {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    generation_id: GenerationId::MIN,
                    created_at: 30,
                    segments: Vec::new(),
                },
            )),
        }),
    );
    store.apply_metadata_command(&newer_marker).unwrap();

    let stale_replay = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(5).unwrap(),
        ),
        stale_delete.payload().clone(),
    );
    let err = store.apply_metadata_command(&stale_replay).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleObjectWriteCommand {
                ref bucket,
                ref key,
                write_sequence: 1,
                generation_id: None,
            } if bucket.as_str() == "stale-delete-marker-delete"
                && key.as_str() == "object"
        ),
        "expected stale delete-marker target rejection, got {err:?}"
    );
    assert_eq!(
        store
            .object_write_sequence(bucket.as_str(), key.as_str(), VersionId::Null)
            .unwrap(),
        Some(3)
    );
    let stored = store
        .get_object_version(&bucket, &key, VersionId::Null)
        .unwrap();
    let StoredObject::DeleteMarker(marker) = stored else {
        panic!("expected newer delete marker to remain, got {stored:?}");
    };
    assert_eq!(marker.last_modified, 30);
}

#[test]
fn recovered_object_delete_commands_reject_mismatched_reclaim_roots_before_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("recovered-delete-reclaim-subject");
    let foreign_bucket = trusted_bucket_name("recovered-delete-foreign-bucket");
    let key = trusted_object_key("object");
    let foreign_key = trusted_object_key("foreign-object");
    let owner = test_owner();
    let generation_id = GenerationId::MIN;
    let reservation_id = SessionId::try_from("76".repeat(16)).unwrap();
    let live_segment = test_object_segment(bucket.clone(), key.clone(), VersionId::Null, 0);
    let expected_reclaim_segment = ObjectSegmentsReclaimSegmentRecord {
        segment_index: live_segment.segment_index,
        segment_okh: live_segment.segment_okh,
        segment_vid: live_segment.segment_vid,
        data_pg_id: live_segment.data_pg_id,
        placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
        ec: EcShape {
            k: live_segment.ec_k,
            m: live_segment.ec_m,
        },
    };
    let live = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: owner.clone(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id,
                size: live_segment.size,
                etag: ObjectEtag::single_part(1),
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: Some(SerializedMetadataBlob::default()),
                system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                object_lock: ObjectLockState::default(),
                encryption: committed_metadata_test_encryption(
                    &metadata_only_test_encryption(),
                    &bucket,
                    &key,
                    generation_id,
                ),
            },
            segments: vec![live_segment],
            generation_reservation_id: reservation_id.clone(),
            write_sequence: 1,
            last_modified_millis: 10,
            stale_payload: None,
            bucket_write_reservation: direct_put_terminal_cleanup_proof(&bucket, &key),
        })),
    );
    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.apply_metadata_command(&live).unwrap();

    let foreign_reclaim = ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
        bucket: bucket.clone(),
        key: foreign_key.clone(),
        generation_id,
        created_at: 11,
        segments: Vec::new(),
    });
    let malformed_delete = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
            bucket_write_reservation: test_bucket_write_reservation_proof(
                &bucket,
                &key,
                "malformed-delete-reclaim",
            ),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            mode: crate::metadata_command::DeleteObjectVersionMode::Specific,
            target: DeleteObjectVersionTarget::Live {
                generation_id,
                layout: ObjectLayout::Standard,
                payload: foreign_reclaim.clone(),
            },
        })),
    );
    let delete_error = store.apply_metadata_command(&malformed_delete).unwrap_err();
    assert!(matches!(
        delete_error,
        MetadataError::InvariantViolation {
            context: "delete object version command reclaim subject mismatch",
            ..
        }
    ));
    assert!(matches!(
        store.get_object_version(&bucket, &key, VersionId::Null),
        Ok(StoredObject::Live(_))
    ));
    assert!(store
        .get_object_segments_reclaim(&bucket, &foreign_key, generation_id)
        .unwrap()
        .is_none());

    let forged_reclaim_segment = ObjectSegmentsReclaimSegmentRecord {
        segment_okh: [0xfe; 16],
        segment_vid: GenerationId::new(99).unwrap(),
        data_pg_id: 99,
        ..expected_reclaim_segment.clone()
    };
    for (case, payload) in [
        (
            "foreign bucket",
            ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
                bucket: foreign_bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 11,
                segments: Vec::new(),
            }),
        ),
        (
            "foreign generation",
            ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id: GenerationId::new(2).unwrap(),
                created_at: 11,
                segments: Vec::new(),
            }),
        ),
        (
            "omitted durable shard",
            ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 11,
                segments: Vec::new(),
            }),
        ),
        (
            "forged shard",
            ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                generation_id,
                created_at: 11,
                segments: vec![forged_reclaim_segment.clone()],
            }),
        ),
    ] {
        let malformed = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                ClusterEpoch::INITIAL,
                PgId::new(1),
                MetadataCommandLogIndex::new(2).unwrap(),
            ),
            MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
                bucket_write_reservation: test_bucket_write_reservation_proof(
                    &bucket,
                    &key,
                    "malformed-delete-reclaim",
                ),
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                mode: crate::metadata_command::DeleteObjectVersionMode::Specific,
                target: DeleteObjectVersionTarget::Live {
                    generation_id,
                    layout: ObjectLayout::Standard,
                    payload,
                },
            })),
        );
        let error = store.apply_metadata_command(&malformed).unwrap_err();
        assert!(
            matches!(
                error,
                MetadataError::InvariantViolation {
                    context: "delete object version command reclaim subject mismatch",
                    ..
                }
            ),
            "{case} reclaim must fail closed: {error:?}"
        );
        assert!(matches!(
            store.get_object_version(&bucket, &key, VersionId::Null),
            Ok(StoredObject::Live(_))
        ));
    }
    assert!(store
        .get_object_segments_reclaim(&foreign_bucket, &key, generation_id)
        .unwrap()
        .is_none());
    assert!(store
        .get_object_segments_reclaim(&bucket, &key, GenerationId::new(2).unwrap())
        .unwrap()
        .is_none());

    let malformed_marker = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::InsertDeleteMarker(InsertDeleteMarkerCommand {
            bucket_write_reservation: test_bucket_write_reservation_proof(
                &bucket,
                &key,
                "malformed-marker-reclaim",
            ),
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner,
            write_sequence: 2,
            last_modified_millis: 12,
            stale_payload: Some(ObjectPayloadReclaimCommand::Segments(
                ObjectSegmentsReclaimRecord {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    generation_id,
                    created_at: 12,
                    segments: vec![forged_reclaim_segment],
                },
            )),
        }),
    );
    let marker_error = store.apply_metadata_command(&malformed_marker).unwrap_err();
    assert!(matches!(
        marker_error,
        MetadataError::InvariantViolation {
            context: "insert delete marker command stale payload subject mismatch",
            ..
        }
    ));
    assert!(matches!(
        store.get_object_version(&bucket, &key, VersionId::Null),
        Ok(StoredObject::Live(_))
    ));
    assert!(store
        .get_object_segments_reclaim(&bucket, &key, generation_id)
        .unwrap()
        .is_none());
}

#[test]
fn direct_put_pending_slot_claims_only_the_next_log_position() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("direct-put-slot");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("73".repeat(16)).unwrap();
    let first = direct_put_terminal_cleanup_command(&bucket, &key, &reservation_id);
    let gap = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        first.payload().clone(),
    );
    assert!(matches!(
        store.try_insert_pending_metadata_command_slot(0, &gap, Some(&bucket)),
        Err(StoreError::MetadataCommandLogGap {
            log_index: 2,
            expected_log_index: 1,
            ..
        })
    ));
    assert!(store
        .pending_metadata_command_envelope(0, ClusterEpoch::INITIAL)
        .unwrap()
        .is_none());
    for _ in 0..2 {
        store
            .try_insert_pending_metadata_command_slot(0, &first, Some(&bucket))
            .unwrap();
    }
    assert_eq!(
        store
            .pending_metadata_command_envelope(0, ClusterEpoch::INITIAL)
            .unwrap(),
        Some(first)
    );
}

#[test]
fn already_applied_direct_put_command_cleans_terminal_staging_on_apply() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("direct-put-terminal-cleanup");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("73".repeat(16)).unwrap();
    let command = direct_put_terminal_cleanup_command(&bucket, &key, &reservation_id);

    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.apply_metadata_command(&command).unwrap();

    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.apply_metadata_command(&command).unwrap();

    assert!(matches!(
        store.get_stream_upload(&reservation_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(matches!(
        store.get_object_generation_reservation(&bucket, &key, &reservation_id),
        Err(MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
}

#[test]
fn direct_put_command_apply_rejects_provisional_and_crossed_terminal_encryption_without_mutation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("direct-put-provisional-terminal");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("79".repeat(16)).unwrap();
    let valid = direct_put_terminal_cleanup_command(&bucket, &key, &reservation_id);
    let MetadataCommandPayload::CommitDirectPutObject(valid_command) = valid.payload() else {
        unreachable!("test helper must build a direct PUT command");
    };
    let crossed_committed_encryption = match valid_command.object.encryption.clone() {
        ObjectEncryption::SseS3(state) => ObjectEncryption::SseS3(
            state.with_encryption_instance_id([0xE8; OBJECT_ENCRYPTION_INSTANCE_RANDOM_LEN]),
        ),
        ObjectEncryption::SseCustomer(_) => {
            unreachable!("test helper must build managed encryption")
        }
    };

    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.refresh_metadata_command_state_digest().unwrap();
    let state_before = store.metadata_command_replica_state().unwrap();
    for (case, encryption, expected_context) in [
        (
            "provisional terminal encryption",
            metadata_only_test_encryption(),
            "commit direct put command terminal encryption binding",
        ),
        (
            "crossed committed encryption",
            crossed_committed_encryption,
            "commit direct put command stream encryption mismatch",
        ),
    ] {
        let mut payload = valid.payload().clone();
        let MetadataCommandPayload::CommitDirectPutObject(command) = &mut payload else {
            unreachable!("test helper must build a direct PUT command");
        };
        command.object.encryption = encryption;
        let malformed = MetadataCommandEnvelope::new(valid.id(), payload);
        let error = store
            .apply_metadata_command_and_record(0, &malformed)
            .unwrap_err();
        assert!(
            matches!(
                error,
                BucketSnapshotLoadError::Metadata(MetadataError::InvariantViolation {
                    context,
                    ..
                }) if context == expected_context
            ),
            "{case} failed at the wrong boundary: {error:?}"
        );
        assert_eq!(
            store.metadata_command_replica_state().unwrap(),
            state_before,
            "{case} advanced the metadata command log"
        );
        assert!(
            matches!(
                store.get_object_version(&bucket, &key, VersionId::Null),
                Err(MetadataError::ObjectNotFound)
            ),
            "{case} published an object"
        );
        assert_eq!(
            store
                .get_object_generation_reservation(&bucket, &key, &reservation_id)
                .unwrap(),
            GenerationId::MIN,
            "{case} released the generation reservation"
        );
        assert_eq!(
            store.get_stream_upload(&reservation_id).unwrap().encryption,
            metadata_only_test_encryption(),
            "{case} changed the durable stream session"
        );
    }
}

#[test]
fn direct_put_already_applied_requires_matching_write_sequence() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("direct-put-stale-write-sequence");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("76".repeat(16)).unwrap();

    let first =
        direct_put_terminal_cleanup_command_with_write_sequence(&bucket, &key, &reservation_id, 1);
    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.apply_metadata_command(&first).unwrap();

    let newer =
        direct_put_terminal_cleanup_command_with_write_sequence(&bucket, &key, &reservation_id, 2);
    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.apply_metadata_command(&newer).unwrap();

    let stale_same_image =
        direct_put_terminal_cleanup_command_with_write_sequence(&bucket, &key, &reservation_id, 1);
    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    let err = store.apply_metadata_command(&stale_same_image).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleObjectWriteCommand {
                ref bucket,
                ref key,
                write_sequence: 1,
                generation_id: Some(1),
            } if bucket.as_str() == "direct-put-stale-write-sequence"
                && key.as_str() == "object"
        ),
        "expected stale write-sequence rejection, got {err:?}"
    );
    assert_eq!(
        store
            .object_write_sequence(bucket.as_str(), key.as_str(), VersionId::Null)
            .unwrap(),
        Some(2)
    );
}

#[test]
fn already_recorded_direct_put_command_cleans_terminal_staging_and_digest() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("direct-put-record-cleanup");
    let key = trusted_object_key("object");
    let reservation_id = SessionId::try_from("74".repeat(16)).unwrap();
    let command = direct_put_terminal_cleanup_command(&bucket, &key, &reservation_id);

    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.refresh_metadata_command_state_digest().unwrap();
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();

    insert_direct_put_terminal_staging(&store, &bucket, &key, &reservation_id);
    store.refresh_metadata_command_state_digest().unwrap();
    store
        .apply_metadata_command_and_record(0, &command)
        .unwrap();

    assert!(matches!(
        store.get_stream_upload(&reservation_id),
        Err(MetadataError::StreamSessionNotFound { .. })
    ));
    assert!(matches!(
        store.get_object_generation_reservation(&bucket, &key, &reservation_id),
        Err(MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    store
        .validate_metadata_command_replay_state(0, ClusterEpoch::INITIAL)
        .unwrap();
}

#[test]
fn object_generation_reservation_conflict_filter_only_accepts_uniqueness_constraints() {
    fn sqlite_failure(extended_code: i32) -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(extended_code), None)
    }

    assert_eq!(
        PgStore::object_generation_reservation_constraint_kind(&sqlite_failure(
            rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY,
        )),
        Some(ObjectGenerationReservationConstraint::ReservationId)
    );
    assert_eq!(
        PgStore::object_generation_reservation_constraint_kind(&sqlite_failure(
            rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE,
        )),
        Some(ObjectGenerationReservationConstraint::Generation)
    );
    assert_eq!(
        PgStore::object_generation_reservation_constraint_kind(&sqlite_failure(
            rusqlite::ffi::SQLITE_CONSTRAINT_CHECK,
        )),
        None
    );
    assert_eq!(
        PgStore::object_generation_reservation_constraint_kind(&sqlite_failure(
            rusqlite::ffi::SQLITE_BUSY
        )),
        None
    );
}

#[test]
fn reserve_object_generation_explicit_primary_key_conflict_must_match_identity() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let reservation_id = SessionId::try_from("85".repeat(16)).unwrap();
    let existing_bucket = trusted_bucket_name("existing-reservation-bucket");
    let existing_key = trusted_object_key("existing-key");
    let requested_bucket = trusted_bucket_name("requested-reservation-bucket");
    let requested_key = trusted_object_key("requested-key");
    store
        .conn
        .execute(
            "INSERT INTO object_generation_reservations \
             (reservation_id, bucket, key, generation_id, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                reservation_id.as_str(),
                existing_bucket.as_str(),
                existing_key.as_str(),
                1_i64,
                1_i64,
            ],
        )
        .unwrap();

    let err = store
        .reserve_object_generation_explicit(
            &requested_bucket,
            &requested_key,
            &reservation_id,
            GenerationId::new(1).unwrap(),
            2,
        )
        .unwrap_err();

    assert!(matches!(
        err,
        MetadataError::Db {
            context: "reserve object generation explicit",
            ..
        }
    ));
}

#[test]
fn object_generation_allocator_does_not_recycle_released_generation_after_reopen() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("generation-counter-bucket");
    let key = trusted_object_key("generation-counter-key");
    let first_reservation = SessionId::try_from("86".repeat(16)).unwrap();
    let second_reservation = SessionId::try_from("87".repeat(16)).unwrap();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let first = store
        .reserve_object_generation(&bucket, &key, &first_reservation)
        .unwrap();
    store
        .delete_object_generation_reservation_direct(&bucket, &key, &first_reservation)
        .unwrap();
    drop(store);

    let reopened = PgStore::open(tmp.path(), 1).unwrap();
    let stale_reservation = SessionId::try_from("88".repeat(16)).unwrap();
    assert!(matches!(
        reopened.reserve_object_generation_explicit(&bucket, &key, &stale_reservation, first, 2,),
        Err(MetadataError::ObjectGenerationReservationConflict { .. })
    ));
    let second = reopened
        .reserve_object_generation(&bucket, &key, &second_reservation)
        .unwrap();
    assert!(
        second.get() > first.get(),
        "released payload generations must remain consumed across restart"
    );
}

fn direct_put_terminal_cleanup_command(
    bucket: &BucketName,
    key: &ObjectKey,
    reservation_id: &SessionId,
) -> MetadataCommandEnvelope {
    direct_put_terminal_cleanup_command_with_write_sequence(bucket, key, reservation_id, 1)
}

fn direct_put_terminal_cleanup_command_with_write_sequence(
    bucket: &BucketName,
    key: &ObjectKey,
    reservation_id: &SessionId,
    write_sequence: u64,
) -> MetadataCommandEnvelope {
    MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitDirectPutObject(Box::new(CommitDirectPutObjectCommand {
            staging: None,
            object: PutLiveObjectReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: test_owner(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 0,
                etag: ObjectEtag::single_part(0),
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: Some(SerializedMetadataBlob::default()),
                system_metadata_blob: Some(SerializedSystemMetadataBlob::default()),
                object_lock: ObjectLockState::default(),
                encryption: committed_metadata_test_encryption(
                    &metadata_only_test_encryption(),
                    bucket,
                    key,
                    GenerationId::MIN,
                ),
            },
            segments: Vec::new(),
            generation_reservation_id: reservation_id.clone(),
            write_sequence,
            last_modified_millis: 2,
            stale_payload: None,
            bucket_write_reservation: direct_put_terminal_cleanup_proof(bucket, key),
        })),
    )
}

fn direct_put_terminal_cleanup_proof(
    bucket: &BucketName,
    key: &ObjectKey,
) -> BucketWriteReservationProof {
    BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "direct-put-proof".to_string(),
        owner_token: "direct-put-proof-owner".to_string(),
        cluster_epoch: ClusterEpoch::INITIAL,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        operation_kind:
            crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                .to_string(),
        created_at: 1,
        lease_deadline: 2,
        target_context: Some(key.as_str().to_string()),
    }
}

fn insert_direct_put_terminal_staging(
    store: &PgStore,
    bucket: &BucketName,
    key: &ObjectKey,
    reservation_id: &SessionId,
) {
    insert_direct_put_terminal_staging_with_encryption(
        store,
        bucket,
        key,
        reservation_id,
        &metadata_only_test_encryption(),
    );
}

fn insert_direct_put_terminal_staging_with_encryption(
    store: &PgStore,
    bucket: &BucketName,
    key: &ObjectKey,
    reservation_id: &SessionId,
    encryption: &ObjectEncryption,
) {
    let proof = direct_put_terminal_cleanup_proof(bucket, key);
    let encryption_state = encryption.encode_state();
    store
        .conn
        .execute(
            "INSERT INTO object_generation_reservations \
             (reservation_id, bucket, key, generation_id, created_at) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                reservation_id.as_str(),
                bucket.as_str(),
                key.as_str(),
                GenerationId::MIN.get() as i64,
                1_i64,
            ],
        )
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO stream_uploads \
             (session_id, bucket, key, op_kind, upload_id, part_number, state, \
              created_at, bucket_incarnation_generation, encryption_type, encryption_state, bucket_write_reservation_id, \
              bucket_write_owner_token, bucket_write_cluster_epoch, \
              bucket_write_execution_generation, bucket_write_incarnation_generation, \
              bucket_write_operation_kind, bucket_write_created_at, \
              bucket_write_lease_deadline, bucket_write_target_context, allocation_issuer_node, allocation_issuer_lifetime, \
              allocation_epoch, allocation_ec_k, allocation_ec_m) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, \
                     ?14, ?15, ?16, ?17, ?18, ?19, ?20, 0, X'A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1', 1, 2, 1)",
            params![
                reservation_id.as_str(),
                bucket.as_str(),
                key.as_str(),
                StreamUploadKind::PutObject as u8,
                Option::<&str>::None,
                Option::<i64>::None,
                StreamUploadState::InProgress as u8,
                1_i64,
                proof.bucket_incarnation_generation as i64,
                encryption.encryption_type() as u8,
                encryption_state.as_deref(),
                proof.reservation_id,
                proof.owner_token,
                proof.cluster_epoch.get() as i64,
                proof.bucket_execution_generation as i64,
                proof.bucket_incarnation_generation as i64,
                proof.operation_kind,
                proof.created_at as i64,
                proof.lease_deadline as i64,
                proof.target_context,
            ],
        )
        .unwrap();
}

#[test]
fn reserve_object_version_command_advances_lower_counter_forward() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("object");

    let forward = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            key.clone(),
            VersionId::from_u64(3),
        )),
    );
    store.apply_metadata_command(&forward).unwrap();
    assert_eq!(
        PgMetadataStore::next_version_id(&store, &bucket, &key).unwrap(),
        VersionId::from_u64(4)
    );
}

#[test]
fn put_bucket_versioning_command_does_not_lower_execution_generation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let owner = test_owner();
    let acl_grants = AclGrants::default();
    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();

    let newer = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::PutBucketVersioning(PutBucketVersioningCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(12),
            BucketVersioningState::Enabled,
        )),
    );
    store.apply_metadata_command(&newer).unwrap();

    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::PutBucketVersioning(PutBucketVersioningCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(11),
            BucketVersioningState::Enabled,
        )),
    );
    let err = store.apply_metadata_command(&stale).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleBucketMetadataCommand {
                ref name,
                bucket_execution_generation: 11,
            } if name == &bucket
        ),
        "expected stale command rejection, got {err:?}"
    );

    let conflicting = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::PutBucketVersioning(PutBucketVersioningCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(12),
            BucketVersioningState::Suspended,
        )),
    );
    let err = store.apply_metadata_command(&conflicting).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::InvariantViolation {
                context: "apply conflicting bucket versioning command",
                ..
            }
        ),
        "expected conflicting command rejection, got {err:?}"
    );

    let info = store.head_bucket_raw(&bucket).unwrap();
    assert_eq!(info.versioning, BucketVersioningState::Enabled);
    assert_eq!(info.bucket_execution_generation, 12);
}

#[test]
fn put_bucket_acl_command_does_not_lower_execution_generation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let owner = test_owner();
    let acl_grants = AclGrants::default();
    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();

    let newer = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::PutBucketAcl(PutBucketAclCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(12),
            acl_grants.clone(),
            BucketAclSummary {
                public_read: true,
                public_write: false,
            },
        )),
    );
    store.apply_metadata_command(&newer).unwrap();

    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::PutBucketAcl(PutBucketAclCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(11),
            acl_grants.clone(),
            BucketAclSummary {
                public_read: true,
                public_write: false,
            },
        )),
    );
    let err = store.apply_metadata_command(&stale).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleBucketMetadataCommand {
                ref name,
                bucket_execution_generation: 11,
            } if name == &bucket
        ),
        "expected stale command rejection, got {err:?}"
    );

    let conflicting = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::PutBucketAcl(PutBucketAclCommand::from_bucket(
            store
                .head_bucket_record_raw(&bucket)
                .unwrap()
                .with_execution_generation(12),
            acl_grants.clone(),
            BucketAclSummary {
                public_read: false,
                public_write: true,
            },
        )),
    );
    let err = store.apply_metadata_command(&conflicting).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::InvariantViolation {
                context: "apply conflicting bucket acl command",
                ..
            }
        ),
        "expected conflicting command rejection, got {err:?}"
    );

    let info = store.head_bucket_raw(&bucket).unwrap();
    assert_eq!(info.acl_grants, acl_grants);
    assert!(info.public_read);
    assert!(!info.public_write);
    assert_eq!(info.bucket_execution_generation, 12);
}

#[test]
fn put_bucket_property_command_does_not_lower_execution_generation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let owner = test_owner();
    let acl_grants = AclGrants::default();
    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();

    let newer_config = BucketEncryptionConfig {
        default_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
        sse_c_blocked: true,
    };
    let newer = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::PutBucketProperty(
            PutBucketPropertyCommand::from_bucket_and_mutation(
                store
                    .head_bucket_record_raw(&bucket)
                    .unwrap()
                    .with_execution_generation(12),
                BucketPropertyMutation::Encryption(newer_config),
            ),
        ),
    );
    store.apply_metadata_command(&newer).unwrap();

    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::PutBucketProperty(
            PutBucketPropertyCommand::from_bucket_and_mutation(
                store
                    .head_bucket_record_raw(&bucket)
                    .unwrap()
                    .with_execution_generation(11),
                BucketPropertyMutation::Encryption(newer_config),
            ),
        ),
    );
    let err = store.apply_metadata_command(&stale).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleBucketMetadataCommand {
                ref name,
                bucket_execution_generation: 11,
            } if name == &bucket
        ),
        "expected stale command rejection, got {err:?}"
    );

    let same_effective_but_different_stored_config = BucketEncryptionConfig {
        default_encryption: None,
        sse_c_blocked: true,
    };
    assert_eq!(
        newer_config.effective(),
        same_effective_but_different_stored_config.effective()
    );
    let conflicting = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::PutBucketProperty(
            PutBucketPropertyCommand::from_bucket_and_mutation(
                store
                    .head_bucket_record_raw(&bucket)
                    .unwrap()
                    .with_execution_generation(12),
                BucketPropertyMutation::Encryption(same_effective_but_different_stored_config),
            ),
        ),
    );
    let err = store.apply_metadata_command(&conflicting).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::InvariantViolation {
                context: "apply conflicting bucket encryption command",
                ..
            }
        ),
        "expected conflicting command rejection, got {err:?}"
    );

    assert_eq!(
        PgMetadataStore::get_bucket_encryption(&store, &bucket).unwrap(),
        newer_config
    );
    let info = store.head_bucket_raw(&bucket).unwrap();
    assert_eq!(info.encryption, newer_config.effective());
    assert_eq!(info.bucket_execution_generation, 12);
}

#[test]
fn put_bucket_subresource_command_does_not_lower_execution_generation() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let owner = test_owner();
    let acl_grants = AclGrants::default();
    store
        .create_bucket_with_config(&CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();

    let policy_body = r#"{"Statement":[]}"#.to_owned();
    let mutation = BucketSubresourceMutation::PutPolicy {
        body: policy_body.clone(),
        is_public: true,
    };
    let newer = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::PutBucketSubresource(PutBucketSubresourceCommand::new(
            bucket.clone(),
            mutation.clone(),
            12,
        )),
    );
    store.apply_metadata_command(&newer).unwrap();

    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::PutBucketSubresource(PutBucketSubresourceCommand::new(
            bucket.clone(),
            mutation.clone(),
            11,
        )),
    );
    let err = store.apply_metadata_command(&stale).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::StaleBucketMetadataCommand {
                ref name,
                bucket_execution_generation: 11,
            } if name == &bucket
        ),
        "expected stale command rejection, got {err:?}"
    );

    let conflicting = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            ClusterEpoch::INITIAL,
            PgId::new(1),
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        MetadataCommandPayload::PutBucketSubresource(PutBucketSubresourceCommand::new(
            bucket.clone(),
            BucketSubresourceMutation::PutPolicy {
                body: r#"{"Statement":[{"Effect":"Deny"}]}"#.to_owned(),
                is_public: false,
            },
            12,
        )),
    );
    let err = store.apply_metadata_command(&conflicting).unwrap_err();
    assert!(
        matches!(
            err,
            MetadataError::InvariantViolation {
                context: "apply conflicting put bucket subresource command",
                ..
            }
        ),
        "expected conflicting command rejection, got {err:?}"
    );

    let stored =
        PgMetadataStore::get_bucket_subresource(&store, &bucket, BucketSubresourceKind::Policy)
            .unwrap()
            .unwrap();
    assert_eq!(stored.body, policy_body);
    assert_eq!(stored.generation, Some(1));
    assert_eq!(stored.aux, BucketSubresourceAux::policy(true));
    let info = store.head_bucket_raw(&bucket).unwrap();
    assert!(info.bucket_policy_present);
    assert!(info.bucket_policy_public);
    assert_eq!(info.bucket_policy_generation, 1);
    assert_eq!(info.bucket_execution_generation, 12);
}

// ── list_objects with prefix + start_after ────────────────────────

#[test]
fn list_objects_prefix_and_start_after() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 0).unwrap();

    // Insert several objects
    for key in &["photos/a.jpg", "photos/b.jpg", "photos/c.jpg", "docs/x"] {
        store
            .put_object_meta(&PutObjectReq::Live(PutLiveObjectReq {
                bucket: trusted_bucket_name("bucket"),
                key: trusted_object_key(*key),
                version_id: VersionId::Null,
                owner: test_owner(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 10,
                etag: ObjectEtag::SinglePart([0; 8]),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: metadata_only_test_encryption(),
            }))
            .unwrap();
    }

    // List with prefix=photos/ and start_after=photos/a.jpg
    let resp = store
        .list_objects(&ListObjectsReq {
            bucket: trusted_bucket_name("bucket"),
            prefix: Some(trusted_object_key("photos/")),
            start_after: Some(trusted_object_key("photos/a.jpg")),
            start_at: None,
            max_keys: 10,
        })
        .unwrap();

    assert_eq!(resp.objects.len(), 2);
    assert_eq!(resp.objects[0].key(), "photos/b.jpg");
    assert_eq!(resp.objects[1].key(), "photos/c.jpg");
    assert!(!resp.is_truncated);
}

// ── stat_shard on quarantined shard ───────────────────────────────

#[test]
fn row_to_object_record_rejects_negative_parts_count() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 0).unwrap();
    let err = store
        .conn
        .query_row(
            "SELECT \
                'bucket' AS bucket, \
                'k' AS key, \
                0 AS version_id, \
                1 AS generation_id, \
                1 AS size, \
                zeroblob(8) AS etag, \
                1 AS etag_kind, \
                0 AS last_modified, \
                0 AS storage_class, \
                4 AS ec_k, \
                2 AS ec_m, \
                0 AS status, \
                NULL AS tags, \
                1 AS data_layout, \
                -1 AS parts_count, \
                NULL AS metadata_blob, \
                NULL AS system_metadata_blob, \
                0 AS encryption_type, \
                NULL AS encryption_state, \
                'owner' AS owner_principal, \
                ?1 AS owner_canonical_id, \
                ?2 AS acl_grants, \
                0 AS public_read, \
                NULL AS object_lock_retention_mode, \
                NULL AS object_lock_retain_until_ms, \
                0 AS object_lock_legal_hold, \
                NULL AS became_noncurrent_at",
            params![
                CanonicalUserId::from_principal("owner").as_str(),
                PgStore::serialize_acl_grants(&AclGrants::default()),
            ],
            PgStore::row_to_object_record,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        rusqlite::Error::FromSqlConversionFailure(14, rusqlite::types::Type::Integer, _)
    ));
}

#[test]
fn row_to_object_record_rejects_pending_delete_status() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 0).unwrap();
    let err = store
        .conn
        .query_row(
            "SELECT \
                'b' AS bucket, \
                'k' AS key, \
                0 AS version_id, \
                1 AS generation_id, \
                1 AS size, \
                zeroblob(8) AS etag, \
                1 AS etag_kind, \
                0 AS last_modified, \
                0 AS storage_class, \
                4 AS ec_k, \
                2 AS ec_m, \
                2 AS status, \
                NULL AS tags, \
                0 AS data_layout, \
                NULL AS parts_count, \
                NULL AS metadata_blob, \
                NULL AS system_metadata_blob, \
                0 AS encryption_type, \
                NULL AS encryption_state, \
                'owner' AS owner_principal, \
                ?1 AS owner_canonical_id, \
                ?2 AS acl_grants, \
                0 AS public_read, \
                NULL AS object_lock_retention_mode, \
                NULL AS object_lock_retain_until_ms, \
                0 AS object_lock_legal_hold, \
                NULL AS became_noncurrent_at",
            params![
                CanonicalUserId::from_principal("owner").as_str(),
                PgStore::serialize_acl_grants(&AclGrants::default()),
            ],
            PgStore::row_to_object_record,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        rusqlite::Error::FromSqlConversionFailure(11, rusqlite::types::Type::Integer, _)
    ));
}

// ── list_objects pagination ──────────────────────────────────────

#[test]
fn list_objects_pagination() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 0).unwrap();

    for i in 0..5 {
        store
            .put_object_meta(&PutObjectReq::Live(PutLiveObjectReq {
                bucket: trusted_bucket_name("bucket"),
                key: trusted_object_key(format!("key-{:02}", i)),
                version_id: VersionId::Null,
                owner: test_owner(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 0,
                etag: ObjectEtag::SinglePart([0; 8]),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: metadata_only_test_encryption(),
            }))
            .unwrap();
    }

    // First page
    let resp = store
        .list_objects(&ListObjectsReq {
            bucket: trusted_bucket_name("bucket"),
            prefix: None,
            start_after: None,
            start_at: None,
            max_keys: 2,
        })
        .unwrap();
    assert_eq!(resp.objects.len(), 2);
    assert!(resp.is_truncated);
    assert_eq!(resp.objects[0].key(), "key-00");
    assert_eq!(resp.objects[1].key(), "key-01");

    // Second page
    let resp2 = store
        .list_objects(&ListObjectsReq {
            bucket: trusted_bucket_name("bucket"),
            prefix: None,
            start_after: resp.next_start_after,
            start_at: None,
            max_keys: 2,
        })
        .unwrap();
    assert_eq!(resp2.objects.len(), 2);
    assert!(resp2.is_truncated);
    assert_eq!(resp2.objects[0].key(), "key-02");
}

#[test]
fn list_objects_start_at_is_inclusive() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 0).unwrap();

    for key in ["alpha", "beta", "gamma"] {
        store
            .put_object_meta(&PutObjectReq::Live(PutLiveObjectReq {
                bucket: trusted_bucket_name("bucket"),
                key: trusted_object_key(key),
                version_id: VersionId::Null,
                owner: test_owner(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::MIN,
                size: 0,
                etag: ObjectEtag::SinglePart([0; 8]),
                ec: EcShape { k: 4, m: 2 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: metadata_only_test_encryption(),
            }))
            .unwrap();
    }

    let resp = store
        .list_objects(&ListObjectsReq {
            bucket: trusted_bucket_name("bucket"),
            prefix: None,
            start_after: None,
            start_at: Some(trusted_object_key("beta")),
            max_keys: 10,
        })
        .unwrap();

    assert_eq!(resp.objects.len(), 2);
    assert_eq!(resp.objects[0].key(), "beta");
    assert_eq!(resp.objects[1].key(), "gamma");
}

#[test]
fn object_layout_schema_rejects_invalid_discriminant() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    store
        .put_object_meta(&PutObjectReq::Live(PutLiveObjectReq {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner: test_owner(),
            acl_grants: AclGrants::default(),
            public_read: false,
            generation_id: GenerationId::MIN,
            ec: EcShape { k: 4, m: 2 },
            size: 100,
            etag: ObjectEtag::SinglePart([1, 2, 3, 0, 0, 0, 0, 0]),
            layout: ObjectLayout::Standard,
            tags: None,
            metadata_blob: None,
            system_metadata_blob: None,
            object_lock: ObjectLockState::default(),
            encryption: metadata_only_test_encryption(),
        }))
        .unwrap();

    let err = store
        .conn
        .execute(
            "UPDATE objects SET data_layout = 99 WHERE bucket = ?1 AND key = ?2",
            params![bucket, key],
        )
        .unwrap_err();
    assert!(
        matches!(err, rusqlite::Error::SqliteFailure(_, _)),
        "expected SQLite constraint failure, got: {err:?}"
    );

    let object = store.get_object_meta(&bucket, &key).unwrap();
    assert_eq!(object.as_live().unwrap().layout, ObjectLayout::Standard);
}

#[test]
fn stored_object_tags_reject_noncanonical_xml_when_decoded() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    store
        .put_object_meta(&PutObjectReq::Live(PutLiveObjectReq {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: VersionId::Null,
            owner: test_owner(),
            acl_grants: AclGrants::default(),
            public_read: false,
            generation_id: GenerationId::MIN,
            ec: EcShape { k: 4, m: 2 },
            size: 100,
            etag: ObjectEtag::SinglePart([1, 2, 3, 0, 0, 0, 0, 0]),
            layout: ObjectLayout::Standard,
            tags: Some(SerializedTagSet::default()),
            metadata_blob: None,
            system_metadata_blob: None,
            object_lock: ObjectLockState::default(),
            encryption: metadata_only_test_encryption(),
        }))
        .unwrap();

    for invalid in std::iter::once("<Tagging><TagSet></TagSet></Tagging>".to_owned())
        .chain(crate::types::noncurrent_tag_frames())
    {
        store
            .conn
            .execute(
                "UPDATE objects SET tags = ?1 WHERE bucket = ?2 AND key = ?3",
                params![invalid, bucket, key],
            )
            .unwrap();

        let err = store.get_object_meta(&bucket, &key).unwrap_err();
        assert!(
            matches!(err, MetadataError::Db { .. }),
            "expected database error for noncanonical object tags, got: {err:?}"
        );
    }
}

#[test]
fn stored_bucket_tags_reject_noncanonical_xml_when_decoded() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let bucket = trusted_bucket_name("bucket");
    create_probe_bucket_direct(&store, &bucket);
    let tags = SerializedBucketTagSet::from_tag_set(
        s3_types::TagSet::from_pairs(
            vec![("key".to_string(), "value".to_string())],
            s3_types::MAX_BUCKET_TAGS,
        )
        .unwrap(),
    )
    .unwrap();
    PgMetadataStore::put_bucket_subresource(&store, &bucket, PutBucketSubresource::tagging(&tags))
        .unwrap();

    for invalid in std::iter::once(
        "<Tagging><TagSet><Tag><Key>key</Key><Value>value</Value></Tag></TagSet></Tagging>"
            .to_owned(),
    )
    .chain(crate::types::noncurrent_tag_frames())
    {
        store
            .conn
            .execute(
                "UPDATE bucket_subresources SET body = ?1 WHERE bucket_name = ?2 AND kind = ?3",
                params![invalid, bucket, BucketSubresourceKind::Tagging as u8 as i64,],
            )
            .unwrap();

        let err = PgMetadataStore::get_bucket_subresource(
            &store,
            &bucket,
            BucketSubresourceKind::Tagging,
        )
        .unwrap_err();
        assert!(
            matches!(err, MetadataError::Db { .. }),
            "expected database error for noncanonical bucket tags, got: {err:?}"
        );
    }
}

#[test]
fn stored_bucket_tag_rows_reject_aux_for_live_and_tombstone_rows() {
    for tombstone in [false, true] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let bucket = trusted_bucket_name(if tombstone {
            "stored-bucket-tag-tombstone-aux"
        } else {
            "stored-live-bucket-tag-aux"
        });
        create_probe_bucket_direct(&store, &bucket);
        put_probe_bucket_tags_direct(&store, &bucket);
        if tombstone {
            PgMetadataStore::delete_bucket_subresource(
                &store,
                &bucket,
                BucketSubresourceKind::Tagging,
            )
            .unwrap();
        }
        store
            .conn
            .execute(
                "UPDATE bucket_subresources SET aux_int_1 = 0 \
                 WHERE bucket_name = ?1 AND kind = ?2",
                params![bucket, BucketSubresourceKind::Tagging as u8 as i64,],
            )
            .unwrap();

        let err = PgMetadataStore::get_bucket_subresource(
            &store,
            &bucket,
            BucketSubresourceKind::Tagging,
        )
        .unwrap_err();
        assert!(
            matches!(err, MetadataError::Db { .. }),
            "expected invalid bucket-tag aux to fail closed, got: {err:?}"
        );
    }
}

#[test]
fn stored_acl_grants_require_current_canonical_representation() {
    let canonical = "ARGMIN-ACL-GRANTS/2\ngroup:all_users:READ\n";
    let parsed = PgStore::parse_acl_grants(canonical.to_string(), 0, "ACL grants").unwrap();
    assert_eq!(
        s3_types::StoredAclGrants::from_grants(&parsed).as_storage_str(),
        canonical
    );

    for noncanonical in [
        "group:all_users:READ\n",
        "ARGMIN-ACL-GRANTS/1\ngroup:all_users:READ\n",
        "ARGMIN-ACL-GRANTS/3\ngroup:all_users:READ\n",
        "ARGMIN-ACL-GRANTS/2\ngroup:all_users:READ",
        "ARGMIN-ACL-GRANTS/2\ngroup:all_users:WRITE\ngroup:all_users:READ\n",
    ] {
        assert!(matches!(
            PgStore::parse_acl_grants(noncanonical.to_string(), 0, "ACL grants"),
            Err(rusqlite::Error::FromSqlConversionFailure(..))
        ));
    }
}

#[test]
fn malformed_object_segment_okh_is_rejected_when_decoded() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO object_segments \
             (bucket, key, version_id, segment_index, size, segment_crc64, segment_okh, \
              segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES ('bucket', 'key', 0, 0, 100, 99, X'AABB', 1, 0, 1, 4, 2)",
            [],
        )
        .unwrap();

    let err = store
        .get_object_segments(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            VersionId::Null,
        )
        .unwrap_err();
    assert!(
        matches!(err, MetadataError::Db { .. }),
        "expected database error for malformed OKH, got: {err:?}"
    );
}

#[test]
fn malformed_multipart_segment_okh_is_rejected_when_decoded() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let upload_id = crate::tests::multipart_upload_id("mpu-bad");
    store
        .conn
        .execute(
            "INSERT INTO multipart_part_segments \
             (bucket, key, upload_id, version_id, part_number, segment_index, size, segment_crc64, \
              segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, ec_k, ec_m) \
             VALUES ('bucket', 'key', ?1, 0, 1, 0, 100, 99, X'AABB', 1, 0, 1, 4, 2)",
            params![upload_id],
        )
        .unwrap();

    let err = store
        .get_all_multipart_part_segments_for_upload(&upload_id)
        .unwrap_err();
    assert!(
        matches!(err, MetadataError::Db { .. }),
        "expected database error for malformed multipart segment OKH, got: {err:?}"
    );
}

#[test]
fn object_schema_rejects_delete_marker_with_object_lock_state() {
    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    let err = store
        .conn
        .execute(
            "INSERT INTO objects \
             (bucket, key, version_id, generation_id, size, etag, etag_kind, last_modified, storage_class, ec_k, ec_m, status, data_layout, parts_count, metadata_blob, system_metadata_blob, encryption_type, encryption_state, owner_principal, owner_canonical_id, acl_grants, public_read, object_lock_retention_mode, object_lock_retain_until_ms, object_lock_legal_hold) \
             VALUES (?1, ?2, ?3, NULL, 0, zeroblob(0), 0, ?4, 0, 0, 0, 1, 0, NULL, NULL, NULL, NULL, NULL, ?5, ?6, '', 0, 0, 1900000000, 2)",
            params![
                "bucket",
                "key",
                1_i64,
                0_i64,
                "owner",
                CanonicalUserId::from_principal("owner").as_str(),
            ],
        )
        .unwrap_err();
    assert!(matches!(
        err,
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: rusqlite::ffi::ErrorCode::ConstraintViolation,
                ..
            },
            _
        )
    ));
}

#[test]
fn object_schema_accepts_only_encrypted_live_rows_and_payloadless_delete_markers() {
    let owner_id = CanonicalUserId::from_principal("owner");
    let encryption = crate::tests::metadata_only_test_encryption();
    let encryption_state = encryption.encode_state().unwrap();

    for (label, encryption_type, encryption_state) in [
        ("tag-zero-absent", Some(0_i64), None),
        ("tag-zero-present", Some(0_i64), Some(vec![1])),
        ("missing-type", None, Some(encryption_state.clone())),
        ("missing-state", Some(1_i64), None),
    ] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let error = store
            .conn
            .execute(
                "INSERT INTO objects \
                 (bucket, key, version_id, write_sequence, generation_id, size, etag, etag_kind, \
                  last_modified, ec_k, ec_m, status, data_layout, encryption_type, \
                  encryption_state, owner_principal, owner_canonical_id) \
                 VALUES ('bucket', ?1, 0, 1, 1, 0, X'', 0, 1, 1, 0, 0, 0, ?2, ?3, 'owner', ?4)",
                params![label, encryption_type, encryption_state, owner_id.as_str()],
            )
            .unwrap_err();
        assert!(matches!(
            error,
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error {
                    code: rusqlite::ffi::ErrorCode::ConstraintViolation,
                    ..
                },
                _
            )
        ));
    }

    for (label, encryption_type, encryption_state) in [
        (
            "marker-with-type",
            Some(encryption.encryption_type() as u8),
            None,
        ),
        ("marker-with-state", None, Some(encryption_state.clone())),
    ] {
        let tmp = test_util::tempdir();
        let store = PgStore::open(tmp.path(), 1).unwrap();
        let error = store
            .conn
            .execute(
                "INSERT INTO objects \
                 (bucket, key, version_id, write_sequence, generation_id, size, etag, etag_kind, \
                  last_modified, ec_k, ec_m, status, data_layout, encryption_type, \
                  encryption_state, owner_principal, owner_canonical_id) \
                 VALUES ('bucket', ?1, 1, 1, NULL, 0, X'', 0, 1, 0, 0, 1, 0, ?2, ?3, 'owner', ?4)",
                params![label, encryption_type, encryption_state, owner_id.as_str()],
            )
            .unwrap_err();
        assert!(matches!(
            error,
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error {
                    code: rusqlite::ffi::ErrorCode::ConstraintViolation,
                    ..
                },
                _
            )
        ));
    }

    let tmp = test_util::tempdir();
    let store = PgStore::open(tmp.path(), 1).unwrap();
    store
        .conn
        .execute(
            "INSERT INTO objects \
             (bucket, key, version_id, write_sequence, generation_id, size, etag, etag_kind, \
              last_modified, ec_k, ec_m, status, data_layout, encryption_type, encryption_state, \
              owner_principal, owner_canonical_id) \
             VALUES ('bucket', 'marker', 1, 1, NULL, 0, X'', 0, 1, 0, 0, 1, 0, NULL, NULL, \
                     'owner', ?1)",
            params![owner_id.as_str()],
        )
        .unwrap();
    assert!(matches!(
        store
            .get_object_version(
                &trusted_bucket_name("bucket"),
                &trusted_object_key("marker"),
                VersionId::Versioned(std::num::NonZeroU64::new(1).unwrap()),
            )
            .unwrap(),
        StoredObject::DeleteMarker(_)
    ));
}
