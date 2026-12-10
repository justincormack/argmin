// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

type RecordMutation = (&'static str, fn(&mut BucketWriteReservationRecord));

fn seed(store: &PgStore, target: Option<&str>) -> BucketWriteReservationRecord {
    let bucket = crate::tests::bucket_name("exact-reservation-release");
    store
        .create_bucket(
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
    let acquire = |id| DurableBucketWriteReservationAcquire {
        name: &bucket,
        reservation_id: id,
        owner_token: "owner-token",
        cluster_epoch: ClusterEpoch::INITIAL,
        operation_kind: if target.is_some() {
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
        } else {
            "bucket-write-snapshot"
        },
        created_at: 1_000,
        lease_deadline: 10_000,
        target_context: target,
    };
    store
        .acquire_durable_bucket_write_reservation(acquire("canary"))
        .unwrap();
    store
        .acquire_durable_bucket_write_reservation(acquire("target"))
        .unwrap()
}

#[test]
fn bucket_reservation_record_release_requires_every_exact_field() {
    for target in [None, Some("key")] {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let original = seed(&store, target);
        let before = store
            .durable_bucket_write_reservations(&original.bucket)
            .unwrap();
        // Each candidate changes exactly one field. Even the nullable target
        // must compare by value; SQL `= NULL` would break the positive canary.
        let changes: &[RecordMutation] = &[
            ("operation", |row| {
                row.operation_kind = "another-operation".into()
            }),
            ("created_at", |row| row.created_at += 1),
            ("target", |row| {
                row.target_context = Some("other-key".into())
            }),
            ("bucket", |row| {
                row.bucket = crate::tests::bucket_name("other-bucket")
            }),
            ("id", |row| row.reservation_id = "missing".into()),
            ("owner", |row| row.owner_token = "other-owner".into()),
            ("epoch", |row| {
                row.cluster_epoch = ClusterEpoch::new(2).unwrap()
            }),
            ("execution", |row| row.bucket_execution_generation += 1),
            ("incarnation", |row| row.bucket_incarnation_generation += 1),
            ("lease", |row| row.lease_deadline += 1),
        ];
        for (field, change) in changes {
            let mut crossed = original.clone();
            change(&mut crossed);
            assert_ne!(crossed, original, "{field}");
            let sql_changes = store.conn.total_changes();
            let result = store.release_durable_bucket_write_reservation(&crossed);
            assert!(
                matches!(
                    result,
                    Err(MetadataError::BucketWriteReservationNotFound { .. })
                ),
                "{field}: {result:?}"
            );
            assert_eq!(store.conn.total_changes(), sql_changes, "{field}");
            assert_eq!(
                store
                    .durable_bucket_write_reservations(&original.bucket)
                    .unwrap(),
                before,
                "{field}"
            );
        }
        if target.is_some() {
            let mut crossed = original.clone();
            crossed.target_context = None;
            let sql_changes = store.conn.total_changes();
            assert!(matches!(
                store.release_durable_bucket_write_reservation(&crossed),
                Err(MetadataError::BucketWriteReservationNotFound { .. })
            ));
            assert_eq!(store.conn.total_changes(), sql_changes);
            assert_eq!(
                store
                    .durable_bucket_write_reservations(&original.bucket)
                    .unwrap(),
                before
            );
        }
        store
            .release_durable_bucket_write_reservation(&original)
            .unwrap();
        let remaining = store
            .durable_bucket_write_reservations(&original.bucket)
            .unwrap();
        assert_eq!(remaining, vec![before[0].clone()]);
        assert_eq!(remaining[0].reservation_id, "canary");
    }
}

#[test]
fn bucket_reservation_record_release_preserves_renewal_while_proof_release_owns_identity() {
    let _clock = crate::clock::test_time_override_guard(1_000);
    let dir = test_util::tempdir();
    let store = PgStore::open(dir.path(), 0).unwrap();
    let original = seed(&store, Some("key"));
    let proof = BucketWriteReservationProof::from(&original);
    let renewed = store
        .heartbeat_durable_bucket_write_reservation(DurableBucketWriteReservationHeartbeat {
            name: &proof.bucket,
            reservation_id: &proof.reservation_id,
            owner_token: &proof.owner_token,
            cluster_epoch: proof.cluster_epoch,
            bucket_execution_generation: proof.bucket_execution_generation,
            bucket_incarnation_generation: proof.bucket_incarnation_generation,
            current_lease_deadline: proof.lease_deadline,
            lease_deadline: 20_000,
            now: 1_000,
        })
        .unwrap();
    assert_ne!(renewed.lease_deadline, original.lease_deadline);
    let before = store
        .durable_bucket_write_reservations(&original.bucket)
        .unwrap();
    let sql_changes = store.conn.total_changes();
    assert!(matches!(
        store.release_durable_bucket_write_reservation(&original),
        Err(MetadataError::BucketWriteReservationNotFound { .. })
    ));
    assert_eq!(store.conn.total_changes(), sql_changes);
    assert_eq!(
        store
            .durable_bucket_write_reservations(&original.bucket)
            .unwrap(),
        before
    );
    // Proof-based convergence deliberately ignores the renewable lease, but
    // never any of the immutable operation/creation/target identity fields.
    for field in ["operation", "created_at", "target"] {
        let mut crossed = proof.clone();
        match field {
            "operation" => crossed.operation_kind = "another-operation".into(),
            "created_at" => crossed.created_at += 1,
            "target" => crossed.target_context = Some("other-key".into()),
            _ => unreachable!(),
        }
        assert!(
            matches!(
                store.release_metadata_command_bucket_write_reservation(&crossed),
                Err(MetadataError::BucketWriteReservationConflict { .. })
            ),
            "{field}"
        );
        assert_eq!(store.conn.total_changes(), sql_changes, "{field}");
        assert_eq!(
            store
                .durable_bucket_write_reservations(&original.bucket)
                .unwrap(),
            before,
            "{field}"
        );
    }
    store
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    store
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    let remaining = store
        .durable_bucket_write_reservations(&original.bucket)
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].reservation_id, "canary");
    assert!(store
        .durable_bucket_write_reservation(&original.bucket, &original.reservation_id)
        .unwrap()
        .is_none());
}

#[test]
fn embedded_proof_release_expires_after_sqlite_inspection_without_mutation() {
    use crate::node_client::RetainedBucketWriteReservationNodeClient;
    use crate::node_runtime::client_facade::LocalStorageNodeClient;
    use crate::BucketSnapshotLoadError;

    for already_absent in [false, true] {
        let dir = test_util::tempdir();
        let node = Arc::new(crate::node::SharedStorageNode::open(dir.path(), &[0]).unwrap());
        let client = LocalStorageNodeClient::new(NodeId::new(0), Arc::clone(&node));
        let record = seed(&node.get_pg(0).unwrap(), Some("key"));
        let proof = BucketWriteReservationProof::from(&record);
        if already_absent {
            node.get_pg(0)
                .unwrap()
                .release_metadata_command_bucket_write_reservation(&proof)
                .unwrap();
        }
        let observe = || {
            let pg = node.get_pg(0).unwrap();
            assert!(pg.conn.is_autocommit());
            (
                pg.conn.total_changes(),
                pg.metadata_checkpoint_table_blocks().unwrap(),
                pg.metadata_command_replica_state().unwrap(),
            )
        };
        let before = observe();
        let reached = Arc::new(AtomicBool::new(false));
        let hook_reached = Arc::clone(&reached);
        let deadline = Instant::now() + Duration::from_secs(1);
        let route = client
            .open_retained_bucket_write_reservation_route(
                node.bucket_metadata_pg_for(&proof.bucket),
                &proof.bucket,
            )
            .unwrap();
        let error = PgStore::test_with_before_proof_release_effect_hook(
            move |in_transaction, captured| {
                assert!(in_transaction, "must hold SQLite writer serialization");
                assert_eq!(
                    captured,
                    Some(deadline),
                    "do not rebase the caller's cutoff"
                );
                hook_reached.store(true, Ordering::SeqCst);
                while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
                    std::thread::sleep(remaining);
                }
            },
            || route.release_metadata_command_bucket_write_reservation_until(&proof, deadline),
        )
        .unwrap_err();
        assert!(reached.load(Ordering::SeqCst));
        assert!(
            matches!(
                error,
                BucketSnapshotLoadError::Store(StoreError::OperationDeadlineExceeded {
                    context: "release metadata command bucket write reservation"
                })
            ),
            "{error:?}"
        );
        assert_eq!(
            observe(),
            before,
            "no DELETE, not merely a rolled-back deletion"
        );

        let retry_deadline = Instant::now() + Duration::from_secs(30);
        route
            .release_metadata_command_bucket_write_reservation_until(&proof, retry_deadline)
            .unwrap();
        let after = observe();
        assert_eq!(after.0, before.0 + u64::from(!already_absent));
        route
            .release_metadata_command_bucket_write_reservation_until(&proof, retry_deadline)
            .unwrap();
        assert_eq!(
            observe(),
            after,
            "exact absence confirmation must not mutate"
        );
        let remaining = node
            .get_pg(0)
            .unwrap()
            .durable_bucket_write_reservations(&record.bucket)
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].reservation_id, "canary");
    }
}

#[test]
fn bucket_reservation_proof_release_preserves_only_a_valid_unchanged_prefix() {
    use crate::node_runtime::pg_store::CompleteSettledPrefixError;

    for case in ["warm", "cold", "stale", "failed commit", "extra write"] {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let record = seed(&store, Some("key"));
        let proof = BucketWriteReservationProof::from(&record);
        let topology = crate::PgTopology::new(&[0]).unwrap();
        let inspect = || {
            store
                .inspect_complete_settled_prefix(0, ClusterEpoch::INITIAL, &topology)
                .and_then(|read| {
                    let state = *read.prefix();
                    read.finish()?;
                    Ok(state)
                })
        };
        if case == "extra write" {
            store.conn.execute_batch(
                "CREATE TEMP TRIGGER extra_release_write AFTER DELETE ON bucket_write_reservations
                 BEGIN UPDATE bucket_write_reservations SET lease_deadline = lease_deadline + 1
                       WHERE reservation_id = 'canary'; END",
            ).unwrap();
        }
        let state = if case == "cold" {
            assert!(matches!(
                inspect(),
                Err(CompleteSettledPrefixError::ValidationRequired)
            ));
            None
        } else {
            store.refresh_metadata_command_state_digest().unwrap();
            let state = store
                .recover_complete_command_state(
                    crate::node_runtime::pg_store::PgStoreRecoveryContext::for_node(
                        crate::NodeId::new(0),
                    ),
                    &topology,
                )
                .unwrap();
            assert_eq!(inspect().unwrap(), state);
            Some(state)
        };
        if case == "stale" {
            store
                .conn
                .execute(
                    "UPDATE bucket_write_reservations SET lease_deadline = lease_deadline + 1
                 WHERE reservation_id = 'canary'",
                    [],
                )
                .unwrap();
        }
        if case == "failed commit" {
            store
                .fail_next_metadata_txn_commit
                .store(true, Ordering::Relaxed);
        }
        let changes = store.conn.total_changes();
        let result = store.release_metadata_command_bucket_write_reservation(&proof);
        assert_eq!(
            result.is_err(),
            case == "failed commit",
            "{case}: {result:?}"
        );
        assert_eq!(
            store
                .durable_bucket_write_reservation(&proof.bucket, &proof.reservation_id)
                .unwrap()
                .is_some(),
            case == "failed commit",
            "{case}",
        );
        if case == "warm" {
            assert_eq!(inspect().unwrap(), state.unwrap());
            assert_eq!(store.conn.total_changes(), changes + 1);
            store
                .release_metadata_command_bucket_write_reservation(&proof)
                .unwrap();
            assert_eq!(inspect().unwrap(), state.unwrap());
            assert_eq!(
                store.conn.total_changes(),
                changes + 1,
                "absent retry does not write"
            );
        } else {
            assert!(
                matches!(
                    inspect(),
                    Err(CompleteSettledPrefixError::ValidationRequired)
                ),
                "{case}"
            );
        }
    }
}

#[test]
fn bucket_reservation_proof_release_unwind_and_commit_failure_keep_retryable_state() {
    let dir = test_util::tempdir();
    let store = PgStore::open(dir.path(), 0).unwrap();
    let record = seed(&store, Some("key"));
    let proof = BucketWriteReservationProof::from(&record);
    let before = store.metadata_checkpoint_table_blocks().unwrap();
    let reached = Arc::new(AtomicBool::new(false));
    let hook_reached = Arc::clone(&reached);
    let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        PgStore::test_with_before_proof_release_effect_hook(
            move |in_transaction, _| {
                assert!(in_transaction);
                hook_reached.store(true, Ordering::SeqCst);
                panic!("interrupt proof release before DELETE");
            },
            || store.release_metadata_command_bucket_write_reservation(&proof),
        )
    }));
    assert!(interrupted.is_err());
    assert!(reached.load(Ordering::SeqCst));
    assert!(store.conn.is_autocommit());
    assert_eq!(store.metadata_checkpoint_table_blocks().unwrap(), before);
    store
        .fail_next_metadata_txn_commit
        .store(true, Ordering::Relaxed);
    assert!(store
        .release_metadata_command_bucket_write_reservation(&proof)
        .is_err());
    assert!(store.conn.is_autocommit());
    assert_eq!(store.metadata_checkpoint_table_blocks().unwrap(), before);
    store.require_usable_connection().unwrap();
    drop(store);
    let reopened = PgStore::open(dir.path(), 0).unwrap();
    assert_eq!(reopened.metadata_checkpoint_table_blocks().unwrap(), before);
    reopened
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    reopened
        .release_metadata_command_bucket_write_reservation(&proof)
        .unwrap();
    let remaining = reopened
        .durable_bucket_write_reservations(&record.bucket)
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].reservation_id, "canary");
}

#[test]
fn bucket_reservation_proof_release_retires_connection_on_unconfirmed_rollback() {
    for unwind in [false, true] {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let record = seed(&store, Some("key"));
        let proof = BucketWriteReservationProof::from(&record);
        let before = store.metadata_checkpoint_table_blocks().unwrap();
        let writes = store.conn.total_changes();
        store.test_fail_metadata_command_rollbacks(1);
        if unwind {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                PgStore::test_with_before_proof_release_effect_hook(
                    |in_transaction, _| {
                        assert!(in_transaction);
                        panic!("interrupt release with unconfirmed rollback");
                    },
                    || store.release_metadata_command_bucket_write_reservation(&proof),
                )
            }));
            assert!(result.is_err());
        } else {
            let mut crossed = proof.clone();
            crossed.owner_token = "not-the-owner".into();
            let error = store
                .release_metadata_command_bucket_write_reservation(&crossed)
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    MetadataError::Db {
                        context: "metadata operation and rollback failed",
                        ..
                    }
                ),
                "{error:?}"
            );
            assert!(error
                .to_string()
                .contains("injected metadata-command rollback failure"));
        }
        assert!(
            !store.conn.is_autocommit(),
            "the failed rollback is not silently retried"
        );
        assert_eq!(store.conn.total_changes(), writes);
        assert!(store.require_usable_connection().is_err());
        assert!(matches!(
            store.release_metadata_command_bucket_write_reservation(&proof),
            Err(MetadataError::RouteEffectRejected {
                source: StoreError::Db {
                    context: "access retired PG metadata connection",
                    ..
                }
            })
        ));
        drop(store);
        let reopened = PgStore::open(dir.path(), 0).unwrap();
        reopened.require_usable_connection().unwrap();
        assert_eq!(reopened.metadata_checkpoint_table_blocks().unwrap(), before);
        reopened
            .release_metadata_command_bucket_write_reservation(&proof)
            .unwrap();
        assert_eq!(
            reopened
                .durable_bucket_write_reservations(&record.bucket)
                .unwrap()
                .len(),
            1
        );
    }
}
