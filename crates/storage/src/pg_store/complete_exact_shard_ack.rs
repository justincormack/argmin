// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The exact shard-acknowledgement transaction changes only local sidecar rows.

use super::*;
use crate::node_runtime::pg_store::metadata_transaction::{
    with_rollback_error, MetadataTransaction,
};
use crate::types::AdmittedRouteEffectFence;

#[cfg(test)]
type ShardAckEffectHook = Box<dyn FnOnce(bool)>;

#[cfg(test)]
thread_local! {
    static BEFORE_SHARD_ACK_EFFECT: std::cell::RefCell<Option<ShardAckEffectHook>> =
        const { std::cell::RefCell::new(None) };
}

impl PgStore {
    pub fn register_written_shards_batch_exact(
        &self,
        shards: &[(&ShardKey, WriteAck)],
    ) -> Result<(), StoreError> {
        self.register_written_shards_batch_exact_checked(shards, None)
    }

    pub(crate) fn register_written_shards_batch_exact_with_effect_fence(
        &self,
        shards: &[(&ShardKey, WriteAck)],
        effect_fence: AdmittedRouteEffectFence,
    ) -> Result<(), StoreError> {
        self.register_written_shards_batch_exact_checked(shards, Some(effect_fence))
    }

    #[cfg(test)]
    pub(crate) fn test_reject_shard_ack_insertion(&self) {
        self.conn
            .execute_batch(
                "CREATE TEMP TRIGGER reject_ack_insert BEFORE INSERT ON shards \
             BEGIN SELECT RAISE(ABORT, 'ack insertion boundary sentinel'); END;",
            )
            .unwrap();
    }

    #[cfg(test)]
    pub(crate) fn test_with_before_shard_ack_effect_hook<T>(
        hook: impl FnOnce(bool) + 'static,
        action: impl FnOnce() -> T,
    ) -> T {
        struct Reset(Option<ShardAckEffectHook>);
        impl Drop for Reset {
            fn drop(&mut self) {
                BEFORE_SHARD_ACK_EFFECT.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        let _reset = Reset(BEFORE_SHARD_ACK_EFFECT.with(|slot| slot.replace(Some(Box::new(hook)))));
        action()
    }

    fn register_written_shards_batch_exact_checked(
        &self,
        shards: &[(&ShardKey, WriteAck)],
        effect_fence: Option<AdmittedRouteEffectFence>,
    ) -> Result<(), StoreError> {
        observability::trace_scope!(
            TRACE_TARGET,
            "PgStore::register_written_shards_batch_exact",
            "pg_id={} shards={}",
            self.pg_id,
            shards.len()
        );
        let transaction = MetadataTransaction::begin_outer(
            self,
            "register written shards batch exact (begin txn)",
        )?;

        let mut prefix = effect_fence.map(|fence| {
            PrefixTransition::take(self, |entry| {
                entry.state.cluster_epoch == fence.cluster_epoch()
            })
        });
        let now = Self::now_secs() as i64;
        let result: Result<(), StoreError> = (|| {
            let mut lookup = self
                .conn
                .prepare_cached(
                    "SELECT data_size, crc64_nvme, status FROM shards WHERE shard_key = ?1",
                )
                .map_err(|e| StoreError::Db {
                    context: "register written shards batch exact (prepare lookup)",
                    source: e.into(),
                })?;
            let mut insert = self
                .conn
                .prepare_cached(
                    "INSERT INTO shards (shard_key, data_size, crc64_nvme, created_at, status) \
                     VALUES (?1, ?2, ?3, ?4, 0)",
                )
                .map_err(|e| StoreError::Db {
                    context: "register written shards batch exact (prepare insert)",
                    source: e.into(),
                })?;

            if let Some(fence) = effect_fence {
                fence.require_valid_for(fence.cluster_epoch())?;
            }

            if let Some(prefix) = &mut prefix {
                prefix.before_effect()?;
            }
            let changes_before = self.conn.total_changes();
            let mut inserted = 0;
            for (key, ack) in shards {
                let row: Option<(i64, i64, i64)> = lookup
                    .query_row(params![key.as_bytes().as_slice()], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })
                    .optional()
                    .map_err(|e| StoreError::Db {
                        context: "register written shards batch exact (lookup shard record)",
                        source: e.into(),
                    })?;

                #[cfg(test)]
                if let Some(hook) = BEFORE_SHARD_ACK_EFFECT.with(|slot| slot.borrow_mut().take()) {
                    hook(!self.conn.is_autocommit());
                }
                // Reads/SQLite admission can outlive the captured route. Check
                // beside every insertion (and exact retry), not only before
                // opening the transaction. The existing batch remains atomic.
                if let Some(fence) = effect_fence {
                    fence.require_valid_for(fence.cluster_epoch())?;
                }

                if let Some((actual_size, actual_crc, status)) = row {
                    let actual_size = actual_size as u64;
                    let actual_crc = actual_crc as u64;
                    if status == ShardStatus::Live as i64
                        && actual_size == ack.stored_size
                        && actual_crc == ack.crc64
                    {
                        continue;
                    }
                    return Err(StoreError::ShardAckMismatch {
                        shard: (*key).clone(),
                        expected_size: ack.stored_size,
                        expected_crc: ack.crc64,
                        actual_size,
                        actual_crc,
                    });
                }

                insert
                    .execute(params![
                        key.as_bytes().as_slice(),
                        ack.stored_size as i64,
                        ack.crc64 as i64,
                        now,
                    ])
                    .map_err(|e| StoreError::Db {
                        context: "register written shards batch exact (insert shard record)",
                        source: e.into(),
                    })?;
                inserted += 1;
            }

            if let Some(prefix) = &mut prefix {
                prefix.after_exact_sidecar_effect(changes_before, inserted)?;
            }
            Ok(())
        })();

        #[cfg(test)]
        let result = result.and_then(|()| {
            crate::node_runtime::pg_store::shards::transaction_tests::before_finish(self)
        });
        match result {
            Ok(()) => {
                transaction.commit("register written shards batch exact (commit txn)")?;
                if let Some(prefix) = prefix {
                    prefix.finish()?;
                }
                Ok(())
            }
            Err(error) => Err(with_rollback_error(error, transaction.rollback())),
        }
    }
}
