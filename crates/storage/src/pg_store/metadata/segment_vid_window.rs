// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Checked intervals for local consumption and replicated append floors.
//! An interval is a value, NOT write authority: it proves neither a replicated
//! window reservation nor issuer identity, placement, a deadline, or exclusion.

use std::num::NonZeroU32;

use rusqlite::{params, OptionalExtension};

use super::PgStore;
use crate::{
    error::{MetadataError, StoreError},
    metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload},
    node_runtime::traits::PgMetadataStore,
    types::{AdmittedRouteEffectFence, StreamSegmentPreparation},
    EcShape, GenerationId, NodeId, SessionId, StreamUploadSegmentRecord, StreamUploadState,
};

#[cfg(test)]
type AllocationEffectHook = Box<dyn FnOnce(bool)>;

#[cfg(test)]
thread_local! {
    static BEFORE_ALLOCATION_EFFECT: std::cell::RefCell<Option<AllocationEffectHook>> =
        const { std::cell::RefCell::new(None) };
}

fn exhausted_window() -> MetadataError {
    MetadataError::InvariantViolation {
        context: "allocate stream segment VID range",
        reason: "reserved range and next cursor must fit the SQLite integer domain".into(),
    }
}

/// Both bounds must be representable in SQLite: the exclusive end is itself the
/// persisted next-allocation cursor. In particular, allocating i64::MAX is not
/// valid even though that individual identity fits in a SQLite INTEGER.
#[derive(Debug)]
pub(super) struct CheckedSegmentVidWindow {
    start: GenerationId,
    end: GenerationId,
}

impl CheckedSegmentVidWindow {
    pub(super) fn start(&self) -> GenerationId {
        self.start
    }

    pub(super) fn end(&self) -> GenerationId {
        self.end
    }
}

pub(super) fn checked_segment_vid_window(
    start: GenerationId,
    count: NonZeroU32,
) -> Result<CheckedSegmentVidWindow, MetadataError> {
    let end = start
        .get()
        .checked_add(u64::from(count.get()))
        .filter(|end| *end <= i64::MAX as u64)
        .and_then(GenerationId::new)
        .ok_or_else(exhausted_window)?;
    Ok(CheckedSegmentVidWindow { start, end })
}

struct StreamSegmentPlacement<'a> {
    segment: &'a StreamUploadSegmentRecord,
    authority_valid_until_ms: Option<u64>,
}

impl PgStore {
    /// Acquire SQLite's write transaction before checking authority. A check
    /// before an implicit UPDATE transaction can expire while waiting for the
    /// database writer. This replaces that transaction, not a second commit.
    /// The caller also holds the PG lock across session/placement validation.
    pub(in crate::node_runtime) fn allocate_stream_segment_vid_for_admitted_append(
        &self,
        segment: &StreamUploadSegmentRecord,
        node_id: NodeId,
        allocation_fence: AdmittedRouteEffectFence,
        publication_fence: AdmittedRouteEffectFence,
    ) -> Result<Option<GenerationId>, MetadataError> {
        if segment.placement_cluster_epoch != allocation_fence.cluster_epoch()
            || segment.placement_cluster_epoch != publication_fence.cluster_epoch()
        {
            return Err(MetadataError::RouteEffectRejected {
                source: StoreError::RouteCapabilitySubjectMismatch {
                    operation: "record stream segment preparation",
                },
            });
        }
        let session_id = &segment.session_id;
        let placement = StreamSegmentPlacement {
            segment,
            // The issuer's route can expire before the coordinator's grant
            // does at the data participants. Persist the delegated upper bound.
            authority_valid_until_ms: publication_fence
                .deadline()
                .map(|deadline| deadline.authority_valid_until_ms()),
        };
        self.with_immediate_txn(
            "allocate stream segment VID (begin txn)",
            "allocate stream segment VID (commit txn)",
            |store| {
                store.allocate_stream_segment_vid_window_inner(
                        session_id,
                        NonZeroU32::MIN,
                        Some(segment.segment_index),
                        Some(placement),
                        || {
                            let local_issuer = store
                                .stream_allocation_issuer(node_id)
                                .map_err(|source| MetadataError::RouteEffectRejected { source })?;
                            if store.load_stream_allocation_issuer(session_id)? != local_issuer {
                                return Err(MetadataError::RouteEffectRejected {
                                    source: StoreError::PgAllocationLifetimeUnavailable {
                                        pg_id: store.pg_id,
                                    },
                                });
                            }
                            let expected_origin = (
                                segment.placement_cluster_epoch,
                                EcShape { k: segment.ec_k, m: segment.ec_m },
                            );
                            if store.load_stream_allocation_origin(session_id)? != expected_origin {
                                return Err(MetadataError::InvariantViolation {
                                    context: "prepare stream allocation origin",
                                    reason: "stream allocation placement differs from its creation route".into(),
                                });
                            }
                            // The cluster's pending drain is only a snapshot.
                            // Serialize this last check with pending installation
                            // so abort or completion can close stream allocation.
                            let pending = store
                                .pending_metadata_command_envelope_any_epoch(node_id.as_u32())
                                .map_err(|source| MetadataError::RouteEffectRejected { source })?;
                            let closes_stream = match pending.as_ref().map(MetadataCommandEnvelope::payload) {
                                Some(MetadataCommandPayload::AbortStreamUpload(abort)) => {
                                    let session = store.get_stream_upload(session_id)?;
                                    abort.matches_session(&session.bucket, &session.key, session_id)
                                }
                                Some(MetadataCommandPayload::AbortMultipartUpload(abort)) => {
                                    let session = store.get_stream_upload(session_id)?;
                                    abort.bucket == session.bucket && abort.key == session.key
                                        && matches!(session.target, crate::StreamUploadTarget::UploadPart { upload_id, .. }
                                            if upload_id == abort.upload_id)
                                }
                                Some(MetadataCommandPayload::CommitMultipartObject(commit)) => {
                                    let session = store.get_stream_upload(session_id)?;
                                    commit.object.bucket == session.bucket && commit.object.key == session.key
                                        && matches!(session.target, crate::StreamUploadTarget::UploadPart { upload_id, .. }
                                            if upload_id == commit.upload_id)
                                }
                                _ => false,
                            };
                            if closes_stream {
                                return Err(MetadataError::RouteEffectRejected {
                                    source: StoreError::MetadataCommandContention {
                                        context: "stream append preparation blocked by a pending abort or completion",
                                    },
                                });
                            }
                            #[cfg(test)]
                            if let Some(hook) =
                                BEFORE_ALLOCATION_EFFECT.with(|slot| slot.borrow_mut().take())
                            {
                                hook(!store.conn.is_autocommit());
                            }
                            allocation_fence
                                .require_valid_for(segment.placement_cluster_epoch)
                                .map_err(|source| MetadataError::RouteEffectRejected { source })
                        },
                    )
                    .map(|window| window.map(|window| window.start()))
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn stream_segment_preparation_matches(
        &self,
        segment: &StreamUploadSegmentRecord,
    ) -> Result<bool, MetadataError> {
        self.load_stream_segment_preparation(&segment.session_id)
            .map(|issued| issued.is_some_and(|issued| issued.matches_segment(segment)))
    }

    pub(crate) fn load_stream_segment_preparation(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<StreamSegmentPreparation>, MetadataError> {
        self.conn
            .prepare_cached(
                "SELECT prepared_segment_index, prepared_segment_vid, prepared_data_pg_id, \
                        prepared_placement_cluster_epoch, prepared_ec_k, prepared_ec_m, \
                        prepared_authority_valid_until_ms \
                 FROM stream_uploads WHERE session_id = ?1 AND prepared_segment_index IS NOT NULL",
            )
            .and_then(|mut stmt| {
                stmt.query_row([session_id.as_str()], |row| {
                    Ok(StreamSegmentPreparation {
                        segment_index: row.get(0)?,
                        segment_vid: Self::parse_generation_id(
                            row.get(1)?,
                            1,
                            "prepared_segment_vid",
                        )?,
                        data_pg_id: row.get(2)?,
                        placement_cluster_epoch: Self::parse_cluster_epoch(
                            row.get(3)?,
                            3,
                            "prepared_placement_cluster_epoch",
                        )?,
                        ec: EcShape {
                            k: row.get(4)?,
                            m: row.get(5)?,
                        },
                        authority_valid_until_ms: row.get(6)?,
                    })
                })
                .optional()
            })
            .map_err(|source| MetadataError::Db {
                context: "load stream segment preparation",
                source: source.into(),
            })
    }

    pub(crate) fn load_stream_published_segment_cutoff(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<u64>, MetadataError> {
        self.conn
            .prepare_cached(
                "SELECT published_segment_cutoff FROM stream_uploads WHERE session_id = ?1",
            )
            .and_then(|mut stmt| stmt.query_row([session_id.as_str()], |row| row.get(0)))
            .map_err(|source| MetadataError::Db {
                context: "load stream published segment cutoff",
                source: source.into(),
            })
    }

    #[cfg(test)]
    pub(crate) fn test_stream_segment_preparation_cutoff(
        &self,
        session_id: &SessionId,
    ) -> Option<u64> {
        self.load_stream_segment_preparation(session_id)
            .unwrap()
            .and_then(|prepared| prepared.authority_valid_until_ms)
    }

    #[cfg(test)]
    pub(crate) fn test_remove_stream_segment_preparation_cutoff(&self, session_id: &SessionId) {
        assert_eq!(
            self.conn
                .execute(
                    "UPDATE stream_uploads SET prepared_authority_valid_until_ms = NULL \
             WHERE session_id = ?1 AND prepared_authority_valid_until_ms IS NOT NULL",
                    [session_id.as_str()],
                )
                .unwrap(),
            1
        );
    }

    #[cfg(test)]
    pub(crate) fn test_remove_stream_published_segment_cutoff(&self, session_id: &SessionId) {
        assert_eq!(
            self.conn
                .execute(
                    "UPDATE stream_uploads SET published_segment_cutoff = NULL \
                     WHERE session_id = ?1 AND published_segment_cutoff IS NOT NULL",
                    [session_id.as_str()],
                )
                .unwrap(),
            1
        );
    }

    pub(super) fn advance_stream_segment_vid_floor(
        &self,
        segment: &StreamUploadSegmentRecord,
        window: &CheckedSegmentVidWindow,
        publication_cutoff: Option<u64>,
    ) -> Result<(), MetadataError> {
        let prepared_key_matches = segment.segment_okh
            == crate::stream_segment_key_hash(&segment.session_id, segment.segment_index);
        // Replica apply can advance the floor without a local issuance. Only
        // retire the row's preparation when the recorded manifest covers it.
        self.execute_cached_metadata(
            "UPDATE stream_uploads \
             SET next_segment_vid = MAX(next_segment_vid, ?8), \
                 published_segment_cutoff = CASE WHEN ?10 IS NULL THEN published_segment_cutoff \
                    ELSE MAX(COALESCE(published_segment_cutoff, 0), ?10) END, \
                 (prepared_segment_index, prepared_segment_vid, prepared_data_pg_id, \
                  prepared_placement_cluster_epoch, prepared_ec_k, prepared_ec_m, \
                  prepared_authority_valid_until_ms) = (\
                     SELECT iif(retire, NULL, prepared_segment_index), \
                            iif(retire, NULL, prepared_segment_vid), \
                            iif(retire, NULL, prepared_data_pg_id), \
                            iif(retire, NULL, prepared_placement_cluster_epoch), \
                            iif(retire, NULL, prepared_ec_k), \
                            iif(retire, NULL, prepared_ec_m), \
                            iif(retire, NULL, prepared_authority_valid_until_ms) \
                       FROM (SELECT ?9 AND prepared_segment_index = ?2 AND prepared_segment_vid = ?3 \
                                         AND prepared_data_pg_id = ?4 AND prepared_placement_cluster_epoch = ?5 \
                                         AND prepared_ec_k = ?6 AND prepared_ec_m = ?7 AS retire)\
                 ) WHERE session_id = ?1",
            params![
                segment.session_id.as_str(),
                segment.segment_index,
                segment.segment_vid.get(),
                segment.data_pg_id,
                segment.placement_cluster_epoch.get() as i64,
                segment.ec_k,
                segment.ec_m,
                window.end().get(),
                prepared_key_matches,
                publication_cutoff,
            ],
            "advance stream segment VID floor",
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_with_before_stream_segment_allocation_effect_hook<T>(
        hook: impl FnOnce(bool) + 'static,
        action: impl FnOnce() -> T,
    ) -> T {
        struct Reset(Option<AllocationEffectHook>);
        impl Drop for Reset {
            fn drop(&mut self) {
                BEFORE_ALLOCATION_EFFECT.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        let _reset =
            Reset(BEFORE_ALLOCATION_EFFECT.with(|slot| slot.replace(Some(Box::new(hook)))));
        action()
    }

    /// One outstanding local preparation, until its append is applied. This
    /// bounds speculative allocation only: replica cursors do not establish
    /// exclusive issuer continuity or durable cleanup authority.
    #[cfg(test)]
    pub(super) fn allocate_stream_segment_vid_for_append(
        &self,
        session_id: &SessionId,
        segment_index: u32,
    ) -> Result<Option<GenerationId>, MetadataError> {
        self.allocate_stream_segment_vid_window_inner(
            session_id,
            NonZeroU32::MIN,
            Some(segment_index),
            None,
            || Ok(()),
        )
        .map(|window| window.map(|window| window.start()))
    }

    /// Consumes a finite interval from this node's local allocator. It is not a
    /// replicated reserved end and cannot authorize replacement-primary reuse.
    /// This test-only arithmetic path checks bounds in its single UPDATE; Rust
    /// only projects the checked result. Production preparation must use the
    /// admitted transaction above, not this unfenced fixture path.
    #[cfg(test)]
    pub(super) fn allocate_stream_segment_vid_window(
        &self,
        session_id: &SessionId,
        count: NonZeroU32,
    ) -> Result<CheckedSegmentVidWindow, MetadataError> {
        self.allocate_stream_segment_vid_window_inner(session_id, count, None, None, || Ok(()))?
            .ok_or_else(exhausted_window)
    }

    fn allocate_stream_segment_vid_window_inner(
        &self,
        session_id: &SessionId,
        count: NonZeroU32,
        next_segment_index: Option<u32>,
        placement: Option<StreamSegmentPlacement<'_>>,
        validate_effect: impl FnOnce() -> Result<(), MetadataError>,
    ) -> Result<Option<CheckedSegmentVidWindow>, MetadataError> {
        let count_sql = i64::from(count.get());
        let mut statement = self
            .conn
            .prepare_cached(
                "UPDATE stream_uploads \
             SET next_segment_vid = next_segment_vid + ?3, \
                 prepared_segment_index = CASE WHEN ?7 IS NULL THEN prepared_segment_index ELSE ?5 END, \
                 prepared_segment_vid = COALESCE(?7, prepared_segment_vid), \
                 prepared_data_pg_id = COALESCE(?8, prepared_data_pg_id), \
                 prepared_placement_cluster_epoch = COALESCE(?9, prepared_placement_cluster_epoch), \
                 prepared_ec_k = COALESCE(?10, prepared_ec_k), \
                 prepared_ec_m = COALESCE(?11, prepared_ec_m), \
                 prepared_authority_valid_until_ms = CASE WHEN ?7 IS NULL \
                     THEN prepared_authority_valid_until_ms ELSE ?12 END \
             WHERE session_id = ?1 AND state = ?2 AND next_segment_vid <= ?4 \
             AND (?7 IS NULL OR (next_segment_vid = ?7 AND prepared_segment_index IS NULL)) \
             AND (?5 IS NULL OR (\
                 ?5 < ?6 AND \
                 ?5 = (SELECT COALESCE(MAX(segment_index) + 1, 0) \
                       FROM stream_upload_segments WHERE session_id = ?1) AND \
                 next_segment_vid - 1 = (SELECT COALESCE(MAX(segment_vid), 0) \
                                        FROM stream_upload_segments WHERE session_id = ?1)\
             )) \
             RETURNING next_segment_vid - ?3",
            )
            .map_err(|source| MetadataError::Db {
                context: "prepare stream segment VID allocation",
                source: source.into(),
            })?;
        // Keep validation after statement preparation and authority reads, and
        // directly before the first mutating statement in the held transaction.
        validate_effect()?;
        let segment = placement.as_ref().map(|placement| placement.segment);
        let allocated = (|| -> rusqlite::Result<Option<GenerationId>> {
            let mut rows = statement.query(params![
                session_id.as_str(),
                StreamUploadState::InProgress as u8,
                count_sql,
                i64::MAX - count_sql,
                next_segment_index,
                crate::payload_limits::MAX_STREAM_SEGMENTS,
                segment.map(|segment| segment.segment_vid.get()),
                segment.map(|segment| segment.data_pg_id),
                segment.map(|segment| segment.placement_cluster_epoch.get()),
                segment.map(|segment| segment.ec_k),
                segment.map(|segment| segment.ec_m),
                placement.and_then(|placement| placement.authority_valid_until_ms),
            ])?;
            let allocated = rows
                .next()?
                .map(|row| Self::parse_generation_id(row.get::<_, i64>(0)?, 0, "next_segment_vid"))
                .transpose()?;
            // RETURNING supplies a value before statement completion. Step to
            // DONE so a deferred constraint/commit failure cannot be ignored by
            // dropping a statement after its first row.
            if rows.next()?.is_some() {
                return Err(rusqlite::Error::QueryReturnedMoreThanOneRow);
            }
            Ok(allocated)
        })()
        .map_err(|source| MetadataError::Db {
            context: "allocate stream segment VID",
            source: source.into(),
        })?;
        match allocated {
            Some(start) => checked_segment_vid_window(start, count).map(Some),
            None => match self.get_stream_upload(session_id) {
                Ok(session) if session.state == StreamUploadState::InProgress => {
                    if session.next_segment_vid.get() > (i64::MAX - count_sql) as u64 {
                        Err(exhausted_window())
                    } else {
                        Ok(None)
                    }
                }
                Ok(session) => Err(MetadataError::StreamSessionNotInProgress {
                    state: session.state as u8,
                }),
                Err(error) => Err(error),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_command::{
        AppendStreamSegmentCommand, MetadataCommandEnvelope, MetadataCommandId,
        MetadataCommandLogIndex, MetadataCommandPayload,
    };
    use crate::{BucketName, CreateStreamUploadReq, ObjectKey, StreamUploadTarget};

    impl PgStore {
        fn test_allocate_stream_segment_vid_for_admitted_append(
            &self,
            segment: &StreamUploadSegmentRecord,
            node_id: NodeId,
            effect_fence: AdmittedRouteEffectFence,
        ) -> Result<Option<GenerationId>, MetadataError> {
            self.allocate_stream_segment_vid_for_admitted_append(
                segment,
                node_id,
                effect_fence,
                effect_fence,
            )
        }
    }

    fn session(store: &PgStore, hex: &str) -> SessionId {
        let session_id = SessionId::try_from(hex.repeat(16)).unwrap();
        store
            .create_stream_upload(&CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: BucketName::try_from("window-bucket").unwrap(),
                key: ObjectKey::try_from("object").unwrap(),
                target: StreamUploadTarget::PutObject,
                encryption: crate::tests::metadata_only_test_encryption(),
            })
            .unwrap();
        session_id
    }

    fn prepared_segment(session_id: &SessionId, index: u32, vid: u64) -> StreamUploadSegmentRecord {
        StreamUploadSegmentRecord {
            session_id: session_id.clone(),
            segment_index: index,
            size: 64,
            segment_crc64: 0,
            payload_crc64: 0,
            segment_okh: crate::stream_segment_key_hash(session_id, index),
            segment_vid: GenerationId::new(vid).unwrap(),
            data_pg_id: 0,
            placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
            ec_k: 2,
            ec_m: 1,
            shard_integrity: None,
        }
    }

    // Metadata-only command fixture: no ciphertext or physical shards are written.
    fn append_command(
        store: &PgStore,
        session_id: &SessionId,
        segment_vid: u64,
        log_index: u64,
    ) -> MetadataCommandEnvelope {
        let session = store.get_stream_upload(session_id).unwrap();
        let ec = crate::EcShape { k: 2, m: 1 };
        let size = 64;
        let stored_size = session.encryption.segment_stored_size(size).unwrap();
        let (segment_crc64, shard_integrity) =
            crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(ec, stored_size);
        MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                crate::ClusterEpoch::INITIAL,
                crate::PgId::new(0),
                MetadataCommandLogIndex::new(log_index).unwrap(),
            ),
            MetadataCommandPayload::AppendStreamSegment(Box::new(AppendStreamSegmentCommand {
                publication_cutoff: Some(31_000),
                bucket: session.bucket,
                key: session.key,
                target: session.target,
                segment: crate::StreamUploadSegmentRecord {
                    session_id: session_id.clone(),
                    segment_index: 0,
                    size,
                    segment_crc64,
                    payload_crc64: 0,
                    segment_okh: crate::stream_segment_key_hash(session_id, 0),
                    segment_vid: GenerationId::new(segment_vid).unwrap(),
                    data_pg_id: 0,
                    placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                    ec_k: ec.k,
                    ec_m: ec.m,
                    shard_integrity: Some(shard_integrity),
                },
            })),
        )
    }

    #[test]
    fn fresh_append_requires_a_finite_issued_cutoff_on_primary_and_replica() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let id = session(&store, "11");
        let bounded = append_command(&store, &id, 1, 1);
        let MetadataCommandPayload::AppendStreamSegment(mut append) = bounded.payload().clone()
        else {
            unreachable!();
        };
        append.publication_cutoff = None;
        let unbounded = MetadataCommandEnvelope::new(
            bounded.id(),
            MetadataCommandPayload::AppendStreamSegment(append.clone()),
        );
        store.refresh_metadata_command_state_digest().unwrap();
        let before = store.metadata_command_replica_state().unwrap();

        // Without issuer-local evidence a replica must still reject a fresh
        // append command that has no finite grant.
        assert!(store
            .apply_metadata_command_and_record(0, &unbounded)
            .is_err());
        assert_eq!(store.metadata_command_replica_state().unwrap(), before);

        assert_eq!(
            store
                .test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::unbounded(crate::ClusterEpoch::INITIAL),
                )
                .unwrap(),
            Some(GenerationId::MIN)
        );
        let issued = store.load_stream_segment_preparation(&id).unwrap().unwrap();
        assert_eq!(issued.authority_valid_until_ms, None);
        assert!(matches!(
            store.stream_append_primary_publication_cutoff(&append),
            Err(crate::ObjectPgActionError::Metadata(
                MetadataError::InvariantViolation {
                    context: "append stream segment publication cutoff",
                    ..
                }
            ))
        ));
        for command in [&unbounded, &bounded] {
            assert!(store.apply_metadata_command_and_record(0, command).is_err());
            assert!(store.list_stream_segments(&id).unwrap().is_empty());
            assert_eq!(
                store.load_stream_segment_preparation(&id).unwrap(),
                Some(issued)
            );
            assert_eq!(
                store.load_stream_published_segment_cutoff(&id).unwrap(),
                None
            );
            assert_eq!(store.metadata_command_replica_state().unwrap(), before);
        }
    }

    #[test]
    fn primary_append_preparation_binds_cursor_vid_and_index_without_gating_replica_apply() {
        let _clock = crate::clock::test_time_override_guard(1_000);
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        store.refresh_metadata_command_state_digest().unwrap();
        let with_cutoff = |command: &MetadataCommandEnvelope, cutoff| {
            let MetadataCommandPayload::AppendStreamSegment(mut append) = command.payload().clone()
            else {
                unreachable!();
            };
            append.publication_cutoff = Some(cutoff);
            MetadataCommandEnvelope::new(
                command.id(),
                MetadataCommandPayload::AppendStreamSegment(append),
            )
        };
        let command = with_cutoff(&append_command(&store, &first, 1, 1), 31_000);
        let preflight = |store: &PgStore, command: &MetadataCommandEnvelope| {
            let MetadataCommandPayload::AppendStreamSegment(append) = command.payload() else {
                unreachable!();
            };
            store.stream_append_primary_publication_cutoff(append)
        };
        let observe = || {
            (
                store.get_stream_upload(&first).unwrap(),
                store.list_stream_segments(&first).unwrap(),
                store.load_stream_published_segment_cutoff(&first).unwrap(),
                store.metadata_command_replica_state().unwrap(),
                store
                    .max_metadata_command_log_index(crate::ClusterEpoch::INITIAL)
                    .unwrap(),
            )
        };
        let reject = |command: &MetadataCommandEnvelope| {
            let before = observe();
            assert!(matches!(
                preflight(&store, command),
                Err(crate::ObjectPgActionError::Store(
                    StoreError::RouteCapabilitySubjectMismatch {
                        operation: "stream append primary preparation",
                    }
                ))
            ));
            assert_eq!(observe(), before);
        };
        // Correct VID/index without a consumed local cursor is not preparation.
        reject(&command);
        let allocate = |index, vid, cutoff| {
            store.test_allocate_stream_segment_vid_for_admitted_append(
                &prepared_segment(&first, index, vid),
                NodeId::new(0),
                AdmittedRouteEffectFence::bounded(
                    crate::ClusterEpoch::INITIAL,
                    cutoff,
                    cutoff - 1_000,
                ),
            )
        };
        assert_eq!(allocate(0, 1, 31_000).unwrap(), Some(GenerationId::MIN));
        assert_eq!(preflight(&store, &command).unwrap(), Some(31_000));
        let MetadataCommandPayload::AppendStreamSegment(mut misplaced) = command.payload().clone()
        else {
            unreachable!();
        };
        misplaced.segment.data_pg_id = 7;
        let before = observe();
        assert!(matches!(
            store.stream_append_primary_publication_cutoff(&misplaced),
            Err(crate::ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "stream append placement subject",
                }
            ))
        ));
        assert_eq!(observe(), before);

        // Owner-local malformed allocator state: a matching cursor is not enough
        // if a second local slot was consumed without committing the first.
        store.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        store
            .allocate_stream_segment_vid_window(&first, NonZeroU32::MIN)
            .unwrap();
        let skipped = append_command(&store, &first, 2, 1);
        reject(&skipped);
        store.conn.execute_batch("ROLLBACK").unwrap();
        preflight(&store, &command).unwrap();
        let before = observe();
        let wrong_cutoff = with_cutoff(&command, 21_000);
        assert!(store
            .apply_metadata_command_and_record(0, &wrong_cutoff)
            .is_err());
        assert_eq!(observe(), before);
        store
            .apply_metadata_command_and_record(0, &command)
            .unwrap();
        assert_eq!(allocate(1, 2, 21_000).unwrap(), GenerationId::new(2));

        let MetadataCommandPayload::AppendStreamSegment(mut second) = skipped.payload().clone()
        else {
            unreachable!();
        };
        second.segment.segment_index = 2;
        let crossed_index = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                crate::ClusterEpoch::INITIAL,
                crate::PgId::new(0),
                MetadataCommandLogIndex::new(2).unwrap(),
            ),
            MetadataCommandPayload::AppendStreamSegment(second.clone()),
        );
        // Cursor and VID match; only the next segment index is crossed.
        reject(&crossed_index);
        second.segment.segment_index = 1;
        second.segment.segment_okh = crate::stream_segment_key_hash(&first, 1);
        second.publication_cutoff = Some(21_000);
        let second = MetadataCommandEnvelope::new(
            crossed_index.id(),
            MetadataCommandPayload::AppendStreamSegment(second),
        );
        preflight(&store, &second).unwrap();
        preflight(&store, &command).unwrap(); // Exact earlier append, cursor advanced.
        store.apply_metadata_command_and_record(0, &second).unwrap();
        preflight(&store, &command).unwrap();

        let replica_dir = test_util::tempdir();
        let replica = PgStore::open(replica_dir.path(), 0).unwrap();
        assert_eq!(session(&replica, "11"), first);
        replica.refresh_metadata_command_state_digest().unwrap();
        for command in [&command, &second] {
            assert!(
                preflight(&replica, command).is_err(),
                "replica has never prepared this append"
            );
            replica
                .apply_metadata_command_and_record(0, command)
                .unwrap();
            replica
                .apply_metadata_command_and_record(0, command)
                .unwrap();
        }
        assert_eq!(
            replica.list_stream_segments(&first).unwrap(),
            store.list_stream_segments(&first).unwrap()
        );
        assert_eq!(
            replica.get_stream_upload(&first).unwrap().next_segment_vid,
            store.get_stream_upload(&first).unwrap().next_segment_vid
        );
        for pg in [&store, &replica] {
            assert_eq!(
                pg.load_stream_published_segment_cutoff(&first).unwrap(),
                Some(31_000)
            );
        }
        let checkpoint = replica
            .metadata_command_checkpoint(0, crate::ClusterEpoch::INITIAL)
            .unwrap();
        let bytes =
            crate::storage_rpc::encode_metadata_command_checkpoint_payload(&checkpoint).unwrap();
        let destination_dir = test_util::tempdir();
        let dest = PgStore::open(destination_dir.path(), 0).unwrap();
        let checkpoint =
            crate::storage_rpc::decode_metadata_command_checkpoint_payload(&bytes).unwrap();
        dest.install_metadata_transfer_checkpoint_base(
            0,
            crate::ClusterEpoch::INITIAL,
            &checkpoint,
        )
        .unwrap();
        drop(dest);
        let reopened = PgStore::open(destination_dir.path(), 0).unwrap();
        assert_eq!(
            reopened
                .load_stream_published_segment_cutoff(&first)
                .unwrap(),
            Some(31_000)
        );
    }

    #[test]
    fn single_slot_preparation_lost_reply_reopen_and_append_replay() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let other = session(&store, "22");
        store.refresh_metadata_command_state_digest().unwrap();
        let other_before = store.get_stream_upload(&other).unwrap();
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 1)
                .unwrap(),
            None
        );
        assert_eq!(
            store.get_stream_upload(&first).unwrap().next_segment_vid,
            GenerationId::MIN
        );
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 0)
                .unwrap(),
            Some(GenerationId::MIN)
        );
        let consumed = store.get_stream_upload(&first).unwrap();
        drop(store);

        // Reopening preserves local consumption even if no preparation response
        // or append was delivered. This is not a replacement-replica proof.
        let store = PgStore::open(dir.path(), 0).unwrap();
        for index in [0, 1, crate::payload_limits::MAX_STREAM_SEGMENTS, u32::MAX] {
            assert_eq!(
                store
                    .allocate_stream_segment_vid_for_append(&first, index)
                    .unwrap(),
                None
            );
            assert_eq!(store.get_stream_upload(&first).unwrap(), consumed);
            assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
            assert!(store.list_stream_segments(&first).unwrap().is_empty());
        }
        let append = append_command(&store, &first, 1, 1);
        store.apply_metadata_command_and_record(0, &append).unwrap();
        // Lost append reply: replay must neither allocate nor rewind consumption.
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 1)
                .unwrap(),
            GenerationId::new(2)
        );
        let second_consumed = store.get_stream_upload(&first).unwrap();
        store.apply_metadata_command_and_record(0, &append).unwrap();
        store.apply_metadata_command(&append).unwrap();
        assert_eq!(store.get_stream_upload(&first).unwrap(), second_consumed);
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 1)
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 2)
                .unwrap(),
            None
        );
        assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
    }

    #[test]
    fn single_slot_preparation_rejects_update_failure_without_consumption() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let before = store.get_stream_upload(&first).unwrap();
        store.conn.execute_batch(
            "CREATE TEMP TRIGGER fail_consumption BEFORE UPDATE OF next_segment_vid ON stream_uploads \
             BEGIN SELECT RAISE(ABORT, 'injected allocation failure'); END"
        ).unwrap();
        assert!(matches!(
            store.allocate_stream_segment_vid_for_append(&first, 0),
            Err(MetadataError::Db { .. })
        ));
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        store
            .conn
            .execute_batch("DROP TRIGGER fail_consumption")
            .unwrap();
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 0)
                .unwrap(),
            Some(GenerationId::MIN)
        );
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 0)
                .unwrap(),
            None
        );
    }

    #[test]
    fn admitted_stream_allocation_expiry_precedes_sql_update() {
        let time = crate::clock::test_time_override_guard(1_000);
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let id = session(&store, "11");
        let before = store.get_stream_upload(&id).unwrap();
        let changes = store.conn.total_changes();
        let control = time.control();
        let error = PgStore::test_with_before_stream_segment_allocation_effect_hook(
            move |in_write_transaction| {
                assert!(in_write_transaction);
                control.set(4_500);
            },
            || {
                store.test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::bounded(crate::ClusterEpoch::INITIAL, 5_000, 4_000),
                )
            },
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                MetadataError::RouteEffectRejected {
                    source: StoreError::RouteMapExpired {
                        valid_until_ms: 5_000,
                        now_ms: 4_500,
                        ..
                    }
                }
            ),
            "{error:?}"
        );
        assert!(store.conn.is_autocommit());
        assert_eq!(
            store.conn.total_changes(),
            changes,
            "expiry must precede UPDATE, not just roll it back"
        );
        assert_eq!(store.get_stream_upload(&id).unwrap(), before);
        assert_eq!(
            store
                .test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::bounded(crate::ClusterEpoch::INITIAL, 8_000, 7_000),
                )
                .unwrap(),
            Some(GenerationId::MIN)
        );
    }

    #[test]
    fn admitted_stream_allocation_rejects_the_exact_pending_abort() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let id = session(&store, "11");
        let other = session(&store, "22");
        let before = store.get_stream_upload(&id).unwrap();
        let epoch = crate::ClusterEpoch::INITIAL;
        let abort = MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                epoch,
                crate::PgId::new(0),
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::AbortStreamUpload(Box::new(
                crate::metadata_command::AbortStreamUploadCommand {
                    published_segment_cutoff: None,
                    bucket: before.bucket.clone(),
                    key: before.key.clone(),
                    session_id: id.clone(),
                    staged_segments: Vec::new(),
                    prepared_segment: None,
                    stream_create_bucket_write_reservation: None,
                },
            )),
        );
        store.refresh_metadata_command_state_digest().unwrap();
        store
            .try_insert_pending_metadata_command_slot(0, &abort, Some(&before.bucket))
            .unwrap();
        let allocate = |session_id| {
            store.test_allocate_stream_segment_vid_for_admitted_append(
                &prepared_segment(session_id, 0, 1),
                NodeId::new(0),
                AdmittedRouteEffectFence::unbounded(epoch),
            )
        };
        assert!(matches!(
            allocate(&id),
            Err(MetadataError::RouteEffectRejected {
                source: StoreError::MetadataCommandContention { .. },
            })
        ));
        assert_eq!(store.get_stream_upload(&id).unwrap(), before);
        assert_eq!(allocate(&other).unwrap(), Some(GenerationId::MIN));
        store.record_metadata_command_abandoned(0, &abort).unwrap();
        assert!(store
            .remove_pending_metadata_command_slot(0, &abort)
            .unwrap());
        assert_eq!(allocate(&id).unwrap(), Some(GenerationId::MIN));

        // The issued slot changed while the published manifest stayed empty.
        let next_id = MetadataCommandId::new(
            epoch,
            crate::PgId::new(0),
            MetadataCommandLogIndex::new(2).unwrap(),
        );
        let stale = MetadataCommandEnvelope::new(next_id, abort.payload().clone());
        assert!(matches!(
            store.try_insert_pending_metadata_command_slot(0, &stale, Some(&before.bucket)),
            Err(StoreError::MetadataCommandPendingConflict {
                existing_log_index: 0,
                ..
            })
        ));
        let MetadataCommandPayload::AbortStreamUpload(mut refreshed) = stale.payload().clone()
        else {
            unreachable!();
        };
        refreshed.prepared_segment = store.load_stream_segment_preparation(&id).unwrap();
        assert!(refreshed.staged_segments.is_empty());
        assert!(refreshed.prepared_segment.is_some());
        let command = MetadataCommandEnvelope::new(
            next_id,
            MetadataCommandPayload::AbortStreamUpload(refreshed),
        );
        store
            .try_insert_pending_metadata_command_slot(0, &command, Some(&before.bucket))
            .unwrap();
    }

    #[test]
    fn admitted_stream_allocation_uses_one_write_transaction() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{Arc, Mutex};

        let dir = test_util::tempdir();
        let mut store = PgStore::open(dir.path(), 0).unwrap();
        let id = session(&store, "11");
        let statements = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured = Arc::clone(&statements);
        store
            .conn
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event {
                        if !sql.starts_with("--") {
                            captured.lock().unwrap().push(sql.to_owned());
                        }
                    }
                }),
            )
            .unwrap();
        assert_eq!(
            store
                .test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::unbounded(crate::ClusterEpoch::INITIAL),
                )
                .unwrap(),
            Some(GenerationId::MIN)
        );
        let observed = statements.lock().unwrap();
        let kinds = observed
            .iter()
            .map(|sql| sql.split_whitespace().next().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            ["BEGIN", "SELECT", "SELECT", "SELECT", "UPDATE", "COMMIT"],
            "{observed:?}"
        );
        assert_eq!(observed[0], "BEGIN IMMEDIATE");
        assert!(
            observed[1].starts_with("SELECT allocation_issuer_node, allocation_issuer_lifetime")
        );
        assert!(observed[2].contains("allocation_epoch, allocation_ec_k, allocation_ec_m"));
        assert!(observed[3].contains("FROM metadata_command_pending_slot"));
        assert!(observed[4].starts_with("UPDATE stream_uploads"));
        assert!(store.conn.is_autocommit());
    }

    #[test]
    fn admitted_stream_allocation_joins_existing_transaction() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let id = session(&store, "11");
        let before = store.get_stream_upload(&id).unwrap();
        store.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(
            store
                .test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::unbounded(crate::ClusterEpoch::INITIAL),
                )
                .unwrap(),
            Some(GenerationId::MIN)
        );
        assert!(
            !store.conn.is_autocommit(),
            "allocation must not commit its caller's transaction"
        );
        assert_eq!(
            store.get_stream_upload(&id).unwrap().next_segment_vid.get(),
            2
        );
        store.conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(store.get_stream_upload(&id).unwrap(), before);
    }

    #[test]
    fn admitted_stream_allocation_rolls_back_update_and_commit_failures() {
        for fail_commit in [false, true] {
            let dir = test_util::tempdir();
            let store = PgStore::open(dir.path(), 0).unwrap();
            let id = session(&store, "11");
            let before = store.get_stream_upload(&id).unwrap();
            if fail_commit {
                store.fail_next_metadata_txn_commit();
            } else {
                store.conn.execute_batch(
                    "CREATE TEMP TRIGGER fail_allocation BEFORE UPDATE OF next_segment_vid ON stream_uploads \
                     BEGIN SELECT RAISE(ABORT, 'injected allocation failure'); END"
                ).unwrap();
            }
            let allocate = || {
                store.test_allocate_stream_segment_vid_for_admitted_append(
                    &prepared_segment(&id, 0, 1),
                    NodeId::new(0),
                    AdmittedRouteEffectFence::unbounded(crate::ClusterEpoch::INITIAL),
                )
            };
            let error = allocate().unwrap_err();
            assert!(
                matches!(&error, MetadataError::Db { context, .. }
                    if *context == if fail_commit { "allocate stream segment VID (commit txn)" } else { "allocate stream segment VID" }
                ),
                "{error:?}"
            );
            assert!(store.conn.is_autocommit());
            assert_eq!(store.get_stream_upload(&id).unwrap(), before);
            if !fail_commit {
                store
                    .conn
                    .execute_batch("DROP TRIGGER fail_allocation")
                    .unwrap();
            }
            assert_eq!(allocate().unwrap(), Some(GenerationId::MIN));
            assert_eq!(allocate().unwrap(), None);
        }
    }

    #[test]
    fn single_slot_preparation_accepts_last_index_and_rejects_lookahead() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        // Metadata-only fixture; use the ordinary append apply transaction for
        // each row so the high index has a complete, coherent preceding prefix.
        for index in 0..crate::payload_limits::MAX_STREAM_SEGMENTS {
            let vid = store
                .allocate_stream_segment_vid_for_append(&first, index)
                .unwrap()
                .unwrap();
            assert_eq!(vid.get(), u64::from(index) + 1);
            let command = append_command(&store, &first, vid.get(), 1);
            let MetadataCommandPayload::AppendStreamSegment(mut append) = command.payload().clone()
            else {
                unreachable!()
            };
            append.segment.segment_index = index;
            store
                .apply_metadata_command(&MetadataCommandEnvelope::new(
                    command.id(),
                    MetadataCommandPayload::AppendStreamSegment(append),
                ))
                .unwrap();
        }
        let before = store.get_stream_upload(&first).unwrap();
        assert_eq!(store.list_stream_segments(&first).unwrap().len(), 640);
        assert_eq!(
            store
                .allocate_stream_segment_vid_for_append(&first, 640)
                .unwrap(),
            None
        );
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
    }

    #[test]
    fn stream_segment_vid_windows_append_rejects_unrepresentable_next_cursor() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let dir = test_util::tempdir();
        let mut store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let other = session(&store, "22");
        let before = store.get_stream_upload(&first).unwrap();
        let other_before = store.get_stream_upload(&other).unwrap();
        store.refresh_metadata_command_state_digest().unwrap();
        let replica_before = store.metadata_command_replica_state().unwrap();
        let digest_before = store.metadata_state_digest().unwrap();
        let mutations = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&mutations);
        store
            .conn
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event {
                        let sql = sql.trim_start();
                        if sql.starts_with("INSERT INTO stream_upload_segments")
                            || sql.starts_with("UPDATE stream_uploads")
                        {
                            observed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }),
            )
            .unwrap();
        for vid in [i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            let command = append_command(&store, &first, vid, 1);
            let decoded = crate::metadata_command::decode_metadata_command_envelope(
                &command.command_bytes(),
                &crate::node_runtime::MetadataCommandDecodeAuthority::new_for_test(),
            )
            .unwrap();
            assert_eq!(decoded, command);
            let result = store.apply_metadata_command_and_record(0, &decoded);
            assert!(
                matches!(
                    result,
                    Err(crate::BucketSnapshotLoadError::Metadata(
                        MetadataError::InvariantViolation {
                            context: "allocate stream segment VID range",
                            ..
                        }
                    ))
                ),
                "append must reject VID {vid} before mutation: {result:?}"
            );
            assert_eq!(mutations.load(Ordering::Relaxed), 0);
            assert_eq!(store.get_stream_upload(&first).unwrap(), before);
            assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
            assert!(store.list_stream_segments(&first).unwrap().is_empty());
            assert_eq!(
                store.metadata_command_replica_state().unwrap(),
                replica_before
            );
            assert_eq!(store.metadata_state_digest().unwrap(), digest_before);
            assert_eq!(
                store
                    .max_metadata_command_log_index(crate::ClusterEpoch::INITIAL)
                    .unwrap(),
                0
            );
        }

        // Positive control proves that the observer actually sees both writes;
        // rollback-only checks would miss mutation attempted before rejection.
        let valid = append_command(&store, &first, 7, 1);
        store.apply_metadata_command_and_record(0, &valid).unwrap();
        assert_eq!(mutations.load(Ordering::Relaxed), 2);
        assert_eq!(
            store
                .get_stream_upload(&first)
                .unwrap()
                .next_segment_vid
                .get(),
            8
        );
        assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
    }

    #[test]
    fn stream_segment_vid_windows_recovered_append_cannot_advance_invalid_pending_slot() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let other = session(&store, "22");
        let before = store.get_stream_upload(&first).unwrap();
        let other_before = store.get_stream_upload(&other).unwrap();
        store.refresh_metadata_command_state_digest().unwrap();
        let command = append_command(&store, &first, i64::MAX as u64, 1);
        store
            .try_insert_pending_metadata_command_slot(0, &command, Some(command.bucket_name()))
            .unwrap();
        let slot_before = store.pending_metadata_command_slot_any_epoch(0).unwrap();
        let replica_before = store.metadata_command_replica_state().unwrap();
        let digest_before = store.metadata_state_digest().unwrap();
        let log_before = store
            .max_metadata_command_log_index(crate::ClusterEpoch::INITIAL)
            .unwrap();
        drop(store);

        // Recover only persisted bytes, not the request's in-memory command.
        for _ in 0..2 {
            let store = PgStore::open(dir.path(), 0).unwrap();
            let recovered = store
                .pending_metadata_command_envelope_any_epoch(0)
                .unwrap()
                .unwrap();
            assert_eq!(recovered, command);
            assert!(matches!(
                store.apply_metadata_command_and_record(0, &recovered),
                Err(crate::BucketSnapshotLoadError::Metadata(
                    MetadataError::InvariantViolation {
                        context: "allocate stream segment VID range",
                        ..
                    }
                ))
            ));
            assert_eq!(store.get_stream_upload(&first).unwrap(), before);
            assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
            assert!(store.list_stream_segments(&first).unwrap().is_empty());
            assert_eq!(
                store.pending_metadata_command_slot_any_epoch(0).unwrap(),
                slot_before
            );
            assert_eq!(
                store.metadata_command_replica_state().unwrap(),
                replica_before
            );
            assert_eq!(store.metadata_state_digest().unwrap(), digest_before);
            assert_eq!(
                store
                    .max_metadata_command_log_index(crate::ClusterEpoch::INITIAL)
                    .unwrap(),
                log_before
            );
        }
    }

    #[test]
    fn stream_segment_extent_recovered_commands_cannot_advance_pending_slot() {
        for (index, size) in [
            (crate::payload_limits::MAX_STREAM_SEGMENTS, 64),
            (1, crate::INTERNAL_SEGMENT_SIZE as u64 + 1),
        ] {
            let dir = test_util::tempdir();
            let store = PgStore::open(dir.path(), 0).unwrap();
            let first = session(&store, "11");
            let other = session(&store, "22");
            store.refresh_metadata_command_state_digest().unwrap();
            // Positive control: the same command family really publishes a row.
            let valid = append_command(&store, &first, 1, 1);
            store.apply_metadata_command_and_record(0, &valid).unwrap();
            let before = store.get_stream_upload(&first).unwrap();
            let other_before = store.get_stream_upload(&other).unwrap();
            let segments_before = store.list_stream_segments(&first).unwrap();
            assert_eq!(segments_before.len(), 1);
            let original = append_command(&store, &first, 2, 2);
            let MetadataCommandPayload::AppendStreamSegment(mut append) =
                original.payload().clone()
            else {
                unreachable!()
            };
            append.segment.segment_index = index;
            append.segment.size = size;
            // Keep the witness coherent, so dropping the extent guard would
            // actually accept these metadata-only commands rather than fail
            // later for a checksum/geometry mismatch. No payload is written.
            let stored_size = before.encryption.segment_stored_size(size).unwrap();
            let (crc, witness) = crate::types::SegmentShardIntegrityRecord::for_zero_filled_segment(
                crate::EcShape { k: 2, m: 1 },
                stored_size,
            );
            append.segment.segment_crc64 = crc;
            append.segment.shard_integrity = Some(witness);
            let command = MetadataCommandEnvelope::new(
                original.id(),
                MetadataCommandPayload::AppendStreamSegment(append),
            );
            store
                .try_insert_pending_metadata_command_slot(0, &command, Some(command.bucket_name()))
                .unwrap();
            let slot_before = store.pending_metadata_command_slot_any_epoch(0).unwrap();
            let replica_before = store.metadata_command_replica_state().unwrap();
            let digest_before = store.metadata_state_digest().unwrap();
            drop(store);
            for _ in 0..2 {
                let store = PgStore::open(dir.path(), 0).unwrap();
                let recovered = store
                    .pending_metadata_command_envelope_any_epoch(0)
                    .unwrap()
                    .unwrap();
                assert_eq!(recovered, command);
                assert!(matches!(
                    store.apply_metadata_command_and_record(0, &recovered),
                    Err(crate::BucketSnapshotLoadError::Metadata(
                        MetadataError::InvariantViolation {
                            context: "append stream segment extent",
                            ..
                        }
                    ))
                ));
                assert_eq!(store.get_stream_upload(&first).unwrap(), before);
                assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
                assert_eq!(store.list_stream_segments(&first).unwrap(), segments_before);
                assert_eq!(
                    store.pending_metadata_command_slot_any_epoch(0).unwrap(),
                    slot_before
                );
                assert_eq!(
                    store.metadata_command_replica_state().unwrap(),
                    replica_before
                );
                assert_eq!(store.metadata_state_digest().unwrap(), digest_before);
                assert_eq!(
                    store
                        .max_metadata_command_log_index(crate::ClusterEpoch::INITIAL)
                        .unwrap(),
                    1
                );
            }
        }
    }

    #[test]
    fn stream_segment_vid_windows_last_representable_append_survives_replay_and_reopen() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        store.refresh_metadata_command_state_digest().unwrap();
        let command = append_command(&store, &first, i64::MAX as u64 - 1, 1);
        store
            .apply_metadata_command_and_record(0, &command)
            .unwrap();
        let after = store.get_stream_upload(&first).unwrap();
        assert_eq!(after.next_segment_vid.get(), i64::MAX as u64);
        let segments = store.list_stream_segments(&first).unwrap();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].segment_vid.get(), i64::MAX as u64 - 1);
        let state = store.metadata_command_replica_state().unwrap();
        drop(store);

        let store = PgStore::open(dir.path(), 0).unwrap();
        // Exercise both payload-level idempotence and already-recorded replay.
        store.apply_metadata_command(&command).unwrap();
        store
            .apply_metadata_command_and_record(0, &command)
            .unwrap();
        assert!(matches!(
            store.allocate_stream_segment_vid(&first),
            Err(MetadataError::InvariantViolation {
                context: "allocate stream segment VID range",
                ..
            })
        ));
        assert_eq!(store.get_stream_upload(&first).unwrap(), after);
        assert_eq!(store.list_stream_segments(&first).unwrap(), segments);
        assert_eq!(store.metadata_command_replica_state().unwrap(), state);
    }

    #[test]
    fn stream_segment_vid_windows_append_replay_does_not_rewind_consumed_cursor() {
        let primary_dir = test_util::tempdir();
        let replica_dir = test_util::tempdir();
        let primary = PgStore::open(primary_dir.path(), 0).unwrap();
        let replica = PgStore::open(replica_dir.path(), 0).unwrap();
        let first = session(&primary, "11");
        assert_eq!(session(&replica, "11"), first);
        primary
            .allocate_stream_segment_vid_window(&first, NonZeroU32::new(8).unwrap())
            .unwrap();
        let command = append_command(&primary, &first, 3, 1);
        for (store, expected_floor) in [(&primary, 9), (&replica, 4)] {
            store.refresh_metadata_command_state_digest().unwrap();
            store
                .apply_metadata_command_and_record(0, &command)
                .unwrap();
            let before_replay = store.get_stream_upload(&first).unwrap();
            assert_eq!(before_replay.next_segment_vid.get(), expected_floor);
            store.apply_metadata_command(&command).unwrap();
            store
                .apply_metadata_command_and_record(0, &command)
                .unwrap();
            assert_eq!(store.get_stream_upload(&first).unwrap(), before_replay);
            assert_eq!(store.list_stream_segments(&first).unwrap().len(), 1);
        }
        // This deliberately retains the existing local-cursor distinction. It
        // is not evidence of replicated windows or safe replacement issuance.
        assert_eq!(
            primary.list_stream_segments(&first).unwrap(),
            replica.list_stream_segments(&first).unwrap()
        );
    }

    #[test]
    fn stream_segment_vid_windows_persist_and_do_not_rewind_on_reopen() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let other = session(&store, "22");
        let other_before = store.get_stream_upload(&other).unwrap();
        let window = store
            .allocate_stream_segment_vid_window(&first, NonZeroU32::new(8).unwrap())
            .unwrap();
        assert_eq!((window.start.get(), window.end.get()), (1, 9));
        assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
        drop(store);
        let store = PgStore::open(dir.path(), 0).unwrap();
        assert_eq!(
            store
                .get_stream_upload(&first)
                .unwrap()
                .next_segment_vid
                .get(),
            9
        );
        assert_eq!(store.allocate_stream_segment_vid(&first).unwrap().get(), 9);
        assert_eq!(
            store
                .get_stream_upload(&first)
                .unwrap()
                .next_segment_vid
                .get(),
            10
        );
        assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
    }

    #[test]
    fn stream_segment_vid_windows_reject_overflow_without_mutating_any_session() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let other = session(&store, "22");
        store
            .conn
            .execute(
                "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                params![i64::MAX - 1, first.as_str()],
            )
            .unwrap();
        let before = store.get_stream_upload(&first).unwrap();
        let other_before = store.get_stream_upload(&other).unwrap();
        let digest = store.metadata_state_digest().unwrap();
        assert!(matches!(
            store.allocate_stream_segment_vid_window(&first, NonZeroU32::new(2).unwrap()),
            Err(MetadataError::InvariantViolation {
                context: "allocate stream segment VID range",
                ..
            })
        ));
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        assert_eq!(store.get_stream_upload(&other).unwrap(), other_before);
        assert_eq!(store.metadata_state_digest().unwrap(), digest);
        assert_eq!(
            store.allocate_stream_segment_vid(&first).unwrap().get(),
            i64::MAX as u64 - 1
        );
        let exhausted = store.get_stream_upload(&first).unwrap();
        assert_eq!(exhausted.next_segment_vid.get(), i64::MAX as u64);
        assert!(matches!(
            store.allocate_stream_segment_vid(&first),
            Err(MetadataError::InvariantViolation {
                context: "allocate stream segment VID range",
                ..
            })
        ));
        assert_eq!(store.get_stream_upload(&first).unwrap(), exhausted);
        assert_eq!(
            store.allocate_stream_segment_vid(&other).unwrap(),
            GenerationId::MIN
        );
    }

    #[test]
    fn stream_segment_vid_windows_preserve_missing_and_terminal_session_errors() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let missing = SessionId::try_from("22".repeat(16)).unwrap();
        let before = store.get_stream_upload(&first).unwrap();
        assert!(matches!(
            store.allocate_stream_segment_vid(&missing),
            Err(MetadataError::StreamSessionNotFound { .. })
        ));
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        for (hex, state) in [
            ("33", StreamUploadState::Completing),
            ("44", StreamUploadState::Completed),
            ("55", StreamUploadState::Aborted),
        ] {
            let terminal = session(&store, hex);
            store.set_stream_upload_state(&terminal, state).unwrap();
            let terminal_before = store.get_stream_upload(&terminal).unwrap();
            assert!(matches!(store.allocate_stream_segment_vid(&terminal),
                Err(MetadataError::StreamSessionNotInProgress { state: actual }) if actual == state as u8));
            assert_eq!(store.get_stream_upload(&terminal).unwrap(), terminal_before);
            assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        }
    }

    #[test]
    fn stream_segment_vid_windows_join_outer_transaction_and_rollback_with_it() {
        let dir = test_util::tempdir();
        let store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let before = store.get_stream_upload(&first).unwrap();
        store.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        let window = store
            .allocate_stream_segment_vid_window(&first, NonZeroU32::new(8).unwrap())
            .unwrap();
        assert_eq!((window.start.get(), window.end.get()), (1, 9));
        assert!(
            !store.conn.is_autocommit(),
            "allocator must not commit its caller's transaction"
        );
        store.conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        assert_eq!(
            store.allocate_stream_segment_vid(&first).unwrap(),
            GenerationId::MIN
        );
    }

    #[test]
    fn stream_segment_vid_windows_report_interruption_after_returning_before_completion() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };

        let dir = test_util::tempdir();
        let mut store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let before = store.get_stream_upload(&first).unwrap();
        let interrupted = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&interrupted);
        let handle = store.conn.get_interrupt_handle();
        store
            .conn
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_ROW,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Row(statement) = event {
                        if statement.sql().starts_with("UPDATE stream_uploads") {
                            observed.store(true, Ordering::Relaxed);
                            handle.interrupt();
                        }
                    }
                }),
            )
            .unwrap();

        // Pin the fault timing independently: SQLite returns the candidate row,
        // then reports interruption at the next step and rolls back the update.
        {
            let mut statement = store
                .conn
                .prepare(
                    "UPDATE stream_uploads SET next_segment_vid = next_segment_vid + 1 \
                 WHERE session_id = ?1 RETURNING next_segment_vid - 1",
                )
                .unwrap();
            let mut rows = statement.query(params![first.as_str()]).unwrap();
            assert_eq!(rows.next().unwrap().unwrap().get::<_, i64>(0).unwrap(), 1);
            assert!(rows.next().is_err());
        }
        assert!(interrupted.swap(false, Ordering::Relaxed));
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        assert!(matches!(
            store.allocate_stream_segment_vid(&first),
            Err(MetadataError::Db {
                context: "allocate stream segment VID",
                ..
            })
        ));
        assert!(interrupted.load(Ordering::Relaxed));
        assert!(store.conn.is_autocommit());
        assert_eq!(store.get_stream_upload(&first).unwrap(), before);
        store
            .conn
            .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
            .unwrap();
        assert_eq!(
            store.allocate_stream_segment_vid(&first).unwrap(),
            GenerationId::MIN
        );
    }

    #[test]
    fn stream_segment_vid_windows_keep_successful_allocation_one_sql_statement() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{Arc, Mutex};

        let dir = test_util::tempdir();
        let mut store = PgStore::open(dir.path(), 0).unwrap();
        let first = session(&store, "11");
        let statements = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured = Arc::clone(&statements);
        store
            .conn
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event {
                        if !sql.starts_with("--") {
                            captured.lock().unwrap().push(sql.to_owned());
                        }
                    }
                }),
            )
            .unwrap();
        assert_eq!(
            store.allocate_stream_segment_vid(&first).unwrap(),
            GenerationId::MIN
        );
        let observed = statements.lock().unwrap();
        assert_eq!(
            observed.len(),
            1,
            "unexpected extra allocation statement: {observed:?}"
        );
        assert!(observed[0].starts_with("UPDATE stream_uploads"));
    }

    #[test]
    fn stream_segment_vid_windows_advance_beyond_the_entire_reserved_interval() {
        let count = NonZeroU32::new(8).unwrap();
        let first = checked_segment_vid_window(GenerationId::MIN, count).unwrap();
        assert_eq!((first.start.get(), first.end.get()), (1, 9));
        // A selected VID inside the block must not become the next reservation
        // floor. The caller supplies the replicated reserved end, not that VID.
        let next = checked_segment_vid_window(first.end, count).unwrap();
        assert_eq!((next.start.get(), next.end.get()), (9, 17));
    }

    #[test]
    fn stream_segment_vid_windows_reject_unrepresentable_exclusive_end() {
        let maximum = i64::MAX as u64;
        let last =
            checked_segment_vid_window(GenerationId::new(maximum - 1).unwrap(), NonZeroU32::MIN)
                .unwrap();
        assert_eq!(last.end.get(), maximum);
        for (start, count) in [
            (maximum, 1),
            (maximum - 1, 2),
            (maximum + 1, 1),
            (u64::MAX, 1),
        ] {
            assert!(matches!(
                checked_segment_vid_window(
                    GenerationId::new(start).unwrap(),
                    NonZeroU32::new(count).unwrap(),
                ),
                Err(MetadataError::InvariantViolation {
                    context: "allocate stream segment VID range",
                    ..
                })
            ));
        }
    }
}
