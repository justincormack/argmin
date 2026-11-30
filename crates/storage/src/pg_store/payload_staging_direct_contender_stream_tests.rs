// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real ciphertext contender fixtures, not a streamed frontend activation.
//! Creation/append use complete publication; file seeding is storage-owned test
//! setup. The operation under test owns the waiting PUT through terminal drain.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
use crate::node_runtime::traits::{DurableBucketWriteReservationAcquire, PgMetadataStore};
use crate::types::{ObjectEncryptionSubject, SegmentShardIntegrityWitness};
use part_payload::completion_payload::{published_multipart, PublishedMultipart};

#[path = "payload_staging_direct_contender_part_tests.rs"]
pub(in super::super::super::super::super) mod part_payload;

struct Stream {
    owner: StagingOwnerRecord,
    command: MetadataCommandEnvelope,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
    wrap_context: Vec<u8>,
}

pub(in crate::node_runtime::pg_store) struct PendingStreamAbort {
    stream: Stream,
    session: crate::StreamUploadRecord,
    shards: Vec<(Vec<u8>, u64, u64)>,
}

pub(in super::super::super::super::super) fn pending_put_abort(
    f: &mut Setup,
    key: &crate::ObjectKey,
    count: usize,
) -> PendingStreamAbort {
    let stream = prepare_stream_terminal(f, key, count, true);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let session = node
        .get_pg(stream.owner.subject.object_pg.get())
        .unwrap()
        .get_stream_upload(&stream.owner.subject.id.attempt)
        .unwrap();
    let shards = physical_evidence(f, &stream.owner, count);
    f.context =
        ContextualCommand::decode_field(stream.command.clone(), &[1, 0, 0], &topology()).unwrap();
    PendingStreamAbort {
        stream,
        session,
        shards,
    }
}

impl PendingStreamAbort {
    pub(in super::super::super::super::super) fn bind_exact_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
    ) {
        request.session_id = self.session.session_id.clone();
        request.encryption = self.session.encryption.clone();
    }
    pub(in super::super::super::super::super) fn command(&self) -> &MetadataCommandEnvelope {
        &self.stream.command
    }
    pub(in super::super::super::super::super) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        let mut evidence = self.shards.iter();
        for w in self
            .stream
            .owner
            .windows
            .iter()
            .take(self.stream.segments.len())
        {
            for (index, member) in w.participants.files.iter().enumerate() {
                let (bytes, size, crc) = evidence.next().unwrap();
                let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
                if f.remote(*member).is_some() {
                    let ack = f
                        .node(*member)
                        .write_shard_file(w.participants.data_pg.get(), &key, bytes)
                        .unwrap();
                    assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
                }
                if f.remote(w.participants.acknowledgement_primary).is_some() {
                    f.node(w.participants.acknowledgement_primary)
                        .get_pg(w.participants.data_pg.get())
                        .unwrap()
                        .register_written_shard(
                            &key,
                            crate::WriteAck {
                                stored_size: *size,
                                crc64: *crc,
                            },
                        )
                        .unwrap();
                }
            }
        }
        assert!(evidence.next().is_none());
        for member in 0..5 {
            self.require(f, member, false);
        }
    }
    pub(in super::super::super::super::super) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let mut evidence = self.shards.iter();
        for (w, crypto) in self.stream.owner.windows.iter().zip(&self.stream.segments) {
            let mut stored = Vec::new();
            for (index, node) in w.participants.files.iter().enumerate() {
                let expected = evidence.next().unwrap();
                let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
                let bytes = f
                    .node(*node)
                    .read_shard_file(w.participants.data_pg.get(), &key)
                    .unwrap();
                let ack = f
                    .node(w.participants.acknowledgement_primary)
                    .get_pg(w.participants.data_pg.get())
                    .unwrap()
                    .stat_shard(&key)
                    .unwrap();
                assert_eq!(
                    (&bytes, ack.size, ack.crc64),
                    (&expected.0, expected.1, expected.2)
                );
                if index < usize::from(w.geometry.ec.k) {
                    stored.extend(bytes);
                }
            }
            stored.truncate(crypto.storage_bytes.len());
            assert_eq!(stored, crypto.storage_bytes);
        }
        assert!(evidence.next().is_none());
        let node = f.node(NodeId::new(member));
        let pg = node
            .get_pg(self.stream.owner.subject.object_pg.get())
            .unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let mut expected = self.stream.owner.clone();
        if applied {
            expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::Unpublished);
            expected.references.clear();
            release_due(&mut expected.resources.creation);
            release_due(&mut expected.resources.generation);
        }
        assert_eq!(append::load(&pg, &self.stream.owner), expected);
        let session = pg.get_stream_upload(&self.session.session_id);
        let segments = pg.list_stream_segments(&self.session.session_id).unwrap();
        if applied {
            assert!(matches!(
                session,
                Err(crate::MetadataError::StreamSessionNotFound { .. })
            ));
            assert!(segments.is_empty());
        } else {
            assert_eq!(session.unwrap(), self.session);
            let MetadataCommandPayload::AbortStreamUpload(abort) = self.stream.command.payload()
            else {
                unreachable!()
            };
            assert_eq!(segments, abort.staged_segments);
        }
        snapshot.finish().unwrap();
    }
}

/// Test-only bridge: publish coherent encrypted data before replacing fixture
/// endpoints, then verify the actual mixed stores rather than their shadows.
pub(in super::super::super::super::super) struct PublishedCiphertext {
    stream: Stream,
    owner: StagingOwnerRecord,
    shards: Vec<(Vec<u8>, u64, u64)>,
}

pub(in super::super::super::super::super) fn published_ciphertext(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PublishedCiphertext {
    published_ciphertext_at_version(f, key, crate::VersionId::Null)
}

pub(in super::super::super::super::super) fn published_ciphertext_at_version(
    f: &mut Setup,
    key: &crate::ObjectKey,
    version: crate::VersionId,
) -> PublishedCiphertext {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let stream = prepare_stream_terminal_at_version(f, key, 1, false, None, version);
    let context =
        ContextualCommand::decode_field(stream.command.clone(), &[1, 0, 0], &topology()).unwrap();
    publish(f, &context);
    readback(f, &stream);
    let owner = load_owner(f, &stream.owner);
    let shards = physical_evidence(f, &owner, 1);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    f.context = ContextualCommand::decode_field(
        MetadataCommandEnvelope::new(
            next_id(&pg),
            MetadataCommandPayload::ReserveObjectVersion(
                crate::metadata_command::ReserveObjectVersionCommand::new(
                    owner.subject.bucket.clone(),
                    key.clone(),
                    crate::VersionId::from_u64(42),
                ),
            ),
        ),
        &[1, 0, 0],
        &topology(),
    )
    .unwrap();
    PublishedCiphertext {
        stream,
        owner,
        shards,
    }
}

impl PublishedCiphertext {
    pub(in crate::node_runtime::pg_store) fn marker_reclaim(
        &self,
        created_at: u64,
    ) -> crate::metadata_command::ObjectPayloadReclaimCommand {
        let source = object::payload(&self.stream.command);
        crate::metadata_command::ObjectPayloadReclaimCommand::Segments(
            crate::ObjectSegmentsReclaimRecord {
                bucket: source.object.bucket.clone(),
                key: source.object.key.clone(),
                generation_id: source.object.generation_id,
                created_at,
                segments: source
                    .segments
                    .iter()
                    .map(|s| crate::types::ObjectSegmentsReclaimSegmentRecord {
                        segment_index: s.segment_index,
                        segment_okh: s.segment_okh,
                        segment_vid: s.segment_vid,
                        data_pg_id: s.data_pg_id,
                        ec: crate::EcShape {
                            k: s.ec_k,
                            m: s.ec_m,
                        },
                    })
                    .collect(),
            },
        )
    }

    pub(in crate::node_runtime::pg_store) fn require_marker_displacement(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        marker: &crate::metadata_command::InsertDeleteMarkerCommand,
        applied: bool,
    ) {
        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
            &marker.stale_payload
        else {
            panic!("standard reclaim")
        };
        self.require_reclaim(f, member, root, marker.last_modified_millis, applied);
    }

    pub(in crate::node_runtime::pg_store) fn require_standard_deletion(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        command: &crate::metadata_command::DeleteObjectVersionCommand,
        applied: bool,
    ) {
        let crate::metadata_command::DeleteObjectVersionTarget::Live {
            payload: crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root),
            generation_id,
            ..
        } = &command.target
        else {
            panic!("standard deletion")
        };
        assert_eq!(*generation_id, self.owner.subject.payload_generation);
        self.require_reclaim(
            f,
            member,
            root,
            command.bucket_write_reservation.created_at,
            applied,
        );
    }

    fn require_reclaim(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        root: &crate::ObjectSegmentsReclaimRecord,
        created_at: u64,
        applied: bool,
    ) {
        let stored = self.stored(f);
        let source = object::payload(&self.stream.command);
        assert_eq!(
            self.stream.segments[0].open_committed_payload(
                &source.object.encryption,
                &self.stream.wrap_context,
                &stored
            ),
            b"data"
        );
        assert_eq!(
            (&root.bucket, &root.key, root.generation_id, root.created_at),
            (
                &source.object.bucket,
                &source.object.key,
                source.object.generation_id,
                created_at
            )
        );
        assert_eq!(root.segments.len(), source.segments.len());
        for (r, s) in root.segments.iter().zip(&source.segments) {
            assert_eq!(
                (
                    r.segment_index,
                    r.segment_okh,
                    r.segment_vid,
                    r.data_pg_id,
                    r.ec.k,
                    r.ec.m
                ),
                (
                    s.segment_index,
                    s.segment_okh,
                    s.segment_vid,
                    s.data_pg_id,
                    s.ec_k,
                    s.ec_m
                )
            );
        }
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let mut expected = self.owner.clone();
        if applied {
            expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
            for r in &mut expected.references {
                r.destination = StagingDestination::Reclaim {
                    generation: self.owner.subject.payload_generation,
                    part_number: None,
                };
            }
        }
        assert_eq!(append::load(&pg, &self.owner), expected);
        assert_eq!(
            pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                .unwrap()
                .as_ref(),
            applied.then_some(root)
        );
        let segments = pg
            .get_object_segments(&root.bucket, &root.key, source.object.version_id)
            .unwrap();
        if applied {
            assert!(segments.is_empty());
        } else {
            assert_eq!(segments, source.segments);
        }
        snapshot.finish().unwrap();
    }

    pub(in super::super::super::super::super) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        let window = &self.owner.windows[0];
        for (index, (bytes, size, crc)) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
            let member = window.participants.files[index];
            if f.remote(member).is_some() {
                let ack = f
                    .node(member)
                    .write_shard_file(window.participants.data_pg.get(), &key, bytes)
                    .unwrap();
                assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
            }
            let member = window.participants.acknowledgement_primary;
            if f.remote(member).is_some() {
                let node = f.node(member);
                let pg = node.get_pg(window.participants.data_pg.get()).unwrap();
                pg.register_written_shard(
                    &key,
                    crate::WriteAck {
                        stored_size: *size,
                        crc64: *crc,
                    },
                )
                .unwrap();
            }
        }
        self.require(f);
    }

    fn stored(&self, f: &fanout_mixed::Mixed) -> Vec<u8> {
        let window = &self.owner.windows[0];
        let mut stored = Vec::new();
        for (index, expected) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
            let bytes = f
                .node(window.participants.files[index])
                .read_shard_file(window.participants.data_pg.get(), &key)
                .unwrap();
            let node = f.node(window.participants.acknowledgement_primary);
            let ack = node
                .get_pg(window.participants.data_pg.get())
                .unwrap()
                .stat_shard(&key)
                .unwrap();
            assert_eq!(
                (&bytes, ack.size, ack.crc64),
                (&expected.0, expected.1, expected.2)
            );
            if index < usize::from(window.geometry.ec.k) {
                stored.extend_from_slice(&bytes);
            }
        }
        let crypto = &self.stream.segments[0];
        stored.truncate(crypto.storage_bytes.len());
        assert_eq!(stored, crypto.storage_bytes);
        stored
    }

    pub(in super::super::super::super::super) fn require(&self, f: &fanout_mixed::Mixed) {
        let stored = self.stored(f);
        let crypto = &self.stream.segments[0];
        let commit = object::payload(&self.stream.command);
        for member in 0..5 {
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.owner.subject.object_pg.get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            assert_eq!(append::load(&pg, &self.owner), self.owner);
            assert_eq!(
                pg.get_object_segments(
                    &commit.object.bucket,
                    &commit.object.key,
                    commit.object.version_id
                )
                .unwrap(),
                commit.segments
            );
            let StoredObject::Live(row) = pg
                .get_object_version(
                    &commit.object.bucket,
                    &commit.object.key,
                    commit.object.version_id,
                )
                .unwrap()
            else {
                panic!("retained live payload")
            };
            assert_eq!(
                crypto.open_committed_payload(&row.encryption, &self.stream.wrap_context, &stored),
                b"data"
            );
            snapshot.finish().unwrap();
        }
    }
}

pub(in super::super::super::super::super) struct PendingPublication {
    published: PublishedCiphertext,
    before: StagingOwnerRecord,
    session: crate::StreamUploadRecord,
    staged: Vec<crate::StreamUploadSegmentRecord>,
    object: crate::StoredObject,
    displaced: Option<(PublishedCiphertext, crate::StoredObject)>,
    displaced_multipart: Option<PublishedMultipart>,
}

pub(in super::super::super::super::super) fn pending_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPublication {
    pending_stream_publication(f, key, false)
}

pub(in super::super::super::super::super) fn pending_stream_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: bool,
) -> PendingPublication {
    pending_stream_publication_fixture(f, key, overwrite, None, crate::VersionId::Null)
}

pub(in crate::node_runtime::pg_store) fn pending_numbered_stream_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPublication {
    pending_stream_publication_fixture(f, key, false, None, crate::VersionId::from_u64(42))
}

pub(in crate::node_runtime::pg_store) fn pending_stream_publication_over_multipart(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPublication {
    let old = published_multipart(f, key);
    pending_stream_publication_fixture(f, key, false, Some(old), crate::VersionId::Null)
}

fn pending_stream_publication_fixture(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: bool,
    displaced_multipart: Option<PublishedMultipart>,
    version: crate::VersionId,
) -> PendingPublication {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let displaced = overwrite.then(|| {
        let old = published_ciphertext(f, key);
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(old.owner.subject.object_pg.get()).unwrap();
        let object = pg.get_object_meta(&old.owner.subject.bucket, key).unwrap();
        (old, object)
    });
    let stream = prepare_stream_terminal_at_version(
        f,
        key,
        1,
        false,
        displaced
            .as_ref()
            .map(|(old, _)| &old.stream.command)
            .or_else(|| {
                displaced_multipart
                    .as_ref()
                    .map(PublishedMultipart::command)
            }),
        version,
    );
    f.context =
        ContextualCommand::decode_field(stream.command.clone(), &[1, 0, 0], &topology()).unwrap();
    let before = load_owner(f, &stream.owner);
    let shards = physical_evidence(f, &before, 1);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(before.subject.object_pg.get()).unwrap();
    let session = pg.get_stream_upload(&before.subject.id.attempt).unwrap();
    let staged = pg.list_stream_segments(&before.subject.id.attempt).unwrap();
    let original = introduction::state(&pg);
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    f.context
        .application(&topology())
        .unwrap()
        .apply_in_open_transaction(&pg, 4)
        .unwrap();
    let owner = append::load(&pg, &before);
    let object = pg
        .get_object_meta(&before.subject.bucket, &before.subject.key)
        .unwrap();
    pg.conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(introduction::state(&pg), original);
    PendingPublication {
        displaced_multipart,
        displaced,
        object,
        published: PublishedCiphertext {
            stream,
            owner,
            shards,
        },
        before,
        session,
        staged,
    }
}

impl PendingPublication {
    pub(in crate::node_runtime::pg_store) fn bind_exact_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
    ) {
        assert_eq!(
            (&request.bucket, &request.key),
            (&self.before.subject.bucket, &self.before.subject.key)
        );
        assert!(matches!(
            request.target,
            crate::StreamUploadTarget::PutObject
        ));
        request.session_id = self.before.subject.id.attempt.clone();
        request.encryption = self.session.encryption.clone();
    }

    pub(in super::super::super::super::super) fn command(&self) -> &MetadataCommandEnvelope {
        &self.published.stream.command
    }
    pub(in super::super::super::super::super) fn proof(
        &self,
    ) -> crate::metadata_command::BucketWriteReservationProof {
        object::payload(&self.published.stream.command)
            .bucket_write_reservation
            .clone()
    }

    pub(in super::super::super::super::super) fn expected(&self) -> crate::StoredObject {
        self.object.clone()
    }

    pub(in super::super::super::super::super) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        if let Some(old) = &self.displaced_multipart {
            old.seed_remote_files(f);
        }
        if let Some((old, _)) = &self.displaced {
            old.seed_remote_files(f);
        }
        let w = &self.before.windows[0];
        for (index, (bytes, size, crc)) in self.published.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            if f.remote(w.participants.files[index]).is_some() {
                let ack = f
                    .node(w.participants.files[index])
                    .write_shard_file(w.participants.data_pg.get(), &key, bytes)
                    .unwrap();
                assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
            }
            if f.remote(w.participants.acknowledgement_primary).is_some() {
                f.node(w.participants.acknowledgement_primary)
                    .get_pg(w.participants.data_pg.get())
                    .unwrap()
                    .register_written_shard(
                        &key,
                        crate::WriteAck {
                            stored_size: *size,
                            crc64: *crc,
                        },
                    )
                    .unwrap();
            }
        }
        for member in 0..5 {
            self.require(f, member, false);
        }
    }

    pub(in super::super::super::super::super) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        if let Some(old) = &self.displaced_multipart {
            old.require_displaced_by_object(f, member, &self.published.stream.command, applied);
        }
        let w = &self.before.windows[0];
        let mut stored = Vec::new();
        for (index, expected) in self.published.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            let bytes = f
                .node(w.participants.files[index])
                .read_shard_file(w.participants.data_pg.get(), &key)
                .unwrap();
            let ack = f
                .node(w.participants.acknowledgement_primary)
                .get_pg(w.participants.data_pg.get())
                .unwrap()
                .stat_shard(&key)
                .unwrap();
            assert_eq!(
                (&bytes, ack.size, ack.crc64),
                (&expected.0, expected.1, expected.2)
            );
            if index < usize::from(w.geometry.ec.k) {
                stored.extend(bytes);
            }
        }
        let crypto = &self.published.stream.segments[0];
        stored.truncate(crypto.storage_bytes.len());
        if let Some((old, _)) = &self.displaced {
            let bytes = old.stored(f);
            assert_eq!(
                old.stream.segments[0].open_committed_payload(
                    &object::payload(&old.stream.command).object.encryption,
                    &old.stream.wrap_context,
                    &bytes
                ),
                b"data"
            );
        }
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.before.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, &self.before),
            if applied {
                self.published.owner.clone()
            } else {
                self.before.clone()
            }
        );
        let commit = object::payload(&self.published.stream.command);
        if let Some((old, _)) = &self.displaced {
            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
                &commit.stale_payload
            else {
                unreachable!()
            };
            let mut expected = old.owner.clone();
            if applied {
                expected.lifecycle =
                    StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                for reference in &mut expected.references {
                    reference.destination = StagingDestination::Reclaim {
                        generation: old.owner.subject.payload_generation,
                        part_number: None,
                    };
                }
            }
            assert_eq!(append::load(&pg, &old.owner), expected);
            assert_eq!(
                pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap()
                    .as_ref(),
                applied.then_some(root)
            );
            assert_eq!(root.created_at, commit.last_modified_millis);
        }
        if applied {
            assert!(pg
                .get_stream_upload(&self.before.subject.id.attempt)
                .is_err());
            assert!(pg
                .list_stream_segments(&self.before.subject.id.attempt)
                .unwrap()
                .is_empty());
            assert_eq!(
                pg.get_object_meta(&commit.object.bucket, &commit.object.key)
                    .unwrap(),
                self.expected()
            );
            assert_eq!(
                pg.get_object_segments(
                    &commit.object.bucket,
                    &commit.object.key,
                    commit.object.version_id
                )
                .unwrap(),
                commit.segments
            );
            assert_eq!(
                crypto.open_committed_payload(
                    &commit.object.encryption,
                    &self.published.stream.wrap_context,
                    &stored
                ),
                b"data"
            );
        } else {
            assert_eq!(
                pg.get_stream_upload(&self.before.subject.id.attempt)
                    .unwrap(),
                self.session
            );
            assert_eq!(
                pg.list_stream_segments(&self.before.subject.id.attempt)
                    .unwrap(),
                self.staged
            );
            if let Some((old, object)) = &self.displaced {
                assert_eq!(
                    &pg.get_object_meta(&commit.object.bucket, &commit.object.key)
                        .unwrap(),
                    object
                );
                assert_eq!(
                    pg.get_object_segments(
                        &commit.object.bucket,
                        &commit.object.key,
                        commit.object.version_id
                    )
                    .unwrap(),
                    object::payload(&old.stream.command).segments
                );
            } else if self.displaced_multipart.is_some() {
                // The predecessor verifier above checks the exact current
                // object and full manifest before this snapshot is acquired.
                assert!(pg
                    .get_object_meta(&commit.object.bucket, &commit.object.key)
                    .is_ok());
            } else {
                assert!(pg
                    .get_object_meta(&commit.object.bucket, &commit.object.key)
                    .is_err());
                assert!(pg
                    .get_object_segments(
                        &commit.object.bucket,
                        &commit.object.key,
                        commit.object.version_id
                    )
                    .unwrap()
                    .is_empty());
            }
            assert_eq!(
                crypto.open_provisional_payload(&self.session.encryption, &stored),
                b"data"
            );
        }
        snapshot.finish().unwrap();
    }
}

fn load_owner(f: &Setup, owner: &StagingOwnerRecord) -> StagingOwnerRecord {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let snapshot = pg.command_build_snapshot().unwrap();
    let owner = append::load(&pg, owner);
    snapshot.finish().unwrap();
    owner
}

fn next_id(pg: &PgStore) -> MetadataCommandId {
    let state = pg.metadata_command_replica_state().unwrap();
    MetadataCommandId::new(
        state.cluster_epoch,
        PgId::new(pg.pg_id),
        crate::metadata_command::MetadataCommandLogIndex::new(state.applied_log_index + 1).unwrap(),
    )
}

fn publish(f: &Setup, context: &ContextualCommand) {
    let admission = f.handle.admit_current_route().unwrap();
    let id = context.id();
    let primary = admission
        .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
        .unwrap();
    let section = primary.lock_until(deadline()).unwrap();
    let mut fanout = fanout_embedded::sender(&f.map, context, "installed", deadline())
        .into_fanout(
            admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap(),
        )
        .unwrap_or_else(|(_, e)| panic!("{e}"));
    fanout.publish_embedded(&section, deadline()).unwrap();
    for member in [0, 4, 1, 2, 3] {
        fanout
            .apply_embedded(&section, NodeId::new(member), deadline())
            .unwrap();
    }
    let mut terminal = fanout
        .into_terminal()
        .unwrap_or_else(|e| panic!("{}", e.error()));
    if terminal.work().has_reservation_release() {
        terminal.release_reservation().unwrap();
    }
    terminal.retire_embedded(&section, deadline()).unwrap();
}

fn prepare_stream(f: &Setup, key: &crate::ObjectKey, count: usize) -> Stream {
    prepare_stream_terminal(f, key, count, false)
}

fn prepare_stream_terminal(f: &Setup, key: &crate::ObjectKey, count: usize, abort: bool) -> Stream {
    prepare_stream_terminal_with_reclaim(f, key, count, abort, None)
}

fn create_stream(f: &Setup, key: &crate::ObjectKey) -> StagingOwnerRecord {
    create_stream_named(f, key, "stream-contender")
}

fn create_stream_named(f: &Setup, key: &crate::ObjectKey, attempt: &str) -> StagingOwnerRecord {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let mut owner = fresh_capture::template(StagingTarget::StreamPut);
    owner.subject.key = key.clone();
    owner.subject.object_pg = PgId::new(topology().object_pg_for(&owner.subject.bucket, key));
    owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
    assert_eq!(
        topology().object_pg_for(&owner.subject.bucket, key),
        f.context.id().pg_id().get()
    );
    let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    let context = {
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        owner.subject.id.introduction = next_id(&pg);
        let raw = fresh_capture::candidate(&pg, &mut owner);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CreateStreamUpload(create) = &mut payload else {
            unreachable!()
        };
        create.session.encryption = crypto.encryption.clone();
        let command = MetadataCommandEnvelope::new(raw.id(), payload);
        ContextualCommand::from_described(candidate::capture(&pg, &owner, command, false))
    };
    let proof = proof(&owner.subject, owner.subject.creation_operation());
    {
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        let actual = pg
            .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
                name: &proof.bucket,
                reservation_id: &proof.reservation_id,
                owner_token: &proof.owner_token,
                cluster_epoch: proof.cluster_epoch,
                operation_kind: &proof.operation_kind,
                created_at: proof.created_at,
                lease_deadline: proof.lease_deadline,
                target_context: proof.target_context.as_deref(),
            })
            .unwrap();
        assert!(proof.matches_record(&actual));
    }
    publish(f, &context);
    load_owner(f, &owner)
}

pub(in super::super::super::super::super) struct PendingAppend {
    before: StagingOwnerRecord,
    after: StagingOwnerRecord,
    segment: crate::StreamUploadSegmentRecord,
    crypto: crate::tests::SseS3SegmentTestFixture,
    shards: Vec<(Vec<u8>, u64, u64)>,
    upload: Option<crate::MultipartUploadRecord>,
}

pub(in super::super::super::super::super) fn pending_append(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingAppend {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let before = create_stream(f, key);
    let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    let subject = crate::SegmentEncryptionSubject::standard_object(
        ObjectEncryptionSubject::standard_object(
            before.subject.bucket_incarnation,
            &before.subject.bucket,
            key,
            before.subject.payload_generation,
            &crypto.encryption,
        ),
        0,
        4,
    );
    crypto.encrypt_standard_segment_for_subject(&subject, 0, b"data");
    capture_pending_append(f, before, crypto, None)
}

fn capture_pending_append(
    f: &mut Setup,
    before: StagingOwnerRecord,
    crypto: crate::tests::SseS3SegmentTestFixture,
    upload: Option<crate::MultipartUploadRecord>,
) -> PendingAppend {
    let (context, segment) = prepare_ciphertext_append(f, &before, &crypto);
    f.context = context;
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(before.subject.object_pg.get()).unwrap();
    // Preview the exact descriptor's owner transition, then restore every row.
    let original = introduction::state(&pg);
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    f.context
        .application(&topology())
        .unwrap()
        .apply_in_open_transaction(&pg, 4)
        .unwrap();
    let after = append::load(&pg, &before);
    pg.conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(introduction::state(&pg), original);
    assert_eq!(after.resources, before.resources);
    assert_eq!(after.windows.len(), 2);
    assert_eq!(
        after.references,
        vec![before.selected_stream_reference(&segment).unwrap()]
    );
    let shards = physical_evidence(f, &before, 1);
    PendingAppend {
        before,
        after,
        segment,
        crypto,
        shards,
        upload,
    }
}

impl PendingAppend {
    pub(in super::super::super::super::super) fn bind_exact_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
    ) {
        self.bind_subject_waiter(request, false);
        request.session_id = self.before.subject.id.attempt.clone();
    }

    pub(in super::super::super::super::super) fn bind_subject_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
    ) {
        request.bucket = self.before.subject.bucket.clone();
        request.key = self.before.subject.key.clone();
        request.encryption = self.crypto.encryption.clone();
        request.target = match &self.before.subject.target {
            StagingTarget::StreamPut => {
                assert!(!different_part);
                crate::StreamUploadTarget::PutObject
            }
            StagingTarget::UploadPart {
                upload_id,
                part_number,
                ..
            } => crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: if different_part {
                    part_number + 1
                } else {
                    *part_number
                },
            },
            StagingTarget::DirectPut => unreachable!(),
        };
    }

    pub(in super::super::super::super::super) fn source_upload(
        &self,
    ) -> Option<crate::MultipartUploadRecord> {
        self.upload.clone()
    }

    pub(in super::super::super::super::super) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        let w = &self.before.windows[0];
        for (index, (bytes, size, crc)) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            if f.remote(w.participants.files[index]).is_some() {
                let ack = f
                    .node(w.participants.files[index])
                    .write_shard_file(w.participants.data_pg.get(), &key, bytes)
                    .unwrap();
                assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
            }
            if f.remote(w.participants.acknowledgement_primary).is_some() {
                f.node(w.participants.acknowledgement_primary)
                    .get_pg(w.participants.data_pg.get())
                    .unwrap()
                    .register_written_shard(
                        &key,
                        crate::WriteAck {
                            stored_size: *size,
                            crc64: *crc,
                        },
                    )
                    .unwrap();
            }
        }
        for member in 0..5 {
            self.require(f, member, false);
        }
    }

    pub(in super::super::super::super::super) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let w = &self.before.windows[0];
        let mut stored = Vec::new();
        for (index, expected) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            let bytes = f
                .node(w.participants.files[index])
                .read_shard_file(w.participants.data_pg.get(), &key)
                .unwrap();
            let ack = f
                .node(w.participants.acknowledgement_primary)
                .get_pg(w.participants.data_pg.get())
                .unwrap()
                .stat_shard(&key)
                .unwrap();
            assert_eq!(
                (&bytes, ack.size, ack.crc64),
                (&expected.0, expected.1, expected.2)
            );
            if index < usize::from(w.geometry.ec.k) {
                stored.extend(bytes);
            }
        }
        stored.truncate(self.crypto.storage_bytes.len());
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.before.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        if let Some(upload) = &self.upload {
            assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
        }
        assert_eq!(
            append::load(&pg, &self.before),
            if applied {
                self.after.clone()
            } else {
                self.before.clone()
            }
        );
        assert_eq!(
            pg.list_stream_segments(&self.before.subject.id.attempt)
                .unwrap(),
            if applied {
                vec![self.segment.clone()]
            } else {
                vec![]
            }
        );
        let session = pg
            .get_stream_upload(&self.before.subject.id.attempt)
            .unwrap();
        assert_eq!(session.encryption, self.crypto.encryption);
        assert_eq!(
            self.crypto
                .open_provisional_payload(&session.encryption, &stored),
            b"data"
        );
        snapshot.finish().unwrap();
    }
}

fn prepare_stream_terminal_with_reclaim(
    f: &Setup,
    key: &crate::ObjectKey,
    count: usize,
    abort: bool,
    displaced: Option<&MetadataCommandEnvelope>,
) -> Stream {
    prepare_stream_terminal_at_version(f, key, count, abort, displaced, crate::VersionId::Null)
}

fn prepare_stream_terminal_at_version(
    f: &Setup,
    key: &crate::ObjectKey,
    count: usize,
    abort: bool,
    displaced: Option<&MetadataCommandEnvelope>,
    version: crate::VersionId,
) -> Stream {
    let mut owner = create_stream_named(
        f,
        key,
        if displaced.is_some() {
            "stream-replace"
        } else {
            "stream-contender"
        },
    );
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    let object_subject = || {
        ObjectEncryptionSubject::standard_object(
            owner.subject.bucket_incarnation,
            &owner.subject.bucket,
            &owner.subject.key,
            owner.subject.payload_generation,
            &crypto.encryption,
        )
    };
    let wrap_context = object_subject().dek_wrap_subject().aead_context().to_vec();
    let committed = crypto.committed_encryption(&object_subject());
    let mut segments = Vec::new();
    for index in 0..count {
        let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", index as u32);
        let subject = crate::SegmentEncryptionSubject::standard_object(
            ObjectEncryptionSubject::standard_object(
                owner.subject.bucket_incarnation,
                &owner.subject.bucket,
                &owner.subject.key,
                owner.subject.payload_generation,
                &crypto.encryption,
            ),
            index as u32,
            4,
        );
        crypto.encrypt_standard_segment_for_subject(&subject, index as u32, b"data");
        owner = append_ciphertext(f, owner, &crypto);
        segments.push(crypto);
    }
    let command = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let raw = if abort {
            close::command(&pg, &owner)
        } else {
            object::command(&pg, &owner, version)
        };
        let mut payload = raw.payload().clone();
        if let MetadataCommandPayload::CommitDirectPutObject(commit) = &mut payload {
            commit.object.encryption = committed;
            if let Some(displaced) = displaced.filter(|command| {
                matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitDirectPutObject(_)
                )
            }) {
                let old = object::payload(displaced);
                commit.stale_payload = Some(
                    crate::metadata_command::ObjectPayloadReclaimCommand::Segments(
                        crate::ObjectSegmentsReclaimRecord {
                            bucket: old.object.bucket.clone(),
                            key: old.object.key.clone(),
                            generation_id: old.object.generation_id,
                            created_at: commit.last_modified_millis,
                            segments: old
                                .segments
                                .iter()
                                .map(|s| crate::types::ObjectSegmentsReclaimSegmentRecord {
                                    segment_index: s.segment_index,
                                    segment_okh: s.segment_okh,
                                    segment_vid: s.segment_vid,
                                    data_pg_id: s.data_pg_id,
                                    ec: crate::EcShape {
                                        k: s.ec_k,
                                        m: s.ec_m,
                                    },
                                })
                                .collect(),
                        },
                    ),
                );
            }
            if let Some(MetadataCommandPayload::CommitMultipartObject(old)) =
                displaced.map(MetadataCommandEnvelope::payload)
            {
                commit.stale_payload = Some(
                    crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(
                        crate::types::MultipartReclaimRecord::from_object_parts(
                            &old.object.bucket,
                            &old.object.key,
                            old.object.generation_id,
                            commit.last_modified_millis,
                            &old.parts,
                            &old.selected_streaming_segments,
                        ),
                    ),
                );
            }
        }
        let command = MetadataCommandEnvelope::new(next_id(&pg), payload);
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
        command
    };
    Stream {
        owner,
        command,
        segments,
        wrap_context,
    }
}

fn append_ciphertext(
    f: &Setup,
    owner: StagingOwnerRecord,
    crypto: &crate::tests::SseS3SegmentTestFixture,
) -> StagingOwnerRecord {
    let (context, _) = prepare_ciphertext_append(f, &owner, crypto);
    publish(f, &context);
    load_owner(f, &owner)
}

fn prepare_ciphertext_append(
    f: &Setup,
    owner: &StagingOwnerRecord,
    crypto: &crate::tests::SseS3SegmentTestFixture,
) -> (ContextualCommand, crate::StreamUploadSegmentRecord) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        fresh_append_capture::prepare(&pg, owner);
    }
    let window = owner.windows.last().unwrap();
    let shape = window.geometry.ec;
    let len = crypto.storage_bytes.len().div_ceil(usize::from(shape.k));
    let mut shards = vec![vec![0; len]; usize::from(shape.k + shape.m)];
    for (shard, bytes) in shards.iter_mut().zip(crypto.storage_bytes.chunks(len)) {
        shard[..bytes.len()].copy_from_slice(bytes);
    }
    let (data, parity) = shards.split_at_mut(usize::from(shape.k));
    ec::ErasureCodec::new(ec::EcConfig::new(shape.k, shape.m).unwrap())
        .unwrap()
        .encode(
            &data.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            &mut parity.iter_mut().map(Vec::as_mut_slice).collect::<Vec<_>>(),
        )
        .unwrap();
    let keys = (0..shape.k + shape.m)
        .map(|index| crate::ShardKey::new(&window.segment_hash, window.start.get(), index))
        .collect::<Vec<_>>();
    let acks = window
        .participants
        .files
        .iter()
        .zip(&keys)
        .zip(&shards)
        .map(|((member, key), bytes)| {
            f.map
                .node(*member)
                .unwrap()
                .test_node()
                .write_shard_file(window.participants.data_pg.get(), key, bytes)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let ack_node = f
        .map
        .node(window.participants.acknowledgement_primary)
        .unwrap()
        .test_node();
    for (key, ack) in keys.iter().zip(&acks) {
        ack_node
            .get_pg(window.participants.data_pg.get())
            .unwrap()
            .register_written_shard(key, *ack)
            .unwrap();
    }
    let witness = SegmentShardIntegrityWitness::from_ordered_shard_acks(
        window.participants.data_pg.get(),
        shape,
        &window.segment_hash,
        window.start,
        crypto.storage_bytes.len() as u64,
        crypto.storage_crc64,
        &keys.iter().zip(acks.iter().copied()).collect::<Vec<_>>(),
    )
    .unwrap();
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let mut payload = append::command(owner).payload().clone();
        let MetadataCommandPayload::AppendStreamSegment(append) = &mut payload else {
            unreachable!()
        };
        append.segment.segment_crc64 = crypto.storage_crc64;
        append.segment.payload_crc64 = crypto.payload_crc64;
        append.segment.shard_integrity = Some(witness.durable_record());
        let segment = append.segment.clone();
        let command = MetadataCommandEnvelope::new(next_id(&pg), payload);
        let context =
            ContextualCommand::from_described(candidate::capture(&pg, owner, command, true));
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(4)),
            &topology(),
        )
        .unwrap();
        (context, segment)
    }
}

fn readback(f: &Setup, stream: &Stream) {
    let commit = object::payload(&stream.command);
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(stream.owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        object::assert_object(&pg, &stream.command);
        assert_eq!(
            append::load(&pg, &stream.owner),
            object::expected(&stream.owner, &stream.command)
        );
        assert!(matches!(
            pg.get_stream_upload(&stream.owner.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        let StoredObject::Live(row) = pg
            .get_object_version(
                &commit.object.bucket,
                &commit.object.key,
                commit.object.version_id,
            )
            .unwrap()
        else {
            panic!("live winner")
        };
        for (window, crypto) in stream.owner.windows.iter().zip(&stream.segments) {
            let mut stored = window
                .participants
                .files
                .iter()
                .enumerate()
                .take(usize::from(window.geometry.ec.k))
                .flat_map(|(index, node)| {
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    f.map
                        .node(*node)
                        .unwrap()
                        .test_node()
                        .read_shard_file(window.participants.data_pg.get(), &key)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            stored.truncate(crypto.storage_bytes.len());
            assert_eq!(stored, crypto.storage_bytes);
            assert_eq!(
                crypto.open_committed_payload(&row.encryption, &stream.wrap_context, &stored),
                b"data"
            );
        }
        snapshot.finish().unwrap();
    }
}

fn physical_evidence(
    f: &Setup,
    owner: &StagingOwnerRecord,
    count: usize,
) -> Vec<(Vec<u8>, u64, u64)> {
    owner
        .windows
        .iter()
        .take(count)
        .flat_map(|window| {
            window
                .participants
                .files
                .iter()
                .enumerate()
                .map(|(index, member)| {
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    let bytes = f
                        .map
                        .node(*member)
                        .unwrap()
                        .test_node()
                        .read_shard_file(window.participants.data_pg.get(), &key)
                        .unwrap();
                    let node = f
                        .map
                        .node(window.participants.acknowledgement_primary)
                        .unwrap()
                        .test_node();
                    let ack = node
                        .get_pg(window.participants.data_pg.get())
                        .unwrap()
                        .stat_shard(&key)
                        .unwrap();
                    assert_eq!(ack.size, bytes.len() as u64);
                    assert_eq!(ack.crc64, checksum::crc64::checksum(&bytes));
                    (bytes, ack.size, ack.crc64)
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn staging_stream_introduction_stream_publication_contender_preserves_exact_custody() {
    introduction_stream_publication(None);
}

#[test]
fn staging_stream_introduction_stream_publication_contender_retries_terminal_interruptions() {
    for fault in [
        "release-before",
        "release-after",
        "retirement-before",
        "retirement-after",
    ] {
        introduction_stream_publication(Some(fault));
    }
}

#[test]
fn staging_stream_introduction_stream_publication_contender_rejects_damaged_custody() {
    for fault in ["damaged-owner", "damaged-reclaim"] {
        introduction_stream_publication(Some(fault));
    }
}

fn introduction_stream_publication(fault: Option<&str>) {
    for overwrite in [false, true] {
        for wait_part in [false, true] {
            for count in [0, 2] {
                for same_key in [true, false] {
                    if let Some(fault) = fault {
                        if !same_key || count != 2 || overwrite != (fault == "damaged-reclaim") {
                            continue;
                        }
                    }
                    with_ready!(|f, ready, fixture, admission| {
                        let original = files::load_owner(&f);
                        let original_files = physical(&f);
                        let baseline = reservations(&f, &original.subject.bucket);
                        let waiting_encryption =
                            crate::tests::sse_s3_segment_test_fixture(b"wait", 0).encryption;
                        let waiting_upload = if wait_part {
                            let request = crate::CreateMultipartUploadReq {
                                upload_id: crate::tests::multipart_upload_id(
                                    "stream-intro-waiting",
                                ),
                                bucket: original.subject.bucket.clone(),
                                key: original.subject.key.clone(),
                                tags: None,
                                metadata_blob: Default::default(),
                                system_metadata_blob: Default::default(),
                                initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                                owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                                acl_grants: Default::default(),
                                public_read: false,
                                object_lock: Default::default(),
                                checksum: None,
                                encryption: waiting_encryption.clone(),
                            };
                            let mut expected = None;
                            for member in 0..5 {
                                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                pg.create_multipart_upload(&request).unwrap();
                                let upload = pg.get_multipart_upload(&request.upload_id).unwrap();
                                if let Some(expected) = &expected {
                                    assert_eq!(&upload, expected);
                                }
                                expected = Some(upload);
                                pg.refresh_metadata_command_state_digest().unwrap();
                                pg.recover_complete_command_state(
                                    PgStoreRecoveryContext::for_node(NodeId::new(member)),
                                    &topology(),
                                )
                                .unwrap();
                            }
                            expected
                        } else {
                            None
                        };
                        let other = (0..1000)
                            .map(|n| crate::tests::object_key(format!("intro-stream-winner-{n}")))
                            .find(|key| {
                                key != &original.subject.key
                                    && topology().object_pg_for(&original.subject.bucket, key)
                                        == original.subject.object_pg.get()
                            })
                            .unwrap();
                        let key = if same_key {
                            &original.subject.key
                        } else {
                            &other
                        };
                        assert_eq!(
                            topology().object_pg_for(&original.subject.bucket, key),
                            original.subject.object_pg.get()
                        );
                        let displaced = overwrite
                            .then(|| super::publication::put(&f, key, "old-intro-put", 0x59, true));
                        let displaced_files =
                            displaced.as_ref().map(|p| physical_owner(&f, &p.owner));
                        let stream = prepare_stream_terminal_with_reclaim(
                            &f,
                            key,
                            count,
                            false,
                            displaced.as_ref().map(|p| &p.command),
                        );
                        let evidence = physical_evidence(&f, &stream.owner, count);
                        let MetadataCommandPayload::CommitDirectPutObject(commit) =
                            stream.command.payload()
                        else {
                            panic!("stream publication")
                        };
                        assert_eq!(
                    commit.bucket_write_reservation.operation_kind,
                    crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                );
                        let waiting = crate::CreateStreamUploadReq {
                            session_id: crate::tests::stream_session_id("intro-waiter"),
                            bucket: original.subject.bucket.clone(),
                            key: original.subject.key.clone(),
                            target: waiting_upload.as_ref().map_or(
                                crate::StreamUploadTarget::PutObject,
                                |upload| crate::StreamUploadTarget::UploadPart {
                                    upload_id: upload.upload_id.clone(),
                                    part_number: 7,
                                },
                            ),
                            encryption: waiting_encryption,
                        };
                        let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                            let route = admission
                                .embedded_publication_route(
                                    NodeId::new(4),
                                    original.subject.object_pg,
                                    original.subject.originating_epoch,
                                )
                                .unwrap();
                            let section = route.lock_until(deadline()).unwrap();
                            let held = reservations(&f, &waiting.bucket);
                            let before_identity = members(&f);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let pending =
                                    crate::node_runtime::pg_store::CompletePendingRequest::new(
                                        original.subject.object_pg,
                                        original.subject.originating_epoch,
                                        &topology(),
                                    )
                                    .unwrap()
                                    .read_current_slot(&pg, NodeId::new(4))
                                    .unwrap();
                                pending
                                    .require_stream_introduction_contender(
                                        scope.introduction_subject(&section).unwrap().1,
                                    )
                                    .unwrap();
                                assert!(pending
                                    .require_stream_introduction_contender(
                                        &commit.bucket_write_reservation
                                    )
                                    .is_err());
                                let mut renewed = commit.bucket_write_reservation.clone();
                                renewed.lease_deadline += 1;
                                assert!(pending
                                    .require_stream_introduction_contender(&renewed)
                                    .is_err());
                            }
                            assert_eq!(members(&f), before_identity);
                            assert_eq!(reservations(&f, &waiting.bucket), held);
                            let drain = section
                                .inspect_request_stream_introduction_contender(scope)
                                .unwrap()
                                .into_drain()
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            let next = if let Some(fault) = fault {
                                let point = match fault {
                                    "release-before" => ("release", "before"),
                                    "release-after" => ("release", "after"),
                                    "retirement-after" => ("retirement", "after-commit"),
                                    _ => ("retirement", "before-delete"),
                                };
                                let failure = drain
                                    .test_finish(|phase, at| {
                                        if (phase, at) == point {
                                            Err(crate::StoreError::RouteCapabilitySubjectMismatch {
                                                operation:
                                                    "injected stream publication interruption",
                                            })
                                        } else {
                                            Ok(())
                                        }
                                    })
                                    .err()
                                    .expect("interrupted stream terminal work");
                                assert!(
                                    failure
                                        .error()
                                        .to_string()
                                        .contains("injected stream publication interruption"),
                                    "{}",
                                    failure.error()
                                );
                                let proofs_after_failure = reservations(&f, &waiting.bucket);
                                let expected_after_failure: Vec<_> = held.iter().filter(|r| fault == "release-before" || !crate::metadata_command::BucketWriteReservationProof::from(*r).has_same_stable_identity(&commit.bucket_write_reservation)).cloned().collect();
                                assert_eq!(proofs_after_failure, expected_after_failure);
                                let failure = if matches!(
                                    fault,
                                    "damaged-owner" | "damaged-reclaim"
                                ) {
                                    let attempt = if fault == "damaged-owner" {
                                        &stream.owner.subject.id.attempt
                                    } else {
                                        &displaced.as_ref().unwrap().owner.subject.id.attempt
                                    };
                                    {
                                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                        let pg =
                                            node.get_pg(original.subject.object_pg.get()).unwrap();
                                        pg.conn.execute("CREATE TEMP TABLE saved_stream_resource AS SELECT * FROM payload_staging_resources WHERE attempt = ?1", [attempt.as_str()]).unwrap();
                                        assert!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1", [attempt.as_str()]).unwrap() > 0);
                                    }
                                    let damaged = members(&f);
                                    let failure = failure
                                        .test_retry(|phase, _| {
                                            assert!(!matches!(
                                                phase,
                                                "marker" | "application" | "release"
                                            ));
                                            Ok(())
                                        })
                                        .err()
                                        .expect(
                                            "missing stream/reclaim custody must block retirement",
                                        );
                                    assert_eq!(members(&f), damaged);
                                    assert_eq!(
                                        reservations(&f, &waiting.bucket),
                                        proofs_after_failure
                                    );
                                    {
                                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                        let pg =
                                            node.get_pg(original.subject.object_pg.get()).unwrap();
                                        pg.conn.execute_batch("INSERT INTO payload_staging_resources SELECT * FROM saved_stream_resource; DROP TABLE saved_stream_resource;").unwrap();
                                    }
                                    failure
                                } else {
                                    failure
                                };
                                let before_retry = members(&f);
                                let next = failure
                                    .test_retry(|phase, _| {
                                        assert!(
                                            !matches!(phase, "marker" | "application"),
                                            "confirmed cohort repeated"
                                        );
                                        if fault != "release-before" {
                                            assert_ne!(
                                                phase, "release",
                                                "confirmed creation-proof release repeated"
                                            );
                                        }
                                        Ok(())
                                    })
                                    .unwrap_or_else(|e| panic!("{}", e.error()));
                                if fault == "retirement-after" {
                                    assert_eq!(members(&f), before_retry);
                                }
                                next
                            } else {
                                drain
                                    .finish_embedded()
                                    .unwrap_or_else(|e| panic!("{}", e.error()))
                            };
                            let expected: Vec<_> = held
                                .into_iter()
                                .filter(|r| {
                                    !crate::metadata_command::BucketWriteReservationProof::from(r)
                                        .has_same_stable_identity(&commit.bucket_write_reservation)
                                })
                                .collect();
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            readback(&f, &stream);
                            if let Some(displaced) = &displaced {
                                let Some(
                                    crate::metadata_command::ObjectPayloadReclaimCommand::Segments(
                                        root,
                                    ),
                                ) = &commit.stale_payload
                                else {
                                    panic!("exact displaced reclaim")
                                };
                                let mut expected_owner =
                                    object::expected(&displaced.owner, &displaced.command);
                                expected_owner.lifecycle = StagingLifecycle::Retiring(
                                    StagingRetirement::PublishedRetained,
                                );
                                for reference in &mut expected_owner.references {
                                    reference.destination = StagingDestination::Reclaim {
                                        generation: displaced.owner.subject.payload_generation,
                                        part_number: None,
                                    };
                                }
                                for member in 0..5 {
                                    let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                    assert_eq!(
                                        pg.get_object_segments_reclaim(
                                            &root.bucket,
                                            &root.key,
                                            root.generation_id
                                        )
                                        .unwrap()
                                        .as_ref(),
                                        Some(root)
                                    );
                                    let snapshot = pg.command_build_snapshot().unwrap();
                                    assert_eq!(append::load(&pg, &displaced.owner), expected_owner);
                                    snapshot.finish().unwrap();
                                }
                                assert_eq!(
                                    Some(physical_owner(&f, &displaced.owner)),
                                    displaced_files
                                );
                            } else {
                                assert!(commit.stale_payload.is_none());
                            }
                            for member in 0..5 {
                                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                if let Some(upload) = &waiting_upload {
                                    assert_eq!(
                                        &pg.get_multipart_upload(&upload.upload_id).unwrap(),
                                        upload
                                    );
                                }
                                assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                            }
                            assert_eq!(physical_evidence(&f, &stream.owner, count), evidence);
                            assert_eq!(physical(&f), original_files);
                            let before = members(&f);
                            let result = next.prepare_if(None, |snapshot| {
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(!wait_part);
                                    if same_key {
                                        let Some(StoredObject::Live(row)) = current else { panic!("stream winner") };
                                        assert_eq!(row.etag, commit.object.etag);
                                        assert_eq!(row.generation_id, commit.object.generation_id);
                                    } else { assert!(current.is_none()); }
                                }
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), waiting_upload.as_ref());
                                    assert_eq!(part_number, 7);
                                }
                            }
                            Err::<(), _>("winner decision")
                        }).unwrap();
                            assert!(matches!(result, Err("winner decision")));
                            assert_eq!(members(&f), before);
                            assert!(section
                                .inspect_request_stream_introduction_contender(scope)
                                .is_err());
                            Ok::<(), String>(())
                        };
                        if wait_part {
                            admission
                                .active_multipart_object_route(&waiting.bucket, &waiting.key)
                                .unwrap()
                                .with_stream_introduction_scope(&waiting, action)
                                .unwrap()
                                .unwrap();
                        } else {
                            admission
                                .active_put_object_route(&waiting.bucket, &waiting.key)
                                .unwrap()
                                .with_stream_introduction_scope(&waiting, action)
                                .unwrap()
                                .unwrap();
                        }
                        assert_eq!(reservations(&f, &waiting.bucket), baseline);
                        assert_eq!(physical(&f), original_files);
                        drop(ready);
                        drop(fixture);
                    });
                }
            }
        }
    }
}

#[test]
fn staging_direct_contender_stream_abort_retains_ciphertext_and_forces_reinspection() {
    for count in [0, 2] {
        with_ready!(|f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let stream = prepare_stream_terminal(&f, &waiting.subject.key, count, true);
            let stream_files = physical_evidence(&f, &stream.owner, count);
            assert_eq!(stream.segments.len(), count);
            assert_eq!(stream.owner.windows.len(), count + 1);
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(
                terminal_input(fixture.encryption.clone(), fixture.payload_crc64),
                |snapshot| {
                    decisions.set(decisions.get() + 1);
                    assert!(
                        snapshot.existing_etag.is_none(),
                        "abort must not publish an object"
                    );
                    Err::<(), _>("stop after abort reinspection")
                },
            );
            let request = request
                .advance_embedded(&section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("only abort contender completed");
            assert_eq!(decisions.get(), 0);
            let mut expected = stream.owner.clone();
            expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::Unpublished);
            expected.references.clear();
            release_due(&mut expected.resources.creation);
            release_due(&mut expected.resources.generation);
            for member in 0..5 {
                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                assert_eq!(append::load(&pg, &stream.owner), expected);
                assert!(matches!(
                    pg.get_stream_upload(&stream.owner.subject.id.attempt),
                    Err(crate::MetadataError::StreamSessionNotFound { .. })
                ));
                assert!(pg
                    .list_stream_segments(&stream.owner.subject.id.attempt)
                    .unwrap()
                    .is_empty());
                snapshot.finish().unwrap();
            }
            assert_eq!(
                reservations(&f, &waiting.subject.bucket),
                original_reservations
            );
            assert_eq!(
                physical_evidence(&f, &stream.owner, count),
                stream_files,
                "slot retirement transfers cleanup; it cannot delete shards or acknowledgements"
            );
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            let failure = request
                .advance_embedded(&section)
                .err()
                .expect("original callback after abort reinspection");
            assert_eq!(
                failure.request_error(),
                Some(&"stop after abort reinspection")
            );
            assert_eq!(decisions.get(), 1);
        });
    }
}

#[test]
fn staging_direct_contender_stream_preserves_ciphertext_and_reinspects_exact_winner() {
    for case in [
        "same-key",
        "other-key",
        "empty",
        "lost-release",
        "lost-retirement",
        "conditional-loser",
    ] {
        with_ready!(|f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let files = physical(&f);
            let bounds = ready.test_terminal_bounds();
            let reservations_before = reservations(&f, &waiting.subject.bucket);
            let waiting_physical = physical_evidence(&f, &waiting, 1);
            let key = if case == "other-key" {
                (0..1000)
                    .map(|i| crate::tests::object_key(format!("stream-contender-{i}")))
                    .find(|key| {
                        topology().object_pg_for(&waiting.subject.bucket, key)
                            == waiting.subject.object_pg.get()
                    })
                    .unwrap()
            } else {
                waiting.subject.key.clone()
            };
            let stream = prepare_stream(&f, &key, if case == "empty" { 0 } else { 2 });
            let contender_physical = physical_evidence(&f, &stream.owner, stream.segments.len());
            assert_eq!(stream.owner.windows.len(), stream.segments.len() + 1);
            assert_ne!(stream.owner.subject.id, waiting.subject.id);
            if case == "other-key" {
                assert_ne!(stream.owner.subject.key, waiting.subject.key);
            } else {
                assert_eq!(stream.owner.subject.key, waiting.subject.key);
                assert_ne!(
                    stream.owner.subject.payload_generation,
                    waiting.subject.payload_generation
                );
            }
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let captured = ready
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut drain = captured
                .into_embedded_drain(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.id(), stream.command.id());
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(
                    drain.advance_embedded(&section).unwrap().applied_node(),
                    expected.map(NodeId::new)
                );
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            readback(&f, &stream);
            let mut terminal = drain
                .into_terminal(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal
                .retire_embedded(&section)
                .expect_err("creation proof still owed");
            if case == "lost-release" {
                terminal
                    .test_lose_reservation_release_reply(&section)
                    .unwrap_err();
                terminal
                    .retire_embedded(&section)
                    .expect_err("unconfirmed release");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(
                reservations(&f, &waiting.subject.bucket),
                reservations_before
            );
            if case == "lost-retirement" {
                terminal
                    .test_retire_embedded_with_hook(&section, |point| {
                        if point == "after-commit" {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "stream contender retirement reply lost",
                            });
                        }
                        Ok(())
                    })
                    .unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal
                    .into_payload()
                    .err()
                    .expect("unconfirmed custody")
                    .into_writer();
            }
            terminal.retire_embedded(&section).unwrap();
            let retired = members(&f);
            let attempts = terminal.test_attempts();
            terminal.retire_embedded(&section).unwrap();
            assert_eq!(terminal.test_attempts(), attempts);
            let ready = terminal
                .into_payload()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(ready.test_attempts(), attempts);
            let inspected = ready
                .inspect_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let etag = object::payload(&stream.command).object.etag.format();
            assert_eq!(
                inspected.auth_snapshot().existing_etag.as_deref(),
                (case != "other-key").then_some(etag.as_str())
            );
            let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
            if case == "conditional-loser" {
                let failure = inspected
                    .prepare_terminal_embedded_if(&section, &input, |snapshot| {
                        assert_eq!(snapshot.existing_etag.as_deref(), Some(etag.as_str()));
                        Err::<(), _>("conditional loser")
                    })
                    .err()
                    .expect("condition rejected against the actual winner");
                assert_eq!(failure.request_error(), Some(&"conditional loser"));
                assert!(failure.storage_error().is_none());
                drop(failure);
            } else {
                let _prepared = inspected
                    .prepare_terminal_embedded(&section, &input)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
            }
            assert_eq!(members(&f), retired);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical(&f), files);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_physical);
            assert_eq!(
                physical_evidence(&f, &stream.owner, stream.segments.len()),
                contender_physical
            );
            readback(&f, &stream);
        });
    }
}
