// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real ciphertext contender fixtures, not a streamed frontend activation.
//! Creation/append use complete publication; file seeding is storage-owned test
//! setup. The operation under test owns the waiting PUT through terminal drain.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
use crate::node_runtime::traits::{DurableBucketWriteReservationAcquire, PgMetadataStore};
use crate::types::{ObjectEncryptionSubject, SegmentShardIntegrityWitness};

#[path = "payload_staging_direct_contender_part_tests.rs"]
pub(in super::super::super::super::super) mod part_payload;

struct Stream {
    owner: StagingOwnerRecord,
    command: MetadataCommandEnvelope,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
    wrap_context: Vec<u8>,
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
    let _clock = crate::clock::test_time_override_guard(2_000);
    let stream = prepare_stream(f, key, 1);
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

    pub(in super::super::super::super::super) fn require(&self, f: &fanout_mixed::Mixed) {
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

fn prepare_stream_terminal_with_reclaim(
    f: &Setup,
    key: &crate::ObjectKey,
    count: usize,
    abort: bool,
    displaced: Option<&MetadataCommandEnvelope>,
) -> Stream {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let mut owner = fresh_capture::template(StagingTarget::StreamPut);
    owner.subject.key = key.clone();
    owner.subject.object_pg = PgId::new(topology().object_pg_for(&owner.subject.bucket, key));
    owner.subject.id.attempt = crate::tests::stream_session_id("stream-contender");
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
    owner = load_owner(f, &owner);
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
            object::command(&pg, &owner, crate::VersionId::Null)
        };
        let mut payload = raw.payload().clone();
        if let MetadataCommandPayload::CommitDirectPutObject(commit) = &mut payload {
            commit.object.encryption = committed;
            if let Some(displaced) = displaced {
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
    mut owner: StagingOwnerRecord,
    crypto: &crate::tests::SseS3SegmentTestFixture,
) -> StagingOwnerRecord {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        fresh_append_capture::prepare(&pg, &owner);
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
    let context = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let mut payload = append::command(&owner).payload().clone();
        let MetadataCommandPayload::AppendStreamSegment(append) = &mut payload else {
            unreachable!()
        };
        append.segment.segment_crc64 = crypto.storage_crc64;
        append.segment.payload_crc64 = crypto.payload_crc64;
        append.segment.shard_integrity = Some(witness.durable_record());
        let command = MetadataCommandEnvelope::new(next_id(&pg), payload);
        let context =
            ContextualCommand::from_described(candidate::capture(&pg, &owner, command, true));
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(4)),
            &topology(),
        )
        .unwrap();
        context
    };
    publish(f, &context);
    owner = load_owner(f, &owner);
    owner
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
                crate::VersionId::Null,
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
