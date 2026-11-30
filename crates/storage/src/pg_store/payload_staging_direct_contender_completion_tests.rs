// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real encrypted MPU completion in the waiting PUT's one-contender driver.
//! Physical seeding and command assembly are owner-local fixtures, not a live
//! multipart frontend. Retirement transfers responsibility; it deletes no data.
use super::*;

#[path = "payload_staging_direct_contender_multipart_deletion_tests.rs"]
mod deletion;

#[path = "payload_staging_stream_introduction_finalizer_completion_tests.rs"]
mod finalizer_completion;

struct CompletedUpload {
    command: MetadataCommandEnvelope,
    selected: Vec<Part>,
    owners: Vec<StagingOwnerRecord>,
    physical: Vec<Vec<(Vec<u8>, u64, u64)>>,
    wrap_context: Vec<u8>,
}

/// Completed multipart payload and its exact post-completion custody, retained
/// across conversion of the fixture to actual Unix/TLS endpoints.
pub(in super::super::super::super::super::super::super) struct PublishedMultipart {
    upload: CompletedUpload,
    retained: Vec<StagingOwnerRecord>,
}

/// Completed-object lineage for mixed terminal handoff. The abandoned finalizer
/// is not the publication that successfully selected the part.
pub(in crate::node_runtime::pg_store) struct PendingCompletedFinalizer {
    published: PublishedMultipart,
    proof: BucketWriteReservationProof,
    object: crate::StoredObject,
    successor: Option<PublishedMultipart>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime::pg_store) enum FinalizerDestination {
    Current,
    Reclaim,
    Noncurrent,
}

pub(in crate::node_runtime::pg_store) fn pending_completed_finalizer(
    f: &mut Setup,
    key: &crate::ObjectKey,
    count: usize,
    destination: FinalizerDestination,
) -> PendingCompletedFinalizer {
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;
    let _clock = crate::clock::test_time_override_guard(2_000);
    let version = if destination == FinalizerDestination::Noncurrent {
        crate::VersionId::from_u64(42)
    } else {
        crate::VersionId::Null
    };
    let mut published = published_multipart_with_count(f, key, version, count);
    // Establish that the old numbered object really is current before replacing it.
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(published.command().id().pg_id().get()).unwrap();
        let source = completion::payload(published.command());
        let version_row = pg
            .get_object_version(&source.object.bucket, key, version)
            .unwrap();
        assert_eq!(
            pg.get_object_meta(&source.object.bucket, key).unwrap(),
            version_row
        );
        assert!(
            matches!(version_row, StoredObject::Live(live) if live.became_noncurrent_at.is_none())
        );
    }
    let successor = (destination != FinalizerDestination::Current).then(|| {
        let id = crate::tests::multipart_upload_id("fin-reclaim-next");
        seed_upload_at_key(f, Some(&id), Some(key));
        let expected_upload = f
            .map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(f.context.id().pg_id().get())
            .unwrap()
            .get_multipart_upload(&id)
            .unwrap();
        for member in 0..5 {
            assert_eq!(
                f.map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .get_multipart_upload(&id)
                    .unwrap(),
                expected_upload
            );
        }
        let upload = prepare_completion_with_prefix(
            f,
            1,
            (destination == FinalizerDestination::Reclaim).then_some(published.command()),
            Some(&id),
            if destination == FinalizerDestination::Noncurrent {
                crate::VersionId::from_u64(43)
            } else {
                crate::VersionId::Null
            },
            "r-",
            (destination == FinalizerDestination::Noncurrent).then_some(5_000),
        );
        let context =
            ContextualCommand::decode_field(upload.command.clone(), &[1, 0, 0], &topology())
                .unwrap();
        publish(f, &context);
        assert_completed(f, &upload);
        for member in 0..5 {
            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
            let successor = completion::payload(&upload.command);
            assert_eq!(
                pg.get_object_meta(&successor.object.bucket, key).unwrap(),
                pg.get_object_version(&successor.object.bucket, key, successor.object.version_id)
                    .unwrap()
            );
        }
        let source_generation = completion::payload(published.command())
            .object
            .generation_id;
        assert_ne!(
            completion::payload(&upload.command).object.generation_id,
            source_generation
        );
        for owner in &mut published.retained {
            if destination == FinalizerDestination::Reclaim
                && owner.lifecycle == StagingLifecycle::Published
            {
                owner.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                for reference in &mut owner.references {
                    let StagingDestination::Object {
                        generation,
                        part_number,
                    } = reference.destination
                    else {
                        panic!("completed source")
                    };
                    assert_eq!(generation, source_generation);
                    reference.destination = StagingDestination::Reclaim {
                        generation,
                        part_number,
                    };
                }
            }
        }
        let retained = upload
            .owners
            .iter()
            .map(|owner| load_owner(f, owner))
            .collect();
        PublishedMultipart { upload, retained }
    });
    let selected = &published.upload.selected[0];
    let MetadataCommandPayload::CommitStreamPart(mut duplicate) =
        selected.command.payload().clone()
    else {
        unreachable!()
    };
    duplicate
        .bucket_write_reservation
        .reservation_id
        .push_str("-duplicate");
    duplicate
        .bucket_write_reservation
        .owner_token
        .push_str("-duplicate");
    let proof = duplicate.bucket_write_reservation.clone();
    let MetadataCommandPayload::CommitStreamPart(original) = selected.command.payload() else {
        unreachable!()
    };
    assert!(!proof.has_same_stable_identity(&original.bucket_write_reservation));
    acquire(f, &proof);
    let source = {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(selected.owner.subject.object_pg.get()).unwrap();
        MetadataCommandEnvelope::new(
            next_id(&pg),
            MetadataCommandPayload::CommitStreamPart(duplicate),
        )
    };
    assert_ne!(source.id(), selected.command.id());
    let cleanup = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            source.id().cluster_epoch(),
            source.id().pg_id(),
            crate::metadata_command::MetadataCommandLogIndex::new(
                source.id().log_index().get() + 1,
            )
            .unwrap(),
        ),
        MetadataCommandPayload::AbortStreamUpload(Box::new(
            crate::metadata_command::AbortStreamUploadCommand {
                bucket: original.bucket.clone(),
                key: original.key.clone(),
                session_id: original.session_id.clone(),
                staged_segments: Vec::new(),
                stream_create_bucket_write_reservation: None,
            },
        )),
    );
    let cleanup = ContextualCommand::abandoned_part(
        PartFinalizationSource::capture_for_test(&source)
            .unwrap()
            .bind_cleanup(cleanup, &topology())
            .unwrap(),
        &topology(),
    )
    .unwrap();
    install_finalizer_context(f, &source, cleanup);
    let object = {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(source.id().pg_id().get()).unwrap();
        pg.get_object_meta(&original.bucket, &original.key).unwrap()
    };
    PendingCompletedFinalizer {
        published,
        proof,
        object,
        successor,
    }
}

impl PendingCompletedFinalizer {
    pub(in crate::node_runtime::pg_store) fn expected(&self) -> crate::StoredObject {
        self.object.clone()
    }
    pub(in crate::node_runtime::pg_store) fn require_applied(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let mut owners = self.published.upload.owners.clone();
        let mut retained = self.published.retained.clone();
        if applied {
            let resource = StagingBucketResource::capture(
                &self.proof,
                PgId::new(topology().bucket_pg_for(&self.proof.bucket)),
            );
            owners[0]
                .resources
                .abandoned_finalizations
                .push(resource.clone());
            retained[0].resources.abandoned_finalizations.push(resource);
        }
        self.published.require_files(f);
        if let Some(successor) = &self.successor {
            successor.require_files(f);
            successor.require_member(f, member);
            let source = completion::payload(self.published.command());
            self.published
                .require_payload(f, &source.object.encryption, source.object.size);
            let command = completion::payload(successor.command());
            if let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) =
                &command.stale_payload
            {
                assert_eq!(
                    self.published.marker_reclaim(root.created_at),
                    crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root.clone())
                );
                let node = f.node(NodeId::new(member));
                let pg = node.get_pg(successor.command().id().pg_id().get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                for owner in &retained {
                    assert_eq!(append::load(&pg, owner), *owner);
                }
                assert_eq!(
                    pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                        .unwrap()
                        .as_ref(),
                    Some(root)
                );
                snapshot.finish().unwrap();
            } else {
                assert!(command.stale_payload.is_none());
                assert_ne!(source.object.version_id, command.object.version_id);
                self.published
                    .require_member_expected(f, member, &owners, &retained);
                let node = f.node(NodeId::new(member));
                let pg = node.get_pg(successor.command().id().pg_id().get()).unwrap();
                let StoredObject::Live(old) = pg
                    .get_object_version(
                        &source.object.bucket,
                        &source.object.key,
                        source.object.version_id,
                    )
                    .unwrap()
                else {
                    panic!("retained noncurrent multipart object")
                };
                assert_ne!(old.last_modified, command.last_modified_millis);
                assert_eq!(old.became_noncurrent_at, Some(command.last_modified_millis));
                assert!(pg
                    .get_multipart_reclaim(
                        &source.object.bucket,
                        &source.object.key,
                        source.object.generation_id
                    )
                    .unwrap()
                    .is_none());
            }
        } else {
            self.published
                .require_member_expected(f, member, &owners, &retained);
        }
        self.require_subject(f, member);
    }
    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
        exact_session: bool,
    ) -> crate::MultipartUploadRecord {
        let MetadataCommandPayload::CommitStreamPart(source) =
            self.published.upload.selected[0].command.payload()
        else {
            unreachable!()
        };
        request.target = crate::StreamUploadTarget::UploadPart {
            upload_id: source.upload.upload_id.clone(),
            part_number: source.part.part_number + u32::from(different_part),
        };
        request.encryption = source.upload.encryption.clone();
        if exact_session {
            request.session_id = source.session_id.clone();
        }
        source.upload.clone()
    }
    pub(in crate::node_runtime::pg_store) fn proof(&self) -> &BucketWriteReservationProof {
        &self.proof
    }
    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        self.published.seed_files(f);
        if let Some(successor) = &self.successor {
            successor.seed_files(f);
        }
        self.require(f);
    }
    pub(in crate::node_runtime::pg_store) fn require(&self, f: &fanout_mixed::Mixed) {
        for member in 0..5 {
            self.require_applied(f, member, false);
        }
    }
    fn require_subject(&self, f: &fanout_mixed::Mixed, member: u32) {
        let command = completion::payload(self.published.command());
        let node = f.node(NodeId::new(member));
        let pg = node
            .get_pg(self.published.command().id().pg_id().get())
            .unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            pg.get_object_meta(&command.object.bucket, &command.object.key)
                .unwrap(),
            self.object
        );
        assert!(
            matches!(pg.get_multipart_upload(&command.upload_id), Err(crate::MetadataError::NoSuchUpload { upload_id }) if upload_id == command.upload_id)
        );
        snapshot.finish().unwrap();
    }
}

pub(in super::super::super::super::super::super::super) fn published_multipart(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PublishedMultipart {
    published_multipart_at_version(f, key, crate::VersionId::Null)
}

pub(in super::super::super::super::super::super::super) fn published_multipart_at_version(
    f: &mut Setup,
    key: &crate::ObjectKey,
    version: crate::VersionId,
) -> PublishedMultipart {
    published_multipart_with_count(f, key, version, 1)
}

fn published_multipart_with_count(
    f: &mut Setup,
    key: &crate::ObjectKey,
    version: crate::VersionId,
    count: usize,
) -> PublishedMultipart {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let upload_id = crate::tests::multipart_upload_id("mixed-completed-source");
    seed_upload_at_key(f, Some(&upload_id), Some(key));
    let upload =
        prepare_completion_with_prefix(f, count, None, Some(&upload_id), version, "o-", None);
    let context =
        ContextualCommand::decode_field(upload.command.clone(), &[1, 0, 0], &topology()).unwrap();
    publish(f, &context);
    assert_completed(f, &upload);
    let retained = upload
        .owners
        .iter()
        .map(|owner| load_owner(f, owner))
        .collect();
    let command = completion::payload(&upload.command);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
    f.context = ContextualCommand::decode_field(
        MetadataCommandEnvelope::new(
            next_id(&pg),
            MetadataCommandPayload::ReserveObjectVersion(
                crate::metadata_command::ReserveObjectVersionCommand::new(
                    command.object.bucket.clone(),
                    key.clone(),
                    crate::VersionId::from_u64(42),
                ),
            ),
        ),
        &[1, 0, 0],
        &topology(),
    )
    .unwrap();
    PublishedMultipart { upload, retained }
}

impl PublishedMultipart {
    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        &self.upload.command
    }
    pub(in crate::node_runtime::pg_store) fn marker_reclaim(
        &self,
        created_at: u64,
    ) -> crate::metadata_command::ObjectPayloadReclaimCommand {
        let source = completion::payload(self.command());
        crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(
            crate::types::MultipartReclaimRecord::from_object_parts(
                &source.object.bucket,
                &source.object.key,
                source.object.generation_id,
                created_at,
                &source.parts,
                &source.selected_streaming_segments,
            ),
        )
    }

    pub(in crate::node_runtime::pg_store) fn require_marker_displacement(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        marker: &crate::metadata_command::InsertDeleteMarkerCommand,
        applied: bool,
    ) {
        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) =
            &marker.stale_payload
        else {
            panic!("multipart reclaim")
        };
        self.require_displacement(f, member, root, marker.last_modified_millis, applied);
    }
    pub(in crate::node_runtime::pg_store) fn require_multipart_deletion(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        command: &crate::metadata_command::DeleteObjectVersionCommand,
        applied: bool,
    ) {
        let crate::metadata_command::DeleteObjectVersionTarget::Live {
            payload: crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root),
            generation_id,
            ..
        } = &command.target
        else {
            panic!("multipart deletion")
        };
        assert_eq!(
            *generation_id,
            completion::payload(self.command()).object.generation_id
        );
        self.require_displacement(
            f,
            member,
            root,
            command.bucket_write_reservation.created_at,
            applied,
        );
        if applied {
            // Check the whole version, not only part numbers named in the root.
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.command().id().pg_id().get()).unwrap();
            let remaining: u64 = pg.conn.query_row(
                "SELECT COUNT(*) FROM multipart_part_segments WHERE bucket = ?1 AND key = ?2 AND version_id = ?3",
                rusqlite::params![root.bucket, root.key, command.version_id.to_u64() as i64],
                |row| row.get(0),
            ).unwrap();
            assert_eq!(
                remaining, 0,
                "removed version retains multipart segment rows"
            );
        }
    }

    pub(in crate::node_runtime::pg_store) fn require_displaced_by_object(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        command: &MetadataCommandEnvelope,
        applied: bool,
    ) {
        let successor = object::payload(command);
        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) =
            &successor.stale_payload
        else {
            panic!("multipart reclaim")
        };
        self.require_displacement(f, member, root, successor.last_modified_millis, applied);
    }

    fn require_displacement(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        root: &crate::types::MultipartReclaimRecord,
        created_at: u64,
        applied: bool,
    ) {
        self.require_files(f);
        let source = completion::payload(&self.upload.command);
        assert_eq!(
            (&root.bucket, &root.key, root.generation_id, root.created_at),
            (
                &source.object.bucket,
                &source.object.key,
                source.object.generation_id,
                created_at
            )
        );
        assert_eq!(root.parts.len(), source.parts.len());
        for (r, part) in root.parts.iter().zip(&source.parts) {
            assert_eq!(r.part_number, part.part_number);
            let segments: Vec<_> = source
                .selected_streaming_segments
                .iter()
                .filter(|s| s.part_number == part.part_number)
                .collect();
            assert_eq!(r.segments.len(), segments.len());
            for (r, s) in r.segments.iter().zip(segments) {
                assert_eq!(
                    (
                        r.part_number,
                        r.segment_index,
                        r.segment_okh,
                        r.segment_vid,
                        r.data_pg_id,
                        r.ec.k,
                        r.ec.m
                    ),
                    (
                        s.part_number,
                        s.segment_index,
                        s.segment_okh,
                        s.segment_vid,
                        s.data_pg_id,
                        s.ec_k,
                        s.ec_m
                    )
                );
            }
        }
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        for owner in &self.retained {
            let mut expected = owner.clone();
            if applied && matches!(expected.lifecycle, StagingLifecycle::Published) {
                expected.lifecycle =
                    StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                for reference in &mut expected.references {
                    let StagingDestination::Object {
                        generation,
                        part_number,
                    } = reference.destination
                    else {
                        panic!("object reference")
                    };
                    assert_eq!(generation, root.generation_id);
                    reference.destination = StagingDestination::Reclaim {
                        generation,
                        part_number,
                    };
                }
            }
            assert_eq!(append::load(&pg, owner), expected);
        }
        assert_eq!(
            pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                .unwrap()
                .as_ref(),
            applied.then_some(root)
        );
        let parts = pg
            .get_object_parts(&root.bucket, &root.key, source.object.version_id)
            .unwrap();
        if applied {
            assert!(parts.is_empty());
        } else {
            assert_eq!(parts, source.parts);
        }
        for part in &source.parts {
            let segments = pg
                .get_multipart_part_segments(
                    &root.bucket,
                    &root.key,
                    source.object.version_id,
                    part.part_number,
                )
                .unwrap();
            if applied {
                assert!(segments.is_empty());
            } else {
                assert_eq!(
                    segments,
                    source
                        .selected_streaming_segments
                        .iter()
                        .filter(|s| s.part_number == part.part_number)
                        .cloned()
                        .collect::<Vec<_>>()
                );
            }
        }
        snapshot.finish().unwrap();
        drop(pg);
        if !applied {
            self.require_member(f, member);
        }
    }

    pub(in super::super::super::super::super::super::super) fn seed_remote_files(
        &self,
        f: &fanout_mixed::Mixed,
    ) {
        self.seed_files(f);
        self.require(f);
    }

    fn seed_files(&self, f: &fanout_mixed::Mixed) {
        for (owner, evidence) in self.upload.owners.iter().zip(&self.upload.physical) {
            let mut evidence = evidence.iter();
            for window in &owner.windows[..owner.windows.len() - 1] {
                for (index, member) in window.participants.files.iter().enumerate() {
                    let (bytes, size, crc) = evidence.next().unwrap();
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    if f.remote(*member).is_some() {
                        let ack = f
                            .node(*member)
                            .write_shard_file(window.participants.data_pg.get(), &key, bytes)
                            .unwrap();
                        assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
                    }
                    let primary = window.participants.acknowledgement_primary;
                    if f.remote(primary).is_some() {
                        f.node(primary)
                            .get_pg(window.participants.data_pg.get())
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
        }
    }

    pub(in super::super::super::super::super::super::super) fn require(
        &self,
        f: &fanout_mixed::Mixed,
    ) {
        self.require_files(f);
        for member in 0..5 {
            self.require_member(f, member);
        }
    }

    fn require_files(&self, f: &fanout_mixed::Mixed) {
        for (owner, evidence) in self.upload.owners.iter().zip(&self.upload.physical) {
            let mut evidence = evidence.iter();
            for window in &owner.windows[..owner.windows.len() - 1] {
                for (index, member) in window.participants.files.iter().enumerate() {
                    let expected = evidence.next().unwrap();
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    let bytes = f
                        .node(*member)
                        .read_shard_file(window.participants.data_pg.get(), &key)
                        .unwrap();
                    let ack = f
                        .node(window.participants.acknowledgement_primary)
                        .get_pg(window.participants.data_pg.get())
                        .unwrap()
                        .stat_shard(&key)
                        .unwrap();
                    assert_eq!((bytes, ack.size, ack.crc64), *expected);
                }
            }
            assert!(evidence.next().is_none());
        }
    }

    fn require_member(&self, f: &fanout_mixed::Mixed, member: u32) {
        self.require_member_expected(f, member, &self.upload.owners, &self.retained);
    }

    fn require_member_expected(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        owners: &[StagingOwnerRecord],
        retained: &[StagingOwnerRecord],
    ) {
        let command = completion::payload(&self.upload.command);
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        completion::assert_complete(&pg, &self.upload.command, owners);
        for owner in retained {
            assert_eq!(append::load(&pg, owner), *owner);
        }
        let StoredObject::Live(object) = pg
            .get_object_version(
                &command.object.bucket,
                &command.object.key,
                command.object.version_id,
            )
            .unwrap()
        else {
            panic!("retained multipart object")
        };
        self.require_payload(f, &object.encryption, object.size);
        snapshot.finish().unwrap();
    }

    fn require_payload(
        &self,
        f: &fanout_mixed::Mixed,
        encryption: &crate::ObjectEncryption,
        size: u64,
    ) {
        let mut plaintext = Vec::new();
        for part in &self.upload.selected {
            for (index, crypto) in part.segments.iter().enumerate() {
                let window = &part.owner.windows[index];
                let mut bytes = Vec::new();
                for (shard, member) in window
                    .participants
                    .files
                    .iter()
                    .enumerate()
                    .take(usize::from(window.geometry.ec.k))
                {
                    bytes.extend(
                        f.node(*member)
                            .read_shard_file(
                                window.participants.data_pg.get(),
                                &crate::ShardKey::new(
                                    &window.segment_hash,
                                    window.start.get(),
                                    shard as u8,
                                ),
                            )
                            .unwrap(),
                    );
                }
                bytes.truncate(crypto.storage_bytes.len());
                assert_eq!(bytes, crypto.storage_bytes);
                let opened =
                    crypto.open_committed_payload(encryption, &self.upload.wrap_context, &bytes);
                assert_eq!(opened, b"data");
                plaintext.extend(opened);
            }
        }
        let segment_count = self
            .upload
            .selected
            .iter()
            .map(|part| part.segments.len())
            .sum::<usize>();
        assert_eq!(plaintext, b"data".repeat(segment_count));
        assert_eq!(plaintext.len() as u64, size);
    }
}

pub(in crate::node_runtime::pg_store) struct PendingCompletion {
    published: PublishedMultipart,
    upload: crate::MultipartUploadRecord,
    sessions: Vec<crate::StreamUploadRecord>,
    parts: Vec<(
        crate::types::MultipartPartRecord,
        Vec<crate::types::MultipartPartSegmentRecord>,
    )>,
    object: crate::StoredObject,
    displaced: Option<(super::super::PublishedCiphertext, crate::StoredObject)>,
    displaced_multipart: Option<(PublishedMultipart, crate::StoredObject)>,
}

pub(in crate::node_runtime::pg_store) fn pending_completion(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingCompletion {
    pending_completion_with_overwrite(f, key, false)
}

pub(in crate::node_runtime::pg_store) fn pending_completion_with_overwrite(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: bool,
) -> PendingCompletion {
    pending_completion_displacing(
        f,
        key,
        if overwrite {
            CompletionDisplacement::Standard
        } else {
            CompletionDisplacement::None
        },
    )
}

pub(in crate::node_runtime::pg_store) fn pending_completion_over_multipart(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingCompletion {
    pending_completion_displacing(f, key, CompletionDisplacement::Multipart)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompletionDisplacement {
    None,
    Standard,
    Multipart,
}

fn pending_completion_displacing(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: CompletionDisplacement,
) -> PendingCompletion {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let displaced = (overwrite == CompletionDisplacement::Standard).then(|| {
        let old = super::super::published_ciphertext(f, key);
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(old.owner.subject.object_pg.get()).unwrap();
        let row = pg.get_object_meta(&old.owner.subject.bucket, key).unwrap();
        (old, row)
    });
    let displaced_multipart = (overwrite == CompletionDisplacement::Multipart).then(|| {
        let old = published_multipart(f, key);
        let command = completion::payload(&old.upload.command);
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(old.upload.command.id().pg_id().get()).unwrap();
        let row = pg.get_object_meta(&command.object.bucket, key).unwrap();
        assert_eq!(row, pg.get_object_version(&command.object.bucket, key, command.object.version_id).unwrap());
        assert!(matches!(&row, crate::StoredObject::Live(live) if live.generation_id == command.object.generation_id));
        (old, row)
    });
    let upload_id = crate::tests::multipart_upload_id("mixed-completion-source");
    seed_upload_at_key(f, Some(&upload_id), Some(key));
    let completed = prepare_completion_for_upload(
        f,
        1,
        displaced
            .as_ref()
            .map(|(old, _)| &old.stream.command)
            .or_else(|| {
                displaced_multipart
                    .as_ref()
                    .map(|(old, _)| &old.upload.command)
            }),
        Some(&upload_id),
    );
    f.context = ContextualCommand::decode_field(completed.command.clone(), &[1, 0, 0], &topology())
        .unwrap();
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(completed.command.id().pg_id().get()).unwrap();
    let upload = pg.get_multipart_upload(&upload_id).unwrap();
    let sessions = completion::payload(&completed.command)
        .stream_uploads
        .iter()
        .map(|session| pg.get_stream_upload(&session.session_id).unwrap())
        .collect();
    let parts = [3, 7, 11]
        .into_iter()
        .map(|number| {
            (
                pg.get_multipart_part(&upload_id, number).unwrap(),
                pg.get_multipart_part_segments_for_upload_part(
                    &upload.bucket,
                    &upload.key,
                    &upload_id,
                    number,
                )
                .unwrap(),
            )
        })
        .collect();
    let original = introduction::state(&pg);
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    f.context
        .application(&topology())
        .unwrap()
        .apply_in_open_transaction(&pg, 4)
        .unwrap();
    let retained = completed
        .owners
        .iter()
        .map(|owner| append::load(&pg, owner))
        .collect();
    let object = pg.get_object_meta(&upload.bucket, &upload.key).unwrap();
    pg.conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(introduction::state(&pg), original);
    PendingCompletion {
        sessions,
        published: PublishedMultipart {
            upload: completed,
            retained,
        },
        upload,
        parts,
        object,
        displaced,
        displaced_multipart,
    }
}

impl PendingCompletion {
    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        part_number: u32,
    ) -> crate::MultipartUploadRecord {
        request.bucket = self.upload.bucket.clone();
        request.key = self.upload.key.clone();
        request.encryption = self.upload.encryption.clone();
        request.target = crate::StreamUploadTarget::UploadPart {
            upload_id: self.upload.upload_id.clone(),
            part_number,
        };
        self.upload.clone()
    }
    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        &self.published.upload.command
    }
    pub(in crate::node_runtime::pg_store) fn proof(&self) -> BucketWriteReservationProof {
        completion::payload(self.command())
            .bucket_write_reservation
            .clone()
    }
    pub(in crate::node_runtime::pg_store) fn expected(&self) -> crate::StoredObject {
        self.object.clone()
    }
    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        if let Some((old, _)) = &self.displaced_multipart {
            old.seed_remote_files(f);
        }
        if let Some((old, _)) = &self.displaced {
            old.seed_remote_files(f);
        }
        self.published.seed_files(f);
        for member in 0..5 {
            self.require(f, member, false);
        }
    }
    pub(in crate::node_runtime::pg_store) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        self.published.require_files(f);
        if let Some((old, _)) = &self.displaced_multipart {
            old.require_files(f);
            let source = completion::payload(&old.upload.command);
            let commit = completion::payload(self.command());
            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) =
                &commit.stale_payload
            else {
                panic!("multipart reclaim")
            };
            assert_eq!(root.bucket, source.object.bucket);
            assert_eq!(root.key, source.object.key);
            assert_eq!(root.generation_id, source.object.generation_id);
            assert_eq!(root.created_at, commit.last_modified_millis);
            assert_eq!(root.parts.len(), source.parts.len());
            for (retained, part) in root.parts.iter().zip(&source.parts) {
                assert_eq!(retained.part_number, part.part_number);
                let segments: Vec<_> = source
                    .selected_streaming_segments
                    .iter()
                    .filter(|s| s.part_number == part.part_number)
                    .collect();
                assert_eq!(retained.segments.len(), segments.len());
                for (r, s) in retained.segments.iter().zip(segments) {
                    assert_eq!(
                        (
                            r.part_number,
                            r.segment_index,
                            r.segment_okh,
                            r.segment_vid,
                            r.data_pg_id,
                            r.ec.k,
                            r.ec.m
                        ),
                        (
                            s.part_number,
                            s.segment_index,
                            s.segment_okh,
                            s.segment_vid,
                            s.data_pg_id,
                            s.ec_k,
                            s.ec_m
                        )
                    );
                }
            }
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.command().id().pg_id().get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            for owner in &old.retained {
                let mut expected = owner.clone();
                if applied && matches!(expected.lifecycle, StagingLifecycle::Published) {
                    expected.lifecycle =
                        StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                    for reference in &mut expected.references {
                        let StagingDestination::Object {
                            generation,
                            part_number,
                        } = reference.destination
                        else {
                            panic!("object-bound predecessor")
                        };
                        assert_eq!(generation, root.generation_id);
                        reference.destination = StagingDestination::Reclaim {
                            generation,
                            part_number,
                        };
                    }
                }
                assert_eq!(append::load(&pg, owner), expected);
            }
            assert_eq!(
                pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap()
                    .as_ref(),
                applied.then_some(root)
            );
            snapshot.finish().unwrap();
        }
        if let Some((old, _)) = &self.displaced {
            let bytes = old.stored(f);
            assert_eq!(
                old.stream.segments[0].open_committed_payload(
                    &object::payload(&old.stream.command).object.encryption,
                    &old.stream.wrap_context,
                    &bytes,
                ),
                b"data"
            );
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.command().id().pg_id().get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            let commit = completion::payload(self.command());
            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
                &commit.stale_payload
            else {
                panic!("standard displaced payload")
            };
            let source = object::payload(&old.stream.command);
            assert_eq!(root.bucket, source.object.bucket);
            assert_eq!(root.key, source.object.key);
            assert_eq!(root.generation_id, source.object.generation_id);
            assert_eq!(root.segments.len(), source.segments.len());
            for (retained, original) in root.segments.iter().zip(&source.segments) {
                assert_eq!(retained.segment_index, original.segment_index);
                assert_eq!(retained.segment_okh, original.segment_okh);
                assert_eq!(retained.segment_vid, original.segment_vid);
                assert_eq!(retained.data_pg_id, original.data_pg_id);
                assert_eq!(
                    (retained.ec.k, retained.ec.m),
                    (original.ec_k, original.ec_m)
                );
            }
            assert_eq!(root.created_at, commit.last_modified_millis);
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
            snapshot.finish().unwrap();
        }
        if applied {
            self.published.require_member(f, member);
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.command().id().pg_id().get()).unwrap();
            assert_eq!(
                pg.get_object_meta(&self.upload.bucket, &self.upload.key)
                    .unwrap(),
                self.object
            );
        } else {
            let node = f.node(NodeId::new(member));
            let pg = node.get_pg(self.command().id().pg_id().get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            assert_eq!(
                pg.get_multipart_upload(&self.upload.upload_id).unwrap(),
                self.upload
            );
            if let Some((_, old)) = &self.displaced {
                assert_eq!(
                    &pg.get_object_meta(&self.upload.bucket, &self.upload.key)
                        .unwrap(),
                    old
                );
            } else if let Some((old, row)) = &self.displaced_multipart {
                assert_eq!(
                    &pg.get_object_meta(&self.upload.bucket, &self.upload.key)
                        .unwrap(),
                    row
                );
                let source = completion::payload(&old.upload.command);
                assert_eq!(
                    pg.get_object_parts(
                        &source.object.bucket,
                        &source.object.key,
                        source.object.version_id
                    )
                    .unwrap(),
                    source.parts
                );
                for part in &source.parts {
                    assert_eq!(
                        pg.get_multipart_part_segments(
                            &source.object.bucket,
                            &source.object.key,
                            source.object.version_id,
                            part.part_number,
                        )
                        .unwrap(),
                        source
                            .selected_streaming_segments
                            .iter()
                            .filter(|s| s.part_number == part.part_number)
                            .cloned()
                            .collect::<Vec<_>>()
                    );
                }
            } else {
                assert!(pg
                    .get_object_meta(&self.upload.bucket, &self.upload.key)
                    .is_err());
            }
            for owner in &self.published.upload.owners {
                assert_eq!(append::load(&pg, owner), *owner);
            }
            for (part, segments) in &self.parts {
                assert_eq!(
                    pg.get_multipart_part(&self.upload.upload_id, part.part_number)
                        .unwrap(),
                    *part
                );
                assert_eq!(
                    &pg.get_multipart_part_segments_for_upload_part(
                        &self.upload.bucket,
                        &self.upload.key,
                        &self.upload.upload_id,
                        part.part_number
                    )
                    .unwrap(),
                    segments
                );
            }
            let command = completion::payload(self.command());
            for session in &self.sessions {
                assert_eq!(pg.get_stream_upload(&session.session_id).unwrap(), *session);
                let expected = command
                    .stream_upload_segments
                    .iter()
                    .filter(|segment| segment.session_id == session.session_id)
                    .cloned()
                    .collect::<Vec<_>>();
                assert_eq!(
                    pg.list_stream_segments(&session.session_id).unwrap(),
                    expected
                );
            }
            snapshot.finish().unwrap();
        }
    }
}

fn prepare_completion(f: &Setup, count: usize) -> CompletedUpload {
    prepare_completion_with_reclaim(f, count, None)
}

fn prepare_completion_with_reclaim(
    f: &Setup,
    count: usize,
    displaced: Option<&MetadataCommandEnvelope>,
) -> CompletedUpload {
    prepare_completion_for_upload(f, count, displaced, None)
}

fn prepare_completion_for_upload(
    f: &Setup,
    count: usize,
    displaced: Option<&MetadataCommandEnvelope>,
    upload: Option<&crate::UploadId>,
) -> CompletedUpload {
    prepare_completion_for_version(f, count, displaced, upload, crate::VersionId::Null)
}

fn prepare_completion_for_version(
    f: &Setup,
    count: usize,
    displaced: Option<&MetadataCommandEnvelope>,
    upload: Option<&crate::UploadId>,
    version: crate::VersionId,
) -> CompletedUpload {
    prepare_completion_with_prefix(
        f,
        count,
        displaced,
        upload,
        version,
        if upload.is_some() { "n-" } else { "" },
        None,
    )
}

fn prepare_completion_with_prefix(
    f: &Setup,
    count: usize,
    displaced: Option<&MetadataCommandEnvelope>,
    upload: Option<&crate::UploadId>,
    version: crate::VersionId,
    prefix: &str,
    last_modified_millis: Option<u64>,
) -> CompletedUpload {
    let mut selected = Vec::new();
    let mut owners = Vec::new();
    let mut physical = Vec::new();
    for number in [3, 7, 11] {
        let staged = stage_attempt_for_upload(
            f,
            count,
            &format!("{prefix}complete-{number}"),
            number,
            upload,
        );
        let part = finish_attempt(f, staged);
        let context =
            ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
        publish(f, &context);
        read_part(f, &part); // provisional DEK and real ciphertext before completion
        owners.push(load_owner(f, &part.owner));
        physical.push(physical_evidence(f, &part.owner, count));
        if number != 7 {
            selected.push(part);
        }
    }
    // One unfinalized replacement of a selected part and an empty attempt.
    for (number, segments) in [(3, count), (15, 0)] {
        let staged = stage_attempt_for_upload(
            f,
            segments,
            &format!("{prefix}unfinished-{number}"),
            number,
            upload,
        );
        physical.push(physical_evidence(f, &staged.owner, segments));
        owners.push(staged.owner);
    }
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let (command, wrap_context) = {
        let pg = node.get_pg(owners[0].subject.object_pg.get()).unwrap();
        let raw = completion::command(&pg, &owners[0], version);
        let id = next_id(&pg);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
            unreachable!()
        };
        if let Some(timestamp) = last_modified_millis {
            commit.last_modified_millis = timestamp;
        }
        let upload = pg.get_multipart_upload(&commit.upload_id).unwrap();
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
        assert_eq!(crypto.encryption, upload.encryption);
        let subject = ObjectEncryptionSubject::standard_object(
            owners[0].subject.bucket_incarnation,
            &upload.bucket,
            &upload.key,
            upload.object_generation_id,
            &upload.encryption,
        );
        let wrap_context = subject.dek_wrap_subject().aead_context().to_vec();
        // Replace the metadata-only builder's synthetic wrap with the real DEK.
        commit.object.encryption = crypto.committed_encryption(&subject);
        let part_etags = commit
            .parts
            .iter()
            .flat_map(|part| part.etag.iter().copied())
            .collect::<Vec<_>>();
        commit.object.etag = crate::ObjectEtag::multipart(
            checksum::crc64::checksum(&part_etags).to_be_bytes(),
            commit.parts.len() as u32,
        );
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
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
        if let Some(displaced) = displaced.filter(|command| {
            matches!(
                command.payload(),
                MetadataCommandPayload::CommitMultipartObject(_)
            )
        }) {
            let old = completion::payload(displaced);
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
        assert_eq!(
            commit
                .parts
                .iter()
                .map(|p| p.part_number)
                .collect::<Vec<_>>(),
            [3, 11]
        );
        assert_eq!(commit.omitted_parts.len(), 1);
        assert_eq!(commit.omitted_parts[0].part_number, 7);
        assert_eq!(commit.stream_uploads.len(), 2);
        assert_eq!(commit.selected_streaming_segments.len(), count * 2);
        assert_eq!(commit.omitted_streaming_segments.len(), count);
        assert_eq!(commit.stream_upload_segments.len(), count);
        (MetadataCommandEnvelope::new(id, payload), wrap_context)
    };
    acquire(f, &completion::payload(&command).bucket_write_reservation);
    {
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    }
    CompletedUpload {
        command,
        selected,
        owners,
        physical,
        wrap_context,
    }
}

fn assert_completed(f: &Setup, upload: &CompletedUpload) {
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        completion::assert_complete(&pg, &upload.command, &upload.owners);
        snapshot.finish().unwrap();
    }
    assert_completed_payload(f, upload);
}

fn assert_completed_payload(f: &Setup, upload: &CompletedUpload) {
    let command = completion::payload(&upload.command);
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let StoredObject::Live(object) = pg
            .get_object_version(
                &command.object.bucket,
                &command.object.key,
                command.object.version_id,
            )
            .unwrap()
        else {
            panic!("completed object must be visible")
        };
        assert_eq!(
            object.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ObjectSubjectV2
        );
        let mut plaintext = Vec::new();
        let mut part_etags = Vec::new();
        for part in &upload.selected {
            let MetadataCommandPayload::CommitStreamPart(part_command) = part.command.payload()
            else {
                unreachable!()
            };
            let manifest = pg
                .get_multipart_part_segments(
                    &object.bucket,
                    &object.key,
                    object.version_id,
                    part_command.part.part_number,
                )
                .unwrap();
            assert_eq!(manifest.len(), part.segments.len());
            let start = plaintext.len();
            for (segment, crypto) in manifest.iter().zip(&part.segments) {
                let window = &part.owner.windows[segment.segment_index as usize];
                assert_eq!(segment.segment_okh, window.segment_hash);
                assert_eq!(segment.segment_vid, window.start);
                assert_eq!(segment.segment_crc64, crypto.storage_crc64);
                let mut bytes = window
                    .participants
                    .files
                    .iter()
                    .enumerate()
                    .take(usize::from(window.geometry.ec.k))
                    .flat_map(|(index, member)| {
                        f.map
                            .node(*member)
                            .unwrap()
                            .test_node()
                            .read_shard_file(
                                segment.data_pg_id,
                                &crate::ShardKey::new(
                                    &segment.segment_okh,
                                    segment.segment_vid.get(),
                                    index as u8,
                                ),
                            )
                            .unwrap()
                    })
                    .collect::<Vec<_>>();
                bytes.truncate(crypto.storage_bytes.len());
                assert_eq!(bytes, crypto.storage_bytes);
                let opened =
                    crypto.open_committed_payload(&object.encryption, &upload.wrap_context, &bytes);
                assert_eq!(opened, b"data");
                plaintext.extend(opened);
            }
            let crc = checksum::crc64::checksum(&plaintext[start..]);
            assert_eq!(crc, part_command.part.payload_crc64);
            assert_eq!(part_command.part.etag, crc.to_be_bytes());
            part_etags.extend(crc.to_be_bytes());
        }
        assert_eq!(
            plaintext,
            b"data".repeat(command.selected_streaming_segments.len())
        );
        assert_eq!(plaintext.len() as u64, object.size);
        assert_eq!(
            object.etag,
            crate::ObjectEtag::multipart(
                checksum::crc64::checksum(&part_etags).to_be_bytes(),
                upload.selected.len() as u32,
            )
        );
        snapshot.finish().unwrap();
    }
    for (owner, before) in upload.owners.iter().zip(&upload.physical) {
        assert_eq!(
            physical_evidence(f, owner, owner.windows.len() - 1),
            *before,
            "selected, omitted and unfinished files/acks all survive slot retirement"
        );
    }
}

#[test]
fn staging_stream_introduction_completion_reinspects_exact_waiting_subject() {
    introduction_completion(None, false);
}

#[test]
fn staging_stream_introduction_completion_overwrite_retains_exact_standard_reclaim() {
    introduction_completion(None, true);
}

#[derive(Clone, Copy)]
enum IntroductionFailure {
    Interrupt(&'static str, &'static str),
    Displaced(DisplacementDamage),
    Resource {
        part_number: u32,
        unfinished: bool,
        role: i64,
    },
}

#[derive(Clone, Copy)]
pub(super) enum DisplacementDamage {
    CreationResource,
    ReclaimTimestamp,
}

pub(super) fn change_displaced_custody(
    f: &Setup,
    owner: &StagingOwnerRecord,
    root: &crate::metadata_command::ObjectPayloadReclaimCommand,
    damage: DisplacementDamage,
    restore: bool,
) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    match damage {
        DisplacementDamage::CreationResource => {
            if restore {
                pg.conn.execute_batch("INSERT INTO payload_staging_resources SELECT * FROM saved_displaced_resource; DROP TABLE saved_displaced_resource;").unwrap();
            } else {
                let attempt = owner.subject.id.attempt.as_str();
                pg.conn.execute("CREATE TEMP TABLE saved_displaced_resource AS SELECT * FROM payload_staging_resources WHERE attempt = ?1 AND role = 0", [attempt]).unwrap();
                assert_eq!(
                    pg.conn
                        .execute(
                            "DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = 0",
                            [attempt]
                        )
                        .unwrap(),
                    1
                );
            }
        }
        DisplacementDamage::ReclaimTimestamp => {
            change_reclaim_timestamp(&pg, root, restore);
        }
    }
}

pub(in crate::node_runtime::pg_store) fn change_reclaim_timestamp(
    pg: &PgStore,
    root: &crate::metadata_command::ObjectPayloadReclaimCommand,
    restore: bool,
) {
    let (table, bucket, key, generation, created_at) = match root {
        crate::metadata_command::ObjectPayloadReclaimCommand::Segments(r) => (
            "object_segments_reclaims",
            &r.bucket,
            &r.key,
            r.generation_id,
            r.created_at,
        ),
        crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(r) => (
            "multipart_reclaims",
            &r.bucket,
            &r.key,
            r.generation_id,
            r.created_at,
        ),
    };
    let (before, after) = if restore {
        (created_at + 1, created_at)
    } else {
        (created_at, created_at + 1)
    };
    assert_eq!(pg.conn.execute(
                &format!("UPDATE {table} SET created_at = ?1 WHERE bucket = ?2 AND key = ?3 AND generation_id = ?4 AND created_at = ?5"),
                rusqlite::params![after, bucket, key, generation.get(), before],
            ).unwrap(), 1);
}

#[test]
fn staging_stream_introduction_completion_standard_reclaim_damage_retains_retry_custody() {
    for damage in [
        DisplacementDamage::CreationResource,
        DisplacementDamage::ReclaimTimestamp,
    ] {
        introduction_completion(Some(IntroductionFailure::Displaced(damage)), true);
    }
}

#[test]
fn staging_stream_introduction_completion_overwrite_retains_exact_multipart_reclaim() {
    introduction_multipart_overwrite(None);
}

#[test]
fn staging_stream_introduction_completion_multipart_reclaim_damage_retains_retry_custody() {
    for damage in [
        DisplacementDamage::CreationResource,
        DisplacementDamage::ReclaimTimestamp,
    ] {
        introduction_multipart_overwrite(Some(damage));
    }
}

fn introduction_multipart_overwrite(damage: Option<DisplacementDamage>) {
    for old_count in [0, 2] {
        for new_count in [0, 2] {
            if damage.is_some() && new_count != 2 {
                continue;
            }
            for wait_part in [false, true] {
                with_ready!(@setup seed, |f, ready, fixture, admission| {
                    let original = files::load_owner(&f);
                    let original_evidence = physical_evidence(&f, &original, 1);
                    let baseline = reservations(&f, &original.subject.bucket);
                    let old = prepare_completion(&f, old_count);
                    let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
                    publish(&f, &context);
                    assert_completed(&f, &old);
                    let old_commit = completion::payload(&old.command);
                    let mut expected_owners = old.owners.iter().map(|owner| load_owner(&f, owner)).collect::<Vec<_>>();
                    for owner in &mut expected_owners {
                        if matches!(owner.lifecycle, StagingLifecycle::Published) {
                            owner.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                            for reference in &mut owner.references {
                                let StagingDestination::Object { generation, part_number } = reference.destination else { panic!("selected object reference") };
                                assert_eq!(generation, old_commit.object.generation_id);
                                reference.destination = StagingDestination::Reclaim { generation, part_number };
                            }
                        }
                    }
                    let new_id = crate::tests::multipart_upload_id("completion-successor");
                    assert_ne!(new_id, old_commit.upload_id);
                    seed_upload(&f, Some(&new_id));
                    let new = prepare_completion_for_upload(&f, new_count, Some(&old.command), Some(&new_id));
                    let commit = completion::payload(&new.command);
                    assert_eq!(commit.upload_id, new_id);
                    assert_ne!(commit.object.generation_id, old_commit.object.generation_id);
                    let waiting = crate::CreateStreamUploadReq {
                        session_id: crate::tests::stream_session_id("mpu-overwrite"),
                        bucket: original.subject.bucket.clone(), key: original.subject.key.clone(),
                        target: if wait_part { crate::StreamUploadTarget::UploadPart { upload_id: new_id.clone(), part_number: 3 } } else { crate::StreamUploadTarget::PutObject },
                        encryption: crate::tests::sse_s3_segment_test_fixture(b"data", 0).encryption,
                    };
                    let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                        let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                        let section = route.lock_until(deadline()).unwrap();
                        let held = reservations(&f, &waiting.bucket);
                        let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
                            .into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = if let Some(damage) = damage {
                            let failure = drain.test_finish(|phase, at| {
                                if (phase, at) == ("retirement", "before-delete") {
                                    Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected displaced retirement interruption" })
                                } else { Ok(()) }
                            }).err().expect("stop before retirement");
                            assert!(failure.error().to_string().contains("injected displaced retirement interruption"), "{}", failure.error());
                            let owner = &old.selected[0].owner;
                            let root = commit.stale_payload.as_ref().unwrap();
                            let proofs = reservations(&f, &waiting.bucket);
                            assert!(!proofs.iter().any(|r| BucketWriteReservationProof::from(r).has_same_stable_identity(&commit.bucket_write_reservation)));
                            change_displaced_custody(&f, owner, root, damage, false);
                            let damaged = members(&f);
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("damaged displaced custody must block retirement");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), proofs);
                            change_displaced_custody(&f, owner, root, damage, true);
                            failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).unwrap_or_else(|e| panic!("{}", e.error()))
                        } else { drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error())) };
                        let expected: Vec<_> = held.into_iter().filter(|r| !BucketWriteReservationProof::from(r).has_same_stable_identity(&commit.bucket_write_reservation)).collect();
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        assert_completed(&f, &new);
                        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root)) = &commit.stale_payload else { panic!("multipart reclaim") };
                        assert_eq!(root.generation_id, old_commit.object.generation_id);
                        assert_eq!(root.created_at, commit.last_modified_millis);
                        assert_eq!(root.parts.iter().map(|p| p.part_number).collect::<Vec<_>>(), [3, 11]);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            assert_eq!(pg.get_multipart_reclaim(&root.bucket, &root.key, root.generation_id).unwrap().as_ref(), Some(root));
                            let snapshot = pg.command_build_snapshot().unwrap();
                            for (owner, expected) in old.owners.iter().zip(&expected_owners) {
                                assert_eq!(&append::load(&pg, owner), expected);
                            }
                            snapshot.finish().unwrap();
                        }
                        for (owner, evidence) in old.owners.iter().zip(&old.physical) {
                            assert_eq!(&physical_evidence(&f, owner, owner.windows.len() - 1), evidence);
                        }
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_evidence);
                        let before = members(&f);
                        let calls = std::cell::Cell::new(0);
                        let result = next.prepare_if(None, |snapshot| {
                            calls.set(calls.get() + 1);
                            let crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current: Some(StoredObject::Live(object)) } = snapshot else { panic!("exact completion winner") };
                            assert!(!wait_part);
                            assert_eq!(object.generation_id, commit.object.generation_id);
                            assert_eq!(object.etag, commit.object.etag);
                            Err::<(), _>("waiting decision")
                        });
                        if wait_part {
                            assert_eq!(calls.get(), 0);
                            assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { ref upload_id })) if upload_id == &new_id.to_string()));
                        } else {
                            assert_eq!(calls.get(), 1);
                            assert!(matches!(result, Ok(Err("waiting decision"))));
                        }
                        assert_eq!(members(&f), before);
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                        Ok::<(), String>(())
                    };
                    if wait_part {
                        admission.active_multipart_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                    } else {
                        admission.active_put_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                    }
                    assert_eq!(reservations(&f, &waiting.bucket), baseline);
                    drop(ready); drop(fixture);
                });
            }
        }
    }
}

#[test]
fn staging_stream_introduction_completion_retries_terminal_interruptions() {
    for (phase, at) in [
        ("release", "before"),
        ("release", "after"),
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
    ] {
        introduction_completion(Some(IntroductionFailure::Interrupt(phase, at)), false);
    }
}

#[test]
fn staging_stream_introduction_completion_requires_each_payload_class_resource() {
    for (part_number, unfinished, role) in [
        (3, false, 0),
        (3, false, 1),
        (7, false, 0),
        (7, false, 1),
        (3, true, 0),
        (15, true, 0),
    ] {
        introduction_completion(
            Some(IntroductionFailure::Resource {
                part_number,
                unfinished,
                role,
            }),
            false,
        );
    }
}

fn introduction_completion(fault: Option<IntroductionFailure>, overwrite: bool) {
    for count in [0, 2] {
        for (waiting_part, independent, unrelated) in [
            (None, false, false),
            (Some(3), false, false),
            (Some(15), false, false),
            (Some(3), true, false),
            (None, false, true),
            (Some(3), true, true),
        ] {
            if fault.is_some()
                && (count != 2 || independent || unrelated || waiting_part == Some(15))
            {
                continue;
            }
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical(&f);
                let baseline = reservations(&f, &original.subject.bucket);
                let waiting_key = if unrelated {
                    (0..1000).map(|n| crate::tests::object_key(format!("completion-waiter-{n}")))
                        .find(|key| key != &original.subject.key && topology().object_pg_for(&original.subject.bucket, key) == original.subject.object_pg.get()).unwrap()
                } else { original.subject.key.clone() };
                assert_eq!(topology().object_pg_for(&original.subject.bucket, &waiting_key), original.subject.object_pg.get());
                assert_eq!(waiting_key != original.subject.key, unrelated);
                let waiting_upload = if independent {
                    let request = crate::CreateMultipartUploadReq {
                        upload_id: crate::tests::multipart_upload_id("completion-independent"),
                        bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                        tags: None, metadata_blob: Default::default(), system_metadata_blob: Default::default(),
                        initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                        owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                        acl_grants: Default::default(), public_read: false, object_lock: Default::default(),
                        checksum: None, encryption: crate::tests::sse_s3_segment_test_fixture(b"waiting", 0).encryption,
                    };
                    let mut expected = None;
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        pg.create_multipart_upload(&request).unwrap();
                        let upload = pg.get_multipart_upload(&request.upload_id).unwrap();
                        if let Some(expected) = &expected { assert_eq!(&upload, expected); }
                        expected = Some(upload);
                        pg.refresh_metadata_command_state_digest().unwrap();
                        pg.recover_complete_command_state(PgStoreRecoveryContext::for_node(NodeId::new(member)), &topology()).unwrap();
                    }
                    expected
                } else { None };
                let displaced = overwrite.then(|| super::super::super::publication::put(&f, &original.subject.key, "old-complete", 0x59, true));
                let displaced_evidence = displaced.as_ref().map(|p| physical_evidence(&f, &p.owner, 1));
                let completed = prepare_completion_with_reclaim(&f, count, displaced.as_ref().map(|p| &p.command));
                let commit = completion::payload(&completed.command);
                let original_upload = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    pg.get_multipart_upload(&commit.upload_id).unwrap()
                };
                let expected_upload = waiting_upload.as_ref().unwrap_or(&original_upload);
                assert_eq!(expected_upload.upload_id != commit.upload_id, independent);
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("complete-wait"),
                    bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                    target: waiting_part.map_or(crate::StreamUploadTarget::PutObject, |part_number| crate::StreamUploadTarget::UploadPart { upload_id: expected_upload.upload_id.clone(), part_number }),
                    encryption: expected_upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&f, &waiting.bucket);
                    let before = members(&f);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(original.subject.object_pg, original.subject.originating_epoch, &topology()).unwrap().read_current_slot(&pg, NodeId::new(4)).unwrap();
                        pending.require_stream_introduction_contender(scope.introduction_subject(&section).unwrap().1).unwrap();
                        assert!(pending.require_stream_introduction_contender(&commit.bucket_write_reservation).is_err());
                        let mut renewed = commit.bucket_write_reservation.clone();
                        renewed.lease_deadline += 1;
                        assert!(pending.require_stream_introduction_contender(&renewed).is_err());
                    }
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
                        .into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some(fault) = fault {
                        let point = match fault {
                            IntroductionFailure::Interrupt(phase, at) => (phase, at),
                            IntroductionFailure::Resource { .. } | IntroductionFailure::Displaced(_) => ("retirement", "before-delete"),
                        };
                        let failure = drain.test_finish(|phase, at| {
                            if (phase, at) == point {
                                Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected completion interruption" })
                            } else { Ok(()) }
                        }).err().expect("interrupted completion terminal work");
                        assert!(failure.error().to_string().contains("injected completion interruption"), "{}", failure.error());
                        let before_release = point == ("release", "before");
                        let proofs_after_failure = reservations(&f, &waiting.bucket);
                        let expected_after_failure: Vec<_> = held.iter().filter(|r| before_release || !BucketWriteReservationProof::from(*r).has_same_stable_identity(&commit.bucket_write_reservation)).cloned().collect();
                        assert_eq!(proofs_after_failure, expected_after_failure);
                        let failure = if let IntroductionFailure::Resource { part_number, unfinished, role } = fault {
                            let matching = completed.owners.iter().filter(|owner| {
                                matches!(owner.subject.target, StagingTarget::UploadPart { part_number: number, .. } if number == part_number)
                                    && (owner.lifecycle == StagingLifecycle::Active) == unfinished
                            }).collect::<Vec<_>>();
                            assert_eq!(matching.len(), 1, "exact selected/omitted/unfinished owner");
                            let owner = matching[0];
                            assert_eq!(commit.parts.iter().any(|part| part.part_number == part_number), part_number == 3);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let params = rusqlite::params![owner.subject.id.attempt.as_str(), role];
                                pg.conn.execute("CREATE TEMP TABLE saved_completion_resource AS SELECT * FROM payload_staging_resources WHERE attempt = ?1 AND role = ?2", params).unwrap();
                                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = ?2", params).unwrap(), 1);
                            }
                            let damaged = members(&f);
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("missing payload responsibility must block completion retirement");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), proofs_after_failure);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                pg.conn.execute_batch("INSERT INTO payload_staging_resources SELECT * FROM saved_completion_resource; DROP TABLE saved_completion_resource;").unwrap();
                            }
                            failure
                        } else if let IntroductionFailure::Displaced(damage) = fault {
                            let owner = &displaced.as_ref().expect("overwrite fixture").owner;
                            let root = commit.stale_payload.as_ref().unwrap();
                            change_displaced_custody(&f, owner, root, damage, false);
                            let damaged = members(&f);
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("damaged displaced custody must block retirement");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), proofs_after_failure);
                            change_displaced_custody(&f, owner, root, damage, true);
                            failure
                        } else { failure };
                        let before_retry = members(&f);
                        let next = failure.test_retry(|phase, _| {
                            assert!(!matches!(phase, "marker" | "application"), "confirmed cohort repeated");
                            if !before_release { assert_ne!(phase, "release", "confirmed completion-proof release repeated"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        if point == ("retirement", "after-commit") { assert_eq!(members(&f), before_retry); }
                        next
                    } else {
                        drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    let expected: Vec<_> = held.into_iter().filter(|r| !BucketWriteReservationProof::from(r).has_same_stable_identity(&commit.bucket_write_reservation)).collect();
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    assert_completed(&f, &completed);
                    if let Some(displaced) = &displaced {
                        let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) = &commit.stale_payload else { panic!("standard displaced reclaim") };
                        let old = object::payload(&displaced.command);
                        assert_eq!(root.bucket, old.object.bucket);
                        assert_eq!(root.key, old.object.key);
                        assert_eq!(root.generation_id, old.object.generation_id);
                        assert_eq!(root.created_at, commit.last_modified_millis);
                        assert_ne!(root.generation_id, commit.object.generation_id);
                        let mut expected_owner = object::expected(&displaced.owner, &displaced.command);
                        expected_owner.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                        for reference in &mut expected_owner.references {
                            reference.destination = StagingDestination::Reclaim { generation: displaced.owner.subject.payload_generation, part_number: None };
                        }
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            assert_eq!(pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id).unwrap().as_ref(), Some(root));
                            let snapshot = pg.command_build_snapshot().unwrap();
                            assert_eq!(append::load(&pg, &displaced.owner), expected_owner);
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(Some(physical_evidence(&f, &displaced.owner, 1)), displaced_evidence);
                    } else { assert!(commit.stale_payload.is_none()); }
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                assert!(waiting_part.is_none());
                                if unrelated { assert!(current.is_none()); }
                                else {
                                    let Some(StoredObject::Live(object)) = current else { panic!("completed object winner") };
                                    assert_eq!(object.etag, commit.object.etag);
                                    assert_eq!(object.generation_id, commit.object.generation_id);
                                    assert_eq!(object.size, commit.object.size);
                                }
                            }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert!(independent, "completed upload cannot reach request decision");
                                assert_eq!(upload, expected_upload);
                                assert_eq!(Some(part_number), waiting_part);
                            }
                        }
                        Err::<(), _>("waiting decision")
                    });
                    if waiting_part.is_some() && !independent {
                        assert_eq!(calls.get(), 0);
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { ref upload_id })) if upload_id == &commit.upload_id.to_string()));
                    } else {
                        assert_eq!(calls.get(), 1);
                        assert!(matches!(result, Ok(Err("waiting decision"))));
                    }
                    assert_eq!(members(&f), before);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    assert_eq!(physical(&f), original_files);
                    assert_eq!(files::load_owner(&f), original);
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        if let Some(upload) = &waiting_upload {
                            assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                            assert!(pg.get_multipart_part(&upload.upload_id, 3).is_err());
                        }
                    }
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    Ok::<(), String>(())
                };
                if waiting_part.is_some() {
                    admission.active_multipart_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                } else {
                    admission.active_put_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                }
                assert_eq!(reservations(&f, &waiting.bucket), baseline);
                drop(ready); drop(fixture);
            });
        }
    }
}

#[test]
fn staging_direct_contender_completion_reinspects_encrypted_winner_and_retains_all_cleanup() {
    for count in [0, 2] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let upload = prepare_completion(&f, count);
            assert_eq!(completion::payload(&upload.command).object.key, waiting.subject.key);
            let etag = completion::payload(&upload.command).object.etag.format();
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
                decisions.set(decisions.get() + 1);
                assert_eq!(snapshot.existing_etag.as_deref(), Some(etag.as_str()));
                Err::<(), _>("conditional loser after multipart winner")
            });
            let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection().expect_err("only completion contender finished");
            assert_eq!(decisions.get(), 0);
            assert_completed(&f, &upload);
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            let before = members(&f);
            let failure = request.advance_embedded(&section).err().expect("must reinspect completion before evaluating our condition");
            assert_eq!(failure.request_error(), Some(&"conditional loser after multipart winner"));
            assert!(failure.storage_error().is_none());
            assert_eq!(decisions.get(), 1);
            drop(failure);
            assert_eq!(members(&f), before, "rejected waiting PUT cannot publish over the winner");
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_completed(&f, &upload);
        });
    }
}

#[test]
fn staging_direct_contender_completion_lost_terminal_replies_preserve_payload_and_custody() {
    for loss in ["release", "retirement"] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let upload = prepare_completion(&f, 2);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let capture = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(capture.contender_id(), Some(upload.command.id()));
            let mut drain = capture.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), expected.map(NodeId::new));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            assert_completed(&f, &upload);
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section).expect_err("completion proof still owed");
            if loss == "release" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                terminal.retire_embedded(&section).expect_err("release remains unconfirmed");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            if loss == "retirement" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" {
                        return Err(StoreError::OperationDeadlineExceeded { context: "completion retirement reply lost" });
                    }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("uncertain removal retains both commands").into_writer();
            }
            assert_completed(&f, &upload);
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_attempts(), attempts);
            assert_eq!(ready.test_terminal_bounds(), bounds);
            let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            let etag = completion::payload(&upload.command).object.etag.format();
            assert_eq!(inspected.auth_snapshot().existing_etag.as_deref(), Some(etag.as_str()));
            drop(inspected);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_completed(&f, &upload);
        });
    }
}
