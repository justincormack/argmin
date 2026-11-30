// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real encrypted first-part contender. Physical seeding is owner-local fixture
//! setup, not activation of the streamed frontend or replacement cleanup.
use super::*;

#[path = "payload_staging_direct_contender_finalizer_tests.rs"]
mod finalizer;

#[path = "payload_staging_direct_contender_completion_tests.rs"]
pub(in super::super::super::super::super::super) mod completion_payload;

#[path = "payload_staging_direct_contender_multipart_abort_tests.rs"]
pub(in crate::node_runtime::pg_store) mod abort_payload;

#[path = "payload_staging_direct_contender_deletion_tests.rs"]
mod deletion_payload;

#[path = "payload_staging_stream_introduction_abort_tests.rs"]
mod introduction_abort;

struct Part {
    owner: StagingOwnerRecord,
    command: MetadataCommandEnvelope,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
}

pub(in crate::node_runtime::pg_store) struct PendingPartPublication {
    part: Part,
    session: crate::StreamUploadRecord,
    staged: Vec<crate::StreamUploadSegmentRecord>,
    shards: Vec<(Vec<u8>, u64, u64)>,
    displaced: Option<DisplacedPart>,
}

struct DisplacedPart {
    part: Part,
    owner: StagingOwnerRecord,
    shards: Vec<(Vec<u8>, u64, u64)>,
}

pub(in crate::node_runtime::pg_store) struct PendingPartAbort {
    aborted: PendingStreamAbort,
    sibling: PendingStreamAbort,
    upload: crate::MultipartUploadRecord,
    committed: Vec<DisplacedPart>,
}

pub(in crate::node_runtime::pg_store) fn pending_part_abort(
    f: &mut Setup,
    key: &crate::ObjectKey,
    count: usize,
    with_committed: bool,
) -> PendingPartAbort {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let upload_id = crate::tests::multipart_upload_id("mixed-abort-source");
    seed_upload_at_key(f, Some(&upload_id), Some(key));
    let committed = if with_committed {
        [3, 11]
            .into_iter()
            .map(|number| {
                let part = finish_attempt(
                    f,
                    stage_attempt_for_upload(
                        f,
                        1,
                        &format!("mixed-kept-{number}"),
                        number,
                        Some(&upload_id),
                    ),
                );
                let context =
                    ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology())
                        .unwrap();
                publish(f, &context);
                read_part(f, &part);
                let owner = load_owner(f, &part.owner);
                let shards = physical_evidence(f, &owner, 1);
                DisplacedPart {
                    part,
                    owner,
                    shards,
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    let capture = |staged: StagedPart| {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(staged.owner.subject.object_pg.get()).unwrap();
        let session = pg
            .get_stream_upload(&staged.owner.subject.id.attempt)
            .unwrap();
        let raw = close::command(&pg, &staged.owner);
        let MetadataCommandPayload::AbortStreamUpload(abort) = raw.payload() else {
            unreachable!()
        };
        assert!(abort.stream_create_bucket_write_reservation.is_none());
        let command = MetadataCommandEnvelope::new(next_id(&pg), raw.payload().clone());
        drop(pg);
        let shards = physical_evidence(f, &staged.owner, staged.segments.len());
        PendingStreamAbort {
            stream: Stream {
                owner: staged.owner,
                command,
                segments: staged.segments,
                wrap_context: Vec::new(),
            },
            session,
            shards,
        }
    };
    let sibling = capture(stage_attempt_for_upload(
        f,
        1,
        "abort-sibling",
        7,
        Some(&upload_id),
    ));
    let aborted = capture(stage_attempt_for_upload(
        f,
        count,
        "aborted-part",
        3,
        Some(&upload_id),
    ));
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node
        .get_pg(aborted.stream.owner.subject.object_pg.get())
        .unwrap();
    let upload = pg.get_multipart_upload(&upload_id).unwrap();
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    f.context = ContextualCommand::decode_field(aborted.command().clone(), &[1, 0, 0], &topology())
        .unwrap();
    PendingPartAbort {
        aborted,
        sibling,
        upload,
        committed,
    }
}

impl PendingPartAbort {
    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
        exact_session: bool,
    ) -> crate::MultipartUploadRecord {
        assert_eq!(request.bucket, self.upload.bucket);
        assert_eq!(request.key, self.upload.key);
        request.encryption = self.upload.encryption.clone();
        request.target = crate::StreamUploadTarget::UploadPart {
            upload_id: self.upload.upload_id.clone(),
            part_number: if different_part { 15 } else { 3 },
        };
        if exact_session {
            request.session_id = self.aborted.session.session_id.clone();
        }
        self.upload.clone()
    }

    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        self.aborted.command()
    }

    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        self.aborted.seed_remote_files(f);
        self.sibling.seed_remote_files(f);
        for part in &self.committed {
            part.seed_remote_files(f);
        }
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
        self.aborted.require(f, member, applied);
        self.sibling.require(f, member, false);
        for stream in [&self.aborted, &self.sibling] {
            // Each fixture uses the real provisional MPU DEK, not committed
            // object encryption or synthetic metadata-only key material.
            for crypto in &stream.stream.segments {
                assert_eq!(
                    crypto.open_provisional_payload(&self.upload.encryption, &crypto.storage_bytes),
                    b"data"
                );
            }
        }
        for part in &self.committed {
            part.require_files(f);
        }
        let node = f.node(NodeId::new(member));
        let pg = node
            .get_pg(self.aborted.stream.owner.subject.object_pg.get())
            .unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            pg.get_multipart_upload(&self.upload.upload_id).unwrap(),
            self.upload
        );
        for part in &self.committed {
            let MetadataCommandPayload::CommitStreamPart(command) = part.part.command.payload()
            else {
                unreachable!()
            };
            assert_eq!(append::load(&pg, &part.owner), part.owner);
            assert_eq!(
                pg.get_multipart_part(&self.upload.upload_id, command.part.part_number)
                    .unwrap(),
                command.part
            );
            assert_eq!(
                pg.get_multipart_part_segments_for_upload_part(
                    &self.upload.bucket,
                    &self.upload.key,
                    &self.upload.upload_id,
                    command.part.part_number
                )
                .unwrap(),
                command.segments
            );
        }
        if self.committed.is_empty() {
            assert!(matches!(
                pg.get_multipart_part(&self.upload.upload_id, 3),
                Err(crate::MetadataError::PartNotFound { .. })
            ));
        }
        snapshot.finish().unwrap();
    }
}

pub(in crate::node_runtime::pg_store) fn pending_first_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPartPublication {
    pending_part_publication(f, key, false)
}

pub(in crate::node_runtime::pg_store) fn pending_empty_first_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPartPublication {
    pending_part_publication_with_count(f, key, false, 0)
}

pub(in crate::node_runtime::pg_store) fn pending_empty_part_replacement(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingPartPublication {
    pending_part_publication_with_count(f, key, true, 0)
}

pub(in crate::node_runtime::pg_store) fn pending_finalizer_cleanup(
    f: &mut Setup,
    key: &crate::ObjectKey,
    replacement: bool,
    count: usize,
) -> PendingPartPublication {
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;

    let part = pending_part_publication_with_count(f, key, replacement, count);
    let cleanup = {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node
            .get_pg(part.part.owner.subject.object_pg.get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        let cleanup = ContextualCommand::abandoned_part(
            PartFinalizationSource::capture_for_test(&part.part.command)
                .unwrap()
                .bind_cleanup(
                    abandonment::cleanup(&pg, &part.part.owner, &part.part.command),
                    &topology(),
                )
                .unwrap(),
            &topology(),
        )
        .unwrap();
        read.finish().unwrap();
        cleanup
    };
    install_finalizer_context(f, &part.part.command, cleanup);
    part
}

fn install_finalizer_context(
    f: &mut Setup,
    source: &MetadataCommandEnvelope,
    cleanup: ContextualCommand,
) {
    {
        let admission = f.handle.admit_current_route().unwrap();
        let id = source.id();
        let route = admission
            .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
            .unwrap();
        let section = route.lock_until(deadline()).unwrap();
        assert_eq!(
            finalizer::install_cleanup_command(f, &admission, &section, source),
            cleanup.id()
        );
    }
    {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(cleanup.id().pg_id().get()).unwrap();
        let bytes: Vec<u8> = pg
            .conn
            .query_row(
                "SELECT command_bytes FROM metadata_command_pending_slot",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(bytes, cleanup.encode_command().unwrap().bytes());
    }
    f.context = cleanup;
}

pub(in crate::node_runtime::pg_store) struct PendingPublishedFinalizer {
    publication: PendingPartPublication,
    proof: BucketWriteReservationProof,
    successor: Option<DisplacedPart>,
}

pub(in crate::node_runtime::pg_store) fn pending_published_finalizer(
    f: &mut Setup,
    key: &crate::ObjectKey,
    replacement: bool,
    count: usize,
    displaced: bool,
) -> PendingPublishedFinalizer {
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;
    let publication = pending_part_publication_with_count(f, key, replacement, count);
    publish(f, &f.context);
    let successor = displaced.then(|| {
        let MetadataCommandPayload::CommitStreamPart(original) = publication.command().payload()
        else {
            unreachable!()
        };
        let part = finish_attempt(
            f,
            stage_attempt_for_upload(
                f,
                1,
                "fin-next",
                original.part.part_number,
                Some(&original.upload.upload_id),
            ),
        );
        let context =
            ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
        publish(f, &context);
        read_part(f, &part);
        let owner = load_owner(f, &part.owner);
        let shards = physical_evidence(f, &owner, 1);
        let MetadataCommandPayload::CommitStreamPart(selected) = part.command.payload() else {
            unreachable!()
        };
        assert_eq!(selected.existing_part.as_ref(), Some(&original.part));
        assert_ne!(selected.part.part_vid, original.part.part_vid);
        DisplacedPart {
            part,
            owner,
            shards,
        }
    });
    let MetadataCommandPayload::CommitStreamPart(mut duplicate) =
        publication.command().payload().clone()
    else {
        unreachable!()
    };
    duplicate
        .bucket_write_reservation
        .reservation_id
        .push_str("-abandoned-duplicate");
    duplicate
        .bucket_write_reservation
        .owner_token
        .push_str("-abandoned-duplicate");
    let proof = duplicate.bucket_write_reservation.clone();
    assert!(!proof.has_same_stable_identity(&publication.proof()));
    acquire(f, &proof);
    let source = {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node
            .get_pg(publication.part.owner.subject.object_pg.get())
            .unwrap();
        MetadataCommandEnvelope::new(
            next_id(&pg),
            MetadataCommandPayload::CommitStreamPart(duplicate),
        )
    };
    assert_ne!(source.id(), publication.command().id());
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
                bucket: publication.session.bucket.clone(),
                key: publication.session.key.clone(),
                session_id: publication.session.session_id.clone(),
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
    PendingPublishedFinalizer {
        publication,
        proof,
        successor,
    }
}

impl PendingPublishedFinalizer {
    pub(in crate::node_runtime::pg_store) fn require_applied(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let MetadataCommandPayload::CommitStreamPart(command) =
            self.publication.command().payload()
        else {
            unreachable!()
        };
        let mut expected =
            part::expected_publication(&self.publication.part.owner, self.publication.command());
        let selected = if let Some(successor) = &self.successor {
            expected.lifecycle =
                StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            expected.references.clear();
            successor.require_files(f);
            let node = f.node(NodeId::new(member));
            let pg = node
                .get_pg(successor.owner.subject.object_pg.get())
                .unwrap();
            let read = pg.command_build_snapshot().unwrap();
            assert_eq!(append::load(&pg, &successor.owner), successor.owner);
            read.finish().unwrap();
            let MetadataCommandPayload::CommitStreamPart(selected) =
                successor.part.command.payload()
            else {
                unreachable!()
            };
            selected.as_ref()
        } else {
            command.as_ref()
        };
        if applied {
            expected
                .resources
                .abandoned_finalizations
                .push(StagingBucketResource::capture(
                    &self.proof,
                    PgId::new(topology().bucket_pg_for(&self.proof.bucket)),
                ));
        }
        self.publication
            .require_state(f, member, true, false, command, Some((expected, selected)));
    }
    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        self.publication.seed_remote_files_only(f);
        if let Some(successor) = &self.successor {
            successor.seed_remote_files(f);
        }
        self.require(f);
    }
    pub(in crate::node_runtime::pg_store) fn require(&self, f: &fanout_mixed::Mixed) {
        for member in 0..5 {
            self.require_applied(f, member, false);
        }
    }
    pub(in crate::node_runtime::pg_store) fn proof(&self) -> &BucketWriteReservationProof {
        &self.proof
    }
    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
        exact_session: bool,
    ) -> crate::MultipartUploadRecord {
        let upload = self.publication.bind_waiter(request, different_part);
        if exact_session {
            request.session_id = self.publication.session.session_id.clone();
        }
        upload
    }
}

pub(in crate::node_runtime::pg_store) fn pending_part_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
    replacement: bool,
) -> PendingPartPublication {
    pending_part_publication_with_count(f, key, replacement, 1)
}

fn pending_part_publication_with_count(
    f: &mut Setup,
    key: &crate::ObjectKey,
    replacement: bool,
    count: usize,
) -> PendingPartPublication {
    assert!(count <= 1);
    let _clock = crate::clock::test_time_override_guard(2_000);
    let upload = crate::tests::multipart_upload_id("mixed-publish-source");
    seed_upload_at_key(f, Some(&upload), Some(key));
    let displaced = replacement.then(|| {
        let part = finish_attempt(
            f,
            stage_attempt_for_upload(f, 1, "mixed-old", 3, Some(&upload)),
        );
        let context =
            ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
        publish(f, &context);
        read_part(f, &part);
        let owner = load_owner(f, &part.owner);
        let shards = physical_evidence(f, &owner, 1);
        DisplacedPart {
            part,
            owner,
            shards,
        }
    });
    let part = finish_attempt(
        f,
        stage_attempt_for_upload(f, count, "mixed-publish", 3, Some(&upload)),
    );
    f.context =
        ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
    if let Some(old) = &displaced {
        let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
            unreachable!()
        };
        let MetadataCommandPayload::CommitStreamPart(previous) = old.part.command.payload() else {
            unreachable!()
        };
        assert_eq!(command.existing_part.as_ref(), Some(&previous.part));
        assert_eq!(command.displaced_segments, previous.segments);
        assert_eq!(command.part.generation, previous.part.generation + 1);
        assert_ne!(command.part.part_vid, previous.part.part_vid);
    }
    let shards = physical_evidence(f, &part.owner, count);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(part.owner.subject.object_pg.get()).unwrap();
    let session = pg
        .get_stream_upload(&part.owner.subject.id.attempt)
        .unwrap();
    let staged = pg
        .list_stream_segments(&part.owner.subject.id.attempt)
        .unwrap();
    PendingPartPublication {
        displaced,
        part,
        session,
        staged,
        shards,
    }
}

pub(in crate::node_runtime::pg_store) fn require_mixed_replacement_admission(
    f: &Setup,
    key: &crate::ObjectKey,
    waiting: &BucketWriteReservationProof,
) {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let upload = crate::tests::multipart_upload_id("mixed-replace-source");
    seed_upload_at_key(f, Some(&upload), Some(key));
    let old = finish_attempt(
        f,
        stage_attempt_for_upload(f, 1, "mixed-old", 3, Some(&upload)),
    );
    let context =
        ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
    publish(f, &context);
    read_part(f, &old);
    let new = finish_attempt(
        f,
        stage_attempt_for_upload(f, 1, "mixed-new", 3, Some(&upload)),
    );
    let MetadataCommandPayload::CommitStreamPart(command) = new.command.payload() else {
        unreachable!()
    };
    let MetadataCommandPayload::CommitStreamPart(previous) = old.command.payload() else {
        unreachable!()
    };
    assert_eq!(command.existing_part.as_ref(), Some(&previous.part));
    assert_eq!(command.displaced_segments, previous.segments);
    assert_eq!(command.part.generation, previous.part.generation + 1);
    assert_ne!(command.part.part_vid, previous.part.part_vid);
    let old_files = physical_evidence(f, &old.owner, 1);
    let new_files = physical_evidence(f, &new.owner, 1);
    let context =
        ContextualCommand::decode_field(new.command.clone(), &[1, 0, 0], &topology()).unwrap();
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(new.owner.subject.object_pg.get()).unwrap();
    let before = (introduction::state(&pg), pg.conn.total_changes());
    assert_eq!(context.terminal_slot_work(), crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::PartReplacementPublication);
    assert!(context.permits_stream_introduction_contender(waiting));
    assert!(context.has_mixed_stream_introduction_contender_shape(waiting));
    assert_eq!((introduction::state(&pg), pg.conn.total_changes()), before);
    // Prove this is an applicable replacement, not merely a shaped payload.
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    context
        .application(&topology())
        .unwrap()
        .apply_in_open_transaction(&pg, 4)
        .unwrap();
    assert_eq!(pg.get_multipart_part(&upload, 3).unwrap(), command.part);
    pg.conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(introduction::state(&pg), before.0);
    drop(pg);
    assert_eq!(physical_evidence(f, &old.owner, 1), old_files);
    assert_eq!(physical_evidence(f, &new.owner, 1), new_files);
}

impl PendingPartPublication {
    pub(in crate::node_runtime::pg_store) fn bind_exact_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
    ) -> crate::MultipartUploadRecord {
        let upload = self.bind_waiter(request, false);
        request.session_id = self.part.owner.subject.id.attempt.clone();
        upload
    }

    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
    ) -> crate::MultipartUploadRecord {
        let MetadataCommandPayload::CommitStreamPart(command) = self.part.command.payload() else {
            unreachable!()
        };
        request.bucket = command.bucket.clone();
        request.key = command.key.clone();
        request.encryption = command.upload.encryption.clone();
        request.target = crate::StreamUploadTarget::UploadPart {
            upload_id: command.upload.upload_id.clone(),
            part_number: command.part.part_number + u32::from(different_part),
        };
        command.upload.clone()
    }
    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        &self.part.command
    }

    pub(in crate::node_runtime::pg_store) fn proof(&self) -> BucketWriteReservationProof {
        self.part
            .command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap()
            .clone()
    }

    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        self.seed_remote_files_state(f, false);
    }

    fn seed_remote_files_state(&self, f: &fanout_mixed::Mixed, applied: bool) {
        self.seed_remote_files_only(f);
        for member in 0..5 {
            self.require(f, member, applied);
        }
    }

    fn seed_remote_files_only(&self, f: &fanout_mixed::Mixed) {
        if let Some(old) = &self.displaced {
            old.seed_remote_files(f);
        }
        let w = &self.part.owner.windows[0];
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
    }

    pub(in crate::node_runtime::pg_store) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let MetadataCommandPayload::CommitStreamPart(command) = self.part.command.payload() else {
            unreachable!()
        };
        self.require_state(f, member, applied, false, command, None);
    }

    pub(in crate::node_runtime::pg_store) fn require_abandoned(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let MetadataCommandPayload::CommitStreamPart(command) = self.part.command.payload() else {
            unreachable!()
        };
        self.require_state(f, member, false, applied, command, None);
    }

    fn require_state(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
        abandoned: bool,
        command: &crate::metadata_command::CommitStreamPartCommand,
        expected: Option<(
            StagingOwnerRecord,
            &crate::metadata_command::CommitStreamPartCommand,
        )>,
    ) {
        let (expected_owner, selected) = match expected {
            Some((owner, selected)) => (Some(owner), selected),
            None => (None, command),
        };
        let w = &self.part.owner.windows[0];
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
        if let Some(crypto) = self.part.segments.first() {
            stored.truncate(crypto.storage_bytes.len());
            assert_eq!(
                crypto.open_provisional_payload(&command.upload.encryption, &stored),
                b"data"
            );
        } else {
            assert!(stored.is_empty());
            assert!(self.shards.is_empty());
            assert!(command.segments.is_empty());
            assert_eq!(self.part.owner.windows.len(), 1);
            // An empty attempt owns an unused window, not an encrypted shard.
            // Check both physical files and durable acknowledgement rows.
            for (index, node) in w.participants.files.iter().enumerate() {
                let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
                assert!(matches!(
                    f.node(*node)
                        .read_shard_file(w.participants.data_pg.get(), &key),
                    Err(StoreError::NotFound)
                ));
                assert!(matches!(
                    f.node(w.participants.acknowledgement_primary)
                        .get_pg(w.participants.data_pg.get())
                        .unwrap()
                        .stat_shard(&key),
                    Err(StoreError::NotFound)
                ));
            }
        }
        if let Some(old) = &self.displaced {
            old.require_files(f);
        }
        let node = f.node(NodeId::new(member));
        let pg = node
            .get_pg(self.part.owner.subject.object_pg.get())
            .unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        if let Some(old) = &self.displaced {
            let mut expected = old.owner.clone();
            if applied {
                expected.lifecycle =
                    StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
                expected.references.clear();
            }
            assert_eq!(append::load(&pg, &old.owner), expected);
        }
        assert_eq!(
            pg.get_multipart_upload(&command.upload.upload_id).unwrap(),
            command.upload
        );
        assert_eq!(
            command.upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        assert_eq!(
            append::load(&pg, &self.part.owner),
            if let Some(expected) = expected_owner {
                expected
            } else if applied {
                part::expected_publication(&self.part.owner, &self.part.command)
            } else if abandoned {
                let mut expected = close::expected_closed(&self.part.owner);
                expected.resources.finalization =
                    ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                        &command.bucket_write_reservation,
                        PgId::new(topology().bucket_pg_for(&command.bucket)),
                    ));
                expected
            } else {
                self.part.owner.clone()
            }
        );
        assert!(pg.get_object_meta(&command.bucket, &command.key).is_err());
        let segments = pg
            .get_multipart_part_segments_for_upload_part(
                &command.bucket,
                &command.key,
                &command.upload.upload_id,
                command.part.part_number,
            )
            .unwrap();
        if applied {
            assert_eq!(
                pg.get_multipart_part(&command.upload.upload_id, command.part.part_number)
                    .unwrap(),
                selected.part
            );
            assert_eq!(segments, selected.segments);
            assert!(pg.get_stream_upload(&command.session_id).is_err());
            assert!(pg
                .list_stream_segments(&command.session_id)
                .unwrap()
                .is_empty());
        } else {
            if let Some(old) = &self.displaced {
                let MetadataCommandPayload::CommitStreamPart(previous) = old.part.command.payload()
                else {
                    unreachable!()
                };
                assert_eq!(
                    pg.get_multipart_part(&command.upload.upload_id, command.part.part_number)
                        .unwrap(),
                    previous.part
                );
                assert_eq!(segments, previous.segments);
            } else {
                assert!(pg
                    .get_multipart_part(&command.upload.upload_id, command.part.part_number)
                    .is_err());
                assert!(segments.is_empty());
            }
            if abandoned {
                assert!(matches!(
                    pg.get_object_generation_reservation(
                        &command.bucket,
                        &command.key,
                        &command.session_id
                    ),
                    Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
                ));
                assert!(matches!(
                    pg.get_stream_upload(&command.session_id),
                    Err(crate::MetadataError::StreamSessionNotFound { .. })
                ));
                assert!(pg
                    .list_stream_segments(&command.session_id)
                    .unwrap()
                    .is_empty());
            } else {
                assert_eq!(
                    pg.get_stream_upload(&command.session_id).unwrap(),
                    self.session
                );
                assert_eq!(
                    pg.list_stream_segments(&command.session_id).unwrap(),
                    self.staged
                );
            }
        }
        snapshot.finish().unwrap();
    }
}

impl DisplacedPart {
    fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        let w = &self.owner.windows[0];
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
    }

    fn require_files(&self, f: &fanout_mixed::Mixed) {
        let w = &self.owner.windows[0];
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
        let crypto = &self.part.segments[0];
        stored.truncate(crypto.storage_bytes.len());
        assert_eq!(
            crypto.open_provisional_payload(&crypto.encryption, &stored),
            b"data"
        );
    }
}

fn template() -> StagingOwnerRecord {
    let mut owner = fixture(StagingTarget::DirectPut);
    owner.subject.target = multipart_target();
    owner.subject.id.attempt = crate::tests::stream_session_id("part-contender");
    owner
}

fn seed(f: &Setup) {
    seed_upload(f, None);
}

fn seed_upload(f: &Setup, upload: Option<&crate::UploadId>) {
    seed_upload_at_key(f, upload, None);
}

fn seed_upload_at_key(f: &Setup, upload: Option<&crate::UploadId>, key: Option<&crate::ObjectKey>) {
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        let mut owner = template();
        if let Some(key) = key {
            owner.subject.key = key.clone();
        }
        owner.subject.object_pg = f.context.id().pg_id();
        assert_eq!(
            topology().object_pg_for(&owner.subject.bucket, &owner.subject.key),
            owner.subject.object_pg.get()
        );
        if let Some(upload) = upload {
            let StagingTarget::UploadPart { upload_id, .. } = &mut owner.subject.target else {
                unreachable!()
            };
            *upload_id = upload.clone();
        }
        assert_eq!(owner.subject.object_pg, f.context.id().pg_id());
        let generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
        assert_eq!(
            crypto.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        introduction::seed_upload_with_encryption(&pg, &mut owner, crypto.encryption);
        let StagingTarget::UploadPart {
            upload_generation, ..
        } = owner.subject.target
        else {
            unreachable!()
        };
        assert_eq!(upload_generation, generation);
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

fn acquire(f: &Setup, proof: &BucketWriteReservationProof) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    let record = pg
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
    assert!(proof.matches_record(&record));
}

fn prepare(f: &Setup, count: usize) -> Part {
    let part = prepare_attempt(f, count, "part-contender");
    let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
        unreachable!()
    };
    assert!(command.existing_part.is_none());
    assert!(command.displaced_segments.is_empty());
    part
}

fn prepare_attempt(f: &Setup, count: usize, attempt: &str) -> Part {
    finish_attempt(f, stage_attempt(f, count, attempt, 3))
}

struct StagedPart {
    owner: StagingOwnerRecord,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
}

fn stage_attempt(f: &Setup, count: usize, attempt: &str, number: u32) -> StagedPart {
    stage_attempt_for_upload(f, count, attempt, number, None)
}

pub(in super::super::super::super::super::super) fn pending_part_append(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingAppend {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let upload_id = crate::tests::multipart_upload_id("mixed-append-source");
    seed_upload_at_key(f, Some(&upload_id), Some(key));
    let staged = stage_attempt_for_upload(f, 0, "mixed-part", 3, Some(&upload_id));
    let before = staged.owner;
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(before.subject.object_pg.get()).unwrap();
    let upload = pg.get_multipart_upload(&upload_id).unwrap();
    let mut crypto = crate::tests::sse_s3_multipart_segment_test_fixture(b"data", 3, 0);
    assert_eq!(crypto.encryption, upload.encryption);
    let subject = crate::SegmentEncryptionSubject::multipart_part(
        ObjectEncryptionSubject::standard_object(
            before.subject.bucket_incarnation,
            &upload.bucket,
            &upload.key,
            upload.object_generation_id,
            &upload.encryption,
        ),
        &upload_id,
        3,
        before.subject.payload_generation,
        0,
        4,
    );
    crypto.encrypt_multipart_segment_for_subject(
        &subject,
        &upload_id,
        3,
        before.subject.payload_generation,
        0,
        b"data",
    );
    drop(pg);
    capture_pending_append(f, before, crypto, Some(upload))
}

fn stage_attempt_for_upload(
    f: &Setup,
    count: usize,
    attempt: &str,
    number: u32,
    upload: Option<&crate::UploadId>,
) -> StagedPart {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let mut owner = template();
    owner.subject.object_pg = f.context.id().pg_id();
    owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
    let StagingTarget::UploadPart {
        part_number,
        upload_id,
        ..
    } = &mut owner.subject.target
    else {
        unreachable!()
    };
    *part_number = number;
    if let Some(upload) = upload {
        *upload_id = upload.clone();
    }
    let (context, upload) = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            ..
        } = &mut owner.subject.target
        else {
            unreachable!()
        };
        let upload = pg.get_multipart_upload(upload_id).unwrap();
        owner.subject.bucket = upload.bucket.clone();
        owner.subject.key = upload.key.clone();
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        *upload_generation = upload.object_generation_id;
        owner.subject.payload_generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
        owner.subject.id.introduction = next_id(&pg);
        let raw = introduction::command(&owner);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CreateStreamUpload(create) = &mut payload else {
            unreachable!()
        };
        create.session.encryption = upload.encryption.clone();
        let command = MetadataCommandEnvelope::new(raw.id(), payload);
        (
            ContextualCommand::from_described(candidate::capture(&pg, &owner, command, false)),
            upload,
        )
    };
    let creation = proof(&owner.subject, owner.subject.creation_operation());
    acquire(f, &creation);
    publish(f, &context);
    assert!(!reservations(f, &creation.bucket)
        .iter()
        .any(|r| r.reservation_id == creation.reservation_id));
    owner = load_owner(f, &owner);
    let StagingTarget::UploadPart { part_number, .. } = owner.subject.target else {
        unreachable!()
    };
    let mut segments = Vec::new();
    for index in 0..count {
        let mut crypto = crate::tests::sse_s3_multipart_segment_test_fixture(
            b"data",
            part_number as u16,
            index as u32,
        );
        assert_eq!(crypto.encryption, upload.encryption);
        let subject = crate::SegmentEncryptionSubject::multipart_part(
            ObjectEncryptionSubject::standard_object(
                owner.subject.bucket_incarnation,
                &owner.subject.bucket,
                &owner.subject.key,
                upload.object_generation_id,
                &upload.encryption,
            ),
            &upload.upload_id,
            part_number,
            owner.subject.payload_generation,
            index as u32,
            4,
        );
        crypto.encrypt_multipart_segment_for_subject(
            &subject,
            &upload.upload_id,
            part_number,
            owner.subject.payload_generation,
            index as u32,
            b"data",
        );
        owner = append_ciphertext(f, owner, &crypto);
        segments.push(crypto);
    }
    StagedPart { owner, segments }
}

fn finish_attempt(f: &Setup, staged: StagedPart) -> Part {
    let StagedPart { owner, segments } = staged;
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let command = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let raw = part::command(&pg, &owner);
        let id = next_id(&pg);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(commit) = &mut payload else {
            unreachable!()
        };
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        commit.part.etag = commit.part.payload_crc64.to_be_bytes().to_vec();
        if commit.segments.is_empty() {
            commit.part.placement_cluster_epoch = id.cluster_epoch();
        }
        MetadataCommandEnvelope::new(id, payload)
    };
    acquire(
        f,
        command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap(),
    );
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    }
    Part {
        owner,
        command,
        segments,
    }
}

#[test]
fn staging_direct_contender_part_replacement_retains_encrypted_old_and_new_payloads() {
    for (old_count, new_count) in [(0, 2), (2, 0), (2, 2)] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let old = prepare(&f, old_count);
            let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
            publish(&f, &context);
            read_part(&f, &old);
            let old_retained = load_owner(&f, &old.owner);
            let old_files = physical_evidence(&f, &old.owner, old_count);
            let new = prepare_attempt(&f, new_count, "replaced-part");
            let MetadataCommandPayload::CommitStreamPart(command) = new.command.payload() else { unreachable!() };
            assert_eq!(command.existing_part.as_ref().unwrap().part_vid, old.owner.subject.payload_generation);
            assert_eq!(command.displaced_segments.len(), old_count);
            assert_eq!(command.part.generation, 1);
            assert_ne!(new.owner.subject.payload_generation, old.owner.subject.payload_generation);
            let new_files = physical_evidence(&f, &new.owner, new_count);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
                decisions.set(decisions.get() + 1);
                assert!(snapshot.existing_etag.is_none(), "part replacement is not an object winner");
                Err::<(), _>("stop after replacement reinspection")
            });
            let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error())).into_outcome_or_reinspection().expect_err("only the contender completed");
            assert_eq!(decisions.get(), 0);
            read_part(&f, &new);
            let mut expected_old = old_retained;
            expected_old.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            expected_old.references.clear();
            for member in 0..5 {
                let pg = f.map.node(NodeId::new(member)).unwrap().test_node().get_pg(waiting.subject.object_pg.get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                assert_eq!(append::load(&pg, &old.owner), expected_old);
                snapshot.finish().unwrap();
            }
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            assert_eq!(physical_evidence(&f, &old.owner, old_count), old_files, "retirement is a durable handoff, not deletion");
            assert_eq!(physical_evidence(&f, &new.owner, new_count), new_files);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            let failure = request.advance_embedded(&section).err().expect("original callback after winner inspection");
            assert_eq!(failure.request_error(), Some(&"stop after replacement reinspection"));
            assert_eq!(decisions.get(), 1);
        });
    }
}

fn read_part(f: &Setup, part: &Part) {
    let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
        unreachable!()
    };
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(part.owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let upload = pg.get_multipart_upload(&command.upload.upload_id).unwrap();
        assert_eq!(upload, command.upload);
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        assert_eq!(
            pg.get_multipart_part(&upload.upload_id, command.part.part_number)
                .unwrap(),
            command.part
        );
        assert_eq!(
            pg.get_multipart_part_segments_for_upload_part(
                &command.bucket,
                &command.key,
                &upload.upload_id,
                command.part.part_number
            )
            .unwrap(),
            command.segments
        );
        assert!(matches!(
            pg.get_stream_upload(&command.session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        let retained = append::load(&pg, &part.owner);
        assert_eq!(
            retained,
            part::expected_publication(&part.owner, &part.command)
        );
        assert_eq!(retained.lifecycle, StagingLifecycle::Published);
        assert_eq!(retained.subject, part.owner.subject);
        assert_eq!(retained.windows, part.owner.windows);
        assert_eq!(retained.resources.creation, part.owner.resources.creation);
        assert_eq!(retained.references.len(), part.segments.len());
        assert_eq!(
            retained.resources.finalization,
            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                &command.bucket_write_reservation,
                PgId::new(topology().bucket_pg_for(&command.bucket))
            ))
        );
        for (window, crypto) in part.owner.windows.iter().zip(&part.segments) {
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
                            window.participants.data_pg.get(),
                            &crate::ShardKey::new(
                                &window.segment_hash,
                                window.start.get(),
                                index as u8,
                            ),
                        )
                        .unwrap()
                })
                .collect::<Vec<_>>();
            bytes.truncate(crypto.storage_bytes.len());
            assert_eq!(bytes, crypto.storage_bytes);
            assert_eq!(
                crypto.open_provisional_payload(&upload.encryption, &bytes),
                b"data"
            );
        }
        snapshot.finish().unwrap();
    }
}

#[test]
fn staging_stream_introduction_first_part_contender_preserves_upload_and_exact_custody() {
    introduction_part(None, None);
}

#[test]
fn staging_stream_introduction_first_part_contender_retries_terminal_interruptions() {
    for fault in [
        "release-before",
        "release-after",
        "retirement-before",
        "retirement-after",
    ] {
        introduction_part(Some(fault), None);
    }
}

#[test]
fn staging_stream_introduction_first_part_contender_requires_both_resource_roles() {
    for fault in ["creation-resource", "finalization-resource"] {
        introduction_part(Some(fault), None);
    }
}

#[test]
fn staging_stream_introduction_part_replacement_preserves_displaced_custody() {
    for old_count in [0, 2] {
        introduction_part(None, Some(old_count));
    }
}

#[test]
fn staging_stream_introduction_part_replacement_retries_terminal_interruptions() {
    for fault in [
        "release-before",
        "release-after",
        "retirement-before",
        "retirement-after",
    ] {
        introduction_part(Some(fault), Some(2));
    }
}

#[test]
fn staging_stream_introduction_part_replacement_requires_selected_and_displaced_resources() {
    for old_count in [0, 2] {
        for fault in [
            "creation-resource",
            "finalization-resource",
            "displaced-creation-resource",
            "displaced-finalization-resource",
        ] {
            introduction_part(Some(fault), Some(old_count));
        }
    }
}

fn introduction_part(fault: Option<&str>, old_count: Option<usize>) {
    for count in [0, 2] {
        for (waiting_part, independent, unrelated) in [
            (None, false, false),
            (Some(3), false, false),
            (Some(7), false, false),
            (Some(3), true, false),
            (None, false, true),
            (Some(3), true, true),
        ] {
            if fault.is_some()
                && (count != 2 || independent || unrelated || waiting_part == Some(7))
            {
                continue;
            }
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical(&f);
                let baseline = reservations(&f, &original.subject.bucket);
                let waiting_key = if unrelated {
                    (0..1000).map(|n| crate::tests::object_key(format!("part-waiter-{n}")))
                        .find(|key| key != &original.subject.key && topology().object_pg_for(&original.subject.bucket, key) == original.subject.object_pg.get()).unwrap()
                } else { original.subject.key.clone() };
                assert_eq!(topology().object_pg_for(&original.subject.bucket, &waiting_key), original.subject.object_pg.get());
                assert_eq!(waiting_key != original.subject.key, unrelated);
                let waiting_upload = if independent {
                    let request = crate::CreateMultipartUploadReq {
                        upload_id: crate::tests::multipart_upload_id("independent-part-waiter"),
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
                let displaced = old_count.map(|old_count| {
                    let old = prepare(&f, old_count);
                    let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
                    publish(&f, &context);
                    read_part(&f, &old);
                    let mut expected = load_owner(&f, &old.owner);
                    expected.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
                    expected.references.clear();
                    let evidence = physical_evidence(&f, &old.owner, old_count);
                    (old, expected, evidence)
                });
                let part = if displaced.is_some() {
                    prepare_attempt(&f, count, "replaced-part")
                } else { prepare(&f, count) };
                let evidence = physical_evidence(&f, &part.owner, count);
                let MetadataCommandPayload::CommitStreamPart(commit) = part.command.payload() else { panic!("part publication") };
                if let Some((old, _, _)) = &displaced {
                    let MetadataCommandPayload::CommitStreamPart(old_commit) = old.command.payload() else { unreachable!() };
                    assert_eq!(commit.existing_part.as_ref(), Some(&old_commit.part));
                    assert_eq!(commit.displaced_segments, old_commit.segments);
                    assert_eq!(commit.part.generation, old_commit.part.generation + 1);
                    assert_ne!(part.owner.subject.payload_generation, old.owner.subject.payload_generation);
                } else {
                    assert!(commit.existing_part.is_none());
                    assert!(commit.displaced_segments.is_empty());
                }
                assert_eq!(commit.part.part_number, 3);
                let expected_upload = waiting_upload.as_ref().unwrap_or(&commit.upload);
                assert_eq!(expected_upload.upload_id != commit.upload.upload_id, independent);
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("intro-part-wait"),
                    bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                    target: waiting_part.map_or(crate::StreamUploadTarget::PutObject, |part_number| crate::StreamUploadTarget::UploadPart { upload_id: expected_upload.upload_id.clone(), part_number }),
                    encryption: expected_upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&f, &waiting.bucket);
                    let before_identity = members(&f);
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
                    assert_eq!(members(&f), before_identity);
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
                        .into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some(fault) = fault {
                        let point = match fault {
                            "release-before" => ("release", "before"),
                            "release-after" => ("release", "after"),
                            "retirement-after" => ("retirement", "after-commit"),
                            _ => ("retirement", "before-delete"),
                        };
                        let failure = drain.test_finish(|phase, at| {
                            if (phase, at) == point {
                                Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected part publication interruption" })
                            } else { Ok(()) }
                        }).err().expect("interrupted terminal work");
                        assert!(failure.error().to_string().contains("injected part publication interruption"), "{}", failure.error());
                        let proofs_after_failure = reservations(&f, &waiting.bucket);
                        let expected_after_failure: Vec<_> = held.iter().filter(|r| fault == "release-before" || !BucketWriteReservationProof::from(*r).has_same_stable_identity(&commit.bucket_write_reservation)).cloned().collect();
                        assert_eq!(proofs_after_failure, expected_after_failure);
                        let failure = if matches!(fault, "creation-resource" | "finalization-resource" | "displaced-creation-resource" | "displaced-finalization-resource") {
                            let role = i64::from(matches!(fault, "finalization-resource" | "displaced-finalization-resource"));
                            let damaged_owner = if fault.starts_with("displaced-") {
                                &displaced.as_ref().expect("replacement fixture").0.owner
                            } else { &part.owner };
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let params = rusqlite::params![damaged_owner.subject.id.attempt.as_str(), role];
                                pg.conn.execute("CREATE TEMP TABLE saved_part_resource AS SELECT * FROM payload_staging_resources WHERE attempt = ?1 AND role = ?2", params).unwrap();
                                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = ?2", params).unwrap(), 1);
                            }
                            let damaged = members(&f);
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("missing selected or displaced resource custody must block retirement");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), proofs_after_failure);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                pg.conn.execute_batch("INSERT INTO payload_staging_resources SELECT * FROM saved_part_resource; DROP TABLE saved_part_resource;").unwrap();
                            }
                            failure
                        } else { failure };
                        let before_retry = members(&f);
                        let next = failure.test_retry(|phase, _| {
                            assert!(!matches!(phase, "marker" | "application"), "confirmed cohort repeated");
                            if fault != "release-before" { assert_ne!(phase, "release", "confirmed finalization release repeated"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        if fault == "retirement-after" { assert_eq!(members(&f), before_retry); }
                        next
                    } else {
                        drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    let expected: Vec<_> = held.into_iter().filter(|r| !BucketWriteReservationProof::from(r).has_same_stable_identity(&commit.bucket_write_reservation)).collect();
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    read_part(&f, &part);
                    if let Some((old, expected, old_evidence)) = &displaced {
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            assert_eq!(&append::load(&pg, &old.owner), expected);
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(&physical_evidence(&f, &old.owner, old.segments.len()), old_evidence, "replacement transfers custody without deleting displaced shards or acknowledgements");
                    }
                    assert_eq!(physical_evidence(&f, &part.owner, count), evidence);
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
                    let before = members(&f);
                    let result = next.prepare_if(None, |snapshot| {
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                assert!(waiting_part.is_none()); assert!(current.is_none());
                            }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(upload, expected_upload);
                                assert_eq!(Some(part_number), waiting_part);
                            }
                        }
                        Err::<(), _>("waiting decision")
                    }).unwrap();
                    assert!(matches!(result, Err("waiting decision")));
                    assert_eq!(members(&f), before);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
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
fn staging_direct_contender_first_part_preserves_encrypted_payloads_and_exact_release() {
    for case in ["two-segments", "empty", "lost-release", "lost-retirement"] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let part = prepare(&f, if case == "empty" { 0 } else { 2 });
            assert_eq!(part.owner.subject.key, waiting.subject.key);
            assert_ne!(part.owner.subject.payload_generation, waiting.subject.payload_generation);
            let part_files = physical_evidence(&f, &part.owner, part.segments.len());
            assert_eq!(reservations(&f, &waiting.subject.bucket).len(), original_reservations.len() + 1);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let captured = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            let mut drain = captured.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.id(), part.command.id());
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), expected.map(NodeId::new));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            read_part(&f, &part);
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section).expect_err("finalization proof still owed");
            if case == "lost-release" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                terminal.retire_embedded(&section).expect_err("release unconfirmed");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            if case == "lost-retirement" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" { return Err(StoreError::OperationDeadlineExceeded { context: "first-part retirement reply lost" }); }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("retain uncertain custody").into_writer();
            }
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(ready.test_attempts(), attempts);
            let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(inspected.auth_snapshot().existing_etag.is_none(), "part publication is not an object winner");
            let before = members(&f);
            let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
            let _prepared = inspected.prepare_terminal_embedded(&section, &input).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(members(&f), before);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_eq!(physical_evidence(&f, &part.owner, part.segments.len()), part_files);
            read_part(&f, &part);
        });
    }
}
