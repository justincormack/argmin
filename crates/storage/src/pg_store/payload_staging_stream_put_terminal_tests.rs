// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only preparation tests. No fixture claims payload decryption.
use super::*;
use crate::metadata_command::MetadataCommandPayload;
use crate::node_runtime::traits::PgMetadataStore;
use crate::{BucketVersioningState, StreamPutCommitInput, VersionId};

#[path = "payload_staging_stream_put_terminal_overwrite_tests.rs"]
mod overwrite;

pub(super) fn seed_predecessor(f: &Setup, multipart: bool) -> StagingOwnerRecord {
    let (owner, segment) = overwrite::predecessor(multipart);
    overwrite::seed(f, &owner, &segment);
    owner
}

pub(super) fn seed_standard_predecessor_for(f: &Setup, template: &StagingOwnerRecord) {
    seed_predecessor_for(f, template, false);
}

pub(super) fn seed_predecessor_for(
    f: &Setup,
    template: &StagingOwnerRecord,
    multipart: bool,
) -> (
    StagingOwnerRecord,
    crate::metadata_command::ObjectPayloadReclaimCommand,
) {
    let mut template = template.clone();
    if !multipart {
        template.subject.target = StagingTarget::DirectPut;
    }
    let (owner, segment) = if multipart {
        let StagingTarget::UploadPart { upload_id, .. } = &mut template.subject.target else {
            unreachable!()
        };
        *upload_id = crate::tests::multipart_upload_id("prior-object");
        overwrite::predecessor_with_generations(
            template,
            GenerationId::new(3).unwrap(),
            GenerationId::new(2).unwrap(),
        )
    } else {
        overwrite::predecessor_from(template)
    };
    let root = overwrite::seed(f, &owner, &segment);
    (owner, root)
}

// Reuse the metadata-only publication fixtures for both kinds of waiting
// stream. Only this test module exposes their construction/assertion helpers.
pub(super) fn stage_object_contender(
    f: &Setup,
    owner: StagingOwnerRecord,
    count: usize,
) -> StagingOwnerRecord {
    installation::contender::object_publication::stage(f, owner, count)
}

pub(super) fn object_contender_command(
    f: &Setup,
    owner: &StagingOwnerRecord,
    stale: Option<&crate::metadata_command::ObjectPayloadReclaimCommand>,
) -> crate::metadata_command::MetadataCommandEnvelope {
    installation::contender::object_publication::command(f, owner, stale)
}

pub(super) fn assert_object_contender(
    f: &Setup,
    owner: &StagingOwnerRecord,
    command: &crate::metadata_command::MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    installation::contender::object_publication::assert_winner(f, owner, command, old);
}

pub(super) fn retained_part_predecessor() -> (StagingOwnerRecord, crate::StreamUploadSegmentRecord)
{
    let (mut owner, segment) =
        overwrite::predecessor_from(fresh_capture::template(multipart_target()));
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &owner.subject.target
    else {
        unreachable!()
    };
    for reference in &mut owner.references {
        reference.destination = StagingDestination::Part {
            upload_id: upload_id.clone(),
            part_number: *part_number,
            payload_generation: owner.subject.payload_generation,
        };
    }
    owner.validate(&topology()).unwrap();
    (owner, segment)
}

pub(super) use installation::contender::deletion::Operation as DeletionOperation;

pub(super) fn stream_abort_contender_command(
    f: &Setup,
    owner: &StagingOwnerRecord,
) -> crate::metadata_command::MetadataCommandEnvelope {
    installation::contender::stream_abort::command(f, owner)
}

pub(super) fn assert_stream_abort_contender(f: &Setup, owner: &StagingOwnerRecord) {
    installation::contender::stream_abort::assert_closed(f, owner);
}

pub(super) fn completion_contender_template(
    f: &Setup,
    waiting: &StagingOwnerRecord,
) -> StagingOwnerRecord {
    installation::contender::multipart_completion::template(f, waiting)
}

pub(super) fn stage_completion_contender(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    template: &StagingOwnerRecord,
    count: usize,
) -> Vec<StagingOwnerRecord> {
    installation::contender::multipart_completion::stage_attempts_for(f, waiting, template, count)
}

pub(super) fn completion_contender_command(
    f: &Setup,
    owner: &StagingOwnerRecord,
    stale: Option<&crate::metadata_command::ObjectPayloadReclaimCommand>,
) -> crate::metadata_command::MetadataCommandEnvelope {
    installation::contender::multipart_completion::command_for(f, owner, stale)
}

pub(super) fn assert_completion_contender(
    f: &Setup,
    command: &crate::metadata_command::MetadataCommandEnvelope,
    owners: &[StagingOwnerRecord],
    old: Option<&StagingOwnerRecord>,
) {
    installation::contender::multipart_completion::assert_complete(f, command, owners, old);
}

pub(super) fn deletion_contender_command(
    f: &Setup,
    old: &StagingOwnerRecord,
    operation: DeletionOperation,
) -> crate::metadata_command::MetadataCommandEnvelope {
    installation::contender::deletion::command(f, old, operation)
}

pub(super) fn assert_deletion_contender(
    f: &Setup,
    old: &StagingOwnerRecord,
    command: &crate::metadata_command::MetadataCommandEnvelope,
) {
    installation::contender::deletion::assert_handoff(f, old, command);
}

pub(super) fn part_contender_command(
    f: &Setup,
    owner: &StagingOwnerRecord,
) -> crate::metadata_command::MetadataCommandEnvelope {
    installation::contender::part_publication::command(f, owner)
}

pub(super) fn assert_part_contender(
    f: &Setup,
    owner: &StagingOwnerRecord,
    command: &crate::metadata_command::MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    installation::contender::part_publication::assert_publication(f, owner, command, old);
}

#[path = "payload_staging_stream_put_terminal_install_tests.rs"]
mod installation;

fn setup_segments(count: usize) -> Setup {
    setup_segments_for(StagingTarget::StreamPut, count)
}

pub(super) fn setup_segments_for(target: StagingTarget, count: usize) -> Setup {
    setup_segments_with_floor(target, count, None)
}

pub(super) fn setup_segments_with_floor(
    target: StagingTarget,
    count: usize,
    floor: Option<u64>,
) -> Setup {
    let mut f = allocation::setup_live_with_floor(target.clone(), false, floor);
    for segment_index in 0..count {
        for member in 0..5 {
            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            apply(&pg, &f.context);
        }
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        let template = fresh_capture::template(target.clone());
        let transaction = pg.command_build_snapshot().unwrap();
        let owner = append::load(&pg, &template);
        transaction.finish().unwrap();
        fresh_append_capture::prepare(&pg, &owner);
        let command = append::command(&owner);
        let MetadataCommandPayload::AppendStreamSegment(mut append) = command.payload().clone()
        else {
            unreachable!()
        };
        append.segment.payload_crc64 = checksum::crc64::checksum(&[segment_index as u8 + 1; 4]);
        let command = crate::metadata_command::MetadataCommandEnvelope::new(
            command.id(),
            MetadataCommandPayload::AppendStreamSegment(append),
        );
        f.context =
            ContextualCommand::from_described(candidate::capture(&pg, &owner, command, true));
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(4)),
            &topology(),
        )
        .unwrap();
    }
    f
}

#[test]
fn staging_stream_put_terminal_rejects_changed_precondition_snapshot() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "uncertain", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let mut prepared = window
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let committed = evidence(prepared.test_snapshot(), prepared.encryption_subject());
        let input = input(prepared.test_snapshot(), &committed);
        prepared.test_cross_existing_etag();
        let bounds = prepared.test_binding_state();
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let failure = prepared
            .prepare_terminal_embedded(section, &input, &committed)
            .err()
            .expect("changed conditional snapshot cannot mint a command");
        assert!(
            failure
                .error()
                .to_string()
                .contains("terminal snapshot changed"),
            "{}",
            failure.error()
        );
        assert_eq!(failure.into_snapshot().test_binding_state(), bounds);
        assert_eq!(observe(), before);
    });
}

#[test]
fn staging_stream_put_terminal_revalidates_allocation_after_snapshot_without_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed_count(&f, "installed", 2, |section, mut windows| {
        let (_, request, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let prepared = windows
            .pop()
            .unwrap()
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let snapshot = prepared.test_snapshot().clone();
        let committed = evidence(&snapshot, prepared.encryption_subject());
        let input = input(&snapshot, &committed);
        let allocated = windows
            .pop()
            .unwrap()
            .allocate_stream_embedded(section, &request, &expected, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let failure = prepared
            .prepare_terminal_embedded(section, &input, &committed)
            .err()
            .expect("allocation after snapshot must reject finalization");
        assert!(
            failure.error().to_string().contains("exact session/cursor"),
            "{}",
            failure.error()
        );
        assert_eq!(failure.into_snapshot().test_snapshot(), &snapshot);
        drop(allocated);
        assert_eq!(observe(), before);
    });
}

pub(super) fn evidence(
    snapshot: &crate::StreamPutFinalizeStorageSnapshot,
    subject: &crate::ObjectEncryptionSubject,
) -> crate::CommittedObjectEncryption {
    snapshot
        .session
        .encryption
        .bind_committed_object_ciphertexts_with_evidence(
            subject,
            [0x31; crate::types::OBJECT_ENCRYPTION_WRAP_NONCE_LEN],
            [0xB3; crate::types::OBJECT_ENCRYPTION_WRAPPED_DEK_LEN],
            [0; crate::types::OBJECT_ENCRYPTION_CHECKSUM_NONCE_LEN],
            Vec::new(),
        )
        .unwrap()
}

pub(super) fn input(
    snapshot: &crate::StreamPutFinalizeStorageSnapshot,
    committed: &crate::CommittedObjectEncryption,
) -> StreamPutCommitInput {
    StreamPutCommitInput {
        versioning: BucketVersioningState::Suspended,
        version_id: VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("stream-owner"),
        acl_grants: Default::default(),
        public_read: true,
        etag_crc64: snapshot
            .staging_segments
            .iter()
            .fold(checksum::crc64::checksum(&[]), |c, s| {
                checksum::crc64::combine(c, s.payload_crc64, s.size)
            }),
        tags: None,
        metadata_blob: Default::default(),
        system_metadata_blob: Default::default(),
        object_lock: Default::default(),
        encryption: committed.encryption().clone(),
    }
}

#[test]
fn staging_stream_put_terminal_preparation_derives_exact_command_without_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 1, 2] {
        for versioning in [
            BucketVersioningState::Disabled,
            BucketVersioningState::Suspended,
            BucketVersioningState::Enabled,
        ] {
            let f = setup_segments(count);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let prepared = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let bounds = prepared.test_binding_state();
                let snapshot = prepared.test_snapshot().clone();
                let committed = evidence(&snapshot, prepared.encryption_subject());
                let mut input = input(&snapshot, &committed);
                input.versioning = versioning;
                if versioning == BucketVersioningState::Enabled {
                    input.version_id = VersionId::from_u64(100);
                }
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                let observe = || {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    (
                        complete_node_startup::snapshot(&pg),
                        pg.conn.total_changes(),
                    )
                };
                let before = observe();
                let terminal = prepared
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{count}: {}", e.error()));
                assert_eq!(terminal.test_binding_state(), bounds);
                assert_eq!(
                    terminal.id().log_index().get(),
                    f.context.id().log_index().get() + 1
                );
                let envelope = terminal.test_command();
                assert!(envelope.verify_checksum());
                let MetadataCommandPayload::CommitDirectPutObject(command) = envelope.payload()
                else {
                    panic!("PUT terminal")
                };
                assert_eq!(command.object.bucket, owner.subject.bucket);
                assert_eq!(command.object.key, owner.subject.key);
                assert_eq!(
                    command.object.generation_id,
                    owner.subject.payload_generation
                );
                assert_eq!(command.object.version_id, input.version_id);
                assert_eq!(
                    command.object.size,
                    snapshot
                        .staging_segments
                        .iter()
                        .map(|s| s.size)
                        .sum::<u64>()
                );
                assert_eq!(command.object.ec, owner.windows[0].geometry.ec);
                assert_eq!(command.object.encryption, input.encryption);
                assert_eq!(
                    command.object.etag,
                    crate::ObjectEtag::single_part(input.etag_crc64)
                );
                let logical_bytes = (0..count)
                    .flat_map(|i| [i as u8 + 1; 4])
                    .collect::<Vec<_>>();
                assert_eq!(
                    command.object.etag,
                    crate::ObjectEtag::single_part(checksum::crc64::checksum(&logical_bytes))
                );
                assert_eq!(command.object.owner, input.owner);
                assert_eq!(command.object.acl_grants, input.acl_grants);
                assert_eq!(command.object.public_read, input.public_read);
                assert_eq!(command.object.tags, input.tags);
                assert_eq!(command.object.metadata_blob, Some(input.metadata_blob));
                assert_eq!(
                    command.object.system_metadata_blob,
                    Some(input.system_metadata_blob)
                );
                assert_eq!(command.object.object_lock, input.object_lock);
                assert_eq!(command.generation_reservation_id, owner.subject.id.attempt);
                assert_eq!(
                    Some(&command.bucket_write_reservation),
                    snapshot.session.bucket_write_reservation.as_ref()
                );
                assert_eq!(
                    command.last_modified_millis,
                    crate::clock::current_time_millis()
                );
                assert_eq!(command.write_sequence, 1);
                assert_eq!(command.segments.len(), snapshot.staging_segments.len());
                assert_eq!(command.segments.len(), count);
                for (a, b) in command.segments.iter().zip(&snapshot.staging_segments) {
                    assert_eq!(
                        (
                            a.segment_index,
                            a.size,
                            a.segment_crc64,
                            a.segment_okh,
                            a.segment_vid,
                            a.data_pg_id,
                            a.placement_cluster_epoch,
                            a.ec_k,
                            a.ec_m,
                            &a.shard_integrity
                        ),
                        (
                            b.segment_index,
                            b.size,
                            b.segment_crc64,
                            b.segment_okh,
                            b.segment_vid,
                            b.data_pg_id,
                            b.placement_cluster_epoch,
                            b.ec_k,
                            b.ec_m,
                            &b.shard_integrity
                        )
                    );
                    assert_eq!(
                        (&a.bucket, &a.key, a.version_id),
                        (&owner.subject.bucket, &owner.subject.key, input.version_id)
                    );
                }
                assert!(command.stale_payload.is_none());
                drop(terminal);
                assert_eq!(observe(), before);
            });
        }
    }
}

#[test]
fn staging_stream_put_terminal_preparation_rejects_crossed_input_without_losing_snapshot() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for case in [
        "crc",
        "version",
        "bucket",
        "key",
        "generation",
        "incarnation",
        "material",
        "expired",
        "pending",
    ] {
        let f = allocation::setup_live(StagingTarget::StreamPut, true);
        allocation::with_confirmed(&f, "inspected", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let snapshot = prepared.test_snapshot().clone();
            let mut crossed = snapshot.clone();
            match case {
                "bucket" => crossed.session.bucket = crate::tests::bucket_name("crossed"),
                "key" => crossed.session.key = crate::tests::object_key("crossed"),
                "generation" => {
                    crossed.generation_id =
                        crate::GenerationId::new(crossed.generation_id.get() + 1).unwrap()
                }
                "incarnation" => crossed.session.bucket_incarnation_generation += 1,
                "material" => {
                    crossed.session.encryption =
                        crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                            1,
                            [2; crate::SSE_S3_WRAP_NONCE_LEN],
                            [9; crate::SSE_S3_WRAPPED_DEK_LEN],
                            [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                        ))
                }
                _ => (),
            }
            let subject = crate::ObjectEncryptionSubject::standard_object(
                crossed.session.bucket_incarnation_generation,
                &crossed.session.bucket,
                &crossed.session.key,
                crossed.generation_id,
                &crossed.session.encryption,
            );
            let committed = evidence(&crossed, &subject);
            let mut input = input(&snapshot, &committed);
            if case == "crc" {
                input.etag_crc64 ^= 1;
            }
            if case == "version" {
                input.version_id = VersionId::from_u64(1);
            }
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            if case == "pending" {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                complete_pending::install(&mut next.into_submission(), &pg).unwrap();
            }
            let observe = || {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes(),
                )
            };
            let before = observe();
            let result = if case == "expired" {
                crate::clock::with_time_override(owner.windows.last().unwrap().cutoff_ms, || {
                    prepared.prepare_terminal_embedded(section, &input, &committed)
                })
            } else {
                prepared.prepare_terminal_embedded(section, &input, &committed)
            };
            let failure = result.err().unwrap_or_else(|| panic!("{case} accepted"));
            let diagnostic = match case {
                "crc" => "plaintext CRC64",
                "version" => "version selection",
                "expired" => "deadline",
                "pending" => "pending",
                _ => "committed encryption subject",
            };
            assert!(
                failure.error().to_string().contains(diagnostic),
                "{case}: {}",
                failure.error()
            );
            let retained = failure.into_snapshot();
            assert_eq!(retained.id(), f.context.id());
            assert_eq!(retained.test_snapshot(), &snapshot);
            drop(retained);
            assert_eq!(observe(), before);
        });
    }
}
