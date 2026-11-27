// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only predecessor manifests and retained owners; no shard I/O.
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;

pub(super) fn predecessor(
    multipart: bool,
) -> (StagingOwnerRecord, crate::StreamUploadSegmentRecord) {
    predecessor_from(fixture(if multipart {
        multipart_target()
    } else {
        StagingTarget::DirectPut
    }))
}

pub(super) fn predecessor_from(
    old: StagingOwnerRecord,
) -> (StagingOwnerRecord, crate::StreamUploadSegmentRecord) {
    predecessor_with_generations(old, GenerationId::new(2).unwrap(), GenerationId::MIN)
}

pub(super) fn predecessor_with_generations(
    mut old: StagingOwnerRecord,
    payload_generation: GenerationId,
    enclosing_generation: GenerationId,
) -> (StagingOwnerRecord, crate::StreamUploadSegmentRecord) {
    let multipart = matches!(old.subject.target, StagingTarget::UploadPart { .. });
    old.subject.payload_generation = payload_generation;
    old.subject.originating_epoch = ClusterEpoch::new(4).unwrap();
    old.subject.id = StagingOwnerId {
        attempt: crate::tests::stream_session_id("prior-terminal"),
        introduction: MetadataCommandId::new(
            old.subject.originating_epoch,
            old.subject.object_pg,
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
    };
    if let StagingTarget::UploadPart {
        upload_generation, ..
    } = &mut old.subject.target
    {
        *upload_generation = enclosing_generation;
    }
    old.windows = vec![window(&old.subject, 0, old.subject.first_vid())];
    old.reserved_end = old.windows[0].end;
    old.maximum_cutoff_ms = old.windows[0].cutoff_ms;
    old.resources.generation = ResourceResponsibility::Live(StagingGenerationResource {
        reservation_id: old.subject.id.attempt.clone(),
        generation: old.subject.payload_generation,
    });
    let creation = StagingBucketResource::capture(
        &proof(&old.subject, old.subject.creation_operation()),
        PgId::new(topology().bucket_pg_for(&old.subject.bucket)),
    );
    old.resources.creation = if multipart {
        ResourceResponsibility::ReleaseDue(creation)
    } else {
        ResourceResponsibility::Live(creation)
    };
    let segment = append::segment(&old);
    let reference = old.selected_stream_reference(&segment).unwrap();
    old.references = vec![reference.clone()];
    if multipart {
        let next = window(&old.subject, 1, old.reserved_end);
        old.reserved_end = next.end;
        old.maximum_cutoff_ms = next.cutoff_ms;
        old.windows.push(next);
        old = old
            .published_part(&finalization_resource(&old))
            .unwrap()
            .completed_part()
            .unwrap();
    } else {
        let mut reference = reference;
        reference.destination = StagingDestination::Object {
            generation: old.subject.payload_generation,
            part_number: None,
        };
        old = old.published_standard(&[reference]).unwrap();
    }
    old.validate(&topology()).unwrap();
    (old, segment)
}

pub(super) fn seed(
    f: &Setup,
    old: &StagingOwnerRecord,
    segment: &crate::StreamUploadSegmentRecord,
) -> ObjectPayloadReclaimCommand {
    let s = &old.subject;
    let generation = s.published_generation();
    let mut object = crate::PutLiveObjectReq {
        bucket: s.bucket.clone(),
        key: s.key.clone(),
        version_id: VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("displaced-owner"),
        acl_grants: Default::default(),
        public_read: false,
        generation_id: generation,
        size: segment.size,
        etag: crate::ObjectEtag::single_part(42),
        ec: old.windows[0].geometry.ec,
        layout: crate::ObjectLayout::Standard,
        tags: None,
        metadata_blob: None,
        system_metadata_blob: None,
        object_lock: Default::default(),
        encryption: crate::tests::committed_metadata_only_test_encryption(
            s.bucket_incarnation,
            &s.bucket,
            &s.key,
            generation,
        ),
    };
    let standard_segment = crate::ObjectSegmentRecord {
        bucket: s.bucket.clone(),
        key: s.key.clone(),
        version_id: VersionId::Null,
        segment_index: segment.segment_index,
        size: segment.size,
        segment_crc64: segment.segment_crc64,
        segment_okh: segment.segment_okh,
        segment_vid: segment.segment_vid,
        data_pg_id: segment.data_pg_id,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
        shard_integrity: segment.shard_integrity.clone(),
    };
    let mut expected = None;
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(s.object_pg.get()).unwrap();
        let root = if let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = &s.target
        {
            object.layout = crate::ObjectLayout::MultipartManifest {
                parts_count: std::num::NonZeroU32::new(1).unwrap(),
            };
            object.ec = crate::EcShape { k: 0, m: 0 };
            object.etag = crate::ObjectEtag::multipart(42u64.to_be_bytes(), 1);
            let part = crate::types::ObjectPartRecord {
                bucket: s.bucket.clone(),
                key: s.key.clone(),
                version_id: VersionId::Null,
                part_number: *part_number,
                size: segment.size,
                payload_crc64: segment.payload_crc64,
                etag: b"0000000000000000".to_vec(),
                etag_kind: crate::EtagKind::Crc64,
                part_vid: s.payload_generation,
                placement_cluster_epoch: segment.placement_cluster_epoch,
                ec_k: segment.ec_k,
                ec_m: segment.ec_m,
                data_pg_id: topology()
                    .object_generation_multipart_part_data_pg(
                        &s.bucket,
                        &s.key,
                        generation,
                        *part_number,
                    )
                    .get(),
                checksum: None,
            };
            let part_segment = crate::MultipartPartSegmentRecord {
                bucket: s.bucket.clone(),
                key: s.key.clone(),
                upload_id: upload_id.clone(),
                version_id: 0,
                part_number: *part_number,
                segment_index: segment.segment_index,
                size: segment.size,
                segment_crc64: segment.segment_crc64,
                segment_okh: segment.segment_okh,
                segment_vid: segment.segment_vid,
                data_pg_id: segment.data_pg_id,
                placement_cluster_epoch: segment.placement_cluster_epoch,
                ec_k: segment.ec_k,
                ec_m: segment.ec_m,
                shard_integrity: segment.shard_integrity.clone(),
            };
            pg.put_object_meta(&crate::PutObjectReq::Live(object.clone()))
                .unwrap();
            pg.commit_object_parts(std::slice::from_ref(&part)).unwrap();
            pg.test_insert_multipart_part_segments(std::slice::from_ref(&part_segment))
                .unwrap();
            pg.conn.execute("UPDATE objects SET multipart_completion_upload_id = ?1, multipart_completion_fingerprint = ?2 WHERE bucket = ?3 AND key = ?4 AND version_id = 0", rusqlite::params![upload_id, &[0x41u8; 32][..], s.bucket, s.key]).unwrap();
            ObjectPayloadReclaimCommand::Multipart(
                crate::types::MultipartReclaimRecord::from_object_parts(
                    &s.bucket,
                    &s.key,
                    generation,
                    0,
                    &[part],
                    &[part_segment],
                ),
            )
        } else {
            pg.put_object_with_segments(&object, std::slice::from_ref(&standard_segment))
                .unwrap();
            ObjectPayloadReclaimCommand::Segments(crate::ObjectSegmentsReclaimRecord {
                bucket: s.bucket.clone(),
                key: s.key.clone(),
                generation_id: generation,
                created_at: 0,
                segments: vec![crate::types::ObjectSegmentsReclaimSegmentRecord {
                    segment_index: segment.segment_index,
                    segment_okh: segment.segment_okh,
                    segment_vid: segment.segment_vid,
                    data_pg_id: segment.data_pg_id,
                    ec: old.windows[0].geometry.ec,
                }],
            })
        };
        if let Some(expected) = &expected {
            assert_eq!(&root, expected);
        } else {
            expected = Some(root);
        }
        // The raw standard-object fixture seeder does not advance this counter.
        // Model the sequence consumed by a real predecessor publication.
        assert_eq!(pg.conn.execute(
            "UPDATE object_write_counters SET next_write_sequence = 2 WHERE bucket = ?1 AND key = ?2",
            rusqlite::params![s.bucket, s.key],
        ).unwrap(), 1);
        pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        sql::insert(
            &pg,
            s.object_pg,
            &topology(),
            &old.validate(&topology()).unwrap(),
        )
        .unwrap();
        pg.conn.execute_batch("COMMIT").unwrap();
        complete_application::anchor(&pg, f.context.id());
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    expected.unwrap()
}

fn overwrite(multipart: bool) {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    for versioning in [
        BucketVersioningState::Disabled,
        BucketVersioningState::Suspended,
    ] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        let (old, segment) = predecessor(multipart);
        let mut expected_reclaim = seed(&f, &old, &segment);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (incoming, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            assert_ne!(
                incoming.subject.payload_generation,
                old.subject.published_generation()
            );
            let prepared = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let bounds = prepared.test_binding_state();
            let snapshot = prepared.test_snapshot();
            let committed = evidence(snapshot, prepared.encryption_subject());
            let mut input = input(snapshot, &committed);
            input.versioning = versioning;
            let set_time = |root: &mut ObjectPayloadReclaimCommand, time| match root {
                ObjectPayloadReclaimCommand::Segments(root) => root.created_at = time,
                ObjectPayloadReclaimCommand::Multipart(root) => root.created_at = time,
            };
            // Snapshot roots deliberately use zero until terminal construction.
            assert_eq!(snapshot.stale_payload.as_ref(), Some(&expected_reclaim));
            let observe = || {
                (0..5)
                    .map(|member| {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(old.subject.object_pg.get()).unwrap();
                        let transaction = pg.command_build_snapshot().unwrap();
                        assert_eq!(append::load(&pg, &old), old);
                        assert_eq!(append::load(&pg, &incoming), incoming);
                        transaction.finish().unwrap();
                        (
                            complete_node_startup::snapshot(&pg),
                            pg.conn.total_changes(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let before = observe();
            // Both the captured root's time and predecessor last-modified differ
            // from the storage clock used at terminal command preparation.
            let terminal = crate::clock::with_time_override(now + 100, || {
                prepared.prepare_terminal_embedded(section, &input, &committed)
            })
            .unwrap_or_else(|e| panic!("{}", e.error()));
            set_time(&mut expected_reclaim, now + 100);
            let envelope = terminal.test_command();
            let MetadataCommandPayload::CommitDirectPutObject(command) = envelope.payload() else {
                unreachable!()
            };
            assert_eq!(command.object.version_id, VersionId::Null);
            assert_eq!(command.stale_payload.as_ref(), Some(&expected_reclaim));
            assert_eq!(command.last_modified_millis, now + 100);
            assert_eq!(command.write_sequence, 2);
            assert_eq!(terminal.test_binding_state(), bounds);
            assert_eq!(observe(), before);
            drop(terminal);
            assert_eq!(observe(), before);
        });
    }
}

#[test]
fn staging_stream_put_terminal_standard_overwrite_keeps_exact_reclaim_and_owners() {
    overwrite(false);
}

#[test]
fn staging_stream_put_terminal_multipart_overwrite_keeps_exact_reclaim_and_owners() {
    overwrite(true);
}
