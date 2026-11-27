// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only candidate construction. No bucket proof acquisition or shard IO.
use super::*;
use crate::metadata_command::MetadataCommandPayload;
use crate::node_runtime::traits::PgMetadataStore;

fn input(snapshot: &crate::StreamUploadPartStorageSnapshot) -> crate::StreamPartFinalizeInput<'_> {
    let crate::StreamUploadTarget::UploadPart { part_number, .. } =
        snapshot.auth_snapshot.session.target
    else {
        unreachable!()
    };
    crate::StreamPartFinalizeInput {
        upload_id: &snapshot.auth_snapshot.upload.upload_id,
        session_id: &snapshot.auth_snapshot.session.session_id,
        part_number,
        total_size: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .map(|s| s.size)
            .sum(),
        payload_crc64: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .fold(0, |crc, s| {
                checksum::crc64::combine(crc, s.payload_crc64, s.size)
            }),
    }
}

#[test]
fn staging_stream_part_terminal_builds_exact_command_without_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 1, 2] {
        for history in ["installed", "inspected", "uncertain"] {
            let f = stream_put_terminal::setup_segments_for(multipart_target(), count);
            allocation::with_confirmed(&f, history, |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, multipart_target());
                let prepared = window
                    .prepare_stream_part_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let snapshot = prepared.test_snapshot().clone();
                let bounds = prepared.test_binding_state();
                let proof = proof(
                    &owner.subject,
                    UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
                );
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
                    .prepare_terminal_embedded(section, &input(&snapshot), None, &proof)
                    .unwrap_or_else(|e| panic!("{count}/{history}: {}", e.error()));
                assert_eq!(terminal.test_binding_state(), bounds);
                let envelope = terminal.test_command();
                assert_eq!(terminal.id(), envelope.id());
                assert_eq!(
                    envelope.id().log_index().get(),
                    f.context.id().log_index().get() + 1
                );
                let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
                    unreachable!()
                };
                assert_eq!(
                    command.upload, snapshot.auth_snapshot.upload,
                    "MPU encryption and metadata must not be rewrapped"
                );
                assert_eq!(command.bucket_write_reservation, proof);
                assert_eq!(command.session_id, owner.subject.id.attempt);
                assert_eq!(command.part.part_vid, owner.subject.payload_generation);
                assert_eq!(command.part.generation, 0);
                assert_eq!(command.part.size, 4 * count as u64);
                let plaintext = (0..count)
                    .flat_map(|i| [i as u8 + 1; 4])
                    .collect::<Vec<_>>();
                assert_eq!(
                    command.part.payload_crc64,
                    checksum::crc64::checksum(&plaintext)
                );
                assert_eq!(command.part.etag, command.part.payload_crc64.to_be_bytes());
                assert_eq!(
                    command.part.last_modified,
                    crate::clock::current_time_millis()
                );
                assert_eq!(
                    command.part.placement_cluster_epoch,
                    snapshot
                        .auth_snapshot
                        .staging_segments
                        .first()
                        .map_or(envelope.id().cluster_epoch(), |s| s.placement_cluster_epoch)
                );
                assert_eq!(
                    (command.part.ec_k, command.part.ec_m),
                    (
                        owner.windows[0].geometry.ec.k,
                        owner.windows[0].geometry.ec.m
                    )
                );
                assert!(command.existing_part.is_none());
                assert!(command.displaced_segments.is_empty());
                assert_eq!(command.segments.len(), count);
                for (a, b) in command
                    .segments
                    .iter()
                    .zip(&snapshot.auth_snapshot.staging_segments)
                {
                    assert_eq!(
                        (&a.bucket, &a.key, &a.upload_id, a.part_number, a.version_id),
                        (
                            &owner.subject.bucket,
                            &owner.subject.key,
                            &snapshot.auth_snapshot.upload.upload_id,
                            command.part.part_number,
                            crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64()
                        )
                    );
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
                }
                drop(terminal);
                assert_eq!(observe(), before);
            });
        }
    }
}

#[test]
fn staging_stream_part_terminal_rejects_crossed_inputs_proof_and_expiry() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for case in [
        "size",
        "crc",
        "upload",
        "session",
        "part",
        "bucket",
        "key",
        "operation",
        "incarnation",
        "epoch",
        "token",
        "expired",
        "pending",
    ] {
        let f = stream_put_terminal::setup_segments_for(multipart_target(), 1);
        allocation::with_confirmed(&f, "inspected", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, multipart_target());
            let prepared = window
                .prepare_stream_part_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let snapshot = prepared.test_snapshot().clone();
            let mut input = input(&snapshot);
            let crossed_upload = crate::tests::multipart_upload_id("crossed");
            let crossed_session = crate::tests::stream_session_id("crossed");
            let mut proof = proof(
                &owner.subject,
                UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
            );
            let bounds = prepared.test_binding_state();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            match case {
                "size" => input.total_size += 1,
                "crc" => input.payload_crc64 ^= 1,
                "upload" => input.upload_id = &crossed_upload,
                "session" => input.session_id = &crossed_session,
                "part" => input.part_number += 1,
                "bucket" => proof.bucket = crate::tests::bucket_name("crossed-bucket"),
                "key" => proof.target_context = Some("crossed-key".into()),
                "operation" => {
                    proof.operation_kind =
                        UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.into()
                }
                "incarnation" => proof.bucket_incarnation_generation += 1,
                "epoch" => {
                    proof.cluster_epoch = ClusterEpoch::new(proof.cluster_epoch.get() + 1).unwrap()
                }
                "token" => proof.owner_token = "a".repeat(257),
                "pending" => {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                    complete_pending::install(&mut next.into_submission(), &pg).unwrap();
                }
                "expired" => (),
                _ => unreachable!(),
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
                    prepared.prepare_terminal_embedded(section, &input, None, &proof)
                })
            } else {
                prepared.prepare_terminal_embedded(section, &input, None, &proof)
            };
            let failure = result.err().unwrap_or_else(|| panic!("accepted {case}"));
            let restored = failure.into_snapshot();
            assert_eq!(restored.test_snapshot(), &snapshot);
            assert_eq!(restored.test_binding_state(), bounds);
            drop(restored);
            assert_eq!(observe(), before, "{case}");
        });
    }
}

#[test]
fn staging_stream_part_terminal_revalidates_post_snapshot_allocation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = stream_put_terminal::setup_segments_for(multipart_target(), 1);
    allocation::with_confirmed_count(&f, "installed", 2, |section, mut windows| {
        let (owner, request, expected) = allocation::inputs(&f, multipart_target());
        let prepared = windows
            .pop()
            .unwrap()
            .prepare_stream_part_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let snapshot = prepared.test_snapshot().clone();
        let proof = proof(
            &owner.subject,
            UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
        );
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
            .prepare_terminal_embedded(section, &input(&snapshot), None, &proof)
            .err()
            .expect("post-capture allocation");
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

pub(super) fn replacement_setup() -> (
    Setup,
    StagingOwnerRecord,
    crate::MultipartPartRecord,
    crate::MultipartPartSegmentRecord,
) {
    replacement_setup_for(true)
}

pub(super) fn replacement_setup_for(
    appended: bool,
) -> (
    Setup,
    StagingOwnerRecord,
    crate::MultipartPartRecord,
    crate::MultipartPartSegmentRecord,
) {
    let f = allocation::setup_live_with_floor(multipart_target(), appended, Some(10));
    let (old, segment) = stream_put_terminal::retained_part_predecessor();
    assert_eq!(old.subject.object_pg, f.context.id().pg_id());
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &old.subject.target
    else {
        unreachable!()
    };
    let prior = crate::MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: *part_number,
        generation: 2,
        size: segment.size,
        payload_crc64: segment.payload_crc64,
        etag: b"prior".to_vec(),
        etag_kind: crate::EtagKind::Crc64,
        part_vid: old.subject.payload_generation,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
        last_modified: 1_000,
        checksum: None,
    };
    let manifest = crate::MultipartPartSegmentRecord {
        bucket: old.subject.bucket.clone(),
        key: old.subject.key.clone(),
        upload_id: upload_id.clone(),
        version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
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
        shard_integrity: segment.shard_integrity,
    };
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        sql::insert(
            &pg,
            old.subject.object_pg,
            &topology(),
            &old.validate(&topology()).unwrap(),
        )
        .unwrap();
        pg.conn.execute_batch("COMMIT").unwrap();
        pg.upsert_multipart_part_segments(&prior, std::slice::from_ref(&manifest))
            .unwrap();
        complete_application::anchor(&pg, f.context.id());
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    (f, old, prior, manifest)
}

#[test]
fn staging_stream_part_terminal_replacement_retains_exact_displaced_owner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, old, prior, manifest) = replacement_setup();
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, multipart_target());
        let prepared = window
            .prepare_stream_part_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let snapshot = prepared.test_snapshot().clone();
        let proof = proof(
            &owner.subject,
            UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
        );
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
            .prepare_terminal_embedded(section, &input(&snapshot), None, &proof)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let envelope = terminal.test_command();
        let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
            unreachable!()
        };
        assert_eq!(command.existing_part.as_ref(), Some(&prior));
        assert_eq!(command.displaced_segments, vec![manifest]);
        assert_eq!(command.part.generation, 3);
        assert_eq!(
            command.part.last_modified,
            crate::clock::current_time_millis()
        );
        assert_eq!(command.part.part_vid, owner.subject.payload_generation);
        drop(terminal);
        assert_eq!(observe(), before);
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        let transaction = pg.command_build_snapshot().unwrap();
        assert_eq!(
            sql::load(&pg.conn, old.subject.object_pg, &old.subject.id.attempt).unwrap(),
            Some(old)
        );
        transaction.finish().unwrap();
    });
}
