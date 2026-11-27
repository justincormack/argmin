// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only metadata capture. No payload writing or finalization publication.
use super::*;
use crate::node_runtime::traits::PgMetadataStore;
use crate::types::ExpectedStreamAppendState;

#[test]
fn staging_stream_part_snapshot_captures_only_exact_displaced_part() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live_with_floor(multipart_target(), false, Some(10));
    let template = fresh_capture::template(multipart_target());
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &template.subject.target
    else {
        unreachable!()
    };
    let segment = append::segment(&template);
    let prior_part = crate::MultipartPartRecord {
        upload_id: upload_id.clone(),
        part_number: *part_number,
        generation: 2,
        size: segment.size,
        payload_crc64: 37,
        etag: b"prior-part".to_vec(),
        etag_kind: crate::EtagKind::Crc64,
        part_vid: segment.segment_vid,
        placement_cluster_epoch: segment.placement_cluster_epoch,
        ec_k: segment.ec_k,
        ec_m: segment.ec_m,
        last_modified: 1_000,
        checksum: None,
    };
    let prior_segment = crate::MultipartPartSegmentRecord {
        bucket: template.subject.bucket.clone(),
        key: template.subject.key.clone(),
        upload_id: upload_id.clone(),
        version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
        part_number: *part_number,
        segment_index: 0,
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
        pg.upsert_multipart_part_segments(&prior_part, std::slice::from_ref(&prior_segment))
            .unwrap();
        // Same upload, same PG, different part: placement cannot mask a missing
        // part-number predicate when projecting the displaced manifest.
        let mut crossed_part = prior_part.clone();
        crossed_part.part_number += 1;
        crossed_part.generation = 9;
        let mut crossed_segment = prior_segment.clone();
        crossed_segment.part_number += 1;
        pg.upsert_multipart_part_segments(&crossed_part, &[crossed_segment])
            .unwrap();
        complete_application::anchor(&pg, f.context.id());
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, multipart_target());
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let prepared = window
            .prepare_stream_part_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(
            prepared.test_snapshot().existing_part.as_ref(),
            Some(&prior_part)
        );
        assert_eq!(
            prepared
                .test_snapshot()
                .auth_snapshot
                .existing_part_generation,
            Some(2)
        );
        assert_eq!(
            prepared.test_snapshot().displaced_segments,
            vec![prior_segment]
        );
        drop(prepared);
        assert_eq!(observe(), before);
    });
}

#[test]
fn staging_stream_part_snapshot_rejects_foreign_primary_section_without_mutation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live(multipart_target(), false);
    let foreign = allocation::setup_live(multipart_target(), false);
    allocation::with_confirmed(&f, "installed", |_, window| {
        let (_, _, expected) = allocation::inputs(&f, multipart_target());
        allocation::with_confirmed(&foreign, "installed", |section, _| {
            let original = window.test_stream_put_binding_state();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let observe = || {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes(),
                )
            };
            let before = observe();
            let failure = window
                .prepare_stream_part_embedded(section, &expected)
                .err()
                .expect("foreign primary section");
            let window = failure.into_window();
            assert_eq!(window.test_stream_put_binding_state(), original);
            drop(window);
            assert_eq!(observe(), before);
        });
    });
}

#[test]
fn staging_stream_part_snapshot_captures_creation_and_append_without_mutation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        for history in ["installed", "inspected", "uncertain"] {
            let f = allocation::setup_live(multipart_target(), appended);
            allocation::with_confirmed(&f, history, |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, multipart_target());
                let original = window.test_stream_put_binding_state();
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                let observe = || {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    (
                        complete_node_startup::snapshot(&pg),
                        pg.conn.total_changes(),
                    )
                };
                let before = observe();
                let prepared = window
                    .prepare_stream_part_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{appended}/{history}: {}", e.error()));
                assert_eq!(prepared.id(), f.context.id());
                assert_eq!(prepared.test_binding_state(), original);
                let ExpectedStreamAppendState::UploadPart {
                    session,
                    upload,
                    part_generation_id,
                } = expected
                else {
                    unreachable!()
                };
                let snapshot = prepared.test_snapshot();
                assert_eq!(snapshot.auth_snapshot.session, session);
                assert_eq!(snapshot.auth_snapshot.upload, *upload);
                assert_eq!(snapshot.part_generation_id, part_generation_id);
                assert_eq!(
                    snapshot.part_generation_id,
                    owner.subject.payload_generation
                );
                assert_eq!(
                    snapshot.auth_snapshot.staging_segments.len(),
                    usize::from(appended)
                );
                assert_eq!(
                    snapshot.auth_snapshot.session.next_segment_vid,
                    owner.windows.last().unwrap().start
                );
                assert!(snapshot.existing_part.is_none());
                assert!(snapshot.auth_snapshot.existing_part_generation.is_none());
                assert!(snapshot.displaced_segments.is_empty());
                assert_eq!(prepared.logical().upload_checksum, upload.checksum);
                assert_eq!(
                    prepared.logical().managed_encryption,
                    upload.encryption.managed_encryption_algorithm()
                );
                assert_eq!(prepared.logical().staged_size, if appended { 4 } else { 0 });
                assert_eq!(
                    prepared.logical().staged_payload_crc64,
                    snapshot
                        .auth_snapshot
                        .staging_segments
                        .first()
                        .map_or(0, |s| s.payload_crc64)
                );
                assert_eq!(observe(), before);
                drop(prepared);
                assert_eq!(observe(), before, "Drop must not release or clean custody");
            });
        }
    }
}

#[test]
fn staging_stream_part_snapshot_rejects_crossed_evidence_and_preserves_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for case in [
        "session",
        "encryption",
        "generation",
        "cursor",
        "upload-key",
        "upload-id",
        "upload-generation",
        "upload-encryption",
        "upload-owner",
        "part-number",
        "expired",
        "pending",
        "cold",
    ] {
        let f = allocation::setup_live(multipart_target(), true);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, mut expected) = allocation::inputs(&f, multipart_target());
            let original = window.test_stream_put_binding_state();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let ExpectedStreamAppendState::UploadPart {
                session,
                upload,
                part_generation_id,
            } = &mut expected
            else {
                unreachable!()
            };
            let crossed_encryption = || {
                crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                    1,
                    [2; crate::SSE_S3_WRAP_NONCE_LEN],
                    [9; crate::SSE_S3_WRAPPED_DEK_LEN],
                    [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                ))
            };
            match case {
                "session" => session.created_at += 1,
                "encryption" => session.encryption = crossed_encryption(),
                "generation" => {
                    *part_generation_id =
                        crate::GenerationId::new(part_generation_id.get() + 1).unwrap()
                }
                "cursor" => {
                    session.next_segment_vid =
                        crate::GenerationId::new(session.next_segment_vid.get() + 1).unwrap()
                }
                "upload-key" => upload.key = crate::tests::object_key("crossed-key"),
                "upload-id" => {
                    upload.upload_id = crate::tests::multipart_upload_id("crossed-upload")
                }
                "upload-generation" => {
                    upload.object_generation_id =
                        crate::GenerationId::new(upload.object_generation_id.get() + 1).unwrap()
                }
                "upload-encryption" => upload.encryption = crossed_encryption(),
                "upload-owner" => {
                    upload.owner = crate::OwnerIdentity::from_principal("crossed-owner")
                }
                "part-number" => {
                    let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                        &mut session.target
                    else {
                        unreachable!()
                    };
                    *part_number += 1;
                }
                "pending" => {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                    complete_pending::install(&mut next.into_submission(), &pg).unwrap();
                }
                "cold" => node
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .complete_prefix_validation
                    .invalidate(),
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
                    window.prepare_stream_part_embedded(section, &expected)
                })
            } else {
                window.prepare_stream_part_embedded(section, &expected)
            };
            let failure = result.err().unwrap_or_else(|| panic!("accepted {case}"));
            if !matches!(case, "expired" | "pending" | "cold" | "cursor") {
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("captured session authority"),
                    "{case}: {}",
                    failure.error()
                );
            }
            if case == "cursor" {
                assert!(failure.error().to_string().contains("exact session/cursor"));
            }
            let window = failure.into_window();
            assert_eq!(window.id(), f.context.id());
            assert_eq!(window.test_stream_put_binding_state(), original);
            drop(window);
            assert_eq!(observe(), before, "{case}");
        });
    }
}

#[test]
fn staging_stream_part_snapshot_rejects_allocated_unpublished_segment() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live(multipart_target(), false);
    allocation::with_confirmed_count(&f, "installed", 2, |section, mut windows| {
        let (_, request, expected) = allocation::inputs(&f, multipart_target());
        let allocated = windows
            .pop()
            .unwrap()
            .allocate_stream_embedded(section, &request, &expected, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let (owner, _, advanced) = allocation::inputs(&f, multipart_target());
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let failure = windows
            .pop()
            .unwrap()
            .prepare_stream_part_embedded(section, &advanced)
            .err()
            .expect("unpublished allocation");
        assert!(
            failure.error().to_string().contains("exact session/cursor"),
            "{}",
            failure.error()
        );
        assert_eq!(
            node.get_pg(f.context.id().pg_id().get())
                .unwrap()
                .get_stream_upload(&owner.subject.id.attempt)
                .unwrap()
                .next_segment_vid,
            owner.windows[0].end
        );
        drop((failure, allocated));
        assert_eq!(observe(), before);
    });
}

#[test]
fn staging_stream_part_snapshot_rejects_put_comparison_and_window() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for cross_expected in [false, true] {
        let f = allocation::setup_live(StagingTarget::StreamPut, false);
        let part = allocation::setup_live(multipart_target(), false);
        allocation::with_confirmed(&part, "installed", |_, _| {});
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(
                if cross_expected { &part } else { &f },
                if cross_expected {
                    multipart_target()
                } else {
                    StagingTarget::StreamPut
                },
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
            let failure = window
                .prepare_stream_part_embedded(section, &expected)
                .err()
                .expect("PUT is not UploadPart authority");
            assert!(
                failure.error().to_string().contains(if cross_expected {
                    "snapshot: target"
                } else {
                    "part comparison evidence"
                }),
                "{}",
                failure.error()
            );
            assert_eq!(failure.into_window().id(), f.context.id());
            assert_eq!(observe(), before);
        });
    }
}
