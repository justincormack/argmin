// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact RPC v44 evidence for both durable reclaim payload layouts, with
//! immutable v40, v41, v42 and v43 predecessor rejection evidence.

use super::*;
use std::num::NonZeroU32;

const FROZEN: &str = include_str!("testdata/reclaim_rpc_v44.hex");
const OPTIONAL_FROZEN: &str = include_str!("testdata/reclaim_optional_rpc_v44_acl_v2.hex");

#[test]
fn reclaim_rpc_v40_predecessor_frames_are_rejected() {
    for (fixture, expected_sha256) in [
        (
            include_str!("testdata/reclaim_rpc_v40.hex"),
            "3109e841830b3ed8ba1781b0371485c955348d32d48774b7bda0667f97e0f15d",
        ),
        (
            include_str!("testdata/reclaim_optional_rpc_v40.hex"),
            "e0658e6b93ae5a77c22290599302146dce875ad900695cb7301b2b3aa6481819",
        ),
    ] {
        let sha256 = checksum::sha256::digest(fixture.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(sha256, expected_sha256);
        for line in fixture.lines() {
            let (_, hex) = line.split_once(':').unwrap();
            let bytes = crate::tests::frozen_hex_fixture(hex);
            assert_eq!(
                decode_storage_rpc_frame(&bytes),
                Err(StorageRpcFrameError::UnsupportedVersion(40))
            );
        }
    }
}

#[test]
fn reclaim_rpc_v41_predecessor_frames_are_rejected() {
    for (fixture, expected_sha256) in [
        (
            include_str!("testdata/reclaim_rpc_v41.hex"),
            "3b04b08ed22f6318e1a999788a04f09cdb4e277de89f955ba6631c77d7903649",
        ),
        (
            include_str!("testdata/reclaim_optional_rpc_v41.hex"),
            "111765a5d4f44aec353aee1d30d629c6e5f27c2fb30c96a23cbbed8661b06082",
        ),
    ] {
        let sha256 = checksum::sha256::digest(fixture.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(sha256, expected_sha256);
        for line in fixture.lines() {
            let (_, hex) = line.split_once(':').unwrap();
            let bytes = crate::tests::frozen_hex_fixture(hex);
            assert_eq!(
                decode_storage_rpc_frame(&bytes),
                Err(StorageRpcFrameError::UnsupportedVersion(41))
            );
        }
    }
}

#[test]
fn reclaim_rpc_v42_predecessor_frames_are_rejected() {
    for (fixture, expected_sha256) in [
        (
            include_str!("testdata/reclaim_rpc_v42.hex"),
            "64af84818c07aa7163f70d87eb331b7b9b7122f47c0eb119ad1c04734464cee7",
        ),
        (
            include_str!("testdata/reclaim_optional_rpc_v42.hex"),
            "ee460a341685bbf7522014e706e038a372c37ddf13d389c47be346edeabbf808",
        ),
    ] {
        let sha256 = checksum::sha256::digest(fixture.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(sha256, expected_sha256);
        for line in fixture.lines() {
            let (_, hex) = line.split_once(':').unwrap();
            let bytes = crate::tests::frozen_hex_fixture(hex);
            assert_eq!(
                decode_storage_rpc_frame(&bytes),
                Err(StorageRpcFrameError::UnsupportedVersion(42))
            );
        }
    }
}

#[test]
fn reclaim_rpc_v43_predecessor_frames_are_rejected() {
    for (fixture, expected_sha256) in [
        (
            include_str!("testdata/reclaim_rpc_v43.hex"),
            "2ce402222fe5ee2c8246f75983f7a1716f6d3807ad4ac1c470686a7b4ae91b8c",
        ),
        (
            include_str!("testdata/reclaim_optional_rpc_v43_acl_v2.hex"),
            "800f66b29a28358979fab2c912983acb1a3634f01e968767fded1fce09c1b096",
        ),
    ] {
        let sha256 = checksum::sha256::digest(fixture.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(sha256, expected_sha256);
        for line in fixture.lines() {
            let (_, hex) = line.split_once(':').unwrap();
            let bytes = crate::tests::frozen_hex_fixture(hex);
            assert_eq!(
                decode_storage_rpc_frame(&bytes),
                Err(StorageRpcFrameError::UnsupportedVersion(43))
            );
        }
    }
}

enum OptionalCase {
    DirectPut(Box<StorageRpcDirectPutCommitSnapshotResponse>),
    StreamPut(Box<StorageRpcStreamPutFinalizeSnapshotResponse>),
    DeleteMarker(Box<StorageRpcInsertDeleteMarkerCommandBuildRequest>),
    DeleteCurrent(Box<StorageRpcDeleteCurrentObjectCommandBuildRequest>),
    DeleteSpecific(Box<StorageRpcDeleteSpecificObjectCommandBuildRequest>),
    DeleteCurrentSnapshot(Box<StorageRpcObjectDeleteSnapshotResponse>),
    DeleteSpecificSnapshot(Box<StorageRpcObjectDeleteSnapshotResponse>),
    ReclaimLoadAbsent,
}

impl OptionalCase {
    fn kind(&self) -> StorageRpcMessageKind {
        match self {
            Self::DirectPut(_) => StorageRpcMessageKind::DirectPutCommitSnapshotLoad,
            Self::StreamPut(_) => StorageRpcMessageKind::ObjectStreamPutFinalizeSnapshotLoad,
            Self::DeleteMarker(_) => StorageRpcMessageKind::ObjectInsertDeleteMarkerCommandBuild,
            Self::DeleteCurrent(_) => StorageRpcMessageKind::ObjectDeleteCurrentCommandBuild,
            Self::DeleteSpecific(_) => StorageRpcMessageKind::ObjectDeleteSpecificCommandBuild,
            Self::DeleteCurrentSnapshot(_) => {
                StorageRpcMessageKind::ObjectDeleteCurrentSnapshotLoad
            }
            Self::DeleteSpecificSnapshot(_) => {
                StorageRpcMessageKind::ObjectDeleteSpecificSnapshotLoad
            }
            Self::ReclaimLoadAbsent => StorageRpcMessageKind::ObjectPayloadReclaimLoad,
        }
    }

    fn encode_frame(&self) -> Vec<u8> {
        let payload = match self {
            Self::DirectPut(response) => encode_storage_rpc_success_response(
                &encode_direct_put_commit_snapshot_response(response),
            ),
            Self::StreamPut(response) => encode_storage_rpc_success_response(
                &encode_stream_put_finalize_snapshot_response(response).unwrap(),
            ),
            Self::DeleteMarker(request) => {
                encode_insert_delete_marker_command_build_request(request).unwrap()
            }
            Self::DeleteCurrent(request) => {
                encode_delete_current_object_command_build_request(request).unwrap()
            }
            Self::DeleteSpecific(request) => {
                encode_delete_specific_object_command_build_request(request).unwrap()
            }
            Self::DeleteCurrentSnapshot(response) | Self::DeleteSpecificSnapshot(response) => {
                encode_storage_rpc_success_response(&encode_object_delete_snapshot_response(
                    response,
                ))
            }
            Self::ReclaimLoadAbsent => {
                encode_storage_rpc_success_response(&encode_object_payload_reclaim_response(
                    &StorageRpcObjectPayloadReclaimResponse { reclaim: None },
                ))
            }
        };
        encode_storage_rpc_frame(0x0102_0304_0506_0708, self.kind(), &payload).unwrap()
    }

    fn assert_decodes(&self, frame: &StorageRpcFrame) {
        match self {
            Self::DirectPut(expected) => {
                let payload = decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    decode_direct_put_commit_snapshot_response(&payload).unwrap(),
                    **expected
                );
            }
            Self::StreamPut(expected) => {
                let payload = decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    decode_stream_put_finalize_snapshot_response(&payload).unwrap(),
                    **expected
                );
            }
            Self::DeleteMarker(expected) => assert_eq!(
                decode_insert_delete_marker_command_build_request(&frame.payload).unwrap(),
                **expected
            ),
            Self::DeleteCurrent(expected) => assert_eq!(
                decode_delete_current_object_command_build_request(&frame.payload).unwrap(),
                **expected
            ),
            Self::DeleteSpecific(expected) => assert_eq!(
                decode_delete_specific_object_command_build_request(&frame.payload).unwrap(),
                **expected
            ),
            Self::DeleteCurrentSnapshot(expected) | Self::DeleteSpecificSnapshot(expected) => {
                let payload = decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    decode_object_delete_snapshot_response(&payload).unwrap(),
                    **expected
                );
            }
            Self::ReclaimLoadAbsent => {
                let payload = decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    decode_object_payload_reclaim_response(&payload)
                        .unwrap()
                        .reclaim,
                    None
                );
            }
        }
    }
}

fn optional_examples() -> Vec<(String, OptionalCase)> {
    let bucket = BucketName::try_from("fixture-bucket".to_string()).unwrap();
    let key = ObjectKey::try_from("fixture-key".to_string()).unwrap();
    let generation_id = GenerationId::new(7).unwrap();
    let session_id = SessionId::try_from("ab".repeat(16)).unwrap();
    let object = StorageRpcObjectRequest {
        node_id: NodeId::new(1),
        cluster_epoch: ClusterEpoch::new(2).unwrap(),
        pg_id: PgId::new(3),
        bucket: bucket.clone(),
        key: key.clone(),
    };
    let proof = BucketWriteReservationProof {
        bucket: bucket.clone(),
        reservation_id: "fixture-reservation".to_string(),
        owner_token: "fixture-owner".to_string(),
        cluster_epoch: object.cluster_epoch,
        bucket_execution_generation: 2,
        bucket_incarnation_generation: 6,
        operation_kind: "insert-delete-marker".to_string(),
        created_at: 1_200,
        lease_deadline: 2_200,
        target_context: Some(key.as_str().to_string()),
    };
    let mut cases = Vec::new();
    for (variant, reclaim) in [
        ("absent", None),
        (
            "standard",
            Some(ObjectPayloadReclaimCommand::Segments(
                ObjectSegmentsReclaimRecord {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    generation_id,
                    created_at: 1_234,
                    segments: vec![ObjectSegmentsReclaimSegmentRecord {
                        segment_index: 3,
                        segment_okh: [0x5a; 16],
                        segment_vid: GenerationId::new(11).unwrap(),
                        data_pg_id: 9,
                        placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                        ec: EcShape { k: 2, m: 1 },
                    }],
                },
            )),
        ),
        (
            "multipart",
            Some(ObjectPayloadReclaimCommand::Multipart(
                MultipartReclaimRecord {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    generation_id,
                    created_at: 1_235,
                    parts: vec![MultipartReclaimPartRecord {
                        part_number: 4,
                        segments: vec![MultipartReclaimPartSegmentRecord {
                            part_number: 4,
                            segment_index: 5,
                            segment_okh: [0xa5; 16],
                            segment_vid: GenerationId::new(11).unwrap(),
                            data_pg_id: 10,
                            placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                            ec: EcShape { k: 2, m: 1 },
                        }],
                    }],
                },
            )),
        ),
    ] {
        let source = reclaim.as_ref().map(|payload| {
            StoredObject::Live(LiveObjectRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: OwnerIdentity::from_principal("fixture-owner"),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id,
                size: 12,
                etag: ObjectEtag::single_part(55),
                last_modified: 1_100,
                became_noncurrent_at: None,
                storage_class: StorageClass::Standard,
                ec: EcShape { k: 2, m: 1 },
                layout: match payload {
                    ObjectPayloadReclaimCommand::Segments(_) => ObjectLayout::Standard,
                    ObjectPayloadReclaimCommand::Multipart(_) => ObjectLayout::MultipartManifest {
                        parts_count: NonZeroU32::new(1).unwrap(),
                    },
                },
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: crate::tests::metadata_only_test_encryption(),
            })
        });
        let direct = StorageRpcDirectPutCommitSnapshotResponse {
            snapshot: DirectPutCommitStorageSnapshot {
                auth_snapshot: crate::DirectPutCommitSnapshot {
                    existing_etag: source.as_ref().map(|_| "\"fixture-etag\"".to_string()),
                },
                current: source.clone(),
                committed_segments: None,
                committed_stale_generation_id: source.as_ref().map(|_| generation_id),
                stale_payload_source: source.clone(),
                stale_payload: reclaim.clone(),
            },
        };
        cases.push((
            format!("{variant}-direct-put"),
            OptionalCase::DirectPut(Box::new(direct)),
        ));
        let stream = StorageRpcStreamPutFinalizeSnapshotResponse {
            snapshot: StreamPutFinalizeStorageSnapshot {
                session: StreamUploadRecord {
                    session_id: session_id.clone(),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    target: StreamUploadTarget::PutObject,
                    state: StreamUploadState::InProgress,
                    created_at: 1_300,
                    bucket_incarnation_generation: 6,
                    cleanup_after: Some(2_300),
                    encryption: crate::tests::metadata_only_test_encryption(),
                    next_segment_vid: GenerationId::new(12).unwrap(),
                    bucket_write_reservation: None,
                },
                existing_etag: source.as_ref().map(|_| "\"fixture-etag\"".to_string()),
                generation_id: GenerationId::new(12).unwrap(),
                stale_payload_source: source.clone(),
                stale_payload: reclaim.clone(),
                staging_segments: Vec::new(),
            },
        };
        cases.push((
            format!("{variant}-stream-put"),
            OptionalCase::StreamPut(Box::new(stream)),
        ));
        let marker = StorageRpcInsertDeleteMarkerCommandBuildRequest {
            object: object.clone(),
            expected_current: source.clone(),
            expected_stale_payload_source: source,
            version_id: VersionId::from_u64(13),
            owner: OwnerIdentity::from_principal("fixture-owner"),
            stale_payload: StorageRpcInsertDeleteMarkerStalePayload::Explicit(reclaim.clone()),
            bucket_write_reservation: proof.clone(),
        };
        cases.push((
            format!("{variant}-delete-marker"),
            OptionalCase::DeleteMarker(Box::new(marker.clone())),
        ));
        let target = reclaim.map(|payload| DeleteObjectVersionTarget::Live {
            generation_id,
            layout: match &payload {
                ObjectPayloadReclaimCommand::Segments(_) => ObjectLayout::Standard,
                ObjectPayloadReclaimCommand::Multipart(_) => ObjectLayout::MultipartManifest {
                    parts_count: NonZeroU32::new(1).unwrap(),
                },
            },
            payload,
        });
        cases.push((
            format!("{variant}-delete-current"),
            OptionalCase::DeleteCurrent(Box::new(
                StorageRpcDeleteCurrentObjectCommandBuildRequest {
                    object: object.clone(),
                    expected_current: marker.expected_current.clone(),
                    expected_target: target.clone(),
                    bucket_write_reservation: proof.clone(),
                },
            )),
        ));
        let snapshot = StorageRpcObjectDeleteSnapshotResponse {
            stored: marker.expected_current.clone(),
            target: target.clone(),
        };
        cases.push((
            format!("{variant}-delete-current-snapshot"),
            OptionalCase::DeleteCurrentSnapshot(Box::new(snapshot.clone())),
        ));
        cases.push((
            format!("{variant}-delete-specific-snapshot"),
            OptionalCase::DeleteSpecificSnapshot(Box::new(snapshot)),
        ));
        cases.push((
            format!("{variant}-delete-specific"),
            OptionalCase::DeleteSpecific(Box::new(
                StorageRpcDeleteSpecificObjectCommandBuildRequest {
                    object: object.clone(),
                    version_id: VersionId::Null,
                    expected_stored: marker.expected_current,
                    expected_target: target,
                    expected_version_list: None,
                    bucket_write_reservation: proof.clone(),
                },
            )),
        ));
        if variant == "absent" {
            cases.push((
                "absent-reclaim-load".to_string(),
                OptionalCase::ReclaimLoadAbsent,
            ));
        }
    }
    cases
}

fn examples() -> Vec<(
    String,
    StorageRpcMessageKind,
    Vec<u8>,
    ObjectPayloadReclaimCommand,
)> {
    let bucket = BucketName::try_from("fixture-bucket".to_string()).unwrap();
    let key = ObjectKey::try_from("fixture-key".to_string()).unwrap();
    let generation_id = GenerationId::new(7).unwrap();
    let segment_vid = GenerationId::new(11).unwrap();
    let epoch = ClusterEpoch::new(2).unwrap();
    let standard = ObjectPayloadReclaimCommand::Segments(ObjectSegmentsReclaimRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id,
        created_at: 1_234,
        segments: vec![ObjectSegmentsReclaimSegmentRecord {
            segment_index: 3,
            segment_okh: [0x5a; 16],
            segment_vid,
            data_pg_id: 9,
            placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
            ec: EcShape { k: 2, m: 1 },
        }],
    });
    let multipart = ObjectPayloadReclaimCommand::Multipart(MultipartReclaimRecord {
        bucket: bucket.clone(),
        key: key.clone(),
        generation_id,
        created_at: 1_235,
        parts: vec![MultipartReclaimPartRecord {
            part_number: 4,
            segments: vec![MultipartReclaimPartSegmentRecord {
                part_number: 4,
                segment_index: 5,
                segment_okh: [0xa5; 16],
                segment_vid,
                data_pg_id: 10,
                placement_cluster_epoch: crate::ClusterEpoch::INITIAL,
                ec: EcShape { k: 2, m: 1 },
            }],
        }],
    });
    let mut cases = Vec::new();
    for (name, payload) in [("standard", standard), ("multipart", multipart)] {
        let request = StorageRpcObjectPayloadReclaimCommandBuildRequest {
            object: StorageRpcObjectRequest {
                node_id: NodeId::new(1),
                cluster_epoch: epoch,
                pg_id: PgId::new(3),
                bucket: bucket.clone(),
                key: key.clone(),
            },
            generation_id,
            claim: ObjectPayloadReclaimClaimRecord {
                bucket: bucket.clone(),
                bucket_incarnation_generation: 6,
                key: key.clone(),
                generation_id,
                reclaim_kind: payload.kind(),
                claim_id: "fixture-claim".to_string(),
                owner_token: "fixture-owner".to_string(),
                cluster_epoch: epoch,
                pg_id: 3,
                claimed_at: 1_240,
                lease_deadline: Some(2_240),
                attempt_count: 2,
                last_error: None,
            },
            payload: payload.clone(),
            effect_deadline: None,
        };
        let request_bytes = encode_object_payload_reclaim_command_build_request(&request).unwrap();
        cases.push((
            format!("{name}-build"),
            StorageRpcMessageKind::ObjectPayloadReclaimCommandBuild,
            encode_storage_rpc_frame(
                0x0102_0304_0506_0708,
                StorageRpcMessageKind::ObjectPayloadReclaimCommandBuild,
                &request_bytes,
            )
            .unwrap(),
            payload.clone(),
        ));
        let response = encode_storage_rpc_success_response(
            &encode_object_payload_reclaim_response(&StorageRpcObjectPayloadReclaimResponse {
                reclaim: Some(payload.clone()),
            }),
        );
        cases.push((
            format!("{name}-load"),
            StorageRpcMessageKind::ObjectPayloadReclaimLoad,
            encode_storage_rpc_frame(
                0x0102_0304_0506_0708,
                StorageRpcMessageKind::ObjectPayloadReclaimLoad,
                &response,
            )
            .unwrap(),
            payload,
        ));
    }
    cases
}

#[test]
fn reclaim_rpc_v44_writers_and_readers_match_frozen_bytes() {
    let fixture_sha256 = checksum::sha256::digest(FROZEN.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        fixture_sha256,
        "bbd0df249ad5092df464949086d1496cdb539742d1d1f91b9337aa54db24e547"
    );
    let cases = examples();
    let frozen = FROZEN.trim().lines().collect::<Vec<_>>();
    assert_eq!(cases.len(), frozen.len());
    for ((name, kind, produced, payload), line) in cases.into_iter().zip(frozen) {
        let (frozen_name, hex) = line.split_once(':').unwrap();
        assert_eq!(name, frozen_name);
        let (digits, remainder) = hex.as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty());
        let bytes = digits
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(produced, bytes, "{name}");
        let frame = decode_storage_rpc_frame(&bytes).unwrap();
        assert_eq!(frame.kind, kind);
        assert_eq!(frame.request_id, 0x0102_0304_0506_0708);
        match kind {
            StorageRpcMessageKind::ObjectPayloadReclaimCommandBuild => {
                assert_eq!(
                    decode_object_payload_reclaim_command_build_request(&frame.payload)
                        .unwrap()
                        .payload,
                    payload
                );
            }
            StorageRpcMessageKind::ObjectPayloadReclaimLoad => {
                let response = decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    decode_object_payload_reclaim_response(&response)
                        .unwrap()
                        .reclaim,
                    Some(payload)
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn reclaim_optional_rpc_v44_writers_and_readers_match_frozen_bytes() {
    let cases = optional_examples();
    let fixture_sha256 = checksum::sha256::digest(OPTIONAL_FROZEN.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        fixture_sha256,
        "f9515cdfbd3326acf8cdd7a4c2e79dd06f83ee67c35e1d53d91cdd3efbe98aad"
    );
    let frozen = OPTIONAL_FROZEN.trim().lines().collect::<Vec<_>>();
    assert_eq!(cases.len(), frozen.len());
    for ((name, case), line) in cases.into_iter().zip(frozen) {
        let (frozen_name, hex) = line.split_once(':').unwrap();
        assert_eq!(name, frozen_name);
        let (digits, remainder) = hex.as_bytes().as_chunks::<2>();
        assert!(remainder.is_empty());
        let bytes = digits
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(case.encode_frame(), bytes, "{name}");
        let frame = decode_storage_rpc_frame(&bytes).unwrap();
        assert_eq!(frame.request_id, 0x0102_0304_0506_0708);
        assert_eq!(frame.kind, case.kind());
        case.assert_decodes(&frame);
    }
}
