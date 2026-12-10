// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Wire-only metadata specimens, not grants or payload encryption fixtures.
use super::*;

fn descriptor() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(include_str!(
        "../pg_store/testdata/staging_descriptor_v1_intro_upload_part.hex"
    ))
}

#[test]
fn complete_stream_part_snapshot_framed_admission_and_composites() {
    let kind = StorageRpcMessageKind::StagingStreamPartSnapshot;
    assert_eq!(kind as u16, 193);
    assert_eq!(StorageRpcMessageKind::from_u16(193).unwrap(), kind);
    // Literal V37 frame headers/checksums and success-envelope bytes extend
    // the unchanged V1 body evidence; expected bytes use no production encoder.
    let headers = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c100ef050000e65d3f43875c7e32",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c1007f030000e4728773cd5bae13000079030000",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c1009b0500007ab2200571455bef000095050000",
    ];
    for (index, (literal, response)) in [
        (
            include_str!(
                "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
            ),
            false,
        ),
        (
            include_str!(
                "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_empty.hex"
            ),
            true,
        ),
        (
            include_str!(
                "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_populated.hex"
            ),
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let body = crate::tests::frozen_hex_fixture(literal);
        let mut frozen = crate::tests::frozen_hex_fixture(headers[index]);
        frozen.extend_from_slice(&body);
        let payload = if response {
            encode_storage_rpc_success_response(&body)
        } else {
            body
        };
        let frame = encode_storage_rpc_frame(17, kind, &payload).unwrap();
        assert_eq!(frame, frozen);
        assert_eq!(decode_storage_rpc_frame(&frame).unwrap().payload, payload);
    }
    for extra in [0, 1] {
        let bytes =
            encode_storage_rpc_frame(17, kind, &vec![0; MAX_REQUEST_BYTES + extra]).unwrap();
        let frame = decode_storage_rpc_frame(&bytes).unwrap();
        let result = validate_storage_rpc_request_frame_payload_limit(&frame);
        if extra == 0 {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(StorageRpcFrameError::PayloadTooLarge {len,limit}) if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

fn request(descriptor: &[u8]) -> Request<'_> {
    let source = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ));
    let source = complete_stream_put_snapshot::decode_request(&source).unwrap();
    let mut session = source.session;
    let upload_id = crate::tests::multipart_upload_id("staging-record");
    session.target = StreamUploadTarget::UploadPart {
        upload_id: upload_id.clone(),
        part_number: 3,
    };
    let upload = MultipartUploadRecord {
        upload_id,
        bucket: session.bucket.clone(),
        key: session.key.clone(),
        initiated_at: 900,
        state: UploadState::InProgress,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: OwnerIdentity::from_principal("initiator"),
        owner: OwnerIdentity::from_principal("owner"),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_generation_id: GenerationId::new(7).unwrap(),
        initiated_object_identity: None,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: session.encryption.clone(),
    };
    Request {
        window: window::Request {
            route: source.window.route,
            descriptor,
        },
        prefix: source.prefix,
        session,
        upload,
        part_generation: source.generation,
    }
}

fn snapshot(request: &Request<'_>, populated: bool) -> StreamUploadPartStorageSnapshot {
    let mut snapshot = StreamUploadPartStorageSnapshot {
        auth_snapshot: StreamUploadPartSnapshot {
            session: request.session.clone(),
            upload: request.upload.clone(),
            existing_part_generation: None,
            staging_segments: Vec::new(),
        },
        part_generation_id: request.part_generation,
        existing_part: None,
        displaced_segments: Vec::new(),
    };
    if populated {
        let StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &request.session.target
        else {
            unreachable!()
        };
        snapshot
            .auth_snapshot
            .staging_segments
            .push(StreamUploadSegmentRecord {
                session_id: request.session.session_id.clone(),
                segment_index: 0,
                size: 4,
                segment_crc64: 17,
                payload_crc64: 23,
                segment_okh: [0xa5; 16],
                segment_vid: GenerationId::new(1).unwrap(),
                data_pg_id: 5,
                placement_cluster_epoch: request.window.route.epoch,
                ec_k: 2,
                ec_m: 1,
                shard_integrity: None,
            });
        snapshot.existing_part = Some(MultipartPartRecord {
            upload_id: upload_id.clone(),
            part_number: *part_number,
            generation: 2,
            size: 4,
            payload_crc64: 31,
            etag: b"prior".to_vec(),
            etag_kind: EtagKind::Crc64,
            part_vid: GenerationId::new(2).unwrap(),
            placement_cluster_epoch: request.window.route.epoch,
            ec_k: 2,
            ec_m: 1,
            last_modified: 800,
            checksum: None,
        });
        snapshot.auth_snapshot.existing_part_generation = Some(2);
        snapshot
            .displaced_segments
            .push(MultipartPartSegmentRecord {
                bucket: request.session.bucket.clone(),
                key: request.session.key.clone(),
                upload_id: upload_id.clone(),
                version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
                part_number: *part_number,
                segment_index: 0,
                size: 4,
                segment_crc64: 29,
                segment_okh: [0xb6; 16],
                segment_vid: GenerationId::new(2).unwrap(),
                data_pg_id: 5,
                placement_cluster_epoch: request.window.route.epoch,
                ec_k: 2,
                ec_m: 1,
                shard_integrity: None,
            });
    }
    snapshot
}

fn unchecked_request(request: &Request<'_>) -> Vec<u8> {
    let mut bytes = b"SUSQ\x01\x00".to_vec();
    put_bytes(&mut bytes, &window::encode_request(request.window).unwrap());
    bytes.extend_from_slice(&encode_metadata_command_state_response(
        &StorageRpcMetadataCommandStateResponse {
            state: request.prefix,
        },
    ));
    put_u64(&mut bytes, request.part_generation.get());
    let mut record = Vec::new();
    put_stream_upload_record(&mut record, &request.session);
    put_bytes(&mut bytes, &record);
    record.clear();
    put_multipart_upload_record(&mut record, &request.upload);
    put_bytes(&mut bytes, &record);
    bytes
}

fn unchecked_reply(request: &[u8], snapshot: &StreamUploadPartStorageSnapshot) -> Vec<u8> {
    let mut bytes = b"SUSR\x01\x00".to_vec();
    bytes.extend_from_slice(&complete_stream_allocation::digest(request));
    let mut body = Vec::new();
    put_stream_part_finalize_storage_snapshot(&mut body, snapshot);
    put_bytes(&mut bytes, &body);
    bytes
}

#[test]
fn complete_stream_part_snapshot_frozen_specimens() {
    let descriptor = descriptor();
    let request = request(&descriptor);
    let encoded = encode_request(&request).unwrap();
    let empty = encode_response(encoded.bytes(), &snapshot(&request, false)).unwrap();
    let populated = encode_response(encoded.bytes(), &snapshot(&request, true)).unwrap();
    let frozen_request = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ));
    let frozen_empty = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_empty.hex"
    ));
    let frozen_populated = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_populated.hex"
    ));
    assert_eq!(encoded.bytes(), frozen_request);
    assert_eq!(empty, frozen_empty);
    assert_eq!(populated, frozen_populated);
    assert_eq!(
        encoded.decode_response(&frozen_empty).unwrap(),
        snapshot(&request, false)
    );
    assert_eq!(
        encoded.decode_response(&frozen_populated).unwrap(),
        snapshot(&request, true)
    );
    for populated in [false, true] {
        let value = snapshot(&request, populated);
        assert_eq!(
            encoded
                .decode_response(&encode_response(encoded.bytes(), &value).unwrap())
                .unwrap(),
            value
        );
    }
    assert_eq!(
        encode_request(&decode_request(encoded.bytes()).unwrap())
            .unwrap()
            .bytes(),
        encoded.bytes()
    );
}

#[test]
fn complete_stream_part_snapshot_binds_request_route_prefix_and_records() {
    let descriptor = descriptor();
    let original = encode_request(&request(&descriptor)).unwrap();
    let reply = encode_response(original.bytes(), &snapshot(&request(&descriptor), true)).unwrap();
    let mut crossed_descriptor = descriptor.clone();
    crossed_descriptor[20] ^= 1;
    for case in 0..26 {
        let mut other = request(&descriptor);
        match case {
            0 => other.window.route.node = NodeId::new(3),
            1 => other.window.route.pg = PgId::new(3),
            2 => {
                other.window.route.epoch = ClusterEpoch::new(6).unwrap();
                other.prefix.cluster_epoch = other.window.route.epoch;
            }
            3 => other.window.route.topology[0] ^= 1,
            4 => other.window.route.deadline.portable_wall_valid_until_ms -= 1,
            5 => other.window.descriptor = &crossed_descriptor,
            6 => other.prefix.applied_log_index += 1,
            7 => other.prefix.applied_log_hash = MetadataCommandLogHash::for_test(1),
            8 => other.prefix.state_digest = CanonicalStateDigest::for_test(1),
            9 => other.part_generation = GenerationId::new(99).unwrap(),
            10 => other.session.session_id = crate::tests::stream_session_id("other"),
            11 => other.session.created_at += 1,
            12 => other.session.bucket_incarnation_generation += 1,
            13 => other.session.cleanup_after = None,
            14 => other.session.next_segment_vid = GenerationId::new(99).unwrap(),
            15 => other.upload.initiated_at += 1,
            16 => other.upload.object_generation_id = GenerationId::new(99).unwrap(),
            17 => other.upload.owner = OwnerIdentity::from_principal("other"),
            18 => other.upload.initiator = OwnerIdentity::from_principal("other"),
            19 => other.upload.metadata_blob = SerializedMetadataBlob::new(vec![1]),
            20 => other.upload.system_metadata_blob = SerializedSystemMetadataBlob::new(vec![2]),
            21 => {
                other.upload.bucket = BucketName::try_from("other-bucket").unwrap();
                other.session.bucket = other.upload.bucket.clone();
            }
            22 => {
                other.upload.key = ObjectKey::try_from("other-key").unwrap();
                other.session.key = other.upload.key.clone();
            }
            23 => {
                other.upload.upload_id = crate::tests::multipart_upload_id("other");
                other.session.target = StreamUploadTarget::UploadPart {
                    upload_id: other.upload.upload_id.clone(),
                    part_number: 3,
                };
            }
            24 => {
                other.session.target = StreamUploadTarget::UploadPart {
                    upload_id: other.upload.upload_id.clone(),
                    part_number: 4,
                }
            }
            25 => {
                other.upload.encryption = customer_encryption();
                other.session.encryption = other.upload.encryption.clone();
            }
            _ => unreachable!(),
        }
        let changed = encode_request(&other).unwrap();
        assert_ne!(changed.bytes(), original.bytes(), "{case}");
        assert!(changed.decode_response(&reply).is_err(), "{case}");
        let other_reply = encode_response(changed.bytes(), &snapshot(&other, true)).unwrap();
        assert!(original.decode_response(&other_reply).is_err(), "{case}");
    }
}

#[test]
fn complete_stream_part_snapshot_rejects_crossed_reply_with_valid_request_digest() {
    let descriptor = descriptor();
    let request = request(&descriptor);
    let encoded = encode_request(&request).unwrap();
    for case in 0..37 {
        let mut other = snapshot(&request, true);
        let auth = &mut other.auth_snapshot;
        match case {
            0 => other.part_generation_id = GenerationId::new(99).unwrap(),
            1 => auth.session.session_id = crate::tests::stream_session_id("other"),
            2 => auth.session.bucket = BucketName::try_from("other-bucket").unwrap(),
            3 => auth.session.key = ObjectKey::try_from("other-key").unwrap(),
            4 => auth.session.created_at += 1,
            5 => auth.session.cleanup_after = None,
            6 => auth.session.next_segment_vid = GenerationId::new(99).unwrap(),
            7 => auth.session.bucket_incarnation_generation += 1,
            8 => auth.session.state = StreamUploadState::Completed,
            9 => auth.session.target = StreamUploadTarget::PutObject,
            10 => auth.upload.upload_id = crate::tests::multipart_upload_id("other"),
            11 => auth.upload.bucket = BucketName::try_from("other-bucket").unwrap(),
            12 => auth.upload.key = ObjectKey::try_from("other-key").unwrap(),
            13 => auth.upload.initiated_at += 1,
            14 => auth.upload.state = UploadState::Aborting,
            15 => auth.upload.object_generation_id = GenerationId::new(99).unwrap(),
            16 => auth.upload.owner = OwnerIdentity::from_principal("other"),
            17 => auth.upload.initiator = OwnerIdentity::from_principal("other"),
            18 => auth.upload.metadata_blob = SerializedMetadataBlob::new(vec![1]),
            19 => auth.upload.system_metadata_blob = SerializedSystemMetadataBlob::new(vec![2]),
            20 => auth.upload.public_read = true,
            21 => auth.staging_segments[0].session_id = crate::tests::stream_session_id("other"),
            22 => {
                other.existing_part.as_mut().unwrap().upload_id =
                    crate::tests::multipart_upload_id("other")
            }
            23 => other.existing_part.as_mut().unwrap().part_number += 1,
            24 => auth.existing_part_generation = Some(99),
            25 => {
                other.displaced_segments[0].bucket = BucketName::try_from("other-bucket").unwrap()
            }
            26 => other.displaced_segments[0].key = ObjectKey::try_from("other-key").unwrap(),
            27 => {
                other.existing_part = None;
                auth.existing_part_generation = None;
            }
            28 => auth.upload.tags = Some(SerializedTagSet::default()),
            29 => auth.upload.object_lock.legal_hold = s3_types::StoredLegalHoldStatus::On,
            30 => {
                auth.upload.acl_grants = AclGrants::new(vec![s3_types::AclGrant::new(
                    s3_types::AclGrantee::AllUsers,
                    s3_types::AclPermission::Read,
                )])
            }
            31 => {
                auth.upload.checksum = Some(
                    MultipartChecksumConfig::new(
                        ChecksumAlgorithm::Crc64nvme,
                        Some(ChecksumType::FullObject),
                    )
                    .unwrap(),
                )
            }
            32 => {
                auth.upload.initiated_object_identity = Some(MultipartObjectIdentity::Live {
                    version_id: VersionId::Null,
                    generation_id: GenerationId::new(7).unwrap(),
                })
            }
            33 => auth.session.encryption = customer_encryption(),
            34 => auth.upload.encryption = customer_encryption(),
            35 => {
                other.displaced_segments[0].upload_id = crate::tests::multipart_upload_id("other")
            }
            36 => other.displaced_segments[0].part_number += 1,
            _ => unreachable!(),
        }
        assert!(
            encode_response(encoded.bytes(), &other).is_err(),
            "encoder {case}"
        );
        assert!(
            encoded
                .decode_response(&unchecked_reply(encoded.bytes(), &other))
                .is_err(),
            "decoder {case}"
        );
    }
}

fn customer_encryption() -> ObjectEncryption {
    ObjectEncryption::SseCustomer(crate::SseCustomerObjectState::new(
        1,
        [2; crate::SSE_C_VALIDATOR_SALT_LEN],
        [3; crate::SSE_C_VALIDATOR_HMAC_LEN],
        [4; crate::SSE_C_WRAP_SALT_LEN],
        [5; crate::SSE_C_WRAP_NONCE_LEN],
        [6; crate::SSE_C_WRAPPED_DEK_LEN],
        [7; crate::SSE_C_SEGMENT_NONCE_PREFIX_LEN],
    ))
}

#[test]
fn complete_stream_part_snapshot_optional_metadata_and_provisional_encryption_roundtrip() {
    let descriptor = descriptor();
    for customer in [false, true] {
        let mut request = request(&descriptor);
        if customer {
            request.upload.encryption = customer_encryption();
        }
        request.session.encryption = request.upload.encryption.clone();
        assert_eq!(
            request.upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        request.upload.tags = Some(SerializedTagSet::default());
        request.upload.metadata_blob = SerializedMetadataBlob::new(vec![1]);
        request.upload.system_metadata_blob = SerializedSystemMetadataBlob::new(vec![2]);
        request.upload.acl_grants = AclGrants::new(vec![s3_types::AclGrant::new(
            s3_types::AclGrantee::AllUsers,
            s3_types::AclPermission::Read,
        )]);
        request.upload.object_lock.legal_hold = s3_types::StoredLegalHoldStatus::On;
        request.upload.checksum = Some(
            MultipartChecksumConfig::new(
                ChecksumAlgorithm::Crc64nvme,
                Some(ChecksumType::FullObject),
            )
            .unwrap(),
        );
        request.upload.initiated_object_identity = Some(MultipartObjectIdentity::Live {
            version_id: VersionId::Null,
            generation_id: GenerationId::new(7).unwrap(),
        });
        let encoded = encode_request(&request).unwrap();
        assert_eq!(
            decode_request(encoded.bytes()).unwrap().upload,
            request.upload
        );
        let snapshot = snapshot(&request, true);
        assert_eq!(
            encoded
                .decode_response(&encode_response(encoded.bytes(), &snapshot).unwrap())
                .unwrap(),
            snapshot
        );
    }
}

#[test]
fn complete_stream_part_snapshot_record_and_response_caps_are_inclusive() {
    let descriptor = descriptor();
    let mut request = request(&descriptor);
    let mut record = Vec::new();
    put_multipart_upload_record(&mut record, &request.upload);
    request.upload.metadata_blob =
        SerializedMetadataBlob::new(vec![0; MAX_RECORD_BYTES - record.len()]);
    let encoded = encode_request(&request).unwrap();
    assert_eq!(
        decode_request(encoded.bytes()).unwrap().upload,
        request.upload
    );
    request.upload.metadata_blob =
        SerializedMetadataBlob::new(vec![0; MAX_RECORD_BYTES - record.len() + 1]);
    assert!(
        matches!(encode_request(&request), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_RECORD_BYTES + 1 && limit == MAX_RECORD_BYTES)
    );
    assert!(
        matches!(decode_request(&unchecked_request(&request)), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_RECORD_BYTES + 1 && limit == MAX_RECORD_BYTES)
    );

    // Existing-part ETag is deliberately framing-only, not an S3-valid ETag.
    // The cap includes the response header and six-byte success envelope.
    request.upload.metadata_blob = SerializedMetadataBlob::default();
    let encoded = encode_request(&request).unwrap();
    let mut value = snapshot(&request, true);
    value.existing_part.as_mut().unwrap().etag.clear();
    let base = encode_response(encoded.bytes(), &value).unwrap().len();
    value.existing_part.as_mut().unwrap().etag = vec![0; MAX_RESPONSE_BYTES - base];
    let response = encode_response(encoded.bytes(), &value).unwrap();
    assert_eq!(response.len(), MAX_RESPONSE_BYTES);
    assert_eq!(response.len() + 6, STORAGE_RPC_MAX_PAYLOAD_LEN);
    assert_eq!(encoded.decode_response(&response).unwrap(), value);
    drop(response);
    value.existing_part.as_mut().unwrap().etag.push(0);
    assert!(matches!(
        encode_response(encoded.bytes(), &value),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}

#[test]
fn complete_stream_part_snapshot_rejects_incoherent_request_on_both_boundaries() {
    let descriptor = descriptor();
    for case in 0..13 {
        let mut request = request(&descriptor);
        match case {
            0 => request.session.target = StreamUploadTarget::PutObject,
            1 => request.session.state = StreamUploadState::Completing,
            2 => request.upload.state = UploadState::Aborting,
            3 => request.prefix.applied_log_index = 0,
            4 => request.prefix.cluster_epoch = ClusterEpoch::new(6).unwrap(),
            5 => request.window.route.deadline.portable_wall_valid_until_ms = 0,
            6 => request.session.bucket_incarnation_generation = 0,
            7 => request.upload.upload_id = crate::tests::multipart_upload_id("other"),
            8 => request.upload.bucket = BucketName::try_from("other-bucket").unwrap(),
            9 => request.upload.key = ObjectKey::try_from("other-key").unwrap(),
            10 => {
                request.upload.encryption = ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                    99,
                    [2; crate::SSE_S3_WRAP_NONCE_LEN],
                    [3; crate::SSE_S3_WRAPPED_DEK_LEN],
                    [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                ))
            }
            11 | 12 => {
                let StreamUploadTarget::UploadPart { part_number, .. } =
                    &mut request.session.target
                else {
                    unreachable!()
                };
                *part_number = if case == 11 { 0 } else { 10_001 };
            }
            _ => unreachable!(),
        }
        assert!(encode_request(&request).is_err(), "encode {case}");
        assert!(
            decode_request(&unchecked_request(&request)).is_err(),
            "decode {case}"
        );
    }
}

#[test]
fn complete_stream_part_snapshot_rejects_truncation_trailing_versions_and_oversized_lengths() {
    let descriptor = descriptor();
    let request = request(&descriptor);
    let encoded = encode_request(&request).unwrap();
    let reply = encode_response(encoded.bytes(), &snapshot(&request, true)).unwrap();
    for n in 0..encoded.bytes().len() {
        assert!(
            decode_request(&encoded.bytes()[..n]).is_err(),
            "request {n}"
        );
    }
    for n in 0..reply.len() {
        assert!(encoded.decode_response(&reply[..n]).is_err(), "reply {n}");
    }
    for original in [encoded.bytes(), &reply] {
        for offset in [0, 4, 5] {
            let mut bytes = original.to_vec();
            bytes[offset] ^= 1;
            assert!(decode_request(&bytes).is_err());
            assert!(encoded.decode_response(&bytes).is_err());
        }
        let mut trailing = original.to_vec();
        trailing.push(0);
        assert!(decode_request(&trailing).is_err());
        assert!(encoded.decode_response(&trailing).is_err());
    }
    assert!(complete_stream_put_snapshot::decode_request(encoded.bytes()).is_err());
    assert!(complete_stream_allocation::decode_request(encoded.bytes()).is_err());
    let window_len = u32::from_le_bytes(encoded.bytes()[6..10].try_into().unwrap()) as usize;
    let generation_offset = 10 + window_len + 34;
    let session_offset = generation_offset + 8;
    let session_len = u32::from_le_bytes(
        encoded.bytes()[session_offset..session_offset + 4]
            .try_into()
            .unwrap(),
    ) as usize;
    for offset in [6, session_offset, session_offset + 4 + session_len] {
        let mut bytes = encoded.bytes().to_vec();
        bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            decode_request(&bytes),
            Err(StorageRpcPayloadError::PayloadTooLarge { .. })
        ));
    }
    let mut bytes = encoded.bytes().to_vec();
    bytes[generation_offset..generation_offset + 8].fill(0);
    assert!(decode_request(&bytes).is_err());
    let mut bytes = reply;
    bytes[38..42].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        encoded.decode_response(&bytes),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    assert!(matches!(
        decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    assert!(matches!(
        encoded.decode_response(&vec![0; MAX_RESPONSE_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}
