// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate framing only. Synthetic encryption metadata is never used for IO.
use super::*;

pub(in crate::storage_rpc) fn request(case: usize, customer: bool) -> Request {
    let bucket = crate::tests::bucket_name("stream-format");
    let key = crate::tests::object_key("object");
    let encryption = if customer {
        ObjectEncryption::SseCustomer(crate::SseCustomerObjectState::new(
            1,
            [2; crate::SSE_C_VALIDATOR_SALT_LEN],
            [3; crate::SSE_C_VALIDATOR_HMAC_LEN],
            [4; crate::SSE_C_WRAP_SALT_LEN],
            [5; crate::SSE_C_WRAP_NONCE_LEN],
            [6; crate::SSE_C_WRAPPED_DEK_LEN],
            [7; crate::SSE_C_SEGMENT_NONCE_PREFIX_LEN],
        ))
    } else {
        crate::tests::metadata_only_test_encryption()
    };
    let owner = OwnerIdentity::from_principal("format-owner");
    let upload = MultipartUploadRecord {
        upload_id: UploadId::try_from("ab".repeat(UPLOAD_ID_LEN / 2)).unwrap(),
        bucket: bucket.clone(),
        key: key.clone(),
        initiated_at: 29,
        state: UploadState::InProgress,
        tags: None,
        metadata_blob: SerializedMetadataBlob::default(),
        system_metadata_blob: SerializedSystemMetadataBlob::default(),
        initiator: owner.clone(),
        owner: owner.clone(),
        acl_grants: AclGrants::default(),
        public_read: false,
        object_generation_id: GenerationId::new(31).unwrap(),
        initiated_object_identity: None,
        object_lock: ObjectLockState::default(),
        checksum: None,
        encryption: encryption.clone(),
    };
    let target = if case == 4 {
        StreamUploadTarget::UploadPart {
            upload_id: upload.upload_id.clone(),
            part_number: 17,
        }
    } else {
        StreamUploadTarget::PutObject
    };
    let precondition = match case {
        0 => StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {},
        1 => StorageRpcCreateStreamUploadPrecondition::PutObject {
            expected_current: None,
        },
        2 => StorageRpcCreateStreamUploadPrecondition::PutObject {
            expected_current: Some(StoredObject::Live(LiveObjectRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner: owner.clone(),
                acl_grants: AclGrants::default(),
                public_read: false,
                generation_id: GenerationId::new(37).unwrap(),
                size: 41,
                etag: ObjectEtag::single_part(43),
                last_modified: 47,
                became_noncurrent_at: None,
                storage_class: StorageClass::Standard,
                ec: EcShape { k: 2, m: 1 },
                layout: ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: ObjectLockState::default(),
                encryption: crate::tests::committed_metadata_only_test_encryption(
                    1,
                    &bucket,
                    &key,
                    GenerationId::new(37).unwrap(),
                ),
            })),
        },
        3 => StorageRpcCreateStreamUploadPrecondition::PutObject {
            expected_current: Some(StoredObject::DeleteMarker(DeleteMarkerRecord {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: VersionId::Null,
                owner,
                last_modified: 53,
            })),
        },
        4 => StorageRpcCreateStreamUploadPrecondition::UploadPart {
            expected_upload: upload,
        },
        _ => unreachable!(),
    };
    let epoch = ClusterEpoch::new(5).unwrap();
    Request {
        route: route::Request {
            node: NodeId::new(4),
            epoch,
            pg: PgId::new(3),
            topology: [0xa5; 32],
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 10_000,
            },
        },
        logical: CreateStreamUploadReq {
            session_id: SessionId::try_from("0123456789abcdef0123456789abcdef").unwrap(),
            bucket: bucket.clone(),
            key: key.clone(),
            target,
            encryption,
        },
        cleanup_after: if case == 0 { None } else { Some(30_000) },
        precondition,
        proof: BucketWriteReservationProof {
            bucket,
            reservation_id: "reservation".into(),
            owner_token: "owner".into(),
            cluster_epoch: epoch,
            bucket_execution_generation: 2,
            bucket_incarnation_generation: 1,
            operation_kind: if case == 4 {
                crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            } else {
                crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            }
            .into(),
            created_at: 1_000,
            lease_deadline: 20_000,
            target_context: Some(key.to_string()),
        },
    }
}
fn prepared(bytes: &[u8]) -> command::BorrowedRequest<'_> {
    command::BorrowedRequest {
        node_id: NodeId::new(4),
        epoch: ClusterEpoch::new(5).unwrap(),
        pg_id: PgId::new(3),
        checksum: 0x12345678,
        command: bytes,
    }
}
fn cutoff() -> StorageRpcOperationDeadline {
    StorageRpcOperationDeadline {
        portable_wall_valid_until_ms: 8_000,
    }
}

#[test]
fn complete_stream_introduction_frozen_request_response_matrix() {
    let mut corpus = Vec::new();
    for customer in [false, true] {
        for case in 0..5 {
            let request = request(case, customer);
            let encoded = encode_request(&request).unwrap();
            let decoded = decode_request(encoded.bytes()).unwrap();
            assert_eq!(decoded.logical, request.logical);
            assert_eq!(decoded.precondition, request.precondition);
            assert_eq!(decoded.cleanup_after, request.cleanup_after);
            assert_eq!(decoded.proof, request.proof);
            assert_eq!(decoded.route, request.route);
            assert_eq!(encode_request(&decoded).unwrap().bytes(), encoded.bytes());
            // Borrowed opaque command bytes, deliberately not a decoded grant.
            let reply = encode_response(&encoded, prepared(b"opaque context"), cutoff()).unwrap();
            let response = encoded.decode_response(&reply).unwrap();
            assert_eq!(response.command.command, b"opaque context");
            assert_eq!(
                response.command.command.as_ptr(),
                reply[RESPONSE_HEADER_BYTES + 28..].as_ptr()
            );
            assert_eq!(response.cutoff, cutoff());
            put_bytes(&mut corpus, encoded.bytes());
            put_bytes(&mut corpus, &reply);
        }
    }
    assert_eq!(
        corpus,
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/stream_introduction_v1_state_v10_sse_s3_v5_sse_c_v7.hex"
        ))
    );
}

#[test]
fn complete_stream_introduction_rejects_crossed_subjects_and_proof_fields() {
    for case in [1, 4] {
        for field in 0..15 {
            let mut changed = request(case, false);
            match field {
                0 => changed.proof.bucket = crate::tests::bucket_name("other"),
                1 => changed.proof.target_context = Some("other".into()),
                2 => changed.proof.operation_kind = "put-object-direct-commit".into(),
                3 => changed.proof.cluster_epoch = ClusterEpoch::new(6).unwrap(),
                4 => changed.proof.reservation_id.clear(),
                5 => changed.proof.owner_token = "x".repeat(257),
                6 => changed.proof.reservation_id = "x".repeat(257),
                7 => changed.proof.bucket_incarnation_generation = 0,
                8 => changed.proof.bucket_execution_generation = 0,
                9 => changed.proof.lease_deadline = changed.proof.created_at,
                10 => changed.proof.owner_token = "\0owner".into(),
                11 => changed.route.deadline.portable_wall_valid_until_ms = 0,
                12 => changed.cleanup_after = Some(u64::MAX),
                13 => {
                    changed.precondition =
                        request(if case == 4 { 1 } else { 4 }, false).precondition
                }
                14 => changed.proof.reservation_id = "\0bad".into(),
                _ => unreachable!(),
            }
            assert!(encode_request(&changed).is_err(), "{case}/{field}");
        }
        let mut maximal = request(case, false);
        maximal.proof.owner_token = "x".repeat(256);
        maximal.proof.reservation_id = "y".repeat(256);
        decode_request(encode_request(&maximal).unwrap().bytes()).unwrap();
    }
    for field in 0..6 {
        let mut changed = request(4, false);
        let StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } =
            &mut changed.precondition
        else {
            unreachable!()
        };
        match field {
            0 => expected_upload.bucket = crate::tests::bucket_name("other"),
            1 => expected_upload.key = crate::tests::object_key("other"),
            2 => {
                expected_upload.upload_id =
                    UploadId::try_from("cd".repeat(UPLOAD_ID_LEN / 2)).unwrap()
            }
            3 => expected_upload.state = UploadState::Aborting,
            4 => expected_upload.encryption = request(4, true).logical.encryption,
            5 => {
                let StreamUploadTarget::UploadPart { part_number, .. } =
                    &mut changed.logical.target
                else {
                    unreachable!()
                };
                *part_number = 0;
            }
            _ => unreachable!(),
        }
        assert!(encode_request(&changed).is_err(), "part field {field}");
    }
    for case in [2, 3] {
        let mut changed = request(case, false);
        changed.logical.key = crate::tests::object_key("other");
        changed.proof.target_context = Some("other".into());
        assert!(encode_request(&changed).is_err(), "crossed existing object");
    }
}

#[test]
fn complete_stream_introduction_reply_binds_request_and_complete_bytes() {
    let original = request(1, false);
    let encoded = encode_request(&original).unwrap();
    let reply = encode_response(&encoded, prepared(b"opaque context"), cutoff()).unwrap();
    for field in 0..16 {
        let mut changed = original.clone();
        match field {
            0 => changed.route.node = NodeId::new(1),
            1 => changed.route.pg = PgId::new(2),
            2 => changed.route.topology[0] ^= 1,
            3 => changed.route.deadline.portable_wall_valid_until_ms += 1,
            4 => {
                changed.logical.bucket = crate::tests::bucket_name("other");
                changed.proof.bucket = changed.logical.bucket.clone();
            }
            5 => {
                changed.logical.key = crate::tests::object_key("other");
                changed.proof.target_context = Some(changed.logical.key.to_string());
            }
            6 => {
                changed.logical.session_id =
                    SessionId::try_from("1123456789abcdef0123456789abcdef").unwrap()
            }
            7 => changed.proof.reservation_id.push('x'),
            8 => changed.proof.owner_token.push('x'),
            9 => changed.proof.created_at += 1,
            10 => changed.proof.lease_deadline += 1,
            11 => changed.proof.bucket_execution_generation += 1,
            12 => changed.proof.bucket_incarnation_generation += 1,
            13 => changed.cleanup_after = Some(30_001),
            14 => changed.logical.encryption = request(1, true).logical.encryption,
            15 => {
                changed.precondition =
                    StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {}
            }
            _ => unreachable!(),
        }
        assert!(
            encode_request(&changed)
                .unwrap()
                .decode_response(&reply)
                .is_err(),
            "{field}"
        );
    }
    for field in [0, 4, 6, 38, RESPONSE_HEADER_BYTES, reply.len() - 1] {
        let mut crossed = reply.clone();
        crossed[field] ^= 1;
        assert!(encoded.decode_response(&crossed).is_err(), "reply {field}");
    }
    for value in [0, 10_001] {
        assert!(encode_response(
            &encoded,
            prepared(b"opaque context"),
            StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: value
            }
        )
        .is_err());
        let mut crossed = reply.clone();
        crossed[70..78].copy_from_slice(&value.to_le_bytes());
        assert!(encoded.decode_response(&crossed).is_err());
    }
}

#[test]
fn complete_stream_introduction_decoding_is_bounded_and_rejects_noncanonical_framing() {
    let mut frame = crate::storage_rpc::StorageRpcFrame {
        request_id: 17,
        kind: crate::storage_rpc::StorageRpcMessageKind::StagingStreamIntroductionPrepare,
        payload: vec![0; MAX_REQUEST_BYTES],
    };
    crate::storage_rpc::validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    frame.payload.push(0);
    assert!(
        matches!(crate::storage_rpc::validate_storage_rpc_request_frame_payload_limit(&frame),
        Err(crate::storage_rpc::StorageRpcFrameError::PayloadTooLarge { len, limit })
        if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
    );
    let encoded = encode_request(&request(4, false)).unwrap();
    for end in 0..encoded.bytes().len() {
        assert!(
            decode_request(&encoded.bytes()[..end]).is_err(),
            "prefix {end}"
        );
    }
    let mut trailing = encoded.bytes().to_vec();
    trailing.push(0);
    assert!(decode_request(&trailing).is_err());
    let mut unknown = encoded.bytes().to_vec();
    unknown[4] = 2;
    assert!(decode_request(&unknown).is_err());
    let mut too_large = encoded.bytes().to_vec();
    let offset = 6 + route::REQUEST_BYTES;
    too_large[offset..offset + 4]
        .copy_from_slice(&u32::try_from(MAX_LOGICAL_BYTES + 1).unwrap().to_le_bytes());
    assert!(matches!(
        decode_request(&too_large),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_LOGICAL_BYTES,
            ..
        })
    ));
    let mut proof = encoded.bytes().to_vec();
    let token = proof.windows(5).rposition(|b| b == b"owner").unwrap();
    proof[token - 4..token].copy_from_slice(&257u32.to_le_bytes());
    proof.splice(token..token + 5, vec![b'x'; 257]);
    assert!(decode_request(&proof).is_err());
    assert!(matches!(
        decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_REQUEST_BYTES,
            ..
        })
    ));
    let reply = encode_response(&encoded, prepared(b"opaque context"), cutoff()).unwrap();
    for end in 0..reply.len() {
        assert!(encoded.decode_response(&reply[..end]).is_err());
    }
    let mut trailing = reply;
    trailing.push(0);
    assert!(encoded.decode_response(&trailing).is_err());
    let body = vec![0xa5; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
    let capped = encode_response(&encoded, prepared(&body), cutoff()).unwrap();
    assert_eq!(capped.len(), MAX_RESPONSE_BYTES);
    assert_eq!(
        encoded.decode_response(&capped).unwrap().command.command,
        body
    );
    let mut oversized = capped;
    oversized.push(0);
    assert!(matches!(
        encoded.decode_response(&oversized),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_RESPONSE_BYTES,
            ..
        })
    ));
}
