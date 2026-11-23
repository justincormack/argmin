// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Wire-only specimens. Synthetic wrapped material does not establish payload
//! custody, a durable snapshot, or receiver-owned command preparation.
use super::*;

#[test]
fn complete_stream_put_prepare_framed_admission() {
    let kind = StorageRpcMessageKind::StagingStreamPutPrepare;
    assert_eq!(kind as u16, 190);
    assert_eq!(StorageRpcMessageKind::from_u16(190).unwrap(), kind);
    let source = snapshot_request();
    let request = encode_request(&request(&source)).unwrap();
    let reply = encode_response(request.bytes(), prepared(b"opaque context")).unwrap();
    // Complete RPC V37/kind 190 specimens: independent literal headers and
    // checksums plus the preceding slice's unchanged version-vector bodies.
    let headers = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000be000a0400007ccfe7f7eaf0789b",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000be00560000008186144b8bad490b",
    ];
    let bodies = [
        crate::tests::frozen_hex_fixture(include_str!("testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex")),
        {
            let mut envelope = vec![0, 0, 80, 0, 0, 0];
            envelope.extend_from_slice(&crate::tests::frozen_hex_fixture(include_str!("testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply.hex")));
            envelope
        },
    ];
    for (i, bytes) in [
        request.bytes().to_vec(),
        encode_storage_rpc_success_response(&reply),
    ]
    .into_iter()
    .enumerate()
    {
        let frame = encode_storage_rpc_frame(17, kind, &bytes).unwrap();
        let mut frozen = crate::tests::frozen_hex_fixture(headers[i]);
        frozen.extend_from_slice(&bodies[i]);
        assert_eq!(frame, frozen);
        assert_eq!(decode_storage_rpc_frame(&frame).unwrap().payload, bytes);
    }
    for extra in [0, 1] {
        let frame =
            encode_storage_rpc_frame(17, kind, &vec![0; MAX_REQUEST_BYTES + extra]).unwrap();
        let frame = decode_storage_rpc_frame(&frame).unwrap();
        let result = validate_storage_rpc_request_frame_payload_limit(&frame);
        if extra == 0 {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(StorageRpcFrameError::PayloadTooLarge { len, limit }) if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

fn snapshot_request() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ))
}

fn request(bytes: &[u8]) -> Request<'_> {
    let original = snapshot::decode_request(bytes).unwrap();
    let subject = crate::ObjectEncryptionSubject::standard_object(
        original.session.bucket_incarnation_generation,
        &original.session.bucket,
        &original.session.key,
        original.generation,
        &original.session.encryption,
    );
    Request {
        snapshot_request: bytes,
        snapshot_sha256: [0xab; 32],
        commit: StreamPutCommitInput {
            versioning: BucketVersioningState::Disabled,
            version_id: VersionId::Null,
            owner: OwnerIdentity::from_principal("owner"),
            acl_grants: AclGrants::default(),
            public_read: false,
            etag_crc64: 24,
            tags: None,
            metadata_blob: SerializedMetadataBlob::default(),
            system_metadata_blob: SerializedSystemMetadataBlob::default(),
            object_lock: ObjectLockState::default(),
            encryption: original
                .session
                .encryption
                .bind_committed_object_ciphertexts(
                    &subject,
                    [0x61; 12],
                    [0x63; 48],
                    [0; 12],
                    Vec::new(),
                )
                .unwrap(),
        },
    }
}

fn prepared(command: &[u8]) -> command::BorrowedRequest<'_> {
    let bytes = snapshot_request();
    let original = snapshot::decode_request(&bytes).unwrap();
    command::BorrowedRequest {
        node_id: original.window.route.node,
        epoch: original.window.route.epoch,
        pg_id: original.window.route.pg,
        checksum: 0x12345678,
        command,
    }
}

fn unchecked_request(request: &Request<'_>) -> Vec<u8> {
    let mut bytes = b"SPTQ\x01\x00".to_vec();
    put_bytes(&mut bytes, request.snapshot_request);
    bytes.extend_from_slice(&request.snapshot_sha256);
    let mut commit = Vec::new();
    put_stream_put_commit_input(&mut commit, &request.commit);
    put_bytes(&mut bytes, &commit);
    bytes
}

#[test]
fn complete_stream_put_prepare_frozen_composite_and_borrowed_response() {
    let bytes = snapshot_request();
    let encoded = encode_request(&request(&bytes)).unwrap();
    let reply = encode_response(encoded.bytes(), prepared(b"opaque context")).unwrap();
    assert_eq!(
        encoded.bytes(),
        crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ))
    );
    assert_eq!(
        reply,
        crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply.hex"
    ))
    );
    assert_eq!(
        encode_request(&decode_request(encoded.bytes()).unwrap())
            .unwrap()
            .bytes(),
        encoded.bytes()
    );
    let decoded = encoded.decode_response(&reply).unwrap();
    assert_eq!(decoded.command, b"opaque context");
    assert_eq!(decoded.command.as_ptr(), reply[66..].as_ptr());
}

#[test]
fn complete_stream_put_prepare_binds_every_input_and_reply_route() {
    let bytes = snapshot_request();
    let original = encode_request(&request(&bytes)).unwrap();
    let reply = encode_response(original.bytes(), prepared(b"opaque context")).unwrap();
    let mut nested = snapshot::decode_request(&bytes).unwrap();
    nested.window.route.deadline.portable_wall_valid_until_ms -= 1;
    let crossed = snapshot::encode_request(&nested).unwrap();
    for field in 0..17 {
        let mut changed = request(&bytes);
        let mut changed_source = snapshot::decode_request(&bytes).unwrap();
        match field {
            13 => changed_source.session.bucket = crate::tests::bucket_name("crossed-bucket"),
            14 => changed_source.session.key = crate::tests::object_key("crossed-key"),
            15 => {
                changed_source.generation =
                    GenerationId::new(changed_source.generation.get() + 1).unwrap()
            }
            16 => changed_source.session.bucket_incarnation_generation += 1,
            _ => {}
        }
        let changed_source = snapshot::encode_request(&changed_source).unwrap();
        match field {
            0 => changed.snapshot_request = crossed.bytes(),
            1 => changed.snapshot_sha256[0] ^= 1,
            2 => changed.commit.public_read = true,
            3 => changed.commit.owner = OwnerIdentity::from_principal("another-owner"),
            4 => changed.commit.etag_crc64 ^= 1,
            5 => changed.commit.metadata_blob = SerializedMetadataBlob::new(vec![1]),
            6 => changed.commit.system_metadata_blob = SerializedSystemMetadataBlob::new(vec![2]),
            7 => changed.commit.tags = Some(SerializedTagSet::default()),
            8 => changed.commit.object_lock.legal_hold = s3_types::StoredLegalHoldStatus::On,
            9 => changed.commit.versioning = BucketVersioningState::Suspended,
            10 => {
                changed.commit.versioning = BucketVersioningState::Enabled;
                changed.commit.version_id = VersionId::from_u64(7);
            }
            11 => {
                changed.commit.acl_grants = AclGrants::new(vec![s3_types::AclGrant::new(
                    s3_types::AclGrantee::AllUsers,
                    s3_types::AclPermission::Read,
                )])
            }
            12 => {
                let source = snapshot::decode_request(&bytes).unwrap();
                let subject = crate::ObjectEncryptionSubject::standard_object(
                    source.session.bucket_incarnation_generation,
                    &source.session.bucket,
                    &source.session.key,
                    source.generation,
                    &source.session.encryption,
                );
                changed.commit.encryption = source
                    .session
                    .encryption
                    .bind_committed_object_ciphertexts(
                        &subject,
                        [0x62; 12],
                        [0x64; 48],
                        [0; 12],
                        Vec::new(),
                    )
                    .unwrap();
            }
            13..=16 => changed.snapshot_request = changed_source.bytes(),
            _ => unreachable!(),
        }
        let changed = encode_request(&changed).unwrap();
        assert_ne!(changed.bytes(), original.bytes(), "field {field}");
        assert!(changed.decode_response(&reply).is_err(), "field {field}");
        assert!(original
            .decode_response(
                &encode_response(changed.bytes(), prepared(b"opaque context")).unwrap()
            )
            .is_err());
    }
    for field in 0..3 {
        let mut changed = prepared(b"opaque context");
        match field {
            0 => changed.node_id = NodeId::new(changed.node_id.as_u32() + 1),
            1 => changed.pg_id = PgId::new(changed.pg_id.get() + 1),
            2 => changed.epoch = ClusterEpoch::new(changed.epoch.get() + 1).unwrap(),
            _ => unreachable!(),
        }
        assert!(encode_response(original.bytes(), changed).is_err());
        let mut crossed = reply.clone();
        crossed[[38, 50, 42][field]] ^= 1;
        assert!(original.decode_response(&crossed).is_err());
    }
}

#[test]
fn complete_stream_put_prepare_rejects_crossed_encryption_lineage_and_version_selection() {
    let bytes = snapshot_request();
    for field in 0..6 {
        let mut changed = request(&bytes);
        let mut source = snapshot::decode_request(&bytes).unwrap();
        if field < 3 {
            let ObjectEncryption::SseS3(state) = &source.session.encryption else {
                panic!("SSE-S3 specimen")
            };
            let mut instance = *state.encryption_instance_id();
            let mut key_id = state.wrapping_key_id();
            let mut nonce_prefix = *state.segment_nonce_prefix();
            match field {
                0 => instance[0] ^= 1,
                1 => key_id += 1,
                2 => nonce_prefix[0] ^= 1,
                _ => unreachable!(),
            }
            source.session.encryption =
                ObjectEncryption::SseS3(crate::SseS3ObjectState::new_with_encryption_instance_id(
                    instance,
                    key_id,
                    *state.wrap_nonce(),
                    *state.wrapped_dek(),
                    nonce_prefix,
                ));
            let subject = crate::ObjectEncryptionSubject::standard_object(
                source.session.bucket_incarnation_generation,
                &source.session.bucket,
                &source.session.key,
                source.generation,
                &source.session.encryption,
            );
            changed.commit.encryption = source
                .session
                .encryption
                .bind_committed_object_ciphertexts(
                    &subject,
                    [0x61; 12],
                    [0x63; 48],
                    [0; 12],
                    Vec::new(),
                )
                .unwrap();
        } else if field == 3 {
            changed.commit.encryption = source.session.encryption;
        } else if field == 4 {
            changed.commit.versioning = BucketVersioningState::Enabled;
        } else {
            changed.commit.version_id = VersionId::from_u64(1);
        }
        assert!(encode_request(&changed).is_err(), "encode field {field}");
        assert!(
            decode_request(&unchecked_request(&changed)).is_err(),
            "decode field {field}"
        );
    }
    // A committed session cannot be relabelled as the provisional source.
    let mut source = snapshot::decode_request(&bytes).unwrap();
    source.session.encryption = request(&bytes).commit.encryption;
    let source = snapshot::encode_request(&source).unwrap();
    let mut changed = request(&bytes);
    changed.snapshot_request = source.bytes();
    assert!(encode_request(&changed).is_err());
    assert!(decode_request(&unchecked_request(&changed)).is_err());
}

#[test]
fn complete_stream_put_prepare_rejects_malformed_framing_and_bounds_inputs() {
    let bytes = snapshot_request();
    let mut value = request(&bytes);
    let encoded = encode_request(&value).unwrap();
    let reply = encode_response(encoded.bytes(), prepared(b"opaque context")).unwrap();
    for end in 0..encoded.bytes().len() {
        assert!(
            decode_request(&encoded.bytes()[..end]).is_err(),
            "request {end}"
        );
    }
    for end in 0..reply.len() {
        assert!(
            encoded.decode_response(&reply[..end]).is_err(),
            "reply {end}"
        );
    }
    for offset in [0, 4] {
        let mut altered = encoded.bytes().to_vec();
        altered[offset] ^= 1;
        assert!(decode_request(&altered).is_err());
        let mut altered = reply.clone();
        altered[offset] ^= 1;
        assert!(encoded.decode_response(&altered).is_err());
    }
    let mut trailing = encoded.bytes().to_vec();
    trailing.push(0);
    assert!(decode_request(&trailing).is_err());
    let mut trailing = reply;
    trailing.push(0);
    assert!(encoded.decode_response(&trailing).is_err());
    for offset in [6, 10 + bytes.len() + 32] {
        let mut altered = encoded.bytes().to_vec();
        altered[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            decode_request(&altered),
            Err(StorageRpcPayloadError::PayloadTooLarge { .. })
        ));
    }
    assert!(matches!(
        decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    assert!(matches!(
        encoded.decode_response(&vec![0; MAX_RESPONSE_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    let mut commit = Vec::new();
    put_stream_put_commit_input(&mut commit, &value.commit);
    let remaining = MAX_INPUT_BYTES - commit.len();
    value.commit.metadata_blob = SerializedMetadataBlob::new(vec![1; remaining]);
    let maximum = encode_request(&value).unwrap();
    assert!(maximum.bytes().len() > crate::metadata_command::MAX_METADATA_COMMAND_BYTES);
    decode_request(maximum.bytes()).unwrap();
    value.commit.metadata_blob = SerializedMetadataBlob::new(vec![1; remaining + 1]);
    assert!(
        matches!(encode_request(&value), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_INPUT_BYTES + 1 && limit == MAX_INPUT_BYTES)
    );
    assert!(matches!(
        decode_request(&unchecked_request(&value)),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    let command = vec![0; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
    let reply = encode_response(encoded.bytes(), prepared(&command)).unwrap();
    assert_eq!(reply.len(), MAX_RESPONSE_BYTES);
    assert_eq!(
        encoded.decode_response(&reply).unwrap().command.len(),
        command.len()
    );
    assert!(encode_storage_rpc_success_response(&reply).len() <= STORAGE_RPC_MAX_PAYLOAD_LEN);
}

#[test]
fn complete_stream_put_prepare_snapshot_digest_uses_exact_canonical_nested_body() {
    let bytes = snapshot_request();
    let response = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply.hex"
    ));
    let source = snapshot::decode_request(&bytes).unwrap();
    let snapshot = snapshot::encode_request(&source)
        .unwrap()
        .decode_response(&response)
        .unwrap();
    assert_eq!(
        encode_stream_put_finalize_storage_snapshot(&snapshot).unwrap(),
        response[42..]
    );
    assert_eq!(
        snapshot_digest(&snapshot).unwrap().as_slice(),
        crate::tests::frozen_hex_fixture(
            "af663453b3a66c21fe5a5b617afc34462d7fe079a48a33775b8a2000b36cf7a2"
        )
    );
    let mut changed = snapshot.clone();
    changed.existing_etag = Some("changed".to_owned());
    assert_ne!(
        snapshot_digest(&changed).unwrap(),
        snapshot_digest(&snapshot).unwrap()
    );
}

#[test]
fn complete_stream_put_prepare_customer_encryption_and_crossed_mode() {
    let bytes = snapshot_request();
    let mut source = snapshot::decode_request(&bytes).unwrap();
    source.session.encryption = ObjectEncryption::SseCustomer(crate::SseCustomerObjectState::new(
        1, [2; 16], [3; 32], [4; 16], [5; 12], [6; 48], [7; 6],
    ));
    let customer = snapshot::encode_request(&source).unwrap();
    let mut value = request(customer.bytes());
    let encoded = encode_request(&value).unwrap();
    assert_eq!(
        encode_request(&decode_request(encoded.bytes()).unwrap())
            .unwrap()
            .bytes(),
        encoded.bytes(),
    );
    value.commit.encryption = request(&bytes).commit.encryption;
    assert!(encode_request(&value).is_err());
    assert!(decode_request(&unchecked_request(&value)).is_err());
}
