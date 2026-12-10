// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Wire-only metadata evidence, not durable proof custody or command admission.
use super::*;

#[test]
fn complete_stream_part_prepare_framed_admission_and_composites() {
    let kind = StorageRpcMessageKind::StagingStreamPartPrepare;
    assert_eq!(kind as u16, 194);
    assert_eq!(StorageRpcMessageKind::from_u16(194).unwrap(), kind);
    let source = source();
    for checksum in [false, true] {
        let mut value = request(&source);
        if !checksum {
            value.checksum = None;
        }
        let encoded = encode_request(&value).unwrap();
        let reply = encode_response(encoded.bytes(), prepared(b"opaque context")).unwrap();
        for (response, body) in [
            (false, encoded.bytes().to_vec()),
            (true, encode_storage_rpc_success_response(&reply)),
        ] {
            let frame = encode_storage_rpc_frame(17, kind, &body).unwrap();
            assert_eq!(decode_storage_rpc_frame(&frame).unwrap().payload, body);
            // Literal outer-v37 headers include length and CRC64. Append the
            // separately frozen V1 bodies, never a newly encoded expectation.
            let header = match (checksum, response) {
                (false, false) => "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c200b306000007ad6828446a8c72",
                (false, true) => "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c20056000000ea77bf1c5d10a7d6",
                (true, false) => "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c200bf060000092531689eb4c21c",
                (true, true) => "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c20056000000e5b853dcf616d916",
            };
            let mut frozen = crate::tests::frozen_hex_fixture(header);
            let (request_fixture, reply_fixture) = fixtures(checksum);
            let fixture = if response {
                frozen.extend_from_slice(&[0, 0, 80, 0, 0, 0]);
                reply_fixture
            } else {
                request_fixture
            };
            frozen.extend(crate::tests::frozen_hex_fixture(fixture));
            assert_eq!(frame, frozen);
            assert_eq!(decode_storage_rpc_frame(&frozen).unwrap().payload, body);
        }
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
                matches!(result, Err(StorageRpcFrameError::PayloadTooLarge { len, limit })
                if len == MAX_REQUEST_BYTES+1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

fn source() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ))
}

fn fixtures(checksum: bool) -> (&'static str, &'static str) {
    if checksum {
        (
            include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request_checksum.hex"),
            include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply_checksum.hex"),
        )
    } else {
        (
            include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request_no_checksum.hex"),
            include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply_no_checksum.hex"),
        )
    }
}
fn request(bytes: &[u8]) -> Request<'_> {
    let source = snapshot::decode_request(bytes).unwrap();
    Request {
        snapshot_request: bytes,
        snapshot_sha256: [0xab; 32],
        total_size: 4,
        payload_crc64: 24,
        checksum: Some(ChecksumBytes::new([0x31; 8]).unwrap()),
        proof: BucketWriteReservationProof {
            bucket: source.session.bucket,
            reservation_id: "terminal-proof".into(),
            owner_token: "terminal-owner".into(),
            cluster_epoch: source.window.route.epoch,
            bucket_execution_generation: source.session.bucket_incarnation_generation,
            bucket_incarnation_generation: source.session.bucket_incarnation_generation,
            operation_kind:
                crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND
                    .into(),
            created_at: 100,
            lease_deadline: 10000,
            target_context: Some(source.session.key.to_string()),
        },
    }
}
fn prepared(command: &[u8]) -> command::BorrowedRequest<'_> {
    let bytes = source();
    let source = snapshot::decode_request(&bytes).unwrap();
    command::BorrowedRequest {
        node_id: source.window.route.node,
        epoch: source.window.route.epoch,
        pg_id: source.window.route.pg,
        checksum: 0x12345678,
        command,
    }
}
fn unchecked(request: &Request<'_>) -> Vec<u8> {
    let mut bytes = b"SUTQ\x01\x00".to_vec();
    put_bytes(&mut bytes, request.snapshot_request);
    bytes.extend_from_slice(&request.snapshot_sha256);
    put_u64(&mut bytes, request.total_size);
    put_u64(&mut bytes, request.payload_crc64);
    put_optional_bytes(
        &mut bytes,
        request.checksum.as_ref().map(ChecksumBytes::as_slice),
    );
    put_bucket_write_reservation_proof(&mut bytes, &request.proof);
    bytes
}

#[test]
fn complete_stream_part_prepare_frozen_composites_and_borrowed_reply() {
    let bytes = source();
    for checksum in [false, true] {
        let mut input = request(&bytes);
        if !checksum {
            input.checksum = None;
        }
        let encoded = encode_request(&input).unwrap();
        assert_eq!(encoded.bytes(), unchecked(&input));
        let reply = encode_response(encoded.bytes(), prepared(b"opaque context")).unwrap();
        assert_eq!(
            encode_request(&decode_request(encoded.bytes()).unwrap())
                .unwrap()
                .bytes(),
            encoded.bytes()
        );
        let decoded = encoded.decode_response(&reply).unwrap();
        assert_eq!(decoded.command, b"opaque context");
        assert_eq!(decoded.command.as_ptr(), reply[66..].as_ptr());
        let (request_fixture, reply_fixture) = fixtures(checksum);
        assert_eq!(
            encoded.bytes(),
            crate::tests::frozen_hex_fixture(request_fixture)
        );
        assert_eq!(reply, crate::tests::frozen_hex_fixture(reply_fixture));
    }
}

#[test]
fn complete_stream_part_prepare_binds_every_request_field_and_reply_route() {
    let bytes = source();
    let original = encode_request(&request(&bytes)).unwrap();
    let reply = encode_response(original.bytes(), prepared(b"opaque context")).unwrap();
    let mut nested = snapshot::decode_request(&bytes).unwrap();
    nested.window.route.deadline.portable_wall_valid_until_ms -= 1;
    let changed_source = snapshot::encode_request(&nested).unwrap();
    for field in 0..11 {
        let mut changed = request(&bytes);
        match field {
            0 => changed.snapshot_request = changed_source.bytes(),
            1 => changed.snapshot_sha256[0] ^= 1,
            2 => changed.total_size += 1,
            3 => changed.payload_crc64 ^= 1,
            4 => changed.checksum = None,
            5 => changed.checksum = Some(ChecksumBytes::new([0x32; 8]).unwrap()),
            6 => changed.proof.reservation_id.push('2'),
            7 => changed.proof.owner_token.push('2'),
            8 => changed.proof.created_at += 1,
            9 => changed.proof.lease_deadline += 1,
            10 => changed.proof.bucket_execution_generation += 1,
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
fn complete_stream_part_prepare_rejects_invalid_finalization_proof_on_encode_and_decode() {
    let bytes = source();
    for field in 0..18 {
        let mut changed = request(&bytes);
        match field {
            0 => changed.proof.bucket = crate::tests::bucket_name("foreign"),
            1 => changed.proof.target_context = Some("foreign".into()),
            2 => changed.proof.target_context = None,
            3 => {
                changed.proof.cluster_epoch =
                    ClusterEpoch::new(changed.proof.cluster_epoch.get() + 1).unwrap()
            }
            4 => {
                changed.proof.operation_kind =
                    crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
                        .into()
            }
            5 => {
                changed.proof.bucket_incarnation_generation += 1;
                changed.proof.bucket_execution_generation += 1;
            }
            6 => changed.proof.bucket_execution_generation = 0,
            7 => changed.proof.bucket_execution_generation = u64::MAX,
            8 => changed.proof.reservation_id.clear(),
            9 => changed.proof.owner_token.clear(),
            10 => changed.proof.reservation_id = "x".repeat(257),
            11 => changed.proof.owner_token = "x".repeat(257),
            12 => changed.proof.reservation_id = "\0hidden".into(),
            13 => changed.proof.owner_token = "\0hidden".into(),
            14 => changed.proof.lease_deadline = changed.proof.created_at,
            15 => changed.proof.lease_deadline = changed.proof.created_at - 1,
            16 => changed.proof.lease_deadline = u64::MAX,
            17 => changed.total_size = u64::MAX,
            _ => unreachable!(),
        }
        assert!(encode_request(&changed).is_err(), "encode {field}");
        assert!(
            decode_request(&unchecked(&changed)).is_err(),
            "decode {field}"
        );
    }
    let mut valid = request(&bytes);
    valid.proof.reservation_id = "x".repeat(256);
    valid.proof.owner_token = "y".repeat(256);
    valid.proof.bucket_execution_generation = i64::MAX as u64;
    valid.proof.lease_deadline = i64::MAX as u64;
    valid.total_size = i64::MAX as u64;
    let encoded = encode_request(&valid).unwrap();
    assert_eq!(decode_request(encoded.bytes()).unwrap().proof, valid.proof);
}

#[test]
fn complete_stream_part_prepare_rejects_malformed_framing_and_bounds() {
    let bytes = source();
    let encoded = encode_request(&request(&bytes)).unwrap();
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
        let mut changed = encoded.bytes().to_vec();
        changed[offset] ^= 1;
        assert!(decode_request(&changed).is_err());
        let mut changed = reply.clone();
        changed[offset] ^= 1;
        assert!(encoded.decode_response(&changed).is_err());
    }
    let mut changed = encoded.bytes().to_vec();
    changed.push(0);
    assert!(decode_request(&changed).is_err());
    let mut changed = reply;
    changed.push(0);
    assert!(encoded.decode_response(&changed).is_err());
    let mut changed = encoded.bytes().to_vec();
    changed[6..10].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_request(&changed),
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
    // Optional checksum tag, empty checksum and overlength checksum.
    let offset = 10 + bytes.len() + 32 + 16;
    for (tag, len) in [
        (2, 8),
        (1, 0),
        (1, ChecksumBytes::MAX_LEN + 1),
        (1, usize::MAX),
    ] {
        let mut changed = encoded.bytes().to_vec();
        changed[offset] = tag;
        changed[offset + 1..offset + 5].copy_from_slice(&(len as u32).to_le_bytes());
        assert!(decode_request(&changed).is_err());
    }
    let mut value = request(&bytes);
    value.checksum = Some(ChecksumBytes::new([7; ChecksumBytes::MAX_LEN]).unwrap());
    decode_request(encode_request(&value).unwrap().bytes()).unwrap();
    let command = vec![0; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
    let reply = encode_response(encoded.bytes(), prepared(&command)).unwrap();
    assert_eq!(reply.len(), MAX_RESPONSE_BYTES);
    assert_eq!(
        encoded.decode_response(&reply).unwrap().command.len(),
        command.len()
    );
    assert!(encode_storage_rpc_success_response(&reply).len() <= STORAGE_RPC_MAX_PAYLOAD_LEN);
    assert!(encode_response(encoded.bytes(), prepared(&vec![0; command.len() + 1])).is_err());
}

#[test]
fn complete_stream_part_prepare_snapshot_digest_pins_empty_and_populated_bodies() {
    let bytes = source();
    let encoded = snapshot::encode_request(&snapshot::decode_request(&bytes).unwrap()).unwrap();
    for (name, fixture) in [
        (
            "empty",
            include_str!(
                "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_empty.hex"
            ),
        ),
        (
            "populated",
            include_str!(
                "testdata/stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_populated.hex"
            ),
        ),
    ] {
        let reply = crate::tests::frozen_hex_fixture(fixture);
        let captured = encoded.decode_response(&reply).unwrap();
        let mut body = Vec::new();
        put_stream_part_finalize_storage_snapshot(&mut body, &captured);
        assert_eq!(body, reply[42..]);
        let expected = match name {
            "empty" => "415f0135fa576013957d46d7036956d38797733545492a6877018938bdb79721",
            "populated" => "b235bd269cfe73f2a05f37e572f3cb9cf112ed15a002fab65cce585c53048ad2",
            _ => unreachable!(),
        };
        assert_eq!(
            snapshot_digest(&captured).unwrap().as_slice(),
            crate::tests::frozen_hex_fixture(expected)
        );
        let mut changed = captured.clone();
        changed.auth_snapshot.upload.owner = OwnerIdentity::from_principal("foreign");
        assert_ne!(
            snapshot_digest(&changed).unwrap(),
            snapshot_digest(&captured).unwrap()
        );
    }
}

#[test]
fn complete_stream_part_prepare_supports_provisional_customer_and_managed_encryption() {
    let bytes = source();
    let mut original = snapshot::decode_request(&bytes).unwrap();
    for encryption in [
        original.session.encryption.clone(),
        ObjectEncryption::SseCustomer(crate::SseCustomerObjectState::new(
            1, [2; 16], [3; 32], [4; 16], [5; 12], [6; 48], [7; 6],
        )),
    ] {
        original.session.encryption = encryption.clone();
        original.upload.encryption = encryption;
        let source = snapshot::encode_request(&original).unwrap();
        let value = request(source.bytes());
        let encoded = encode_request(&value).unwrap();
        assert_eq!(
            encode_request(&decode_request(encoded.bytes()).unwrap())
                .unwrap()
                .bytes(),
            encoded.bytes()
        );
    }
}
