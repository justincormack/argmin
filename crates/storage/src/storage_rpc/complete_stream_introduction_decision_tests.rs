// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Format-only evidence. Opaque command bodies and synthetic encryption here
//! authorize neither application nor payload IO.
use super::*;

fn inputs(case: usize, customer: bool) -> (Request, Snapshot) {
    let original = prepare::tests::request(case, customer);
    let snapshot = match original.precondition {
        StorageRpcCreateStreamUploadPrecondition::PutObject { expected_current } => {
            Snapshot::PutObject(expected_current)
        }
        StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } => {
            Snapshot::UploadPart(expected_upload)
        }
        StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {} => {
            panic!("no unchecked decision")
        }
    };
    (
        Request {
            route: original.route,
            logical: original.logical,
            cleanup_after: original.cleanup_after,
            proof: original.proof,
        },
        snapshot,
    )
}

fn nested(request: &EncodedRequest, snapshot: &Snapshot) -> Vec<u8> {
    let preparation = request.preparation(snapshot).unwrap();
    prepare::encode_response(
        &preparation,
        super::super::complete_applied::BorrowedRequest {
            node_id: request.logical.route.node,
            epoch: request.logical.route.epoch,
            pg_id: request.logical.route.pg,
            checksum: 0x12345678,
            command: b"opaque complete context",
        },
        StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 8_000,
        },
    )
    .unwrap()
}

// Deliberately bypass the encoder to test a malicious peer's coherent outer
// envelope. Production never accepts these bytes as a prepared owner.
fn unchecked_response(request: &EncodedRequest, snapshot: &[u8], inner: &[u8]) -> Vec<u8> {
    let mut bytes = b"SICR\x01\x00".to_vec();
    bytes.extend_from_slice(&request.digest);
    put_bytes(&mut bytes, snapshot);
    put_bytes(&mut bytes, inner);
    bytes
}
fn snapshot_bytes(snapshot: &Snapshot) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_create_stream_upload_precondition(&mut bytes, &snapshot.precondition());
    bytes
}

#[test]
fn complete_stream_introduction_decision_frozen_composites() {
    let fixture = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_introduction_decision_v1_preparation_v1_state_v10_sse_s3_v5_sse_c_v7.hex"
    ));
    let mut frozen = StorageRpcDecoder::new(&fixture);
    let mut corpus = Vec::new();
    for customer in [false, true] {
        for case in 1..=4 {
            for cleanup in [false, true] {
                let (mut request, snapshot) = inputs(case, customer);
                request.cleanup_after = cleanup.then_some(30_000);
                let encoded = encode_request(&request).unwrap();
                let decoded = decode_request(encoded.bytes()).unwrap();
                assert_eq!(decoded.route, request.route);
                assert_eq!(decoded.logical, request.logical);
                assert_eq!(decoded.proof, request.proof);
                assert_eq!(decoded.cleanup_after, request.cleanup_after);
                assert_eq!(encode_request(&decoded).unwrap().bytes(), encoded.bytes());
                let inner = nested(&encoded, &snapshot);
                let bytes = encode_response(&encoded, &snapshot, &inner).unwrap();
                let fixed_request = read_bounded(&mut frozen, MAX_REQUEST_BYTES).unwrap();
                let fixed_response = read_bounded(&mut frozen, MAX_RESPONSE_BYTES).unwrap();
                assert_eq!(encoded.bytes(), fixed_request);
                assert_eq!(bytes, fixed_response);
                let fixed = encode_request(&decode_request(fixed_request).unwrap()).unwrap();
                let fixed_reply = fixed.decode_response(fixed_response).unwrap();
                assert_eq!(fixed_reply.snapshot, snapshot);
                assert_eq!(fixed_reply.preparation_response, inner);
                let decoded = encoded.decode_response(&bytes).unwrap();
                assert_eq!(decoded.snapshot, snapshot);
                assert_eq!(
                    decoded.preparation.bytes(),
                    encoded.preparation(&snapshot).unwrap().bytes()
                );
                assert_eq!(decoded.preparation_response, inner);
                assert_eq!(decoded.prepared.command.command, b"opaque complete context");
                assert_eq!(decoded.prepared.cutoff.portable_wall_valid_until_ms, 8_000);
                assert!(std::ptr::eq(
                    decoded.prepared.command.command.as_ptr(),
                    bytes[bytes.len() - b"opaque complete context".len()..].as_ptr()
                ));
                put_bytes(&mut corpus, encoded.bytes());
                put_bytes(&mut corpus, &bytes);
            }
        }
    }
    frozen.finish().unwrap();
    assert_eq!(corpus, fixture);
}

#[test]
fn complete_stream_introduction_decision_rejects_truncation_versions_and_trailing_bytes() {
    for case in 1..=4 {
        let (request, snapshot) = inputs(case, false);
        let encoded = encode_request(&request).unwrap();
        let reply = encode_response(&encoded, &snapshot, &nested(&encoded, &snapshot)).unwrap();
        for end in 0..encoded.bytes().len() {
            assert!(
                decode_request(&encoded.bytes()[..end]).is_err(),
                "request {case}/{end}"
            );
        }
        for end in 0..reply.len() {
            assert!(
                encoded.decode_response(&reply[..end]).is_err(),
                "response {case}/{end}"
            );
        }
        for version in [0u16, 2, u16::MAX] {
            let mut changed = encoded.bytes().to_vec();
            changed[4..6].copy_from_slice(&version.to_le_bytes());
            assert!(decode_request(&changed).is_err());
            let mut changed = reply.clone();
            changed[4..6].copy_from_slice(&version.to_le_bytes());
            assert!(encoded.decode_response(&changed).is_err());
        }
        let mut changed = encoded.bytes().to_vec();
        changed.push(0);
        assert!(decode_request(&changed).is_err());
        let mut changed = reply.clone();
        changed.push(0);
        assert!(encoded.decode_response(&changed).is_err());
        let inner = nested(&encoded, &snapshot);
        for tag in [0, 3, 255] {
            assert!(encoded
                .decode_response(&unchecked_response(&encoded, &[tag], &inner))
                .is_err());
        }
    }
}

#[test]
fn complete_stream_introduction_decision_binds_every_request_field() {
    for case in [1, 4] {
        let (request, snapshot) = inputs(case, false);
        let encoded = encode_request(&request).unwrap();
        let reply = encode_response(&encoded, &snapshot, &nested(&encoded, &snapshot)).unwrap();
        for field in 0..14 {
            let mut other = request.clone();
            match field {
                0 => other.route.node = NodeId::new(8),
                1 => other.route.pg = PgId::new(8),
                2 => {
                    other.route.epoch = ClusterEpoch::new(9).unwrap();
                    other.proof.cluster_epoch = other.route.epoch;
                }
                3 => other.route.topology[0] ^= 1,
                4 => other.route.deadline.portable_wall_valid_until_ms += 1,
                5 => {
                    other.logical.session_id =
                        SessionId::try_from("abcdefabcdefabcdefabcdefabcdefab").unwrap()
                }
                6 => {
                    other.logical.key = crate::tests::object_key("other");
                    other.proof.target_context = Some("other".into());
                }
                7 => {
                    other.logical.bucket = crate::tests::bucket_name("other");
                    other.proof.bucket = other.logical.bucket.clone();
                }
                8 => other.cleanup_after = None,
                9 => other.proof.owner_token = "other-owner".into(),
                10 => other.proof.reservation_id = "other-reservation".into(),
                11 => other.logical.encryption = inputs(case, true).0.logical.encryption,
                12 => {
                    other.proof.bucket_incarnation_generation = 2;
                    other.proof.bucket_execution_generation = 3;
                }
                13 => match &mut other.logical.target {
                    StreamUploadTarget::UploadPart { part_number, .. } => *part_number += 1,
                    StreamUploadTarget::PutObject => {
                        other.logical.target = inputs(4, false).0.logical.target;
                        other.proof.operation_kind = crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.into();
                    }
                },
                _ => unreachable!(),
            }
            let other = encode_request(&other).unwrap();
            assert!(other.decode_response(&reply).is_err(), "{case}/{field}");
        }
    }
}

#[test]
fn complete_stream_introduction_decision_binds_snapshot_and_nested_preparation() {
    for case in 1..=4 {
        let (request, snapshot) = inputs(case, false);
        let encoded = encode_request(&request).unwrap();
        let inner = nested(&encoded, &snapshot);
        let mut crossed = snapshot.clone();
        match &mut crossed {
            Snapshot::PutObject(None) => crossed = inputs(2, false).1,
            Snapshot::PutObject(Some(StoredObject::Live(object))) => object.last_modified += 1,
            Snapshot::PutObject(Some(StoredObject::DeleteMarker(marker))) => {
                marker.last_modified += 1
            }
            Snapshot::UploadPart(upload) => upload.initiated_at += 1,
        }
        // Still-valid same-subject facts must not match the old parked reply.
        encoded.preparation(&crossed).unwrap();
        assert!(encode_response(&encoded, &crossed, &inner).is_err());
        assert!(encoded
            .decode_response(&unchecked_response(
                &encoded,
                &snapshot_bytes(&crossed),
                &inner
            ))
            .is_err());
        let updated = nested(&encoded, &crossed);
        encoded
            .decode_response(&encode_response(&encoded, &crossed, &updated).unwrap())
            .unwrap();
        for other_case in 1..=4 {
            let other = inputs(other_case, true).1;
            if other == snapshot {
                continue;
            }
            if let Ok(preparation) = encoded.preparation(&other) {
                assert_ne!(
                    preparation.digest(),
                    encoded.preparation(&snapshot).unwrap().digest()
                );
            }
            assert!(
                encoded
                    .decode_response(&unchecked_response(
                        &encoded,
                        &snapshot_bytes(&other),
                        &inner
                    ))
                    .is_err(),
                "{case}/{other_case}"
            );
        }
        for field in [0, 4, 6, 38, inner.len() - 1] {
            let mut bad = inner.clone();
            bad[field] ^= 1;
            assert!(
                encoded
                    .decode_response(&unchecked_response(
                        &encoded,
                        &snapshot_bytes(&snapshot),
                        &bad
                    ))
                    .is_err(),
                "{case}/{field}"
            );
        }
        for cutoff in [0u64, 10_001] {
            let mut bad = inner.clone();
            bad[70..78].copy_from_slice(&cutoff.to_le_bytes());
            assert!(encoded
                .decode_response(&unchecked_response(
                    &encoded,
                    &snapshot_bytes(&snapshot),
                    &bad
                ))
                .is_err());
        }
    }
}

#[test]
fn complete_stream_introduction_decision_bounds_nested_lengths_before_decode() {
    let kind = StorageRpcMessageKind::StagingStreamIntroductionDecision;
    assert_eq!(kind as u16, 199);
    let mut frame = StorageRpcFrame {
        request_id: 17,
        kind,
        payload: vec![0; MAX_REQUEST_BYTES],
    };
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    frame.payload.push(0);
    assert!(
        matches!(validate_storage_rpc_request_frame_payload_limit(&frame), Err(StorageRpcFrameError::PayloadTooLarge { len, limit }) if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
    );
    let (request, snapshot) = inputs(4, false);
    let encoded = encode_request(&request).unwrap();
    let mut request_header = encoded.bytes()[..6 + route::REQUEST_BYTES].to_vec();
    put_u32(&mut request_header, (MAX_LOGICAL_BYTES + 1) as u32);
    assert!(
        matches!(decode_request(&request_header), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_LOGICAL_BYTES + 1 && limit == MAX_LOGICAL_BYTES)
    );
    let mut response_header = b"SICR\x01\x00".to_vec();
    response_header.extend_from_slice(&encoded.digest);
    put_u32(&mut response_header, (MAX_SNAPSHOT_BYTES + 1) as u32);
    assert!(
        matches!(encoded.decode_response(&response_header), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_SNAPSHOT_BYTES + 1 && limit == MAX_SNAPSHOT_BYTES)
    );
    let mut response_header = b"SICR\x01\x00".to_vec();
    response_header.extend_from_slice(&encoded.digest);
    put_bytes(&mut response_header, &snapshot_bytes(&snapshot));
    put_u32(
        &mut response_header,
        (prepare::MAX_RESPONSE_BYTES + 1) as u32,
    );
    assert!(
        matches!(encoded.decode_response(&response_header), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == prepare::MAX_RESPONSE_BYTES + 1 && limit == prepare::MAX_RESPONSE_BYTES)
    );
    assert!(matches!(
        decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    assert!(matches!(
        encoded.decode_response(&vec![0; MAX_RESPONSE_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}

#[test]
fn complete_stream_introduction_decision_rejects_invalid_target_and_proof_before_encoding() {
    for case in [1, 4] {
        for field in 0..9 {
            let (mut request, _) = inputs(case, false);
            match field {
                0 => request.proof.operation_kind = "put-object-direct-commit".into(),
                1 => request.proof.owner_token = "x".repeat(257),
                2 => request.proof.reservation_id.clear(),
                3 => request.proof.bucket = crate::tests::bucket_name("other"),
                4 => request.proof.target_context = Some("other".into()),
                5 => request.proof.bucket_incarnation_generation = 0,
                6 => request.proof.lease_deadline = request.proof.created_at,
                7 => request.route.deadline.portable_wall_valid_until_ms = 0,
                8 => request.cleanup_after = Some(u64::MAX),
                _ => unreachable!(),
            }
            assert!(encode_request(&request).is_err(), "{case}/{field}");
        }
    }
    for part_number in [0, 10_001, u32::MAX] {
        let (mut request, _) = inputs(4, false);
        let StreamUploadTarget::UploadPart {
            part_number: number,
            ..
        } = &mut request.logical.target
        else {
            unreachable!()
        };
        *number = part_number;
        assert!(encode_request(&request).is_err());
    }
}
