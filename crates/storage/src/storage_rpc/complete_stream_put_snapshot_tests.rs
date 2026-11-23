// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Framing evidence only; no durable window, session or physical custody is minted.
use super::*;

fn allocation_frame() -> StorageRpcFrame {
    decode_storage_rpc_frame(&crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ))).unwrap()
}

#[test]
fn complete_stream_put_snapshot_framed_admission() {
    let kind = StorageRpcMessageKind::StagingStreamPutSnapshot;
    assert_eq!(kind as u16, 189);
    assert_eq!(StorageRpcMessageKind::from_u16(189).unwrap(), kind);
    let source = allocation_frame();
    let request = encode_request(&request(&source.payload)).unwrap();
    let reply = encode_response(
        request.bytes(),
        snapshot(&decode_request(request.bytes()).unwrap()),
    )
    .unwrap();
    // Literal RPC V37 headers/checksums plus the independently frozen V1
    // bodies are the complete version-vector specimens. Do not regenerate old
    // evidence when a nested grammar advances.
    let headers = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bd00ed020000063fddd04d4ae491",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bd001101000092f6f6e74288637d",
    ];
    let bodies = [
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
        )),
        {
            let mut envelope = vec![0, 0, 11, 1, 0, 0];
            envelope.extend_from_slice(&crate::tests::frozen_hex_fixture(include_str!(
                "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply.hex"
            )));
            envelope
        },
    ];
    for (i, payload) in [
        request.bytes().to_vec(),
        encode_storage_rpc_success_response(&reply),
    ]
    .into_iter()
    .enumerate()
    {
        let frame = encode_storage_rpc_frame(17, kind, &payload).unwrap();
        let mut frozen = crate::tests::frozen_hex_fixture(headers[i]);
        frozen.extend_from_slice(&bodies[i]);
        assert_eq!(frame, frozen);
        assert_eq!(decode_storage_rpc_frame(&frame).unwrap().payload, payload);
    }
    for extra in [0, 1] {
        let bytes =
            encode_storage_rpc_frame(17, kind, &vec![0; MAX_REQUEST_BYTES + extra]).unwrap();
        let frame = decode_storage_rpc_frame(&bytes).unwrap();
        let admitted = validate_storage_rpc_request_frame_payload_limit(&frame);
        if extra == 0 {
            admitted.unwrap();
        } else {
            assert!(
                matches!(admitted, Err(StorageRpcFrameError::PayloadTooLarge { len, limit })
                if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

fn request(bytes: &[u8]) -> Request<'_> {
    let allocation = complete_stream_allocation::decode_request(bytes).unwrap();
    let Some(crate::ExpectedStreamAppendState::PutObject {
        session,
        generation_id,
    }) = allocation.preparation.expected_append_state
    else {
        panic!("frozen PUT specimen")
    };
    Request {
        window: allocation.window,
        prefix: allocation.prefix,
        session,
        generation: generation_id,
    }
}

fn snapshot(request: &Request<'_>) -> StreamPutFinalizeStorageSnapshot {
    StreamPutFinalizeStorageSnapshot {
        session: request.session.clone(),
        generation_id: request.generation,
        existing_etag: None,
        stale_payload_source: None,
        stale_payload: None,
        staging_segments: Vec::new(),
    }
}

fn segment() -> StreamUploadSegmentRecord {
    let source = allocation_frame();
    let response = decode_storage_rpc_frame(&crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_response.hex"
    ))).unwrap();
    let response = decode_storage_rpc_response_payload(&response.payload)
        .unwrap()
        .unwrap();
    complete_stream_allocation::decode_response(
        &response,
        complete_stream_allocation::digest(&source.payload),
    )
    .unwrap()
}

fn unchecked_response(request: &[u8], snapshot: &StreamPutFinalizeStorageSnapshot) -> Vec<u8> {
    let mut body = Vec::new();
    put_stream_put_finalize_storage_snapshot(&mut body, snapshot);
    let mut reply = b"SPSR\x01\x00".to_vec();
    reply.extend_from_slice(&complete_stream_allocation::digest(request));
    put_bytes(&mut reply, &body);
    reply
}

fn unchecked_request(request: &Request<'_>) -> Vec<u8> {
    let mut bytes = b"SPSQ\x01\x00".to_vec();
    put_bytes(&mut bytes, &window::encode_request(request.window).unwrap());
    bytes.extend_from_slice(&encode_metadata_command_state_response(
        &StorageRpcMetadataCommandStateResponse {
            state: request.prefix,
        },
    ));
    put_u64(&mut bytes, request.generation.get());
    let mut session = Vec::new();
    put_stream_upload_record(&mut session, &request.session);
    put_bytes(&mut bytes, &session);
    bytes
}

#[test]
fn complete_stream_put_snapshot_frozen_request_response() {
    let source = allocation_frame();
    let request = request(&source.payload);
    let expected = snapshot(&request);
    let encoded = encode_request(&request).unwrap();
    let reply = encode_response(encoded.bytes(), expected.clone()).unwrap();
    let frozen_request = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ));
    let frozen_reply = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_reply.hex"
    ));
    assert_eq!(encoded.bytes(), frozen_request);
    assert_eq!(reply, frozen_reply);
    assert_eq!(encoded.decode_response(&frozen_reply).unwrap(), expected);
    assert_eq!(
        encode_request(&decode_request(&frozen_request).unwrap())
            .unwrap()
            .bytes(),
        encoded.bytes()
    );
}

#[test]
fn complete_stream_put_snapshot_binds_every_request_field() {
    let source = allocation_frame();
    let original = encode_request(&request(&source.payload)).unwrap();
    let reply = encode_response(original.bytes(), snapshot(&request(&source.payload))).unwrap();
    let mut descriptor = request(&source.payload).window.descriptor.to_vec();
    descriptor[20] ^= 1;
    for case in 0..18 {
        let mut other = request(&source.payload);
        match case {
            0 => other.window.route.node = NodeId::new(3),
            1 => other.window.route.pg = PgId::new(3),
            2 => {
                other.window.route.epoch = ClusterEpoch::new(6).unwrap();
                other.prefix.cluster_epoch = other.window.route.epoch;
            }
            3 => other.window.route.topology[0] ^= 1,
            4 => other.window.route.deadline.portable_wall_valid_until_ms -= 1,
            5 => other.window.descriptor = &descriptor,
            6 => other.prefix.applied_log_index += 1,
            7 => other.prefix.applied_log_hash = MetadataCommandLogHash::for_test(1),
            8 => other.prefix.state_digest = CanonicalStateDigest::for_test(1),
            9 => other.generation = GenerationId::new(other.generation.get() + 1).unwrap(),
            10 => other.session.session_id = crate::tests::stream_session_id("other"),
            11 => other.session.bucket = BucketName::try_from("other-bucket").unwrap(),
            12 => other.session.key = ObjectKey::try_from("other-key").unwrap(),
            13 => other.session.created_at += 1,
            14 => other.session.bucket_incarnation_generation += 1,
            15 => other.session.cleanup_after = other.session.cleanup_after.map(|v| v + 1),
            16 => other.session.next_segment_vid = GenerationId::new(2).unwrap(),
            17 => {
                other.session.encryption = ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                    2,
                    [2; crate::SSE_S3_WRAP_NONCE_LEN],
                    [3; crate::SSE_S3_WRAPPED_DEK_LEN],
                    [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                ))
            }
            _ => unreachable!(),
        }
        let altered = encode_request(&other).unwrap();
        assert_ne!(
            altered.bytes(),
            original.bytes(),
            "case {case} must change a field"
        );
        assert!(altered.decode_response(&reply).is_err(), "case {case}");
        let other_reply = encode_response(altered.bytes(), snapshot(&other)).unwrap();
        assert!(
            original.decode_response(&other_reply).is_err(),
            "case {case}"
        );
    }
}

#[test]
fn complete_stream_put_snapshot_rejects_crossed_reply_despite_matching_request_digest() {
    let source = allocation_frame();
    let request = request(&source.payload);
    let encoded = encode_request(&request).unwrap();
    for case in 0..11 {
        let mut other = snapshot(&request);
        match case {
            0 => other.generation_id = GenerationId::new(other.generation_id.get() + 1).unwrap(),
            1 => other.session.session_id = crate::tests::stream_session_id("other"),
            2 => other.session.key = ObjectKey::try_from("other-key").unwrap(),
            3 => other.session.bucket = BucketName::try_from("other-bucket").unwrap(),
            4 => other.session.next_segment_vid = GenerationId::new(2).unwrap(),
            5 => other.session.cleanup_after = None,
            6 => other.session.created_at += 1,
            7 => other.session.bucket_incarnation_generation += 1,
            8 => {
                other.session.encryption = ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                    2,
                    [2; crate::SSE_S3_WRAP_NONCE_LEN],
                    [3; crate::SSE_S3_WRAPPED_DEK_LEN],
                    [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                ))
            }
            9 => other.session.state = StreamUploadState::Completed,
            10 => {
                let mut crossed = segment();
                crossed.session_id = crate::tests::stream_session_id("other");
                other.staging_segments.push(crossed);
            }
            _ => unreachable!(),
        }
        assert!(
            encode_response(encoded.bytes(), other.clone()).is_err(),
            "encode {case}"
        );
        // Bypass the validating encoder to simulate an authenticated bad peer.
        let reply = unchecked_response(encoded.bytes(), &other);
        assert!(encoded.decode_response(&reply).is_err(), "decode {case}");
    }
}

#[test]
fn complete_stream_put_snapshot_segment_branches_and_response_limit() {
    let source = allocation_frame();
    let request = request(&source.payload);
    let encoded = encode_request(&request).unwrap();
    let mut populated = snapshot(&request);
    populated.staging_segments.push(segment());
    let reply = encode_response(encoded.bytes(), populated.clone()).unwrap();
    assert_eq!(encoded.decode_response(&reply).unwrap(), populated);

    // Framing-only large string, not a claim that S3 permits this ETag. Keep
    // the ordinary snapshot budget, including the success envelope, unchanged.
    let mut largest = snapshot(&request);
    largest.existing_etag = Some(String::new());
    let base = encode_response(encoded.bytes(), largest.clone())
        .unwrap()
        .len();
    largest.existing_etag = Some("a".repeat(MAX_RESPONSE_BYTES - base));
    let mut reply = encode_response(encoded.bytes(), largest.clone()).unwrap();
    assert_eq!(reply.len(), MAX_RESPONSE_BYTES);
    assert_eq!(
        encode_storage_rpc_success_response(&reply).len(),
        STORAGE_RPC_MAX_PAYLOAD_LEN
    );
    assert_eq!(encoded.decode_response(&reply).unwrap(), largest);
    reply.push(0);
    assert!(matches!(
        encoded.decode_response(&reply),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    largest.existing_etag.as_mut().unwrap().push('a');
    assert!(matches!(
        encode_response(encoded.bytes(), largest),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    assert!(matches!(
        decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}

#[test]
fn complete_stream_put_snapshot_rejects_wrong_target_prefix_and_framing() {
    let source = allocation_frame();
    for case in 0..6 {
        let mut request = request(&source.payload);
        match case {
            0 => {
                request.session.target = StreamUploadTarget::UploadPart {
                    upload_id: crate::tests::multipart_upload_id("other"),
                    part_number: 1,
                }
            }
            1 => request.session.state = StreamUploadState::Completing,
            2 => request.prefix.applied_log_index = 0,
            3 => request.prefix.cluster_epoch = ClusterEpoch::new(6).unwrap(),
            4 => request.window.route.deadline.portable_wall_valid_until_ms = 0,
            5 => request.session.bucket_incarnation_generation = 0,
            _ => unreachable!(),
        }
        assert!(encode_request(&request).is_err(), "case {case}");
        assert!(
            decode_request(&unchecked_request(&request)).is_err(),
            "decode {case}"
        );
    }
    let request = request(&source.payload);
    let encoded = encode_request(&request).unwrap();
    let reply = encode_response(encoded.bytes(), snapshot(&request)).unwrap();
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
    assert!(decode_request(&source.payload).is_err());
    assert!(complete_stream_allocation::decode_request(encoded.bytes()).is_err());
    let mut oversized = encoded.bytes().to_vec();
    oversized[6..10].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_request(&oversized),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    let window_len = u32::from_le_bytes(encoded.bytes()[6..10].try_into().unwrap()) as usize;
    let generation_offset = 10 + window_len + 34;
    let mut zero_generation = encoded.bytes().to_vec();
    zero_generation[generation_offset..generation_offset + 8].fill(0);
    assert!(decode_request(&zero_generation).is_err());
    let mut oversized_session = encoded.bytes().to_vec();
    oversized_session[generation_offset + 8..generation_offset + 12]
        .copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_request(&oversized_session),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    let mut oversized = reply.clone();
    oversized[38..42].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        encoded.decode_response(&oversized),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}
