// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Wire-only evidence: opaque command bytes and synthetic encryption are not
//! an installable command, durable snapshot or receiver-minted preparation.
use super::*;

fn prepared() -> Vec<u8> {
    crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ))
}

fn request(preparation: &[u8], body: &[u8]) -> Vec<u8> {
    encode_request(Request {
        preparation,
        command: command::BorrowedRequest {
            node_id: NodeId::new(4),
            epoch: ClusterEpoch::new(5).unwrap(),
            pg_id: PgId::new(4),
            checksum: 0x12345678,
            command: body,
        },
    })
    .unwrap()
}

#[test]
fn complete_stream_put_install_frozen_composite_borrows_exact_inputs() {
    let preparation = prepared();
    let bytes = request(&preparation, b"opaque context");
    // SPIQ1 + the immutable SPTQ1/SPSQ1/descriptor1/state10/SSE-S3-5
    // specimen + literal complete-command framing. Never rebuild the nested
    // evidence using the current writer when one of its versions advances.
    let mut frozen = crate::tests::frozen_hex_fixture("5350495101000a040000");
    frozen.extend_from_slice(&preparation);
    frozen.extend_from_slice(&crate::tests::frozen_hex_fixture(
        "0400000005000000000000000400000078563412000000000e0000006f706171756520636f6e74657874",
    ));
    assert_eq!(bytes, frozen);
    assert_eq!(bytes.len(), 1086);
    let decoded = decode_request(&frozen).unwrap();
    assert_eq!(decoded.preparation, preparation);
    assert_eq!(decoded.preparation.as_ptr(), frozen[10..].as_ptr());
    assert_eq!(decoded.command.node_id, NodeId::new(4));
    assert_eq!(decoded.command.epoch, ClusterEpoch::new(5).unwrap());
    assert_eq!(decoded.command.pg_id, PgId::new(4));
    assert_eq!(decoded.command.checksum, 0x12345678);
    assert_eq!(decoded.command.command, b"opaque context");
    assert_eq!(decoded.command.command.as_ptr(), frozen[1072..].as_ptr());
    assert_eq!(encode_request(decoded).unwrap(), frozen);
    let reply = crate::tests::frozen_hex_fixture(
        "535049430100038c9230f1bc8575fb1cec2ebbb6f27d1f54801d3adb58214e18eba132503b8c",
    );
    assert_eq!(confirmation(&frozen).unwrap(), reply);
    assert_eq!(reply.len(), CONFIRMATION_BYTES);
    require_confirmation(&frozen, &reply).unwrap();

    // Append RPC V37/kind 191 evidence without changing the SPIQ/SPIC specimens.
    let kind = crate::storage_rpc::StorageRpcMessageKind::StagingStreamPutInstall;
    assert_eq!(kind as u16, 191);
    assert_eq!(
        crate::storage_rpc::StorageRpcMessageKind::from_u16(191).unwrap(),
        kind
    );
    let headers = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000bf003e040000faafb59bf5a00ac3",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000bf002c000000af5973857a093e66",
    ];
    let mut response = vec![0, 0, 38, 0, 0, 0];
    response.extend_from_slice(&reply);
    for (body, header) in [frozen, response].into_iter().zip(headers) {
        let mut expected = crate::tests::frozen_hex_fixture(header);
        expected.extend_from_slice(&body);
        let frame = crate::storage_rpc::encode_storage_rpc_frame(17, kind, &body).unwrap();
        assert_eq!(frame, expected);
        assert_eq!(
            crate::storage_rpc::decode_storage_rpc_frame(&expected)
                .unwrap()
                .payload,
            body
        );
    }
}

#[test]
fn complete_stream_put_install_exact_cap_framed_admission() {
    use crate::storage_rpc::*;
    for extra in [0, 1] {
        let encoded = encode_storage_rpc_frame(
            17,
            StorageRpcMessageKind::StagingStreamPutInstall,
            &vec![0; MAX_REQUEST_BYTES + extra],
        )
        .unwrap();
        let frame = decode_storage_rpc_frame(&encoded).unwrap();
        let result = validate_storage_rpc_request_frame_payload_limit(&frame);
        if extra == 0 {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(StorageRpcFrameError::PayloadTooLarge {len, limit})
                if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

#[test]
fn complete_stream_put_install_confirmation_binds_request_and_original_cutoff() {
    let preparation = prepared();
    let bytes = request(&preparation, b"opaque context");
    let reply = confirmation(&bytes).unwrap();
    for field in [
        "body",
        "checksum",
        "snapshot",
        "deadline",
        "topology",
        "logical",
        "session",
        "generation",
        "node",
        "pg",
        "epoch",
    ] {
        let mut value = preparation::decode_request(&preparation).unwrap();
        let mut snapshot =
            complete_stream_put_snapshot::decode_request(value.snapshot_request).unwrap();
        match field {
            "snapshot" => value.snapshot_sha256[0] ^= 1,
            "logical" => value.commit.public_read = !value.commit.public_read,
            "deadline" => snapshot.window.route.deadline.portable_wall_valid_until_ms -= 1,
            "topology" => snapshot.window.route.topology[0] ^= 1,
            "session" => {
                snapshot.session.session_id = crate::tests::stream_session_id("crossed-session")
            }
            "generation" => {
                snapshot.generation = GenerationId::new(snapshot.generation.get() + 1).unwrap()
            }
            "node" => snapshot.window.route.node = NodeId::new(3),
            "pg" => snapshot.window.route.pg = PgId::new(3),
            "epoch" => {
                snapshot.window.route.epoch = ClusterEpoch::new(6).unwrap();
                snapshot.prefix.cluster_epoch = snapshot.window.route.epoch;
            }
            "body" | "checksum" => (),
            _ => unreachable!(),
        }
        let route = snapshot.window.route;
        let snapshot = complete_stream_put_snapshot::encode_request(&snapshot).unwrap();
        value.snapshot_request = snapshot.bytes();
        let value = preparation::encode_request(&value).unwrap();
        let mut changed = decode_request(&bytes).unwrap();
        changed.preparation = value.bytes();
        changed.command.node_id = route.node;
        changed.command.pg_id = route.pg;
        changed.command.epoch = route.epoch;
        if field == "body" {
            changed.command.command = b"another context";
        }
        if field == "checksum" {
            changed.command.checksum ^= 1;
        }
        let changed = encode_request(changed).unwrap();
        assert_ne!(changed, bytes, "{field}");
        assert!(require_confirmation(&changed, &reply).is_err(), "{field}");
        assert!(
            require_confirmation(&bytes, &confirmation(&changed).unwrap()).is_err(),
            "{field}"
        );
    }
    // Independent route crossings must fail even without consulting a reply.
    for field in ["node", "pg", "epoch"] {
        let mut crossed = decode_request(&bytes).unwrap();
        let offset = match field {
            "node" => {
                crossed.command.node_id = NodeId::new(3);
                0
            }
            "epoch" => {
                crossed.command.epoch = ClusterEpoch::INITIAL;
                4
            }
            "pg" => {
                crossed.command.pg_id = PgId::new(3);
                12
            }
            _ => unreachable!(),
        };
        assert!(encode_request(crossed).is_err(), "{field}");
        let mut crossed = bytes.clone();
        crossed[10 + preparation.len() + offset] ^= 1;
        assert!(decode_request(&crossed).is_err(), "{field}");
        assert!(confirmation(&crossed).is_err(), "{field}");
    }
}

#[test]
fn complete_stream_put_install_rejects_truncation_unknown_versions_and_trailing_bytes() {
    let preparation = prepared();
    let bytes = request(&preparation, b"opaque context");
    let reply = confirmation(&bytes).unwrap();
    for end in 0..bytes.len() {
        assert!(
            decode_request(&bytes[..end]).is_err(),
            "request truncation {end}"
        );
        assert!(
            confirmation(&bytes[..end]).is_err(),
            "confirmation truncation {end}"
        );
    }
    for end in 0..reply.len() {
        assert!(
            require_confirmation(&bytes, &reply[..end]).is_err(),
            "reply truncation {end}"
        );
    }
    for version in [0u16, 2, u16::MAX] {
        let mut bad = bytes.clone();
        bad[4..6].copy_from_slice(&version.to_le_bytes());
        assert!(decode_request(&bad).is_err());
        let mut bad = reply.clone();
        bad[4..6].copy_from_slice(&version.to_le_bytes());
        assert!(require_confirmation(&bytes, &bad).is_err());
        let mut bad = bytes.clone();
        bad[14..16].copy_from_slice(&version.to_le_bytes());
        assert!(decode_request(&bad).is_err(), "nested preparation version");
    }
    for offset in [0, 6] {
        let mut bad = reply.clone();
        bad[offset] ^= 255;
        assert!(require_confirmation(&bytes, &bad).is_err());
    }
    let mut bad = bytes.clone();
    bad.push(0);
    assert!(decode_request(&bad).is_err());
    let mut bad = reply;
    bad.push(0);
    assert!(require_confirmation(&bytes, &bad).is_err());
    let mut bad = bytes.clone();
    bad[6..10].fill(0);
    assert!(decode_request(&bad).is_err());
    let mut bad = bytes;
    bad[10 + preparation.len() + 24..10 + preparation.len() + 28].fill(0);
    assert!(decode_request(&bad).is_err(), "empty command");
}

#[test]
fn complete_stream_put_install_rejects_cross_protocol_preparations_and_confirmations() {
    let preparation = prepared();
    let bytes = request(&preparation, b"opaque context");
    let direct = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/direct_prepare_payload_v1_request.hex"
    ));
    let append = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_append_prepare_payload_v1_request.hex"
    ));
    let direct = complete_direct_install::encode_request(complete_direct_install::Request {
        preparation: &direct,
        command: decode_request(&bytes).unwrap().command,
    })
    .unwrap();
    let append =
        complete_stream_append_install::encode_request(complete_stream_append_install::Request {
            preparation: &append,
            command: decode_request(&bytes).unwrap().command,
        })
        .unwrap();
    for other in [&direct, &append, &preparation] {
        assert!(decode_request(other).is_err());
    }
    for nested in [
        complete_direct_install::decode_request(&direct)
            .unwrap()
            .preparation,
        complete_stream_append_install::decode_request(&append)
            .unwrap()
            .preparation,
    ] {
        let mut crossed = decode_request(&bytes).unwrap();
        crossed.preparation = nested;
        assert!(encode_request(crossed).is_err());
        // Bypass the encoder in order to exercise the outer stream PUT decoder.
        let mut crossed = b"SPIQ\x01\x00".to_vec();
        put_bytes(&mut crossed, nested);
        crossed
            .extend_from_slice(&command::encode(decode_request(&bytes).unwrap().command).unwrap());
        assert!(decode_request(&crossed).is_err());
    }
    assert!(complete_direct_install::decode_request(&bytes).is_err());
    assert!(complete_stream_append_install::decode_request(&bytes).is_err());
    assert!(preparation::decode_request(&bytes).is_err());
    for reply in [
        complete_direct_install::confirmation(&direct).unwrap(),
        complete_stream_append_install::confirmation(&append).unwrap(),
    ] {
        assert!(require_confirmation(&bytes, &reply).is_err());
    }
}

#[test]
fn complete_stream_put_install_preserves_customer_encryption_and_rejects_crossed_mode() {
    let original = prepared();
    let mut value = preparation::decode_request(&original).unwrap();
    let mut snapshot =
        complete_stream_put_snapshot::decode_request(value.snapshot_request).unwrap();
    snapshot.session.encryption = ObjectEncryption::SseCustomer(
        crate::SseCustomerObjectState::new(1, [2; 16], [3; 32], [4; 16], [5; 12], [6; 48], [7; 6]),
    );
    let subject = crate::ObjectEncryptionSubject::standard_object(
        snapshot.session.bucket_incarnation_generation,
        &snapshot.session.bucket,
        &snapshot.session.key,
        snapshot.generation,
        &snapshot.session.encryption,
    );
    value.commit.encryption = snapshot
        .session
        .encryption
        .bind_committed_object_ciphertexts(&subject, [0x61; 12], [0x63; 48], [0; 12], Vec::new())
        .unwrap();
    let snapshot = complete_stream_put_snapshot::encode_request(&snapshot).unwrap();
    value.snapshot_request = snapshot.bytes();
    let customer = preparation::encode_request(&value).unwrap();
    let bytes = request(customer.bytes(), b"opaque context");
    assert_eq!(
        encode_request(decode_request(&bytes).unwrap()).unwrap(),
        bytes
    );
    require_confirmation(&bytes, &confirmation(&bytes).unwrap()).unwrap();

    // Preserve the outer grammar but cross the nested session/commit modes.
    value.commit.encryption = preparation::decode_request(&original)
        .unwrap()
        .commit
        .encryption;
    let mut crossed_preparation = b"SPTQ\x01\x00".to_vec();
    put_bytes(&mut crossed_preparation, value.snapshot_request);
    crossed_preparation.extend_from_slice(&value.snapshot_sha256);
    let mut commit = Vec::new();
    put_stream_put_commit_input(&mut commit, &value.commit);
    put_bytes(&mut crossed_preparation, &commit);
    let mut crossed = b"SPIQ\x01\x00".to_vec();
    put_bytes(&mut crossed, &crossed_preparation);
    crossed.extend_from_slice(&command::encode(decode_request(&bytes).unwrap().command).unwrap());
    assert!(decode_request(&crossed).is_err());
    assert!(confirmation(&crossed).is_err());
    assert!(require_confirmation(&crossed, &confirmation(&bytes).unwrap()).is_err());
}

#[test]
fn complete_stream_put_install_caps_preserve_maximum_command_and_logical_input() {
    let preparation = prepared();
    let mut value = preparation::decode_request(&preparation).unwrap();
    value.commit.metadata_blob = SerializedMetadataBlob::default();
    let mut encoded_commit = Vec::new();
    put_stream_put_commit_input(&mut encoded_commit, &value.commit);
    value.commit.metadata_blob = SerializedMetadataBlob::new(vec![
        1;
        crate::metadata_command::MAX_METADATA_COMMAND_BYTES
            - encoded_commit.len()
    ]);
    let value = preparation::encode_request(&value).unwrap();
    let maximum = vec![0xa5; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
    let bytes = request(value.bytes(), &maximum);
    assert!(bytes.len() > crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES);
    assert!(bytes.len() <= MAX_REQUEST_BYTES);
    assert_eq!(
        decode_request(&bytes).unwrap().command.command.len(),
        maximum.len()
    );
    require_confirmation(&bytes, &confirmation(&bytes).unwrap()).unwrap();
    assert_eq!(
        MAX_REQUEST_BYTES,
        10 + preparation::MAX_REQUEST_BYTES + command::MAX_REQUEST_BYTES
    );
    let mut over = maximum;
    over.push(0);
    let mut changed = decode_request(&bytes).unwrap();
    changed.command.command = &over;
    assert!(encode_request(changed).is_err());
    let mut changed = bytes.clone();
    let offset = 10 + value.bytes().len() + 24;
    changed[offset..offset + 4].copy_from_slice(&(over.len() as u32).to_le_bytes());
    changed.push(0);
    assert!(matches!(
        decode_request(&changed),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
    let mut changed = bytes;
    changed[6..10].copy_from_slice(&((preparation::MAX_REQUEST_BYTES + 1) as u32).to_le_bytes());
    assert!(
        matches!(decode_request(&changed), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == preparation::MAX_REQUEST_BYTES + 1 && limit == preparation::MAX_REQUEST_BYTES)
    );
    assert!(
        matches!(decode_request(&vec![0; MAX_REQUEST_BYTES + 1]), Err(StorageRpcPayloadError::PayloadTooLarge { len, limit }) if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
    );
}
