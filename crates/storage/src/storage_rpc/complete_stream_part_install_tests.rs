// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Wire-only specimens: opaque command bytes and synthetic encryption do not
//! establish durable state, a receiver-issued preparation, or installation.
use super::*;

fn prepared(checksum: bool) -> Vec<u8> {
    crate::tests::frozen_hex_fixture(if checksum {
        include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request_checksum.hex")
    } else {
        include_str!("testdata/stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request_no_checksum.hex")
    })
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
fn complete_stream_part_install_frozen_composites_borrow_exact_inputs() {
    for checksum in [false, true] {
        let preparation = prepared(checksum);
        let bytes = request(&preparation, b"opaque context");
        // Independent literal outer framing around immutable nested evidence.
        // Do not regenerate this composite using a newer nested writer.
        let (header, reply, len) = if checksum {
            (
                "535549510100bf060000",
                "535549430100282a8e7fb93a486819d7512c89ca3bcb63e358cc1b7a444e3e0e6b1944583833",
                1779,
            )
        } else {
            (
                "535549510100b3060000",
                "5355494301001d1e1eb7e37a4259516dd2f05b7d0e61cfabac89113b441c910e858532a2d22a",
                1767,
            )
        };
        let mut frozen = crate::tests::frozen_hex_fixture(header);
        frozen.extend_from_slice(&preparation);
        frozen.extend_from_slice(&crate::tests::frozen_hex_fixture(
            "0400000005000000000000000400000078563412000000000e0000006f706171756520636f6e74657874",
        ));
        assert_eq!(bytes, frozen);
        assert_eq!(bytes.len(), len);
        let decoded = decode_request(&frozen).unwrap();
        assert_eq!(decoded.preparation, preparation);
        assert_eq!(decoded.preparation.as_ptr(), frozen[10..].as_ptr());
        assert_eq!(decoded.command.command, b"opaque context");
        assert_eq!(
            decoded.command.command.as_ptr(),
            frozen[len - 14..].as_ptr()
        );
        assert_eq!(encode_request(decoded).unwrap(), frozen);
        let reply = crate::tests::frozen_hex_fixture(reply);
        assert_eq!(confirmation(&frozen).unwrap(), reply);
        require_confirmation(&frozen, &reply).unwrap();
        // Append the new kind without changing the earlier unframed evidence.
        let kind = StorageRpcMessageKind::StagingStreamPartInstall;
        assert_eq!(kind as u16, 195);
        assert_eq!(StorageRpcMessageKind::from_u16(195).unwrap(), kind);
        let headers = if checksum {
            [
                "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c300f306000016bba04550f79b0b",
                "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c3002c00000019bd8904a9fb09e8",
            ]
        } else {
            [
                "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c300e7060000b50f2569d18c48b9",
                "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000c3002c0000000a03006fcc28b1d9",
            ]
        };
        let mut success = vec![0, 0, 38, 0, 0, 0];
        success.extend_from_slice(&reply);
        for (body, header) in [frozen, success].into_iter().zip(headers) {
            let mut expected = crate::tests::frozen_hex_fixture(header);
            expected.extend_from_slice(&body);
            assert_eq!(encode_storage_rpc_frame(17, kind, &body).unwrap(), expected);
            assert_eq!(decode_storage_rpc_frame(&expected).unwrap().payload, body);
        }
    }
}

#[test]
fn complete_stream_part_install_exact_cap_framed_admission() {
    for extra in [0, 1] {
        let encoded = encode_storage_rpc_frame(
            17,
            StorageRpcMessageKind::StagingStreamPartInstall,
            &vec![0; MAX_REQUEST_BYTES + extra],
        )
        .unwrap();
        let frame = decode_storage_rpc_frame(&encoded).unwrap();
        let result = validate_storage_rpc_request_frame_payload_limit(&frame);
        if extra == 0 {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(StorageRpcFrameError::PayloadTooLarge { len, limit })
                if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES)
            );
        }
    }
}

#[test]
fn complete_stream_part_install_confirmation_binds_all_request_bytes() {
    let preparation = prepared(true);
    let bytes = request(&preparation, b"opaque context");
    let reply = confirmation(&bytes).unwrap();
    for field in [
        "body",
        "crc",
        "snapshot",
        "size",
        "payload_crc",
        "checksum",
        "proof",
        "deadline",
    ] {
        let mut value = preparation::decode_request(&preparation).unwrap();
        let mut snapshot =
            complete_stream_part_snapshot::decode_request(value.snapshot_request).unwrap();
        match field {
            "snapshot" => value.snapshot_sha256[0] ^= 1,
            "size" => value.total_size += 1,
            "payload_crc" => value.payload_crc64 ^= 1,
            "checksum" => value.checksum = None,
            "proof" => value.proof.owner_token = "another-owner".into(),
            "deadline" => snapshot.window.route.deadline.portable_wall_valid_until_ms -= 1,
            "body" | "crc" => (),
            _ => unreachable!(),
        }
        let snapshot = complete_stream_part_snapshot::encode_request(&snapshot).unwrap();
        value.snapshot_request = snapshot.bytes();
        let value = preparation::encode_request(&value).unwrap();
        let mut changed = decode_request(&bytes).unwrap();
        changed.preparation = value.bytes();
        if field == "body" {
            changed.command.command = b"another context";
        }
        if field == "crc" {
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
}

#[test]
fn complete_stream_part_install_rejects_independently_crossed_routes() {
    let preparation = prepared(true);
    let bytes = request(&preparation, b"opaque context");
    for offset in [0, 4, 12] {
        let mut crossed = decode_request(&bytes).unwrap();
        match offset {
            0 => crossed.command.node_id = NodeId::new(3),
            4 => crossed.command.epoch = ClusterEpoch::INITIAL,
            12 => crossed.command.pg_id = PgId::new(3),
            _ => unreachable!(),
        }
        assert!(encode_request(crossed).is_err());
        let mut crossed = bytes.clone();
        crossed[10 + preparation.len() + offset] ^= 1;
        assert!(decode_request(&crossed).is_err());
        assert!(confirmation(&crossed).is_err());
    }
}

#[test]
fn complete_stream_part_install_rejects_malformed_and_over_limit_framing() {
    let preparation = prepared(true);
    let bytes = request(&preparation, b"opaque context");
    let reply = confirmation(&bytes).unwrap();
    for end in 0..bytes.len() {
        assert!(decode_request(&bytes[..end]).is_err(), "truncation {end}");
        assert!(confirmation(&bytes[..end]).is_err(), "truncation {end}");
    }
    for end in 0..reply.len() {
        assert!(require_confirmation(&bytes, &reply[..end]).is_err());
    }
    for version in [0u16, 2, u16::MAX] {
        for offset in [4, 14] {
            let mut bad = bytes.clone();
            bad[offset..offset + 2].copy_from_slice(&version.to_le_bytes());
            assert!(decode_request(&bad).is_err());
        }
        let mut bad = reply.clone();
        bad[4..6].copy_from_slice(&version.to_le_bytes());
        assert!(require_confirmation(&bytes, &bad).is_err());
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
    for len in [0, u32::MAX] {
        let mut bad = bytes.clone();
        bad[6..10].copy_from_slice(&len.to_le_bytes());
        assert!(decode_request(&bad).is_err());
        let mut bad = bytes.clone();
        bad[10 + preparation.len() + 24..10 + preparation.len() + 28]
            .copy_from_slice(&len.to_le_bytes());
        assert!(decode_request(&bad).is_err());
    }
    assert!(matches!(decode_request(&vec![0; MAX_REQUEST_BYTES + 1]),
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
        if len == MAX_REQUEST_BYTES + 1 && limit == MAX_REQUEST_BYTES));
    // A maximum supported command fits alongside the request-only preparation.
    let body = vec![0xA5; crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES];
    let maximum = request(&preparation, &body);
    assert_eq!(
        maximum.len(),
        HEADER_BYTES + preparation.len() + command::MAX_REQUEST_BYTES
    );
    assert!(maximum.len() <= MAX_REQUEST_BYTES);
    assert_eq!(decode_request(&maximum).unwrap().command.command, body);
    let mut too_large = body;
    too_large.push(0);
    let mut oversized = decode_request(&bytes).unwrap();
    oversized.command.command = &too_large;
    assert!(encode_request(oversized).is_err());
}

#[test]
fn complete_stream_part_install_rejects_cross_protocol_preparations_and_confirmations() {
    let preparation = prepared(true);
    let bytes = request(&preparation, b"opaque context");
    let put = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"
    ));
    let put_install =
        complete_stream_put_install::encode_request(complete_stream_put_install::Request {
            preparation: &put,
            command: decode_request(&bytes).unwrap().command,
        })
        .unwrap();
    for nested in [
        put,
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/direct_prepare_payload_v1_request.hex"
        )),
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/stream_append_prepare_payload_v1_request.hex"
        )),
    ] {
        let mut crossed = decode_request(&bytes).unwrap();
        crossed.preparation = &nested;
        assert!(encode_request(crossed).is_err());
        let mut crossed = b"SUIQ\x01\x00".to_vec();
        put_bytes(&mut crossed, &nested);
        crossed
            .extend_from_slice(&command::encode(decode_request(&bytes).unwrap().command).unwrap());
        assert!(decode_request(&crossed).is_err());
    }
    assert!(decode_request(&put_install).is_err());
    assert!(complete_stream_put_install::decode_request(&bytes).is_err());
    assert!(complete_direct_install::decode_request(&bytes).is_err());
    assert!(complete_stream_append_install::decode_request(&bytes).is_err());
    assert!(preparation::decode_request(&bytes).is_err());
    assert!(require_confirmation(
        &bytes,
        &complete_stream_put_install::confirmation(&put_install).unwrap()
    )
    .is_err());
}
