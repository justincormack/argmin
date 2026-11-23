// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::tests::frozen_hex_fixture as hex;

#[test]
fn abandoned_part_install_frozen_grammar_and_fail_closed_decoding() {
    let q = hex(include_str!(
        "testdata/abandoned_part_prepare_v1_request.hex"
    ));
    let r = hex(include_str!(
        "testdata/abandoned_part_prepare_v1_state_v10_reply.hex"
    ));
    let expected = [
        hex("41504951010057000000"),
        q.clone(),
        hex("c8000000"),
        r.clone(),
    ]
    .concat();
    let actual = encode_request(Request {
        preparation: &q,
        response: &r,
    })
    .unwrap();
    assert_eq!(actual, expected);
    let decoded = decode_request(&expected).unwrap();
    assert_eq!(decoded.preparation.as_ptr(), expected[10..].as_ptr());
    assert_eq!(decoded.response.as_ptr(), expected[101..].as_ptr());
    let reply = hex("4150494301005a1666b96fbe72431f5171f93fa63179ec750c9666ea5465397514f960f3882f");
    assert_eq!(confirmation(&expected).unwrap(), reply);
    require_confirmation(&expected, &reply).unwrap();
    for end in 0..expected.len() {
        assert!(decode_request(&expected[..end]).is_err(), "{end}");
    }
    for end in 0..reply.len() {
        assert!(require_confirmation(&expected, &reply[..end]).is_err());
    }
    let mut trailing = expected.clone();
    trailing.push(0);
    assert!(decode_request(&trailing).is_err());
    for offset in [0, 4, 6, 97, 101, 107] {
        let mut crossed = expected.clone();
        crossed[offset] ^= 255;
        assert!(decode_request(&crossed).is_err(), "{offset}");
    }
    let request = preparation::encode_request(preparation::decode_request(&q).unwrap()).unwrap();
    let response = request.decode_response(&r).unwrap();
    let changed = preparation::encode_response(
        &request,
        response.prefix,
        response.command,
        StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 39_999,
        },
    )
    .unwrap();
    let changed = encode_request(Request {
        preparation: &q,
        response: &changed,
    })
    .unwrap();
    assert!(require_confirmation(&changed, &reply).is_err());
    assert!(require_confirmation(&expected, &confirmation(&changed).unwrap()).is_err());
}

#[test]
fn abandoned_part_rpc_v37_complete_v14_source_v2_state_v10_frozen_composites() {
    let q = hex(include_str!(
        "testdata/abandoned_part_prepare_v1_command_v14_source_v2_state_v10_request.hex"
    ));
    let r = hex(include_str!(
        "testdata/abandoned_part_prepare_v1_command_v14_source_v2_state_v10_response.hex"
    ));
    let install = [
        hex("4150495101009a060000"),
        q.clone(),
        hex("c6080000"),
        r.clone(),
    ]
    .concat();
    assert_eq!(
        encode_request(Request {
            preparation: &q,
            response: &r
        })
        .unwrap(),
        install
    );
    let confirmation =
        hex("4150494301006e4f9870c588ddce2467c5dacfa5b5dbaec2a8fc03b40dda76e4260eaea21690");
    require_confirmation(&install, &confirmation).unwrap();
    // Independent literal frame headers (including CRC64), nested immutable
    // payload bytes, and success-envelope headers. Never derive expected bytes
    // from today's constants, checksums, or constructors.
    for (kind, header, payload) in [
        (StorageRpcMessageKind::StagingAbandonedPartPrepare,
         "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bb009a060000600aa597b59c6b34", q),
        (StorageRpcMessageKind::StagingAbandonedPartPrepare,
         "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bb00cc080000b7cf686c8fa4ebb1", [hex("0000c6080000"), r].concat()),
        (StorageRpcMessageKind::StagingAbandonedPartInstall,
         "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bc006e0f000019cb17ea5e43c01c", install),
        (StorageRpcMessageKind::StagingAbandonedPartInstall,
         "180000006172676d696e2d73746f726167652d7270632d6672616d6525001100000000000000bc002c00000093786b941c4c4802", [hex("000026000000"), confirmation].concat()),
    ] {
        let frozen = [hex(header), payload.clone()].concat();
        assert_eq!(encode_storage_rpc_frame(17, kind, &payload).unwrap(), frozen);
        let decoded = read_storage_rpc_frame_from(&mut std::io::Cursor::new(frozen)).unwrap();
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.request_id, 17);
        assert_eq!(decoded.payload, payload);
    }
}

#[test]
fn abandoned_part_rpc_distinct_kinds_and_exact_directional_caps() {
    for (id, kind, cap) in [
        (
            187,
            StorageRpcMessageKind::StagingAbandonedPartPrepare,
            preparation::MAX_REQUEST_BYTES,
        ),
        (
            188,
            StorageRpcMessageKind::StagingAbandonedPartInstall,
            MAX_REQUEST_BYTES,
        ),
    ] {
        assert_eq!(kind as u16, id);
        assert_eq!(StorageRpcMessageKind::from_u16(id).unwrap(), kind);
        for len in [cap, cap + 1] {
            let frame = encode_storage_rpc_frame(17, kind, &vec![0; len]).unwrap();
            let result = read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(frame));
            if len == cap {
                assert_eq!(result.unwrap().payload.len(), cap);
            } else {
                assert!(
                    matches!(result, Err(StorageRpcStreamError::Frame(StorageRpcFrameError::PayloadTooLarge { len: actual, limit })) if actual == len && limit == cap)
                );
            }
        }
    }
}
