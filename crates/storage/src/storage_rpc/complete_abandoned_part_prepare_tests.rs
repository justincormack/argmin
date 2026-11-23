// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn request(source: &[u8]) -> Request<'_> {
    Request {
        route: route::Request {
            node: NodeId::new(4),
            epoch: ClusterEpoch::new(5).unwrap(),
            pg: PgId::new(7),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 50_000,
            },
            topology: [0xa5; 32],
        },
        source_index: MetadataCommandLogIndex::new(9).unwrap(),
        source_checksum: 19,
        source,
    }
}

fn prefix() -> MetadataCommandReplicaState {
    MetadataCommandReplicaState {
        cluster_epoch: ClusterEpoch::new(5).unwrap(),
        applied_log_index: 11,
        applied_log_hash: MetadataCommandLogHash::for_test(0x1234),
        state_digest: CanonicalStateDigest::for_test(0x5678),
    }
}

fn prepared(body: &[u8]) -> command::BorrowedRequest<'_> {
    command::BorrowedRequest {
        node_id: NodeId::new(4),
        epoch: ClusterEpoch::new(5).unwrap(),
        pg_id: PgId::new(7),
        checksum: 23,
        command: body,
    }
}

fn cutoff() -> StorageRpcOperationDeadline {
    StorageRpcOperationDeadline {
        portable_wall_valid_until_ms: 40_000,
    }
}

#[test]
fn abandoned_part_preparation_v1_frozen_request_and_state_v10_reply() {
    // Opaque small bodies freeze this grammar, not nested command semantics.
    // Append complete version-vector evidence when the receiver is integrated.
    let req = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/abandoned_part_prepare_v1_request.hex"
    ));
    let res = crate::tests::frozen_hex_fixture(include_str!(
        "testdata/abandoned_part_prepare_v1_state_v10_reply.hex"
    ));
    let encoded = encode_request(request(&[1, 2, 3])).unwrap();
    assert_eq!(encoded.bytes(), req);
    let decoded = decode_request(&req).unwrap();
    assert_eq!(decoded.route, request(&[]).route);
    assert_eq!(decoded.source_index.get(), 9);
    assert_eq!(decoded.source_checksum, 19);
    assert_eq!(decoded.source, [1, 2, 3]);
    assert_eq!(decoded.source.as_ptr(), req[84..].as_ptr());
    assert_eq!(
        encode_response(&encoded, prefix(), prepared(&[4, 5]), cutoff()).unwrap(),
        res
    );
    let response = encoded.decode_response(&res).unwrap();
    assert_eq!(response.prefix, prefix());
    assert_eq!(response.cutoff, cutoff());
    assert_eq!(response.command.checksum, 23);
    assert_eq!(response.command.command, [4, 5]);
    assert_eq!(response.command.command.as_ptr(), res[198..].as_ptr());
    assert_eq!(
        response.command_sha256.as_slice(),
        crate::tests::frozen_hex_fixture(
            "2fa1b377bf67309f65e5e7bc9d924345ca648dec4e601a398a9cb497dcba3765"
        )
    );
}

#[test]
fn abandoned_part_preparation_reply_binds_every_request_subject_and_source_bytes() {
    let encoded = encode_request(request(&[1, 2, 3])).unwrap();
    let reply = encode_response(&encoded, prefix(), prepared(&[4, 5]), cutoff()).unwrap();
    for case in 0..8 {
        let mut crossed = request(&[1, 2, 3]);
        match case {
            0 => crossed.route.node = NodeId::new(3),
            1 => crossed.route.epoch = ClusterEpoch::new(6).unwrap(),
            2 => crossed.route.pg = PgId::new(8),
            3 => crossed.route.topology[0] ^= 1,
            4 => crossed.route.deadline.portable_wall_valid_until_ms += 1,
            5 => crossed.source_index = MetadataCommandLogIndex::new(10).unwrap(),
            6 => crossed.source_checksum += 1,
            // Same reported CRC and position; binding must cover complete bytes.
            7 => crossed.source = &[1, 2, 4],
            _ => unreachable!(),
        }
        assert!(
            encode_request(crossed)
                .unwrap()
                .decode_response(&reply)
                .is_err(),
            "crossed request {case}"
        );
    }
    for case in 0..8 {
        let mut state = prefix();
        let mut command = prepared(&[4, 5]);
        let mut bound = cutoff();
        match case {
            0 => state.cluster_epoch = ClusterEpoch::new(6).unwrap(),
            1 => state.applied_log_index = 8,
            2 => state.applied_log_index = u64::MAX,
            3 => command.node_id = NodeId::new(3),
            4 => command.epoch = ClusterEpoch::new(6).unwrap(),
            5 => command.pg_id = PgId::new(8),
            6 => bound.portable_wall_valid_until_ms = 0,
            7 => bound.portable_wall_valid_until_ms = 50_001,
            _ => unreachable!(),
        }
        assert!(
            encode_response(&encoded, state, command, bound).is_err(),
            "crossed response {case}"
        );
    }
    let reply = encode_response(
        &encoded,
        prefix(),
        prepared(&[4, 5]),
        request(&[]).route.deadline,
    )
    .unwrap();
    assert!(
        encoded.decode_response(&reply).is_ok(),
        "equal cutoff is allowed; extension is not"
    );
}

#[test]
fn abandoned_part_preparation_rejects_truncated_overlong_and_crossed_wire_fields() {
    let encoded = encode_request(request(&[1, 2, 3])).unwrap();
    let reply = encode_response(&encoded, prefix(), prepared(&[4, 5]), cutoff()).unwrap();
    for end in 0..encoded.bytes().len() {
        assert!(
            decode_request(&encoded.bytes()[..end]).is_err(),
            "request truncation {end}"
        );
    }
    for end in 0..reply.len() {
        assert!(
            encoded.decode_response(&reply[..end]).is_err(),
            "reply truncation {end}"
        );
    }
    let mut bytes = encoded.bytes().to_vec();
    bytes.push(0);
    assert!(decode_request(&bytes).is_err());
    let mut bytes = reply.clone();
    bytes.push(0);
    assert!(encoded.decode_response(&bytes).is_err());
    for offset in [0, 4, 6, 80] {
        // magic, version, nested route version, length
        let mut bytes = encoded.bytes().to_vec();
        bytes[offset] = 0xff;
        assert!(decode_request(&bytes).is_err(), "request offset {offset}");
    }
    for (start, end) in [(8, 16), (64, 72), (80, 84)] {
        // cutoff, index, source length
        let mut bytes = encoded.bytes().to_vec();
        bytes[start..end].fill(0);
        assert!(decode_request(&bytes).is_err(), "request zero {start}");
    }
    for offset in [
        0, 4, 6, 46, 56, 60, 68, 72, 104, 120, 129, 138, 170, 174, 182, 194, 199,
    ] {
        // Magic/version/request digest, echoed route, body digest, command
        // receiver/epoch/PG/length and actual body bytes are independently pinned.
        let mut bytes = reply.clone();
        bytes[offset] ^= 0xff;
        assert!(
            encoded.decode_response(&bytes).is_err(),
            "reply offset {offset}"
        );
    }
    for (start, value) in [(38, 0u64), (38, 50_001), (112, 8), (112, u64::MAX)] {
        let mut bytes = reply.clone();
        bytes[start..start + 8].copy_from_slice(&value.to_le_bytes());
        assert!(
            encoded.decode_response(&bytes).is_err(),
            "reply invalid scalar {start}/{value}"
        );
    }
}

#[test]
fn abandoned_part_preparation_exact_caps_are_borrowed_and_oversized_lengths_fail_first() {
    let limit = crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES;
    let body = vec![0xa5; limit];
    let encoded = encode_request(request(&body)).unwrap();
    assert_eq!(encoded.bytes().len(), MAX_REQUEST_BYTES);
    let decoded = decode_request(encoded.bytes()).unwrap();
    assert_eq!(decoded.source.as_ptr(), encoded.bytes()[84..].as_ptr());
    assert_eq!(decoded.source.len(), limit);
    let response = encode_response(&encoded, prefix(), prepared(&body), cutoff()).unwrap();
    assert_eq!(response.len(), MAX_RESPONSE_BYTES);
    let decoded = encoded.decode_response(&response).unwrap();
    assert_eq!(decoded.command.command.as_ptr(), response[198..].as_ptr());
    assert_eq!(decoded.command.command.len(), limit);
    let mut oversized = encoded.bytes().to_vec();
    oversized.push(0);
    assert!(matches!(
        decode_request(&oversized),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_REQUEST_BYTES,
            ..
        })
    ));
    let mut oversized = response;
    oversized.push(0);
    assert!(matches!(
        encoded.decode_response(&oversized),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_RESPONSE_BYTES,
            ..
        })
    ));
    let oversized = vec![0; limit + 1];
    assert!(encode_request(request(&oversized)).is_err());
    assert!(encode_response(&encoded, prefix(), prepared(&oversized), cutoff()).is_err());
    assert!(encode_request(request(&[])).is_err());
    assert!(encode_response(&encoded, prefix(), prepared(&[]), cutoff()).is_err());
    let mut small = encode_request(request(&[1])).unwrap().bytes().to_vec();
    small[80..84].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_request(&small),
        Err(StorageRpcPayloadError::PayloadTooLarge { .. })
    ));
}
