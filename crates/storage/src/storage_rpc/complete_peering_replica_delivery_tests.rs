// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::PgMetadataProof;

fn prefix(epoch: u64, index: u64, hash: u64, digest: u64) -> MetadataCommandReplicaState {
    let proof = PgMetadataProof::current(index, hash, digest);
    MetadataCommandReplicaState {
        cluster_epoch: ClusterEpoch::new(epoch).unwrap(),
        applied_log_index: index,
        applied_log_hash: proof.applied_log_hash(),
        state_digest: proof.state_digest(),
    }
}

fn request() -> Request<'static> {
    Request {
        route: complete_settled_prefix::Request {
            node: NodeId::new(2),
            epoch: ClusterEpoch::new(6).unwrap(),
            pg: PgId::new(3),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 50_000,
            },
            topology: [0x22; 32],
        },
        authority: AuthorityIncarnation::new(11).unwrap(),
        cohort: [0x77; 32],
        source: PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            PendingMetadataCommandObservation::new(
                ClusterEpoch::new(5).unwrap(),
                NonZeroU64::new(7).unwrap(),
                9,
                [0x93; 32],
            ),
        ),
        old_prefix: prefix(5, 7, 23, 42),
        successor_checksum: 55,
        successor_sha256: checksum::sha256::digest(b"abc"),
        successor: b"abc",
    }
}

#[test]
fn peering_replica_progress_v1_frozen_and_separate_from_delivery() {
    // Independently computed CRC64/NVME frame headers for request 17.
    let [request_header, old_header, applied_header] = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000d000e50000002030203f96ab62f8",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000d0004f0000007a75dd4a46a26df7",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000d0004f000000bfaab4517cff7a36",
    ].map(crate::tests::frozen_hex_fixture);
    let [request_bytes, old, applied] =
        include_str!("testdata/peering_replica_progress_payload_v1.hex")
            .lines()
            .map(crate::tests::frozen_hex_fixture)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
    let input = request();
    let probe = input.prepare_probe().unwrap();
    let delivery = input.prepare().unwrap();
    assert_eq!(probe.bytes(), request_bytes);
    assert!(ReceivedRequest::decode(&request_bytes).is_err());
    assert!(ReceivedProbe::decode(delivery.bytes()).is_err());
    let received = ReceivedProbe::decode(&request_bytes).unwrap();
    let kind = StorageRpcMessageKind::from_u16(208).unwrap();
    assert_eq!(kind, StorageRpcMessageKind::StagingPeeringReplicaProgress);
    let state = prefix(6, 1, 0xd57f_d74c_1443_e133, 88);
    for (bytes, progress, header) in [
        (old, Progress::HistoricalTip, old_header),
        (applied, Progress::Applied(state), applied_header),
    ] {
        let body = received.encode_progress(progress).unwrap();
        assert_eq!(body, bytes);
        let mut envelope = encode_storage_rpc_success_response(&body);
        set_storage_rpc_response_connection_reusable(&mut envelope, false).unwrap();
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &envelope).unwrap(),
            [
                header,
                crate::tests::frozen_hex_fixture("000049000000"),
                bytes.clone()
            ]
            .concat(),
        );
        assert_eq!(probe.decode_progress(&bytes).unwrap(), progress);
        assert!(delivery.decode_confirmation(&bytes).is_err());
        for changed in [
            Request {
                route: complete_settled_prefix::Request {
                    node: NodeId::new(3),
                    ..input.route
                },
                ..input
            },
            Request {
                successor: b"abd",
                successor_sha256: checksum::sha256::digest(b"abd"),
                ..input
            },
        ] {
            assert!(changed
                .prepare_probe()
                .unwrap()
                .decode_progress(&bytes)
                .is_err());
        }
        for cut in 0..bytes.len() {
            assert!(probe.decode_progress(&bytes[..cut]).is_err());
        }
        let mut crossed = bytes;
        crossed[38] ^= 1;
        assert!(probe.decode_progress(&crossed).is_err());
        crossed[38] = 2;
        assert!(probe.decode_progress(&crossed).is_err());
    }
    let frame = encode_storage_rpc_frame(17, kind, probe.bytes()).unwrap();
    assert_eq!(frame, [request_header, request_bytes].concat());
    let frame = decode_storage_rpc_frame(&frame).unwrap();
    assert_eq!(frame.kind, kind);
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
}

#[test]
fn peering_replica_delivery_v1_frozen_payloads_and_exact_confirmation() {
    let mut frozen = include_str!("testdata/peering_replica_delivery_payload_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_bytes = frozen.next().unwrap();
    let reply = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    let input = request();
    let prepared = input.prepare().unwrap();
    assert_eq!(prepared.bytes(), request_bytes);
    let received = ReceivedRequest::decode(&request_bytes).unwrap();
    let decoded = received.request();
    assert_eq!(decoded.route, input.route);
    assert_eq!(decoded.authority, input.authority);
    assert_eq!(decoded.cohort, input.cohort);
    assert_eq!(decoded.source, input.source);
    assert_eq!(decoded.old_prefix, input.old_prefix);
    assert_eq!(decoded.successor_checksum, input.successor_checksum);
    assert_eq!(decoded.successor_sha256, input.successor_sha256);
    assert_eq!(decoded.successor, input.successor);
    assert_eq!(
        decoded.successor.as_ptr(),
        request_bytes[REQUEST_HEADER_BYTES..].as_ptr()
    );
    // Independent CRC64 history vector for epoch 6, PG 3, index 1,
    // genesis predecessor, and checksum 55.
    let applied = prefix(6, 1, 0xd57f_d74c_1443_e133, 88);
    assert_eq!(received.encode_confirmation(applied).unwrap(), reply);
    assert_eq!(prepared.decode_confirmation(&reply).unwrap(), applied);
    for invalid_state in [
        prefix(5, 1, 0xd57f_d74c_1443_e133, 88),
        prefix(6, 0, 0xd57f_d74c_1443_e133, 88),
        prefix(6, 1, 23, 88),
    ] {
        assert!(received.encode_confirmation(invalid_state).is_err());
        let mut crossed = reply.clone();
        crossed[38..].copy_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse {
                state: invalid_state,
            },
        ));
        assert!(prepared.decode_confirmation(&crossed).is_err());
    }
    // Keep the CRC, destination PG and successor index unchanged when
    // testing altered bytes. The reply must still bind the exact request.
    let crossed = [
        Request {
            route: complete_settled_prefix::Request {
                node: NodeId::new(3),
                ..input.route
            },
            ..input
        },
        Request {
            route: complete_settled_prefix::Request {
                deadline: StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: 49_999,
                },
                ..input.route
            },
            ..input
        },
        Request {
            authority: AuthorityIncarnation::new(12).unwrap(),
            ..input
        },
        Request {
            cohort: [0x76; 32],
            ..input
        },
        Request {
            old_prefix: prefix(5, 7, 23, 43),
            ..input
        },
        Request {
            successor: b"abd",
            successor_sha256: checksum::sha256::digest(b"abd"),
            ..input
        },
    ];
    for input in crossed {
        let other = input.prepare().unwrap();
        assert!(other.decode_confirmation(&reply).is_err());
    }
    for end in 0..reply.len() {
        assert!(prepared.decode_confirmation(&reply[..end]).is_err());
    }
    let mut trailing = reply;
    trailing.push(0);
    assert!(prepared.decode_confirmation(&trailing).is_err());
}

#[test]
fn peering_replica_delivery_rejects_malformed_and_over_limit_requests() {
    let prepared = request().prepare().unwrap();
    let bytes = prepared.bytes();
    for end in 0..bytes.len() {
        assert!(ReceivedRequest::decode(&bytes[..end]).is_err());
    }
    for (offset, replacement) in [
        (0, 0), // purpose
        (4, 0),
        (4, 2),   // versions
        (8, 0),   // cutoff (cleared below)
        (16, 4),  // recipient becomes the primary
        (20, 5),  // destination equal to source
        (68, 0),  // zero authority incarnation
        (116, 0), // empty historical prefix
        (125, 0), // genesis old log hash
        (133, 0), // unsupported digest version
        (190, 0), // mismatched successor SHA
        (222, 0), // empty command
        (228, 0), // changed command bytes
    ] {
        let mut crossed = bytes.to_vec();
        crossed[offset] = replacement;
        if offset == 8 {
            crossed[8..16].fill(0);
        }
        assert!(
            ReceivedRequest::decode(&crossed).is_err(),
            "offset {offset}"
        );
    }
    let mut trailing = bytes.to_vec();
    trailing.push(0);
    assert!(ReceivedRequest::decode(&trailing).is_err());

    let body = vec![0x5a; MAX_COMPLETE_COMMAND_BYTES];
    let prepared = Request {
        successor: &body,
        successor_sha256: checksum::sha256::digest(&body),
        ..request()
    }
    .prepare()
    .unwrap();
    let mut bytes = prepared.bytes;
    assert_eq!(bytes.len(), MAX_REQUEST_BYTES);
    let parsed = ReceivedRequest::decode(&bytes).unwrap();
    assert_eq!(
        parsed.request().successor.as_ptr(),
        bytes[REQUEST_HEADER_BYTES..].as_ptr()
    );
    bytes.push(0);
    assert!(matches!(
        ReceivedRequest::decode(&bytes),
        Err(StorageRpcPayloadError::PayloadTooLarge {
            limit: MAX_REQUEST_BYTES,
            ..
        })
    ));
}

#[test]
fn peering_replica_delivery_v38_freezes_kind_207_and_one_shot_reply() {
    // Independent CRC64/NVME headers for the frozen payloads, request 17.
    let [request_header, reply_header] = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000cf00e500000066179a4081af9804",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000cf004e000000e02f8d7d073dc581",
    ].map(crate::tests::frozen_hex_fixture);
    let mut payloads = include_str!("testdata/peering_replica_delivery_payload_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_bytes = payloads.next().unwrap();
    let reply_body = payloads.next().unwrap();
    let mut reply_bytes = crate::tests::frozen_hex_fixture("000048000000");
    reply_bytes.extend_from_slice(&reply_body);
    let kind = StorageRpcMessageKind::from_u16(207).unwrap();
    assert_eq!(kind, StorageRpcMessageKind::StagingPeeringReplicaDelivery);
    let request = request().prepare().unwrap();
    let request_frame = [request_header, request_bytes].concat();
    assert_eq!(
        encode_storage_rpc_frame(17, kind, request.bytes()).unwrap(),
        request_frame
    );
    let frame = decode_storage_rpc_frame(&request_frame).unwrap();
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    let received = ReceivedRequest::decode(&frame.payload).unwrap();
    let body = received
        .encode_confirmation(prefix(6, 1, 0xd57f_d74c_1443_e133, 88))
        .unwrap();
    let expected_reply = [reply_header, reply_bytes].concat();
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&body)).unwrap(),
        expected_reply,
    );
    let reply = decode_storage_rpc_frame(&expected_reply).unwrap();
    let reply =
        decode_storage_rpc_response_payload_with_connection_disposition(&reply.payload).unwrap();
    assert!(!reply.connection_reusable);
    assert_eq!(
        request
            .decode_confirmation(&reply.response.unwrap())
            .unwrap(),
        prefix(6, 1, 0xd57f_d74c_1443_e133, 88)
    );
}
