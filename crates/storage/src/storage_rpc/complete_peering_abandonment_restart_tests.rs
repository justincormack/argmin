// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::node_runtime::PeeringAbandonmentSuccessorReport;

// Independently computed CRC64/NVME for epoch 6, PG 3, index 1,
// genesis predecessor, and command checksum 55. Not derived by the codec.
const APPLIED_LOG_HASH: u64 = 0xd57f_d74c_1443_e133;

fn identity(epoch: u64, index: u64, sha: u8) -> PendingMetadataCommandObservation {
    // Equal CRCs deliberately do not make the commands interchangeable.
    PendingMetadataCommandObservation::new(
        ClusterEpoch::new(epoch).unwrap(),
        NonZeroU64::new(index).unwrap(),
        55,
        [sha; 32],
    )
}

fn request() -> Request {
    let route = complete_settled_prefix::Request {
        node: NodeId::new(4),
        pg: PgId::new(3),
        epoch: ClusterEpoch::new(6).unwrap(),
        topology: [0x22; 32],
        deadline: StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 50_000,
        },
    };
    Request::new(
        route,
        PendingMetadataCommandRecovery::new(route.node, identity(5, 7, 0x93)),
    )
    .unwrap()
}

fn reports(request: Request) -> [(PeeringAbandonmentRestart, Observation); 5] {
    let report = |phase, prefix| {
        let successor = identity(6, 1, 0xb7);
        (
            PeeringAbandonmentRestart::Successor(
                PeeringAbandonmentSuccessorReport::successor_for_test(
                    request.route().pg,
                    request.source(),
                    successor,
                    prefix,
                    phase,
                ),
            ),
            Observation::Successor {
                successor,
                prefix,
                phase,
            },
        )
    };
    [
        (
            PeeringAbandonmentRestart::NoPendingEvidence,
            Observation::NoPendingEvidence,
        ),
        (
            PeeringAbandonmentRestart::OriginalSourcePending,
            Observation::OriginalSourcePending,
        ),
        report(
            PeeringSuccessorPhase::Installed,
            PgMetadataProof::current(0, 0, 42),
        ),
        report(
            PeeringSuccessorPhase::PublicationStarted,
            PgMetadataProof::current(0, 0, 42),
        ),
        report(
            PeeringSuccessorPhase::Applied,
            PgMetadataProof::current(1, APPLIED_LOG_HASH, 42),
        ),
    ]
}

#[test]
fn peering_abandonment_restart_v1_freezes_all_observation_payloads() {
    let request = request();
    let mut frozen = include_str!("testdata/peering_abandonment_restart_payload_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_bytes = frozen.next().unwrap();
    assert_eq!(request.encode(), request_bytes);
    assert_eq!(Request::decode(&request_bytes).unwrap(), request);
    for end in 0..request_bytes.len() {
        assert!(Request::decode(&request_bytes[..end]).is_err());
    }
    let mut crossed = request_bytes;
    crossed[4] = 2;
    assert!(Request::decode(&crossed).is_err());
    for (report, observation) in reports(request) {
        let prior = frozen.next().unwrap();
        let reply = if matches!(
            observation,
            Observation::Successor {
                phase: PeeringSuccessorPhase::Applied,
                ..
            }
        ) {
            assert!(
                decode_response(&prior, request).is_err(),
                "old arbitrary applied hash"
            );
            crate::tests::frozen_hex_fixture(
                include_str!("testdata/peering_abandonment_restart_applied_payload_v1.hex").trim(),
            )
        } else {
            prior
        };
        assert_eq!(encode_response(request, report).unwrap(), reply);
        assert_eq!(decode_response(&reply, request).unwrap(), observation);
        for end in 0..reply.len() {
            assert!(decode_response(&reply[..end], request).is_err());
        }
        let mut extended = reply;
        extended.push(0);
        assert!(decode_response(&extended, request).is_err());
    }
    assert!(frozen.next().is_none());
}

#[test]
fn peering_abandonment_restart_v38_freezes_kind_206_frames() {
    let request = request();
    let kind = StorageRpcMessageKind::StagingPeeringAbandonmentRestartInspect;
    assert_eq!(StorageRpcMessageKind::from_u16(206).unwrap(), kind);
    let mut frozen = include_str!("testdata/peering_abandonment_restart_rpc_v38_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_frame = frozen.next().unwrap();
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &request.encode()).unwrap(),
        request_frame
    );
    let frame = decode_storage_rpc_frame(&request_frame).unwrap();
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    assert_eq!(Request::decode(&frame.payload).unwrap(), request);
    let mut oversized = request.encode();
    oversized.push(0);
    let frame =
        decode_storage_rpc_frame(&encode_storage_rpc_frame(17, kind, &oversized).unwrap()).unwrap();
    assert!(validate_storage_rpc_request_frame_payload_limit(&frame).is_err());
    for (report, observation) in reports(request) {
        let reply = frozen.next().unwrap();
        let body = encode_response(request, report).unwrap();
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&body))
                .unwrap(),
            reply,
        );
        let decoded = decode_storage_rpc_frame(&reply).unwrap();
        let body = decode_storage_rpc_response_payload(&decoded.payload)
            .unwrap()
            .unwrap();
        assert_eq!(decode_response(&body, request).unwrap(), observation);
    }
    let error = StorageRpcErrorResponse {
        code: StorageRpcErrorCode::ResourceExhausted,
        message: "complete prefix validation byte budget exhausted".into(),
    };
    let reply = frozen.next().unwrap();
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_error_response(&error).unwrap()
        )
        .unwrap(),
        reply,
    );
    let decoded = decode_storage_rpc_frame(&reply).unwrap();
    assert_eq!(
        decode_storage_rpc_response_payload(&decoded.payload).unwrap(),
        Err(error)
    );
    assert!(frozen.next().is_none());
}

#[test]
fn peering_abandonment_restart_v1_applied_requires_exact_log_hash() {
    let request = request();
    let (report, _) = reports(request)[4];
    let mut crossed_hash = encode_response(request, report).unwrap();
    let mut crossed_checksum = crossed_hash.clone();
    crossed_hash[REPLY_HEADER_BYTES + IDENTITY_BYTES + 17] ^= 1;
    crossed_checksum[REPLY_HEADER_BYTES + 16] ^= 1;
    assert!(decode_response(&crossed_hash, request).is_err());
    assert!(decode_response(&crossed_checksum, request).is_err());

    let crossed_report = PeeringAbandonmentSuccessorReport::successor_for_test(
        request.route().pg,
        request.source(),
        identity(6, 1, 0xb7),
        PgMetadataProof::current(1, APPLIED_LOG_HASH ^ 1, 42),
        PeeringSuccessorPhase::Applied,
    );
    assert!(encode_response(
        request,
        PeeringAbandonmentRestart::Successor(crossed_report)
    )
    .is_err());
}

#[test]
fn peering_abandonment_restart_v1_binds_source_destination_and_cutoff() {
    let request = request();
    let route = request.route();
    let mut crossed_node = route;
    crossed_node.node = NodeId::new(9);
    assert!(Request::new(crossed_node, request.source()).is_err());

    let mut crossed_pg = route;
    crossed_pg.pg = PgId::new(4);
    let mut crossed_destination = route;
    crossed_destination.epoch = ClusterEpoch::new(7).unwrap();
    let mut crossed_topology = route;
    crossed_topology.topology[0] ^= 1;
    let mut renewed = route;
    renewed.deadline.portable_wall_valid_until_ms += 1;
    let mut old_destination = route;
    old_destination.epoch = request.source().pending().cluster_epoch();
    assert!(Request::new(old_destination, request.source()).is_err());
    let mut expired = route;
    expired.deadline.portable_wall_valid_until_ms = 0;
    assert!(Request::new(expired, request.source()).is_err());

    let crossed_requests = [
        Request::new(
            crossed_node,
            PendingMetadataCommandRecovery::new(crossed_node.node, request.source().pending()),
        )
        .unwrap(),
        Request::new(crossed_pg, request.source()).unwrap(),
        Request::new(crossed_destination, request.source()).unwrap(),
        Request::new(crossed_topology, request.source()).unwrap(),
        Request::new(renewed, request.source()).unwrap(),
        Request::new(
            route,
            PendingMetadataCommandRecovery::new(route.node, identity(5, 7, 0x94)),
        )
        .unwrap(),
    ];
    for (report, _) in reports(request) {
        let reply = encode_response(request, report).unwrap();
        for crossed in crossed_requests {
            assert!(decode_response(&reply, crossed).is_err());
        }
        if matches!(report, PeeringAbandonmentRestart::Successor(_)) {
            // These fields belong to the store observation. Topology and
            // cutoff are admitted by the future transport, not by the codec.
            for index in [0, 1, 2, 5] {
                assert!(encode_response(crossed_requests[index], report).is_err());
            }
        }
    }
}

#[test]
fn peering_abandonment_restart_v1_rejects_crossed_successor_and_prefix() {
    let request = request();
    let reply = encode_response(request, reports(request)[2].0).unwrap();
    let state_offset = REPLY_HEADER_BYTES + IDENTITY_BYTES;
    for (offset, bad) in [
        (4, 2),                      // Reply version.
        (REPLY_HEADER_BYTES - 1, 5), // Unknown observation.
        (REPLY_HEADER_BYTES - 1, 4), // Applied with a genesis prefix.
        (REPLY_HEADER_BYTES - 1, 0), // No evidence with trailing successor.
        (REPLY_HEADER_BYTES, 5),     // Historical successor epoch.
        (REPLY_HEADER_BYTES + 8, 2), // Successor other than index one.
        (state_offset, 5),           // Crossed prefix epoch.
        (state_offset + 8, 1),       // Installed with an applied prefix.
        (state_offset + 17, 1),      // Genesis index with a nonzero hash.
        (state_offset + 25, 0),      // Unsupported state digest encoding.
    ] {
        let mut crossed = reply.clone();
        crossed[offset] = bad;
        assert!(
            decode_response(&crossed, request).is_err(),
            "offset {offset}, value {bad}"
        );
    }
    let mut applied = encode_response(request, reports(request)[4].0).unwrap();
    applied[REPLY_HEADER_BYTES - 1] = 3;
    assert!(decode_response(&applied, request).is_err());
}
