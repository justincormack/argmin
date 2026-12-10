// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::{PendingMetadataCommandRecovery, PgMetadataProof};
use std::num::NonZeroU64;

#[test]
fn peering_retirement_v1_freezes_positive_observation_and_frame() {
    let mut bodies = include_str!("testdata/peering_retirement_payload_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_bytes = bodies.next().unwrap();
    let reply = bodies.next().unwrap();
    assert!(bodies.next().is_none());
    let subject = restart::Request::new(
        complete_settled_prefix::Request {
            node: NodeId::new(4),
            epoch: ClusterEpoch::new(6).unwrap(),
            pg: PgId::new(3),
            topology: [0x22; 32],
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: 50_000,
            },
        },
        PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            PendingMetadataCommandObservation::new(
                ClusterEpoch::new(5).unwrap(),
                NonZeroU64::new(7).unwrap(),
                55,
                [0x93; 32],
            ),
        ),
    )
    .unwrap();
    let request = Request::from_restart(subject);
    assert_eq!(request.encode(), request_bytes);
    assert_eq!(Request::decode(&request_bytes).unwrap().subject(), subject);
    assert!(restart::Request::decode(&request_bytes).is_err());
    assert!(Request::decode(&subject.encode()).is_err());
    let successor = PendingMetadataCommandObservation::new(
        subject.route().epoch,
        NonZeroU64::MIN,
        55,
        [0xb7; 32],
    );
    let proof = PgMetadataProof::current(1, 0xd57f_d74c_1443_e133, 42);
    let state = MetadataCommandReplicaState {
        cluster_epoch: subject.route().epoch,
        applied_log_index: 1,
        applied_log_hash: proof.applied_log_hash(),
        state_digest: proof.state_digest(),
    };
    let respond = |request: Request| {
        request.respond_parts(subject.route().pg, subject.source(), successor, state)
    };
    assert_eq!(respond(request).unwrap(), reply);
    assert_eq!(
        request.decode_reply(&reply).unwrap(),
        Observation { successor, state }
    );
    assert!(restart::decode_response(&reply, subject).is_err());
    for end in 0..request_bytes.len() {
        assert!(Request::decode(&request_bytes[..end]).is_err());
    }
    for end in 0..reply.len() {
        assert!(request.decode_reply(&reply[..end]).is_err());
    }
    for offset in [4, 6, 38, 46, 100] {
        let mut corrupted = reply.clone();
        corrupted[offset] ^= 1;
        assert!(request.decode_reply(&corrupted).is_err(), "offset {offset}");
    }
    let mut crossed = request_bytes.clone();
    *crossed.last_mut().unwrap() ^= 1; // Same source CRC, different SHA.
    let crossed = Request::decode(&crossed).unwrap();
    assert!(crossed.decode_reply(&reply).is_err());
    assert!(respond(crossed).is_err());
    let kind = StorageRpcMessageKind::from_u16(209).unwrap();
    assert_eq!(kind, StorageRpcMessageKind::StagingPeeringRetirementInspect);
    let [request_header, reply_header] = [
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000d10078000000a913d292b878d704",
        "180000006172676d696e2d73746f726167652d7270632d6672616d6526001100000000000000d100860000001da49246ee3dbeea",
    ].map(crate::tests::frozen_hex_fixture);
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &request_bytes).unwrap(),
        [request_header, request_bytes].concat()
    );
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&reply)).unwrap(),
        [
            reply_header,
            crate::tests::frozen_hex_fixture("000080000000"),
            reply
        ]
        .concat()
    );
}
