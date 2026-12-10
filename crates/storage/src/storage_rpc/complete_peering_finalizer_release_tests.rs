// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::{AuthorityIncarnation, PendingMetadataCommandObservation};
use std::num::NonZeroU64;

fn specimen() -> (
    preparation::Request,
    preparation::BucketTarget,
    BucketWriteReservationProof,
    crate::PgTopology,
) {
    let input = include_str!("testdata/peering_finalizer_preparation_v1.hex")
        .lines()
        .next()
        .unwrap();
    let prepare = preparation::Request::decode(&crate::tests::frozen_hex_fixture(input)).unwrap();
    let target = preparation::BucketTarget {
        node: NodeId::new(2),
        process: NonZeroU64::new(11).unwrap(),
        pg: PgId::new(0),
    };
    let proof = BucketWriteReservationProof {
        bucket: BucketName::try_from("bucket").unwrap(),
        reservation_id: "reservation".into(),
        owner_token: "opaque-test-token".into(),
        cluster_epoch: ClusterEpoch::new(5).unwrap(),
        bucket_execution_generation: 13,
        bucket_incarnation_generation: 11,
        operation_kind:
            crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND.into(),
        created_at: 800,
        lease_deadline: 1800,
        target_context: Some("key".into()),
    };
    (
        prepare,
        target,
        proof,
        crate::PgTopology::new(&[0, 1, 2, 3]).unwrap(),
    )
}

fn release(
    prepare: preparation::Request,
    target: preparation::BucketTarget,
    proof: &BucketWriteReservationProof,
    topology: &crate::PgTopology,
) -> Request {
    let reply = prepare.encode_response(target, proof, topology).unwrap();
    Request::from_evidence(prepare.decode_response(&reply, topology).unwrap())
}

#[test]
fn peering_finalizer_release_v38_freezes_kind_214_frames_and_admission() {
    let (prepare, target, proof, topology) = specimen();
    let request = release(prepare, target, &proof, &topology);
    let mut frozen = include_str!("testdata/peering_finalizer_release_rpc_v38_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let kind = StorageRpcMessageKind::StagingPeeringFinalizerRelease;
    let payload = request.encode(&topology).unwrap();
    let req = frozen.next().unwrap();
    let response = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    assert_eq!(encode_storage_rpc_frame(17, kind, &payload).unwrap(), req);
    let confirmation = request.encode_confirmation(&topology).unwrap();
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_success_response(&confirmation)
        )
        .unwrap(),
        response
    );
    let frame = read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(req)).unwrap();
    assert_eq!(frame.kind, kind);
    assert_eq!(frame.payload, payload);
    assert_eq!(decode_storage_rpc_frame(&response).unwrap().kind, kind);
    let over = encode_storage_rpc_frame(17, kind, &vec![0; MAX_REQUEST_BYTES + 1]).unwrap();
    assert!(matches!(
        read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(over)),
        Err(StorageRpcStreamError::Frame(StorageRpcFrameError::PayloadTooLarge {
            len, limit: MAX_REQUEST_BYTES,
        })) if len == MAX_REQUEST_BYTES + 1
    ));
}

#[test]
fn peering_finalizer_release_v1_freezes_payloads_and_bounds() {
    let (prepare, target, proof, topology) = specimen();
    let request = release(prepare, target, &proof, &topology);
    let mut frozen = include_str!("testdata/peering_finalizer_release_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let req = frozen.next().unwrap();
    let confirmation = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    assert_eq!(request.encode(&topology).unwrap(), req);
    assert_eq!(
        request.encode_confirmation(&topology).unwrap(),
        confirmation
    );
    let decoded = Request::decode(&req, &topology).unwrap();
    assert!(decoded.evidence.matches_proof(prepare, &proof));
    decoded.evidence.require_target(target).unwrap();
    decoded
        .require_confirmation(&confirmation, &topology)
        .unwrap();
    for len in 0..req.len() {
        assert!(Request::decode(&req[..len], &topology).is_err(), "{len}");
    }
    for len in 0..confirmation.len() {
        assert!(
            decoded
                .require_confirmation(&confirmation[..len], &topology)
                .is_err(),
            "{len}"
        );
    }
    let mut bytes = req.clone();
    bytes.resize(MAX_REQUEST_BYTES + 1, 0);
    assert!(Request::decode(&bytes, &topology).is_err());
    let mut bytes = req.clone();
    bytes.push(0);
    assert!(Request::decode(&bytes, &topology).is_err());
    let mut bytes = req;
    bytes[4] = 2;
    assert!(Request::decode(&bytes, &topology).is_err());
    let mut bytes = confirmation.clone();
    bytes.push(0);
    assert!(decoded.require_confirmation(&bytes, &topology).is_err());
    let mut bytes = confirmation;
    bytes[4] = 2;
    assert!(decoded.require_confirmation(&bytes, &topology).is_err());
}

#[test]
fn peering_finalizer_release_confirmation_is_bound_to_the_exact_request() {
    let (prepare, target, proof, topology) = specimen();
    let original = release(prepare, target, &proof, &topology);
    let confirmation = original.encode_confirmation(&topology).unwrap();
    for mutation in 0..10 {
        let mut crossed_prepare = prepare;
        let mut crossed_target = target;
        let mut crossed_proof = proof.clone();
        match mutation {
            0 => crossed_prepare.nonce[0] ^= 1,
            1 => crossed_prepare.applied.term = NonZeroU64::new(4).unwrap(),
            2 => crossed_prepare.applied.process = NonZeroU64::new(9).unwrap(),
            3 => crossed_prepare.applied.authority = AuthorityIncarnation::new(10).unwrap(),
            4 => crossed_prepare.applied.cohort[0] ^= 1,
            5 => crossed_target.node = NodeId::new(3),
            6 => crossed_target.process = NonZeroU64::new(12).unwrap(),
            7 => crossed_proof.owner_token.push('x'),
            8 => {
                let mut route = prepare.applied.restart.route();
                route.deadline.portable_wall_valid_until_ms -= 1;
                crossed_prepare.applied.restart =
                    complete_peering_abandonment_restart::Request::new(
                        route,
                        prepare.applied.restart.source(),
                    )
                    .unwrap();
            }
            9 => {
                let id = prepare.applied.successor;
                crossed_prepare.applied.successor = PendingMetadataCommandObservation::new(
                    id.cluster_epoch(),
                    NonZeroU64::new(id.log_index()).unwrap(),
                    id.command_checksum(),
                    [0xaf; 32],
                );
            }
            _ => unreachable!(),
        }
        let crossed = release(crossed_prepare, crossed_target, &crossed_proof, &topology);
        assert!(
            crossed
                .require_confirmation(&confirmation, &topology)
                .is_err(),
            "{mutation}"
        );
        let bytes = crossed.encode(&topology).unwrap();
        let decoded = Request::decode(&bytes, &topology).unwrap();
        assert!(decoded
            .evidence
            .matches_proof(crossed_prepare, &crossed_proof));
        assert!(
            original
                .require_confirmation(&decoded.encode_confirmation(&topology).unwrap(), &topology)
                .is_err(),
            "{mutation}"
        );
    }
}

#[test]
fn peering_finalizer_release_rejects_spliced_preparation_and_advisory_replies() {
    let (mut prepare, target, proof, topology) = specimen();
    let original = release(prepare, target, &proof, &topology);
    let bytes = original.encode(&topology).unwrap();
    prepare.nonce[0] ^= 1;
    let mut spliced = bytes.clone();
    spliced[HEADER_BYTES..EVIDENCE_OFFSET].copy_from_slice(&prepare.encode().unwrap());
    assert!(Request::decode(&spliced, &topology).is_err());
    assert!(Request::decode(&bytes, &crate::PgTopology::new(&[0, 1, 2, 3, 4]).unwrap()).is_err());
    // Even a matching preparation response or advisory envelope is not
    // release confirmation. The future outer authenticated kind is separate.
    let advisory = original
        .evidence
        .encode_correlated_response(&topology)
        .unwrap();
    for foreign in [
        advisory,
        b"PSHR\x01\x00".iter().copied().chain([0; 32]).collect(),
        Vec::new(),
    ] {
        assert!(original.require_confirmation(&foreign, &topology).is_err());
    }
}
