// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn specimen() -> (
    Request,
    BucketTarget,
    BucketWriteReservationProof,
    crate::PgTopology,
) {
    let topology = crate::PgTopology::new(&[0, 1, 2, 3]).unwrap();
    // Reuse the previously frozen Applied handoff, with the canonical
    // topology substituted for its synthetic digest.
    let bytes = crate::tests::frozen_hex_fixture(
        include_str!("testdata/peering_successor_handoff_payload_v1.hex")
            .lines()
            .nth(4)
            .unwrap(),
    );
    let mut applied = handoff::Request::decode(&bytes).unwrap();
    let mut route = applied.restart.route();
    route.topology = complete_settled_prefix::topology_digest(&topology);
    applied.restart =
        complete_peering_abandonment_restart::Request::new(route, applied.restart.source())
            .unwrap();
    let proof = BucketWriteReservationProof {
        bucket: BucketName::try_from("bucket").unwrap(),
        reservation_id: "reservation".into(),
        owner_token: "opaque-test-token".into(),
        cluster_epoch: ClusterEpoch::new(5).unwrap(),
        bucket_execution_generation: 13,
        bucket_incarnation_generation: 11,
        operation_kind: UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND.into(),
        created_at: 800,
        lease_deadline: 1800,
        target_context: Some("key".into()),
    };
    let target = BucketTarget {
        node: NodeId::new(2),
        process: NonZeroU64::new(11).unwrap(),
        pg: PgId::new(0),
    };
    (
        Request {
            applied,
            nonce: [0x5c; 16],
        },
        target,
        proof,
        topology,
    )
}

#[test]
fn peering_finalizer_preparation_v38_freezes_kind_213_frames_and_admission() {
    let [request_frame, response_frame]: [Vec<u8>; 2] =
        include_str!("testdata/peering_finalizer_preparation_rpc_v38_v1.hex")
            .lines()
            .map(crate::tests::frozen_hex_fixture)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
    let (request, target, proof, topology) = specimen();
    let kind = StorageRpcMessageKind::StagingPeeringFinalizerPrepare;
    let payload = request.encode().unwrap();
    let reply = request.encode_response(target, &proof, &topology).unwrap();
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &payload).unwrap(),
        request_frame
    );
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &encode_storage_rpc_success_response(&reply)).unwrap(),
        response_frame,
    );
    let frame =
        read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(request_frame)).unwrap();
    assert_eq!(frame.kind, kind);
    assert_eq!(frame.payload, payload);
    let len = REQUEST_BYTES + 1;
    let oversized = encode_storage_rpc_frame(17, kind, &vec![0; len]).unwrap();
    assert!(matches!(
        read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(oversized)),
        Err(StorageRpcStreamError::Frame(StorageRpcFrameError::PayloadTooLarge {
            len: received, limit: REQUEST_BYTES,
        })) if received == len
    ));
    assert_eq!(
        decode_storage_rpc_frame(&response_frame).unwrap().kind,
        kind
    );
}

#[test]
fn peering_finalizer_preparation_v1_freezes_payloads_and_bounds() {
    let (request, target, proof, topology) = specimen();
    let mut frozen = include_str!("testdata/peering_finalizer_preparation_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let req = frozen.next().unwrap();
    let reply = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    assert_eq!(request.encode().unwrap(), req);
    assert_eq!(Request::decode(&req).unwrap(), request);
    assert_eq!(
        request.encode_response(target, &proof, &topology).unwrap(),
        reply
    );
    let decoded = request.decode_response(&reply, &topology).unwrap();
    decoded.require_target(target).unwrap();
    assert_eq!(decoded.request, request);
    assert!(decoded.proof == proof);
    for end in 0..req.len() {
        assert!(Request::decode(&req[..end]).is_err(), "{end}");
    }
    for end in 0..reply.len() {
        assert!(
            request.decode_response(&reply[..end], &topology).is_err(),
            "{end}"
        );
    }
    let mut request_with_trailer = req.clone();
    request_with_trailer.push(0);
    assert!(Request::decode(&request_with_trailer).is_err());
    let mut bytes = reply.clone();
    bytes.push(0);
    let digest = checksum::sha256::digest(&bytes[PROOF_OFFSET..]);
    bytes[PROOF_OFFSET - 32..PROOF_OFFSET].copy_from_slice(&digest);
    assert!(request.decode_response(&bytes, &topology).is_err());
    let mut bytes = reply.clone();
    bytes.resize(MAX_RESPONSE_BYTES + 1, 0);
    assert!(request.decode_response(&bytes, &topology).is_err());
    let mut wrong_version = req;
    wrong_version[4] = 2;
    assert!(Request::decode(&wrong_version).is_err());
    let mut wrong_version = reply;
    wrong_version[4] = 2;
    assert!(request.decode_response(&wrong_version, &topology).is_err());
}

#[test]
fn peering_finalizer_preparation_accepts_same_pg_remote_historical_primary() {
    use crate::metadata_command::{metadata_command_log_hash, MetadataCommandLogIndex};

    let (mut request, target, proof, _) = specimen();
    let topology = crate::PgTopology::new(&[0]).unwrap();
    let mut route = request.applied.restart.route();
    route.pg = target.pg;
    route.topology = complete_settled_prefix::topology_digest(&topology);
    request.applied.restart =
        complete_peering_abandonment_restart::Request::new(route, request.applied.restart.source())
            .unwrap();
    request.applied.prefix = crate::control_plane::PgMetadataProof::current(
        1,
        metadata_command_log_hash(
            route.epoch,
            route.pg,
            MetadataCommandLogIndex::new(1).unwrap(),
            MetadataCommandLogHash::genesis().value(),
            request.applied.successor.command_checksum(),
        )
        .value(),
        42,
    );
    assert_eq!(topology.bucket_pg_for(&proof.bucket), route.pg.get());
    assert_eq!(
        topology.object_pg(proof.bucket.as_str(), "key"),
        route.pg.get()
    );
    assert_ne!(proof.cluster_epoch, route.epoch);
    assert_ne!(target.node, route.node);

    let mut reply = request.encode_response(target, &proof, &topology).unwrap();
    let evidence = request.decode_response(&reply, &topology).unwrap();
    evidence.require_target(target).unwrap();
    assert_eq!(evidence.request, request);
    assert!(evidence.proof == proof);

    let local = BucketTarget {
        node: route.node,
        ..target
    };
    assert!(request.encode_response(local, &proof, &topology).is_err());
    // Substitute only the encoded recipient to isolate the decoder's node check.
    let node_offset = 6 + 32;
    reply[node_offset..node_offset + 4].copy_from_slice(&local.node.as_u32().to_le_bytes());
    assert!(request.decode_response(&reply, &topology).is_err());
}

#[test]
fn peering_finalizer_preparation_rejects_crossed_request_and_recipient() {
    use crate::control_plane::{AuthorityIncarnation, PendingMetadataCommandObservation};
    let (request, target, proof, topology) = specimen();
    let reply = request.encode_response(target, &proof, &topology).unwrap();
    for mutation in 0..9 {
        let mut other = request;
        match mutation {
            0 => other.nonce[0] ^= 1,
            1 => other.applied.term = NonZeroU64::new(4).unwrap(),
            2 => other.applied.process = NonZeroU64::new(9).unwrap(),
            3 => other.applied.authority = AuthorityIncarnation::new(10).unwrap(),
            4 => other.applied.cohort[0] ^= 1,
            5 => {
                let mut route = other.applied.restart.route();
                route.deadline.portable_wall_valid_until_ms -= 1;
                other.applied.restart = complete_peering_abandonment_restart::Request::new(
                    route,
                    other.applied.restart.source(),
                )
                .unwrap();
            }
            6 => {
                let id = other.applied.successor;
                other.applied.successor = PendingMetadataCommandObservation::new(
                    id.cluster_epoch(),
                    NonZeroU64::new(id.log_index()).unwrap(),
                    id.command_checksum(),
                    [0xa1; 32],
                );
            }
            7 => {
                let route = other.applied.restart.route();
                let source = other.applied.restart.source();
                let id = source.pending();
                other.applied.restart = complete_peering_abandonment_restart::Request::new(
                    route,
                    crate::control_plane::PendingMetadataCommandRecovery::new(
                        route.node,
                        PendingMetadataCommandObservation::new(
                            id.cluster_epoch(),
                            NonZeroU64::new(id.log_index()).unwrap(),
                            id.command_checksum(),
                            [0x38; 32],
                        ),
                    ),
                )
                .unwrap();
            }
            8 => {
                other.applied.prefix = crate::control_plane::PgMetadataProof::current(
                    1,
                    request.applied.prefix.applied_log_hash().value(),
                    43,
                );
            }
            _ => unreachable!(),
        }
        assert!(
            other.encode().is_ok(),
            "coherent crossed request {mutation}"
        );
        assert!(
            other.decode_response(&reply, &topology).is_err(),
            "{mutation}"
        );
    }
    for expected in [
        BucketTarget {
            node: NodeId::new(3),
            ..target
        },
        BucketTarget {
            process: NonZeroU64::new(99).unwrap(),
            ..target
        },
        BucketTarget {
            pg: PgId::new(1),
            ..target
        },
    ] {
        assert!(request
            .decode_response(&reply, &topology)
            .unwrap()
            .require_target(expected)
            .is_err());
    }
    assert!(request
        .decode_response(&reply, &crate::PgTopology::new(&[0, 1, 2, 3, 4]).unwrap())
        .is_err());
    let mut non_applied = request;
    non_applied.applied.phase = PeeringSuccessorPhase::PublicationStarted;
    non_applied.applied.prefix = crate::control_plane::PgMetadataProof::current(0, 0, 42);
    let mut bytes = request.encode().unwrap();
    bytes[22..].copy_from_slice(&non_applied.applied.encode().unwrap());
    assert!(non_applied.encode().is_err());
    assert!(Request::decode(&bytes).is_err());
    bytes = request.encode().unwrap();
    bytes[6..22].fill(0);
    assert!(Request::decode(&bytes).is_err());
}

#[test]
fn peering_finalizer_preparation_rejects_crossed_or_impossible_proofs() {
    let (request, target, proof, topology) = specimen();
    let reply = request.encode_response(target, &proof, &topology).unwrap();
    // A changed proof without its digest, or a digest without its proof,
    // cannot be correlated. A coherent reply still needs outer authentication.
    for offset in [PROOF_OFFSET - 1, reply.len() - 1] {
        let mut altered = reply.clone();
        altered[offset] ^= 1;
        assert!(request.decode_response(&altered, &topology).is_err());
    }
    for mutation in 0..7 {
        let mut invalid = proof.clone();
        match mutation {
            0 => invalid.cluster_epoch = request.applied.successor.cluster_epoch(),
            1 => invalid.operation_kind = "upload-part-stream-create".into(),
            2 => invalid.owner_token = "a".repeat(257),
            3 => invalid.target_context = Some("object".into()), // object PG 1, not 3
            4 => invalid.target_context = None,
            5 => invalid.bucket_execution_generation = 1,
            6 => invalid.lease_deadline = invalid.created_at,
            _ => unreachable!(),
        }
        assert!(
            request
                .encode_response(target, &invalid, &topology)
                .is_err(),
            "{mutation}"
        );
        // Recompute the proof digest to isolate semantic rejection in decode.
        let mut altered = reply[..PROOF_OFFSET].to_vec();
        put_bucket_write_reservation_proof(&mut altered, &invalid);
        let digest = checksum::sha256::digest(&altered[PROOF_OFFSET..]);
        altered[PROOF_OFFSET - 32..PROOF_OFFSET].copy_from_slice(&digest);
        assert!(
            request.decode_response(&altered, &topology).is_err(),
            "{mutation}"
        );
    }
}
