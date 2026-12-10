// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn specimen() -> (Request, release::Request, crate::PgTopology) {
    let topology = crate::PgTopology::new(&[0, 1, 2, 3]).unwrap();
    let bytes = crate::tests::frozen_hex_fixture(
        include_str!("testdata/peering_finalizer_release_v1.hex")
            .lines()
            .next()
            .unwrap(),
    );
    let release = release::Request::decode(&bytes, &topology).unwrap();
    let (preparation, bucket_target, _, _) = release.subject();
    (
        Request {
            preparation,
            bucket_target,
            release_sha256: checksum::sha256::digest(&bytes),
        },
        release,
        topology,
    )
}

#[test]
fn peering_finalizer_retirement_v38_freezes_kind_215_frames_and_admission() {
    let (request, _, _) = specimen();
    let kind = StorageRpcMessageKind::StagingPeeringFinalizerRetire;
    let mut frozen = include_str!("testdata/peering_finalizer_retirement_rpc_v38_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let req = frozen.next().unwrap();
    let response = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    let payload = request.encode().unwrap();
    assert_eq!(encode_storage_rpc_frame(17, kind, &payload).unwrap(), req);
    let frame = read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(req)).unwrap();
    assert_eq!(frame.kind, kind);
    assert_eq!(Request::decode(&frame.payload).unwrap(), request);
    let confirmation = request.encode_confirmation().unwrap();
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_success_response(&confirmation)
        )
        .unwrap(),
        response
    );
    let decoded = decode_storage_rpc_frame(&response).unwrap();
    assert_eq!(decoded.kind, kind);
    request
        .require_confirmation(
            &decode_storage_rpc_response_payload(&decoded.payload)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
    let over = encode_storage_rpc_frame(17, kind, &vec![0; REQUEST_BYTES + 1]).unwrap();
    assert!(
        matches!(read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(over)),
        Err(StorageRpcStreamError::Frame(StorageRpcFrameError::PayloadTooLarge { len, limit: REQUEST_BYTES }))
            if len == REQUEST_BYTES + 1)
    );
}

#[test]
fn peering_finalizer_retirement_v1_freezes_request_and_confirmation() {
    let (request, release, topology) = specimen();
    let mut frozen = include_str!("testdata/peering_finalizer_retirement_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let bytes = frozen.next().unwrap();
    let reply = frozen.next().unwrap();
    assert!(frozen.next().is_none());
    assert_eq!(request.encode().unwrap(), bytes);
    assert_eq!(request.encode_confirmation().unwrap(), reply);
    let decoded = Request::decode(&bytes).unwrap();
    assert_eq!(decoded, request);
    decoded.require_release(release.proof(), &topology).unwrap();
    decoded.require_confirmation(&reply).unwrap();
    for len in 0..bytes.len() {
        assert!(Request::decode(&bytes[..len]).is_err());
    }
    for len in 0..reply.len() {
        assert!(request.require_confirmation(&reply[..len]).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(Request::decode(&trailing).is_err());
    let mut trailing = reply.clone();
    trailing.push(0);
    assert!(request.require_confirmation(&trailing).is_err());
    let mut wrong_version = bytes;
    wrong_version[4] = 2;
    assert!(Request::decode(&wrong_version).is_err());
    let mut wrong_version = reply;
    wrong_version[4] = 2;
    assert!(request.require_confirmation(&wrong_version).is_err());
    assert!(request
        .require_confirmation(&release.encode_confirmation(&topology).unwrap())
        .is_err());
}

#[test]
fn peering_finalizer_retirement_requires_the_exact_release_subject() {
    let (request, release, topology) = specimen();
    let reply = request.encode_confirmation().unwrap();
    for mutation in 0..8 {
        let mut crossed = request;
        match mutation {
            0 => crossed.preparation.nonce[0] ^= 1,
            1 => crossed.preparation.applied.term = NonZeroU64::new(4).unwrap(),
            2 => crossed.bucket_target.node = NodeId::new(3),
            3 => crossed.bucket_target.process = NonZeroU64::new(12).unwrap(),
            4 => crossed.preparation.applied.cohort[0] ^= 1,
            5 => crossed.release_sha256[0] ^= 1,
            6 => {
                let mut route = crossed.preparation.applied.restart.route();
                route.deadline.portable_wall_valid_until_ms -= 1;
                crossed.preparation.applied.restart =
                    complete_peering_abandonment_restart::Request::new(
                        route,
                        crossed.preparation.applied.restart.source(),
                    )
                    .unwrap();
            }
            7 => {
                let id = crossed.preparation.applied.successor;
                crossed.preparation.applied.successor =
                    crate::control_plane::PendingMetadataCommandObservation::new(
                        id.cluster_epoch(),
                        NonZeroU64::new(id.log_index()).unwrap(),
                        id.command_checksum(),
                        [0x35; 32],
                    );
            }
            _ => unreachable!(),
        }
        let crossed = Request::decode(&crossed.encode().unwrap()).unwrap();
        assert!(
            crossed.require_release(release.proof(), &topology).is_err(),
            "{mutation}"
        );
        assert!(crossed.require_confirmation(&reply).is_err(), "{mutation}");
    }
    let mut wrong_proof = release.proof().clone();
    wrong_proof.owner_token.push('x');
    assert!(request.require_release(&wrong_proof, &topology).is_err());
    assert!(request
        .require_release(
            release.proof(),
            &crate::PgTopology::new(&[0, 1, 2, 3, 4]).unwrap()
        )
        .is_err());
}
