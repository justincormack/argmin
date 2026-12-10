// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::PendingMetadataCommandRecovery;

#[test]
fn peering_successor_handoff_v38_freezes_kind_211_frames() {
    let mut frames = include_str!("testdata/peering_successor_handoff_rpc_v38_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let kind = StorageRpcMessageKind::StagingPeeringSuccessorHandoff;
    for phase in [
        PeeringSuccessorPhase::Installed,
        PeeringSuccessorPhase::PublicationStarted,
        PeeringSuccessorPhase::Applied,
    ] {
        let request = request(phase);
        let request_frame = frames.next().unwrap();
        let response_frame = frames.next().unwrap();
        let confirmation = request.confirm(report(request)).unwrap();
        let response = encode_storage_rpc_success_response(&confirmation);
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &request.encode().unwrap()).unwrap(),
            request_frame
        );
        assert_eq!(
            encode_storage_rpc_frame(17, kind, &response).unwrap(),
            response_frame
        );
        for frame in [request_frame, response_frame] {
            assert_eq!(decode_storage_rpc_frame(&frame).unwrap().kind, kind);
        }
    }
    assert!(frames.next().is_none());
}

#[test]
fn peering_applied_cohort_v38_freezes_kind_212_frames() {
    let [request_frame, response_frame]: [Vec<u8>; 2] =
        include_str!("testdata/peering_applied_cohort_rpc_v38_v1.hex")
            .lines()
            .map(crate::tests::frozen_hex_fixture)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
    let request = request(PeeringSuccessorPhase::Applied);
    let kind = StorageRpcMessageKind::StagingPeeringAppliedCohort;
    let response = encode_storage_rpc_success_response(&request.confirm(report(request)).unwrap());
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &request.encode().unwrap()).unwrap(),
        request_frame
    );
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &response).unwrap(),
        response_frame
    );
    for bytes in [request_frame, response_frame] {
        assert_eq!(decode_storage_rpc_frame(&bytes).unwrap().kind, kind);
    }
}

fn identity(epoch: u64, index: u64, sha: u8) -> PendingMetadataCommandObservation {
    PendingMetadataCommandObservation::new(
        ClusterEpoch::new(epoch).unwrap(),
        NonZeroU64::new(index).unwrap(),
        55,
        [sha; 32],
    )
}

fn request(phase: PeeringSuccessorPhase) -> Request {
    let route = complete_settled_prefix::Request {
        node: NodeId::new(4),
        epoch: ClusterEpoch::new(6).unwrap(),
        pg: PgId::new(3),
        deadline: StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 50_000,
        },
        topology: [0x22; 32],
    };
    Request {
        restart: restart::Request::new(
            route,
            PendingMetadataCommandRecovery::new(route.node, identity(5, 7, 0x93)),
        )
        .unwrap(),
        authority: AuthorityIncarnation::new(9).unwrap(),
        term: NonZeroU64::new(3).unwrap(),
        process: NonZeroU64::new(8).unwrap(),
        issued_at_ms: 9_000,
        cohort: [0x66; 32],
        successor: identity(6, 1, 0xb7),
        prefix: if phase == PeeringSuccessorPhase::Applied {
            // Independent CRC64/NVME specimen shared with PBRR V1.
            PgMetadataProof::current(1, 0xd57f_d74c_1443_e133, 42)
        } else {
            PgMetadataProof::current(0, 0, 42)
        },
        phase,
    }
}

fn report(request: Request) -> PeeringAbandonmentSuccessorReport {
    PeeringAbandonmentSuccessorReport::successor_for_test(
        request.restart.route().pg,
        request.restart.source(),
        request.successor,
        request.prefix,
        request.phase,
    )
}

#[test]
fn peering_successor_handoff_v1_freezes_each_phase_and_exact_confirmation() {
    let mut frozen = include_str!("testdata/peering_successor_handoff_payload_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    for phase in [
        PeeringSuccessorPhase::Installed,
        PeeringSuccessorPhase::PublicationStarted,
        PeeringSuccessorPhase::Applied,
    ] {
        let request = request(phase);
        let bytes = frozen.next().unwrap();
        let confirmation = frozen.next().unwrap();
        assert_eq!(request.encode().unwrap(), bytes);
        assert_eq!(Request::decode(&bytes).unwrap(), request);
        assert_eq!(request.confirm(report(request)).unwrap(), confirmation);
        request.require_confirmation(&confirmation).unwrap();
        for end in 0..bytes.len() {
            assert!(Request::decode(&bytes[..end]).is_err());
        }
        for end in 0..confirmation.len() {
            assert!(request.require_confirmation(&confirmation[..end]).is_err());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(Request::decode(&trailing).is_err());
        let mut trailing = confirmation.clone();
        trailing.push(0);
        assert!(request.require_confirmation(&trailing).is_err());
        let mut version = bytes;
        version[4] = 2;
        assert!(Request::decode(&version).is_err());
        let mut version = confirmation;
        version[4] = 2;
        assert!(request.require_confirmation(&version).is_err());
    }
    assert!(frozen.next().is_none());
}

#[test]
fn peering_successor_handoff_rejects_crossed_evidence_and_noncanonical_shapes() {
    let base = request(PeeringSuccessorPhase::Installed);
    let confirmation = base.confirm(report(base)).unwrap();
    let route = base.restart.route();
    let crossed_source = PendingMetadataCommandRecovery::new(route.node, identity(5, 7, 0xff));
    for crossed in [
        Request {
            term: NonZeroU64::new(4).unwrap(),
            ..base
        },
        Request {
            process: NonZeroU64::new(9).unwrap(),
            ..base
        },
        Request {
            authority: AuthorityIncarnation::new(10).unwrap(),
            ..base
        },
        Request {
            cohort: [0x77; 32],
            ..base
        },
        Request {
            successor: identity(6, 1, 0xff),
            ..base
        },
        Request {
            phase: PeeringSuccessorPhase::PublicationStarted,
            ..base
        },
        Request {
            prefix: PgMetadataProof::current(0, 0, 43),
            ..base
        },
        Request {
            restart: restart::Request::new(route, crossed_source).unwrap(),
            ..base
        },
    ] {
        assert_eq!(
            Request::decode(&crossed.encode().unwrap()).unwrap(),
            crossed
        );
        assert!(crossed.require_confirmation(&confirmation).is_err());
    }
    for crossed in [
        Request {
            successor: identity(6, 1, 0xff),
            ..base
        },
        Request {
            phase: PeeringSuccessorPhase::PublicationStarted,
            ..base
        },
        Request {
            prefix: PgMetadataProof::current(0, 0, 43),
            ..base
        },
        Request {
            restart: restart::Request::new(route, crossed_source).unwrap(),
            ..base
        },
    ] {
        assert!(base.confirm(report(crossed)).is_err());
    }
    assert!(Request {
        phase: PeeringSuccessorPhase::Applied,
        ..base
    }
    .encode()
    .is_err());
    assert!(Request {
        issued_at_ms: route.deadline.portable_wall_valid_until_ms,
        ..base
    }
    .encode()
    .is_err());
    let bytes = base.encode().unwrap();
    for offset in [
        6 + restart::REQUEST_BYTES + 8,
        6 + restart::REQUEST_BYTES + 16,
    ] {
        let mut zero = bytes.clone();
        zero[offset..offset + 8].fill(0);
        assert!(Request::decode(&zero).is_err());
    }
    let mut crossed = bytes;
    crossed[REQUEST_BYTES - 1] = 3;
    assert!(Request::decode(&crossed).is_err());
}
