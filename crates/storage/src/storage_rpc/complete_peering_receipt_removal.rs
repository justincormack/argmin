// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Positive-only observations of the removal marker and its deletion receipt.

use super::{complete_peering_abandonment_restart as restart, *};
use crate::control_plane::{
    PeeringRetirementReceiptQuery, PendingMetadataCommandRecovery, PgMetadataProof,
};
use crate::node_runtime::PeeringSuccessorPhase;

pub(crate) const REQUEST_BYTES: usize = restart::REQUEST_BYTES + 8 + 16 + 56 + 34;
pub(crate) const MAX_REQUEST_BYTES: usize = REQUEST_BYTES + 32;
const REPLY_BYTES: usize = 6 + 32;

#[derive(Clone, Copy)]
pub(crate) struct Request {
    route: complete_settled_prefix::Request,
    incarnation: u64,
    attempt: [u8; 16],
    query: PeeringRetirementReceiptQuery,
    prune_sha256: Option<[u8; 32]>,
}

impl Request {
    pub(crate) fn new(
        route: complete_settled_prefix::Request,
        incarnation: u64,
        attempt: [u8; 16],
        query: PeeringRetirementReceiptQuery,
    ) -> Result<Self, StorageRpcPayloadError> {
        if incarnation == 0
            || attempt == [0; 16]
            || route.pg != query.pg
            || query.successor.cluster_epoch() > route.epoch
        {
            return Err(invalid());
        }
        let restart = restart::Request::new(
            complete_settled_prefix::Request {
                epoch: query.successor.cluster_epoch(),
                ..route
            },
            query.source,
        )?;
        let request = Self {
            route,
            incarnation,
            attempt,
            query,
            prune_sha256: None,
        };
        restart::validate_successor(
            restart,
            query.successor,
            request.state(),
            PeeringSuccessorPhase::Applied,
        )?;
        Ok(request)
    }

    fn state(self) -> MetadataCommandReplicaState {
        MetadataCommandReplicaState {
            cluster_epoch: self.query.successor.cluster_epoch(),
            applied_log_index: self.query.prefix.applied_log_index(),
            applied_log_hash: self.query.prefix.applied_log_hash(),
            state_digest: self.query.prefix.state_digest(),
        }
    }

    pub(crate) fn route(self) -> complete_settled_prefix::Request {
        self.route
    }
    pub(crate) fn is_historical(self) -> bool {
        self.route.epoch > self.query.successor.cluster_epoch()
    }
    pub(crate) fn for_deletion(mut self, prune_sha256: [u8; 32]) -> Self {
        self.prune_sha256 = Some(prune_sha256);
        self
    }

    pub(crate) fn prune_sha256(self) -> Option<[u8; 32]> {
        self.prune_sha256
    }

    fn version(self) -> u16 {
        if self.prune_sha256.is_some() {
            3
        } else if self.is_historical() {
            2
        } else {
            1
        }
    }
    pub(crate) fn incarnation(self) -> u64 {
        self.incarnation
    }
    pub(crate) fn query(self) -> PeeringRetirementReceiptQuery {
        self.query
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(if self.prune_sha256.is_some() {
            MAX_REQUEST_BYTES
        } else {
            REQUEST_BYTES
        });
        out.extend_from_slice(b"PRMQ");
        put_u16(&mut out, self.version());
        out.extend_from_slice(&complete_settled_prefix::encode_request(self.route));
        restart::put_identity(&mut out, self.query.source.pending());
        put_u64(&mut out, self.incarnation);
        out.extend_from_slice(&self.attempt);
        restart::put_identity(&mut out, self.query.successor);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse {
                state: self.state(),
            },
        ));
        if let Some(digest) = self.prune_sha256 {
            out.extend_from_slice(&digest);
        }
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        if !matches!(bytes.len(), REQUEST_BYTES | MAX_REQUEST_BYTES) {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        if input.read_exact(4)? != b"PRMQ" {
            return Err(invalid());
        }
        let version = input.read_u16()?;
        let route = complete_settled_prefix::decode_request(
            input.read_exact(complete_settled_prefix::REQUEST_BYTES)?,
        )?;
        let source =
            PendingMetadataCommandRecovery::new(route.node, restart::read_identity(&mut input)?);
        let incarnation = input.read_u64()?;
        let attempt = input
            .read_exact(16)?
            .try_into()
            .expect("fixed attempt bytes");
        let successor = restart::read_identity(&mut input)?;
        let state = decode_metadata_command_state_response(input.read_exact(34)?)?.state;
        let prune_sha256 = if version == 3 {
            Some(
                input
                    .read_exact(32)?
                    .try_into()
                    .expect("fixed prune digest"),
            )
        } else {
            None
        };
        input.finish()?;
        if state.cluster_epoch != successor.cluster_epoch() {
            return Err(invalid());
        }
        let mut request = Self::new(
            route,
            incarnation,
            attempt,
            PeeringRetirementReceiptQuery {
                pg: route.pg,
                source,
                successor,
                prefix: PgMetadataProof::from_carriers(
                    state.applied_log_index,
                    state.applied_log_hash,
                    state.state_digest,
                ),
            },
        )?;
        request.prune_sha256 = prune_sha256;
        if version != request.version() {
            return Err(invalid());
        }
        Ok(request)
    }

    pub(crate) fn respond(
        self,
        proof: crate::node_runtime::PeeringReceiptRemovalProof,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        if proof.subject() != (self.query, self.prune_sha256) {
            return Err(invalid());
        }
        Ok(self.confirmation())
    }

    fn confirmation(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(REPLY_BYTES);
        out.extend_from_slice(b"PRMR");
        put_u16(&mut out, self.version());
        out.extend_from_slice(&checksum::sha256::digest(&self.encode()));
        out
    }

    pub(crate) fn require_reply(self, bytes: &[u8]) -> Result<(), StorageRpcPayloadError> {
        if bytes != self.confirmation() {
            return Err(invalid());
        }
        Ok(())
    }
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering receipt removal marker observation")
}

#[cfg(test)]
#[test]
fn peering_receipt_removal_wire_versions_are_exact_and_request_bound() {
    use crate::control_plane::PendingMetadataCommandObservation;
    use std::num::NonZeroU64;
    let mut fixtures = include_str!("testdata/peering_receipt_removal_rpc_v38_v1.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_frame = fixtures.next().unwrap();
    let reply_frame = fixtures.next().unwrap();
    assert!(fixtures.next().is_none());
    let request_bytes = decode_storage_rpc_frame(&request_frame).unwrap();
    let reply_bytes = decode_storage_rpc_frame(&reply_frame).unwrap();
    let kind = StorageRpcMessageKind::StagingPeeringReceiptRemovalInspect;
    assert_eq!(request_bytes.kind, kind);
    assert_eq!(reply_bytes.kind, kind);
    let before = include_str!("testdata/peering_retirement_payload_v1.hex")
        .lines()
        .next()
        .unwrap();
    let before =
        restart::Request::decode_with_magic(&crate::tests::frozen_hex_fixture(before), b"PTRQ")
            .unwrap();
    let route = before.route();
    let query = PeeringRetirementReceiptQuery {
        pg: route.pg,
        source: before.source(),
        successor: PendingMetadataCommandObservation::new(
            route.epoch,
            NonZeroU64::MIN,
            55,
            [0xb7; 32],
        ),
        prefix: PgMetadataProof::current(1, 0xd57f_d74c_1443_e133, 42),
    };
    let request = Request::new(route, 1, [0x21; 16], query).unwrap();
    assert_eq!(request.encode(), request_bytes.payload);
    assert_eq!(
        Request::decode(&request_bytes.payload).unwrap().query(),
        query
    );
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &request.encode()).unwrap(),
        request_frame
    );
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_success_response(&request.confirmation())
        )
        .unwrap(),
        reply_frame
    );
    let reply = &reply_bytes.payload[6..];
    request.require_reply(reply).unwrap();
    assert!(Request::new(route, 1, [0x22; 16], query)
        .unwrap()
        .require_reply(reply)
        .is_err());
    assert!(Request::new(route, 2, [0x21; 16], query)
        .unwrap()
        .require_reply(reply)
        .is_err());
    for end in 0..REQUEST_BYTES {
        assert!(Request::decode(&request_bytes.payload[..end]).is_err());
    }
    for end in 0..REPLY_BYTES {
        assert!(request.require_reply(&reply[..end]).is_err());
    }
    let mut crossed_prefix = request_bytes.payload;
    crossed_prefix[208] = 2;
    assert!(Request::decode(&crossed_prefix).is_err());

    let mut fixtures = include_str!("testdata/peering_receipt_removal_rpc_v38_v2.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_frame = fixtures.next().unwrap();
    let reply_frame = fixtures.next().unwrap();
    assert!(fixtures.next().is_none());
    let later = complete_settled_prefix::Request {
        epoch: ClusterEpoch::new(route.epoch.get() + 1).unwrap(),
        ..route
    };
    let historical = Request::new(later, 1, [0x21; 16], query).unwrap();
    let bytes = decode_storage_rpc_frame(&request_frame).unwrap();
    let decoded = Request::decode(&bytes.payload).unwrap();
    assert!(decoded.is_historical());
    assert_eq!(decoded.route(), later);
    assert_eq!(decoded.query(), query);
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &historical.encode()).unwrap(),
        request_frame
    );
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_success_response(&historical.confirmation())
        )
        .unwrap(),
        reply_frame
    );
    let historical_reply = decode_storage_rpc_frame(&reply_frame).unwrap();
    historical
        .require_reply(&historical_reply.payload[6..])
        .unwrap();
    assert!(request
        .require_reply(&historical_reply.payload[6..])
        .is_err());
    assert!(historical.require_reply(reply).is_err());
    let mut wrong_version = historical.encode();
    wrong_version[4] = 1;
    assert!(Request::decode(&wrong_version).is_err());
    let mut wrong_version = request.encode();
    wrong_version[4] = 2;
    assert!(Request::decode(&wrong_version).is_err());
    let mut wrong_epoch = historical.encode();
    let state_offset = REQUEST_BYTES - 34;
    wrong_epoch[state_offset..state_offset + 8].copy_from_slice(&later.epoch.get().to_le_bytes());
    assert!(Request::decode(&wrong_epoch).is_err());
    assert!(Request::new(
        complete_settled_prefix::Request {
            epoch: query.source.pending().cluster_epoch(),
            ..route
        },
        1,
        [0x21; 16],
        query
    )
    .is_err());

    let mut fixtures = include_str!("testdata/peering_receipt_removal_rpc_v38_v3.hex")
        .lines()
        .map(crate::tests::frozen_hex_fixture);
    let request_frame = fixtures.next().unwrap();
    let reply_frame = fixtures.next().unwrap();
    assert!(fixtures.next().is_none());
    let deletion = historical.for_deletion([0x5a; 32]);
    let bytes = decode_storage_rpc_frame(&request_frame).unwrap();
    validate_storage_rpc_request_frame_payload_limit(&bytes).unwrap();
    let decoded = Request::decode(&bytes.payload).unwrap();
    assert_eq!(decoded.route(), later);
    assert_eq!(decoded.query(), query);
    assert_eq!(decoded.prune_sha256(), Some([0x5a; 32]));
    assert_eq!(
        encode_storage_rpc_frame(17, kind, &deletion.encode()).unwrap(),
        request_frame
    );
    assert_eq!(
        encode_storage_rpc_frame(
            17,
            kind,
            &encode_storage_rpc_success_response(&deletion.confirmation())
        )
        .unwrap(),
        reply_frame
    );
    let reply = decode_storage_rpc_frame(&reply_frame).unwrap();
    deletion.require_reply(&reply.payload[6..]).unwrap();
    for crossed in [
        historical,
        historical.for_deletion([0x5b; 32]),
        request.for_deletion([0x5a; 32]),
        Request::new(later, 1, [0x22; 16], query)
            .unwrap()
            .for_deletion([0x5a; 32]),
    ] {
        assert!(crossed.require_reply(&reply.payload[6..]).is_err());
    }
    let mut crossed = bytes.payload;
    for end in 0..MAX_REQUEST_BYTES {
        assert!(Request::decode(&crossed[..end]).is_err());
    }
    crossed[4] = 2;
    assert!(
        Request::decode(&crossed).is_err(),
        "V2 must reject trailing digest"
    );
}
