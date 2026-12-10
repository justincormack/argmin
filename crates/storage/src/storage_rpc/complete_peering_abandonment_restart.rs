// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate request-bound restart observations. Decoding a reply does not
//! mint a store report, authenticate the sender, or authorize recovery.

use super::*;
use crate::control_plane::{
    PendingMetadataCommandObservation, PendingMetadataCommandRecovery, PgMetadataProof,
};
use crate::metadata_command::{metadata_command_log_hash, MetadataCommandLogIndex};
use crate::node_runtime::{PeeringAbandonmentRestart, PeeringSuccessorPhase};
use std::num::NonZeroU64;

const VERSION: u16 = 1;
const IDENTITY_BYTES: usize = 56;
const PREFIX_BYTES: usize = 34;
pub(crate) const REQUEST_BYTES: usize = 6 + complete_settled_prefix::REQUEST_BYTES + IDENTITY_BYTES;
const REPLY_HEADER_BYTES: usize = 6 + 32 + 1;
pub(crate) const MAX_REPLY_BYTES: usize = REPLY_HEADER_BYTES + IDENTITY_BYTES + PREFIX_BYTES;
const _: () = assert!(REQUEST_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_REPLY_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Request {
    route: complete_settled_prefix::Request,
    source: PendingMetadataCommandRecovery,
}

/// Receiver-reported facts, separate from the opaque store-minted report
/// and from the authority's qualification of a discovery task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Observation {
    NoPendingEvidence,
    OriginalSourcePending,
    Successor {
        successor: PendingMetadataCommandObservation,
        prefix: PgMetadataProof,
        phase: PeeringSuccessorPhase,
    },
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering abandonment restart observation")
}

impl Request {
    pub(crate) fn new(
        route: complete_settled_prefix::Request,
        source: PendingMetadataCommandRecovery,
    ) -> Result<Self, StorageRpcPayloadError> {
        if route.node != source.reporting_node_id()
            || source.pending().cluster_epoch() >= route.epoch
            || route.deadline.portable_wall_valid_until_ms == 0
        {
            return Err(invalid());
        }
        Ok(Self { route, source })
    }

    pub(crate) fn route(self) -> complete_settled_prefix::Request {
        self.route
    }

    pub(crate) fn source(self) -> PendingMetadataCommandRecovery {
        self.source
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        self.encode_with_magic(b"PBRQ")
    }

    pub(super) fn encode_with_magic(self, magic: &[u8; 4]) -> Vec<u8> {
        let mut out = Vec::with_capacity(REQUEST_BYTES);
        out.extend_from_slice(magic);
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&complete_settled_prefix::encode_request(self.route));
        put_identity(&mut out, self.source.pending());
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        Self::decode_with_magic(bytes, b"PBRQ")
    }

    pub(super) fn decode_with_magic(
        bytes: &[u8],
        magic: &[u8; 4],
    ) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() != REQUEST_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        read_header(&mut input, magic)?;
        let route = complete_settled_prefix::decode_request(
            input.read_exact(complete_settled_prefix::REQUEST_BYTES)?,
        )?;
        let source = PendingMetadataCommandRecovery::new(route.node, read_identity(&mut input)?);
        input.finish()?;
        Self::new(route, source)
    }
}

pub(crate) fn encode_response(
    request: Request,
    result: PeeringAbandonmentRestart,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    let mut out = Vec::with_capacity(MAX_REPLY_BYTES);
    out.extend_from_slice(b"PBRR");
    put_u16(&mut out, VERSION);
    out.extend_from_slice(&checksum::sha256::digest(&request.encode()));
    out.push(match result {
        PeeringAbandonmentRestart::NoPendingEvidence => 0,
        PeeringAbandonmentRestart::OriginalSourcePending => 1,
        PeeringAbandonmentRestart::Successor(report) => {
            if report.pg() != request.route.pg || report.source() != request.source {
                return Err(invalid());
            }
            match report.phase() {
                PeeringSuccessorPhase::Installed => 2,
                PeeringSuccessorPhase::PublicationStarted => 3,
                PeeringSuccessorPhase::Applied => 4,
            }
        }
    });
    if let PeeringAbandonmentRestart::Successor(report) = result {
        let successor = report.successor();
        let proof = report.prefix();
        let state = MetadataCommandReplicaState {
            cluster_epoch: successor.cluster_epoch(),
            applied_log_index: proof.applied_log_index(),
            applied_log_hash: proof.applied_log_hash(),
            state_digest: proof.state_digest(),
        };
        validate_successor(request, successor, state, report.phase())?;
        put_identity(&mut out, successor);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse { state },
        ));
    }
    Ok(out)
}

pub(crate) fn decode_response(
    bytes: &[u8],
    request: Request,
) -> Result<Observation, StorageRpcPayloadError> {
    if !matches!(bytes.len(), REPLY_HEADER_BYTES | MAX_REPLY_BYTES) {
        return Err(invalid());
    }
    let mut input = StorageRpcDecoder::new(bytes);
    read_header(&mut input, b"PBRR")?;
    if input.read_exact(32)? != checksum::sha256::digest(&request.encode()) {
        return Err(invalid());
    }
    let result = match input.read_u8()? {
        0 => Observation::NoPendingEvidence,
        1 => Observation::OriginalSourcePending,
        tag @ 2..=4 => {
            let phase = match tag {
                2 => PeeringSuccessorPhase::Installed,
                3 => PeeringSuccessorPhase::PublicationStarted,
                _ => PeeringSuccessorPhase::Applied,
            };
            let successor = read_identity(&mut input)?;
            let state =
                decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
            validate_successor(request, successor, state, phase)?;
            Observation::Successor {
                successor,
                prefix: PgMetadataProof::from_carriers(
                    state.applied_log_index,
                    state.applied_log_hash,
                    state.state_digest,
                ),
                phase,
            }
        }
        _ => return Err(invalid()),
    };
    input.finish()?;
    Ok(result)
}

pub(super) fn validate_successor(
    request: Request,
    successor: PendingMetadataCommandObservation,
    state: MetadataCommandReplicaState,
    phase: PeeringSuccessorPhase,
) -> Result<(), StorageRpcPayloadError> {
    if successor.cluster_epoch() != request.route.epoch
        || successor.log_index() != 1
        || state.cluster_epoch != request.route.epoch
    {
        return Err(invalid());
    }
    let valid_position = match phase {
        PeeringSuccessorPhase::Installed | PeeringSuccessorPhase::PublicationStarted => {
            state.applied_log_index == 0 && state.applied_log_hash.value() == 0
        }
        PeeringSuccessorPhase::Applied => {
            state.applied_log_index == 1
                && state.applied_log_hash
                    == metadata_command_log_hash(
                        request.route.epoch,
                        request.route.pg,
                        MetadataCommandLogIndex::new(1).expect("successor index is one"),
                        MetadataCommandLogHash::genesis().value(),
                        successor.command_checksum(),
                    )
        }
    };
    if !valid_position {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn read_header(
    input: &mut StorageRpcDecoder<'_>,
    magic: &[u8; 4],
) -> Result<(), StorageRpcPayloadError> {
    if input.read_exact(4)? != magic || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn put_identity(out: &mut Vec<u8>, identity: PendingMetadataCommandObservation) {
    put_u64(out, identity.cluster_epoch().get());
    put_u64(out, identity.log_index());
    put_u64(out, identity.command_checksum());
    out.extend_from_slice(&identity.command_sha256());
}

pub(super) fn read_identity(
    input: &mut StorageRpcDecoder<'_>,
) -> Result<PendingMetadataCommandObservation, StorageRpcPayloadError> {
    Ok(PendingMetadataCommandObservation::new(
        input.read_cluster_epoch()?,
        NonZeroU64::new(input.read_u64()?).ok_or_else(invalid)?,
        input.read_u64()?,
        input
            .read_exact(32)?
            .try_into()
            .expect("fixed digest length"),
    ))
}

#[cfg(test)]
#[path = "complete_peering_abandonment_restart_tests.rs"]
mod tests;
