// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Positive-only candidate retirement carrier. It does not interpret an
//! absent slot or receipt as success and never yields a store-minted report.

use super::{complete_peering_abandonment_restart as restart, *};
use crate::control_plane::PendingMetadataCommandObservation;
#[cfg(test)]
use crate::node_runtime::PeeringRetirementReport;
use crate::node_runtime::PeeringSuccessorPhase;

pub(crate) const REQUEST_BYTES: usize = restart::REQUEST_BYTES;
const REPLY_BYTES: usize = 6 + 32 + 56 + 34;

#[derive(Clone, Copy)]
pub(crate) struct Request(restart::Request);

impl Request {
    pub(crate) fn from_restart(request: restart::Request) -> Self {
        Self(request)
    }

    pub(crate) fn subject(self) -> restart::Request {
        self.0
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        self.0.encode_with_magic(b"PTRQ")
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        restart::Request::decode_with_magic(bytes, b"PTRQ").map(Self)
    }

    #[cfg(test)]
    pub(crate) fn respond(
        self,
        report: PeeringRetirementReport,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let (pg, source, successor, state) = report.parts();
        self.respond_parts(pg, source, successor, state)
    }

    fn respond_parts(
        self,
        pg: PgId,
        source: crate::control_plane::PendingMetadataCommandRecovery,
        successor: PendingMetadataCommandObservation,
        state: MetadataCommandReplicaState,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        if self.0.route().pg != pg || self.0.source() != source {
            return Err(invalid());
        }
        restart::validate_successor(self.0, successor, state, PeeringSuccessorPhase::Applied)?;
        let mut out = Vec::with_capacity(REPLY_BYTES);
        out.extend_from_slice(b"PTRR");
        put_u16(&mut out, 1);
        out.extend_from_slice(&checksum::sha256::digest(&self.encode()));
        restart::put_identity(&mut out, successor);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse { state },
        ));
        Ok(out)
    }

    pub(crate) fn decode_reply(self, bytes: &[u8]) -> Result<Observation, StorageRpcPayloadError> {
        if bytes.len() != REPLY_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        restart::read_header(&mut input, b"PTRR")?;
        if input.read_exact(32)? != checksum::sha256::digest(&self.encode()) {
            return Err(invalid());
        }
        let successor = restart::read_identity(&mut input)?;
        let state = decode_metadata_command_state_response(input.read_exact(34)?)?.state;
        input.finish()?;
        restart::validate_successor(self.0, successor, state, PeeringSuccessorPhase::Applied)?;
        Ok(Observation { successor, state })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Observation {
    pub(crate) successor: PendingMetadataCommandObservation,
    pub(crate) state: MetadataCommandReplicaState,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering terminal retirement observation")
}

#[path = "complete_peering_retirement_tests.rs"]
#[cfg(test)]
mod tests;
