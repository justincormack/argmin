// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fixed-size successor handoff payloads. Only a future authenticated
//! outer transport and local durable admission can confer effect authority.

use super::{complete_peering_abandonment_restart as restart, *};
use crate::control_plane::{
    AuthorityIncarnation, PendingMetadataCommandObservation, PgMetadataProof,
};
use crate::node_runtime::{PeeringAbandonmentSuccessorReport, PeeringSuccessorPhase};
use std::num::NonZeroU64;

const VERSION: u16 = 1;
const PREFIX_BYTES: usize = 34;
pub(crate) const REQUEST_BYTES: usize =
    6 + restart::REQUEST_BYTES + 4 * 8 + 32 + 56 + PREFIX_BYTES + 1;
const CONFIRMATION_BYTES: usize = 6 + 32;
const _: () = assert!(REQUEST_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(CONFIRMATION_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) restart: restart::Request,
    pub(crate) authority: AuthorityIncarnation,
    pub(crate) term: NonZeroU64,
    pub(crate) process: NonZeroU64,
    pub(crate) issued_at_ms: u64,
    pub(crate) cohort: [u8; 32],
    pub(crate) successor: PendingMetadataCommandObservation,
    pub(crate) prefix: PgMetadataProof,
    pub(crate) phase: PeeringSuccessorPhase,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering successor handoff")
}

impl Request {
    fn state(self) -> MetadataCommandReplicaState {
        MetadataCommandReplicaState {
            cluster_epoch: self.successor.cluster_epoch(),
            applied_log_index: self.prefix.applied_log_index(),
            applied_log_hash: self.prefix.applied_log_hash(),
            state_digest: self.prefix.state_digest(),
        }
    }

    fn validate(self) -> Result<(), StorageRpcPayloadError> {
        if self.issued_at_ms >= self.restart.route().deadline.portable_wall_valid_until_ms {
            return Err(invalid());
        }
        restart::validate_successor(self.restart, self.successor, self.state(), self.phase)
    }

    pub(crate) fn encode(self) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.validate()?;
        let mut out = Vec::with_capacity(REQUEST_BYTES);
        out.extend_from_slice(b"PSHQ");
        put_u16(&mut out, VERSION);
        out.extend(self.restart.encode());
        for value in [
            self.authority.get(),
            self.term.get(),
            self.process.get(),
            self.issued_at_ms,
        ] {
            put_u64(&mut out, value);
        }
        out.extend_from_slice(&self.cohort);
        restart::put_identity(&mut out, self.successor);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse {
                state: self.state(),
            },
        ));
        out.push(match self.phase {
            PeeringSuccessorPhase::Installed => 1,
            PeeringSuccessorPhase::PublicationStarted => 2,
            PeeringSuccessorPhase::Applied => 3,
        });
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() != REQUEST_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PSHQ")?;
        let restart = restart::Request::decode(input.read_exact(restart::REQUEST_BYTES)?)?;
        let authority = AuthorityIncarnation::new(input.read_u64()?).ok_or_else(invalid)?;
        let term = NonZeroU64::new(input.read_u64()?).ok_or_else(invalid)?;
        let process = NonZeroU64::new(input.read_u64()?).ok_or_else(invalid)?;
        let issued_at_ms = input.read_u64()?;
        let cohort = input
            .read_exact(32)?
            .try_into()
            .expect("fixed cohort length");
        let successor = restart::read_identity(&mut input)?;
        let state = decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
        let phase = match input.read_u8()? {
            1 => PeeringSuccessorPhase::Installed,
            2 => PeeringSuccessorPhase::PublicationStarted,
            3 => PeeringSuccessorPhase::Applied,
            _ => return Err(invalid()),
        };
        input.finish()?;
        if state.cluster_epoch != successor.cluster_epoch() {
            return Err(invalid());
        }
        let request = Self {
            restart,
            authority,
            term,
            process,
            issued_at_ms,
            cohort,
            successor,
            prefix: PgMetadataProof::from_carriers(
                state.applied_log_index,
                state.applied_log_hash,
                state.state_digest,
            ),
            phase,
        };
        request.validate()?;
        Ok(request)
    }

    /// The caller must authenticate the request and obtain this report
    /// from local durable inspection; neither input replaces route admission.
    pub(crate) fn confirm(
        self,
        report: PeeringAbandonmentSuccessorReport,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.require_report(report)?;
        let mut out = Vec::with_capacity(CONFIRMATION_BYTES);
        out.extend_from_slice(b"PSHR");
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&checksum::sha256::digest(&self.encode()?));
        Ok(out)
    }

    pub(crate) fn require_report(
        self,
        report: PeeringAbandonmentSuccessorReport,
    ) -> Result<(), StorageRpcPayloadError> {
        if self.restart.route().pg != report.pg()
            || self.restart.source() != report.source()
            || self.successor != report.successor()
            || self.prefix != report.prefix()
            || self.phase != report.phase()
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Correlation only. A matching payload is not an authenticated reply.
    pub(crate) fn require_confirmation(self, bytes: &[u8]) -> Result<(), StorageRpcPayloadError> {
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PSHR")?;
        if input.read_exact(32)? != checksum::sha256::digest(&self.encode()?) {
            return Err(invalid());
        }
        input.finish()
    }
}

fn header(
    input: &mut StorageRpcDecoder<'_>,
    magic: &[u8; 4],
) -> Result<(), StorageRpcPayloadError> {
    if input.read_exact(4)? != magic || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
#[path = "complete_peering_successor_handoff_tests.rs"]
mod tests;
