// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Decoding neither authenticates a storage process
//! nor authorizes replica apply. The contextual successor carries the old
//! command; do not transmit a second independently supplied source body.

use super::*;
use crate::control_plane::{
    AuthorityIncarnation, PendingMetadataCommandObservation, PendingMetadataCommandRecovery,
};
use crate::metadata_command::{
    context_carrier::MAX_COMPLETE_COMMAND_BYTES, metadata_command_log_hash, MetadataCommandLogIndex,
};
use std::num::NonZeroU64;

const VERSION: u16 = 1;
#[cfg(test)]
const REQUEST_MAGIC: &[u8; 4] = b"PDRQ";
#[cfg(test)]
const REPLY_MAGIC: &[u8; 4] = b"PDRR";
const PROBE_MAGIC: &[u8; 4] = b"PPRQ";
const PROGRESS_MAGIC: &[u8; 4] = b"PPRR";
const PREFIX_BYTES: usize = 34;
const REQUEST_HEADER_BYTES: usize =
    6 + complete_settled_prefix::REQUEST_BYTES + 4 + 8 + 32 + PREFIX_BYTES + 8 + 32 + 8 + 32 + 4;
pub(crate) const MAX_REQUEST_BYTES: usize = REQUEST_HEADER_BYTES + MAX_COMPLETE_COMMAND_BYTES;
const REPLY_BYTES: usize = 6 + 32 + PREFIX_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Clone, Copy)]
pub(crate) struct Request<'a> {
    pub(crate) route: complete_settled_prefix::Request,
    pub(crate) authority: AuthorityIncarnation,
    pub(crate) cohort: [u8; 32],
    pub(crate) source: PendingMetadataCommandRecovery,
    pub(crate) old_prefix: MetadataCommandReplicaState,
    pub(crate) successor_checksum: u64,
    pub(crate) successor_sha256: [u8; 32],
    pub(crate) successor: &'a [u8],
}

#[cfg(test)]
pub(crate) struct PreparedRequest {
    bytes: Vec<u8>,
    request_sha256: [u8; 32],
    target: Target,
}

pub(crate) struct ReceivedRequest<'a> {
    request: Request<'a>,
    request_sha256: [u8; 32],
}

#[cfg(test)]
pub(crate) struct PreparedProbe(PreparedRequest);
pub(crate) struct ReceivedProbe<'a>(ReceivedRequest<'a>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Progress {
    HistoricalTip,
    Applied(MetadataCommandReplicaState),
}

#[derive(Clone, Copy)]
struct Target {
    route: complete_settled_prefix::Request,
    checksum: u64,
    old_prefix: MetadataCommandReplicaState,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering replica delivery")
}

fn read_header(
    input: &mut StorageRpcDecoder<'_>,
    magic: &[u8; 4],
) -> Result<(), StorageRpcPayloadError> {
    if input.read_exact(4)? != magic || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    Ok(())
}

impl Request<'_> {
    fn target(&self) -> Target {
        Target {
            route: self.route,
            checksum: self.successor_checksum,
            old_prefix: self.old_prefix,
        }
    }

    fn validate(&self) -> Result<(), StorageRpcPayloadError> {
        let source = self.source.pending();
        if self.route.node == self.source.reporting_node_id()
            || self.route.deadline.portable_wall_valid_until_ms == 0
            || self.old_prefix.cluster_epoch != source.cluster_epoch()
            || self.old_prefix.cluster_epoch >= self.route.epoch
            || self.old_prefix.applied_log_index != source.log_index()
            || self.old_prefix.applied_log_hash == MetadataCommandLogHash::genesis()
            || self.successor.is_empty()
            || self.successor.len() > MAX_COMPLETE_COMMAND_BYTES
            || checksum::sha256::digest(self.successor) != self.successor_sha256
        {
            return Err(invalid());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn prepare(self) -> Result<PreparedRequest, StorageRpcPayloadError> {
        self.prepare_with_magic(REQUEST_MAGIC)
    }

    #[cfg(test)]
    pub(crate) fn prepare_probe(self) -> Result<PreparedProbe, StorageRpcPayloadError> {
        self.prepare_with_magic(PROBE_MAGIC).map(PreparedProbe)
    }

    #[cfg(test)]
    fn prepare_with_magic(
        self,
        magic: &[u8; 4],
    ) -> Result<PreparedRequest, StorageRpcPayloadError> {
        self.validate()?;
        let mut bytes = Vec::with_capacity(REQUEST_HEADER_BYTES + self.successor.len());
        bytes.extend_from_slice(magic);
        put_u16(&mut bytes, VERSION);
        bytes.extend_from_slice(&complete_settled_prefix::encode_request(self.route));
        put_u32(&mut bytes, self.source.reporting_node_id().as_u32());
        put_u64(&mut bytes, self.authority.get());
        bytes.extend_from_slice(&self.cohort);
        bytes.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse {
                state: self.old_prefix,
            },
        ));
        put_u64(&mut bytes, self.source.pending().command_checksum());
        bytes.extend_from_slice(&self.source.pending().command_sha256());
        put_u64(&mut bytes, self.successor_checksum);
        bytes.extend_from_slice(&self.successor_sha256);
        put_bytes(&mut bytes, self.successor);
        let request_sha256 = checksum::sha256::digest(&bytes);
        Ok(PreparedRequest {
            bytes,
            request_sha256,
            target: self.target(),
        })
    }
}

impl<'a> ReceivedRequest<'a> {
    #[cfg(test)]
    pub(crate) fn decode(bytes: &'a [u8]) -> Result<Self, StorageRpcPayloadError> {
        Self::decode_with_magic(bytes, REQUEST_MAGIC)
    }

    fn decode_with_magic(bytes: &'a [u8], magic: &[u8; 4]) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() > MAX_REQUEST_BYTES {
            return Err(StorageRpcPayloadError::PayloadTooLarge {
                len: bytes.len(),
                limit: MAX_REQUEST_BYTES,
            });
        }
        let mut input = StorageRpcDecoder::new(bytes);
        read_header(&mut input, magic)?;
        let route = complete_settled_prefix::decode_request(
            input.read_exact(complete_settled_prefix::REQUEST_BYTES)?,
        )?;
        let primary = NodeId::new(input.read_u32()?);
        let authority = AuthorityIncarnation::new(input.read_u64()?).ok_or_else(invalid)?;
        let cohort = input
            .read_exact(32)?
            .try_into()
            .expect("fixed digest length");
        let old_prefix =
            decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
        let source = PendingMetadataCommandRecovery::new(
            primary,
            PendingMetadataCommandObservation::new(
                old_prefix.cluster_epoch,
                NonZeroU64::new(old_prefix.applied_log_index).ok_or_else(invalid)?,
                input.read_u64()?,
                input
                    .read_exact(32)?
                    .try_into()
                    .expect("fixed digest length"),
            ),
        );
        let successor_checksum = input.read_u64()?;
        let successor_sha256 = input
            .read_exact(32)?
            .try_into()
            .expect("fixed digest length");
        let successor_len = input.read_u32()? as usize;
        let successor = input.read_exact(successor_len)?;
        input.finish()?;
        let request = Request {
            route,
            authority,
            cohort,
            source,
            old_prefix,
            successor_checksum,
            successor_sha256,
            successor,
        };
        request.validate()?;
        Ok(Self {
            request,
            request_sha256: checksum::sha256::digest(bytes),
        })
    }

    pub(crate) fn request(&self) -> Request<'a> {
        self.request
    }

    #[cfg(test)]
    pub(crate) fn encode_confirmation(
        &self,
        applied: MetadataCommandReplicaState,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.request.target().require_applied(applied)?;
        let mut out = Vec::with_capacity(REPLY_BYTES);
        out.extend_from_slice(REPLY_MAGIC);
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&self.request_sha256);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse { state: applied },
        ));
        Ok(out)
    }
}

impl<'a> ReceivedProbe<'a> {
    pub(crate) fn decode(bytes: &'a [u8]) -> Result<Self, StorageRpcPayloadError> {
        ReceivedRequest::decode_with_magic(bytes, PROBE_MAGIC).map(Self)
    }

    pub(crate) fn request(&self) -> Request<'a> {
        self.0.request()
    }

    pub(crate) fn encode_progress(
        &self,
        progress: Progress,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let target = self.0.request.target();
        let (phase, state) = match progress {
            Progress::HistoricalTip => (0, target.old_prefix),
            Progress::Applied(state) => {
                target.require_applied(state)?;
                (1, state)
            }
        };
        let mut out = Vec::with_capacity(REPLY_BYTES + 1);
        out.extend_from_slice(PROGRESS_MAGIC);
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&self.0.request_sha256);
        out.push(phase);
        out.extend_from_slice(&encode_metadata_command_state_response(
            &StorageRpcMetadataCommandStateResponse { state },
        ));
        Ok(out)
    }
}

#[cfg(test)]
impl PreparedProbe {
    pub(crate) fn bytes(&self) -> &[u8] {
        self.0.bytes()
    }

    pub(crate) fn decode_progress(&self, bytes: &[u8]) -> Result<Progress, StorageRpcPayloadError> {
        let mut input = StorageRpcDecoder::new(bytes);
        read_header(&mut input, PROGRESS_MAGIC)?;
        if input.read_exact(32)? != self.0.request_sha256 {
            return Err(invalid());
        }
        let phase = input.read_u8()?;
        let state = decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
        input.finish()?;
        match phase {
            0 if state == self.0.target.old_prefix => Ok(Progress::HistoricalTip),
            1 => {
                self.0.target.require_applied(state)?;
                Ok(Progress::Applied(state))
            }
            _ => Err(invalid()),
        }
    }
}

#[cfg(test)]
impl PreparedRequest {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn decode_confirmation(
        &self,
        bytes: &[u8],
    ) -> Result<MetadataCommandReplicaState, StorageRpcPayloadError> {
        let mut input = StorageRpcDecoder::new(bytes);
        read_header(&mut input, REPLY_MAGIC)?;
        if input.read_exact(32)? != self.request_sha256 {
            return Err(invalid());
        }
        let state = decode_metadata_command_state_response(input.read_exact(PREFIX_BYTES)?)?.state;
        input.finish()?;
        self.target.require_applied(state)?;
        Ok(state)
    }
}

impl Target {
    fn require_applied(
        self,
        state: MetadataCommandReplicaState,
    ) -> Result<(), StorageRpcPayloadError> {
        if state.cluster_epoch != self.route.epoch
            || state.applied_log_index != 1
            || state.applied_log_hash
                != metadata_command_log_hash(
                    self.route.epoch,
                    self.route.pg,
                    MetadataCommandLogIndex::new(1).expect("successor index is one"),
                    MetadataCommandLogHash::genesis().value(),
                    self.checksum,
                )
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "complete_peering_replica_delivery_tests.rs"]
mod tests;
