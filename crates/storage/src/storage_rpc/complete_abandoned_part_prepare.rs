// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate read-only preparation framing, not installation authority. Kind
//! 187 selects it only on candidate-test receivers. The receiver must validate
//! the complete source against its exact unstarted tombstone/pending slot and
//! derive cleanup from durable owner/session state under primary serialization.
//! The owning sender must retain the source, session, first cutoff and history;
//! returned bytes cannot substitute for either admission or that custody.
//! Command bodies are opaque here: the admitted owner must separately decode
//! them, validate their reported checksums, and require the cleanup's index to
//! follow the returned prefix with the exact retained source context.
use super::*;
use super::{complete_applied as command, complete_settled_prefix as route};
use crate::metadata_command::MetadataCommandLogIndex;

const MAGIC: &[u8; 4] = b"APCQ";
const REPLY: &[u8; 4] = b"APCR";
const VERSION: u16 = 1;
pub(crate) const MAX_REQUEST_BYTES: usize = 6
    + route::REQUEST_BYTES
    + 8
    + 8
    + 4
    + crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES;
const RESPONSE_HEADER_BYTES: usize = 6 + 32 + 8 + route::RESPONSE_BYTES + 32;
pub(crate) const MAX_RESPONSE_BYTES: usize = RESPONSE_HEADER_BYTES + command::MAX_REQUEST_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) route: route::Request,
    pub(crate) source_index: MetadataCommandLogIndex,
    pub(crate) source_checksum: u64,
    pub(crate) source: &'a [u8],
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    digest: [u8; 32],
    route: route::Request,
    source_index: MetadataCommandLogIndex,
}

pub(crate) struct Response<'a> {
    pub(crate) command: command::BorrowedRequest<'a>,
    pub(crate) command_sha256: [u8; 32],
    pub(crate) prefix: MetadataCommandReplicaState,
    pub(crate) cutoff: StorageRpcOperationDeadline,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("abandoned part preparation")
}

fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
    } else {
        Ok(())
    }
}

fn validate(request: &Request<'_>) -> Result<(), StorageRpcPayloadError> {
    if request.route.deadline.portable_wall_valid_until_ms == 0 || request.source.is_empty() {
        return Err(invalid());
    }
    bounded(
        request.source.len(),
        crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES,
    )
}

pub(crate) fn encode_request(
    request: Request<'_>,
) -> Result<EncodedRequest, StorageRpcPayloadError> {
    validate(&request)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&route::encode_request(request.route));
    put_u64(&mut bytes, request.source_index.get());
    put_u64(&mut bytes, request.source_checksum);
    put_bytes(&mut bytes, request.source);
    Ok(EncodedRequest {
        digest: complete_stream_allocation::digest(&bytes),
        bytes,
        route: request.route,
        source_index: request.source_index,
    })
}

pub(crate) fn decode_request(bytes: &[u8]) -> Result<Request<'_>, StorageRpcPayloadError> {
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let route = route::decode_request(input.read_exact(route::REQUEST_BYTES)?)?;
    let source_index = MetadataCommandLogIndex::new(input.read_u64()?).ok_or_else(invalid)?;
    let source_checksum = input.read_u64()?;
    let len = input.read_u32()? as usize;
    bounded(
        len,
        crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES,
    )?;
    let source = input.read_exact(len)?;
    input.finish()?;
    let request = Request {
        route,
        source_index,
        source_checksum,
        source,
    };
    validate(&request)?;
    Ok(request)
}

impl EncodedRequest {
    pub(crate) fn route(&self) -> route::Request {
        self.route
    }
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    fn require_response(
        &self,
        prefix: MetadataCommandReplicaState,
        prepared: &command::BorrowedRequest<'_>,
        cutoff: StorageRpcOperationDeadline,
    ) -> Result<(), StorageRpcPayloadError> {
        if prefix.cluster_epoch != self.route.epoch
            || prefix.applied_log_index < self.source_index.get()
            || prefix
                .applied_log_index
                .checked_add(1)
                .and_then(MetadataCommandLogIndex::new)
                .is_none()
            || prepared.node_id != self.route.node
            || prepared.epoch != self.route.epoch
            || prepared.pg_id != self.route.pg
            || cutoff.portable_wall_valid_until_ms == 0
            || cutoff.portable_wall_valid_until_ms
                > self.route.deadline.portable_wall_valid_until_ms
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn decode_response<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<Response<'a>, StorageRpcPayloadError> {
        bounded(bytes.len(), MAX_RESPONSE_BYTES)?;
        let mut input = StorageRpcDecoder::new(bytes);
        if input.read_exact(4)? != REPLY
            || input.read_u16()? != VERSION
            || input.read_exact(32)? != self.digest
        {
            return Err(invalid());
        }
        let cutoff = StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: input.read_u64()?,
        };
        let prefix = route::decode_response(input.read_exact(route::RESPONSE_BYTES)?, self.route)?;
        let command_sha256 = input.read_exact(32)?.try_into().map_err(|_| invalid())?;
        let command = command::decode(&bytes[RESPONSE_HEADER_BYTES..])?;
        self.require_response(prefix, &command, cutoff)?;
        if command_sha256 != complete_stream_allocation::digest(command.command) {
            return Err(invalid());
        }
        Ok(Response {
            command,
            command_sha256,
            prefix,
            cutoff,
        })
    }
}

pub(crate) fn encode_response(
    request: &EncodedRequest,
    prefix: MetadataCommandReplicaState,
    prepared: command::BorrowedRequest<'_>,
    cutoff: StorageRpcOperationDeadline,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    request.require_response(prefix, &prepared, cutoff)?;
    let command_bytes = prepared.command;
    let body = command::encode(prepared)?;
    let digest = complete_stream_allocation::digest(command_bytes);
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&request.digest);
    put_u64(&mut bytes, cutoff.portable_wall_valid_until_ms);
    bytes.extend_from_slice(&route::encode_response(request.route, prefix));
    bytes.extend_from_slice(&digest);
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

#[cfg(test)]
#[path = "complete_abandoned_part_prepare_tests.rs"]
mod tests;
