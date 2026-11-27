// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate framing, not an installation capability or nonacceptance proof.
//! Keep the original preparation/cutoff and exact complete command together.
//! The admitted receiver must check its held preparation identity and durable
//! snapshot inside the pending-slot transaction; decoding establishes neither.
use super::*;
use super::{complete_applied as command, complete_stream_part_prepare as preparation};

const MAGIC: &[u8; 4] = b"SUIQ";
const REPLY: &[u8; 4] = b"SUIC";
const VERSION: u16 = 1;
const HEADER_BYTES: usize = 10;
pub(crate) const MAX_REQUEST_BYTES: usize =
    HEADER_BYTES + preparation::MAX_REQUEST_BYTES + command::MAX_REQUEST_BYTES;
pub(crate) const CONFIRMATION_BYTES: usize = 6 + 32;
const _: () = assert!(MAX_REQUEST_BYTES <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(CONFIRMATION_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) preparation: &'a [u8],
    pub(crate) command: command::BorrowedRequest<'a>,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream UploadPart terminal installation")
}

fn validate(request: &Request<'_>) -> Result<(), StorageRpcPayloadError> {
    let prepared = preparation::decode_request(request.preparation)?;
    let route = complete_stream_part_snapshot::decode_request(prepared.snapshot_request)?
        .window
        .route;
    if route.node != request.command.node_id
        || route.pg != request.command.pg_id
        || route.epoch != request.command.epoch
    {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn encode_request(request: Request<'_>) -> Result<Vec<u8>, StorageRpcPayloadError> {
    validate(&request)?;
    let command = command::encode(request.command)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_bytes(&mut bytes, request.preparation);
    bytes.extend_from_slice(&command);
    Ok(bytes)
}

pub(crate) fn decode_request(bytes: &[u8]) -> Result<Request<'_>, StorageRpcPayloadError> {
    if bytes.len() > MAX_REQUEST_BYTES {
        return Err(StorageRpcPayloadError::PayloadTooLarge {
            len: bytes.len(),
            limit: MAX_REQUEST_BYTES,
        });
    }
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let len = input.read_u32()? as usize;
    if len > preparation::MAX_REQUEST_BYTES {
        return Err(StorageRpcPayloadError::PayloadTooLarge {
            len,
            limit: preparation::MAX_REQUEST_BYTES,
        });
    }
    let preparation = input.read_exact(len)?;
    let request = Request {
        preparation,
        command: command::decode(&bytes[HEADER_BYTES + len..])?,
    };
    validate(&request)?;
    Ok(request)
}

/// Exact positive confirmation only. A missing/malformed reply is not evidence
/// that installation did not happen and must not reset the owning sender.
pub(crate) fn confirmation(request: &[u8]) -> Result<Vec<u8>, StorageRpcPayloadError> {
    decode_request(request)?;
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&complete_stream_allocation::digest(request));
    Ok(bytes)
}

pub(crate) fn require_confirmation(
    request: &[u8],
    reply: &[u8],
) -> Result<(), StorageRpcPayloadError> {
    if reply.len() != CONFIRMATION_BYTES || reply != confirmation(request)? {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
#[path = "complete_stream_part_install_tests.rs"]
mod tests;
