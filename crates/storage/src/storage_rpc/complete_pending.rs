// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Existing pending-envelope outer grammar with candidate complete-command
//! capacity. Borrowed, untrusted framing only; no command decoder or authority.

use super::*;

pub(crate) const REPORTED_PART_ABORT_REQUEST_BYTES: usize =
    complete_settled_prefix::REQUEST_BYTES + 32;

/// Kind 203 is a read-only query about the exact pending command; the input
/// cannot supply a target or any mutable owner fields.
pub(crate) struct ReportedPartAbortRequest {
    pub(crate) route: complete_settled_prefix::Request,
    pub(crate) command_sha256: [u8; 32],
}

impl ReportedPartAbortRequest {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = complete_settled_prefix::encode_request(self.route);
        bytes.extend_from_slice(&self.command_sha256);
        bytes
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() != REPORTED_PART_ABORT_REQUEST_BYTES {
            return Err(invalid(
                "reported UploadPart abort inspection request length",
            ));
        }
        let (route, digest) = bytes.split_at(complete_settled_prefix::REQUEST_BYTES);
        Ok(Self {
            route: complete_settled_prefix::decode_request(route)?,
            command_sha256: digest.try_into().expect("fixed digest length"),
        })
    }
}

/// The successful reply deliberately has no target selector. It binds the
/// assertion that this exact request observed ordinary UploadPart custody.
pub(crate) fn reported_part_abort_confirmation(bytes: &[u8]) -> [u8; 38] {
    let mut response = [0; 38];
    response[..6].copy_from_slice(b"RPAI\x01\x00");
    response[6..].copy_from_slice(&checksum::sha256::digest(bytes));
    response
}

pub(crate) const MAX_RESPONSE_BYTES: usize =
    1 + 8 + 4 + crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES + 1;
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BorrowedPendingResponse<'a> {
    pub(crate) command: Option<(u64, &'a [u8])>,
    pub(crate) publication_started: bool,
}

fn invalid(reason: &'static str) -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope(reason)
}

fn validate_len(len: usize) -> Result<(), StorageRpcPayloadError> {
    if len == 0 || len > crate::metadata_command::context_carrier::MAX_COMPLETE_COMMAND_BYTES {
        return Err(invalid("complete pending command size"));
    }
    Ok(())
}

pub(crate) fn encode(
    command: Option<(u64, &[u8])>,
    publication_started: bool,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    if command.is_none() && publication_started {
        return Err(invalid("absent complete pending publication"));
    }
    let mut out = Vec::new();
    match command {
        None => put_u8(&mut out, 0),
        Some((checksum, bytes)) => {
            validate_len(bytes.len())?;
            put_u8(&mut out, 1);
            put_u64(&mut out, checksum);
            put_bytes(&mut out, bytes);
        }
    }
    put_u8(&mut out, u8::from(publication_started));
    Ok(out)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<BorrowedPendingResponse<'_>, StorageRpcPayloadError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(StorageRpcPayloadError::PayloadTooLarge {
            len: bytes.len(),
            limit: MAX_RESPONSE_BYTES,
        });
    }
    let mut decoder = StorageRpcDecoder::new(bytes);
    let command = match decoder.read_u8()? {
        0 => None,
        1 => {
            let checksum = decoder.read_u64()?;
            let len = decoder.read_u32()? as usize;
            validate_len(len)?;
            Some((checksum, decoder.read_exact(len)?))
        }
        _ => return Err(invalid("complete pending presence tag")),
    };
    let publication_started = match decoder.read_u8()? {
        0 => false,
        1 if command.is_some() => true,
        _ => return Err(invalid("complete pending publication tag")),
    };
    decoder.finish()?;
    Ok(BorrowedPendingResponse {
        command,
        publication_started,
    })
}

#[cfg(test)]
#[path = "complete_pending_tests.rs"]
mod tests;
