// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only terminal preparation framing, not command minting or installation
//! authority. The receiver must compare the canonical snapshot digest under its
//! original held section before deriving a command with storage-owned timestamps.
use super::*;
use super::{complete_applied as command, complete_stream_put_snapshot as snapshot};

const MAGIC: &[u8; 4] = b"SPTQ";
const REPLY: &[u8; 4] = b"SPTR";
const VERSION: u16 = 1;
const MAX_INPUT_BYTES: usize = crate::metadata_command::MAX_METADATA_COMMAND_BYTES;
// The snapshot carrier already includes the provisional session and generation.
// No second encryption/size/CRC authority is accepted independently of that row.
pub(crate) const MAX_REQUEST_BYTES: usize =
    6 + 4 + snapshot::MAX_REQUEST_BYTES + 32 + 4 + MAX_INPUT_BYTES;
pub(crate) const MAX_RESPONSE_BYTES: usize = 38 + command::MAX_REQUEST_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES < STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) snapshot_request: &'a [u8],
    pub(crate) snapshot_sha256: [u8; 32],
    pub(crate) commit: StreamPutCommitInput,
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    digest: [u8; 32],
    primary: complete_settled_prefix::Request,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream PUT terminal preparation")
}
fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
    } else {
        Ok(())
    }
}
fn validate(
    request: &Request<'_>,
) -> Result<complete_settled_prefix::Request, StorageRpcPayloadError> {
    let original = snapshot::decode_request(request.snapshot_request)?;
    let provisional = &original.session.encryption;
    if provisional.key_binding() != crate::types::ObjectEncryptionKeyBinding::ProvisionalV1
        || request.commit.encryption.key_binding()
            != crate::types::ObjectEncryptionKeyBinding::ObjectSubjectV2
        || ((request.commit.versioning == BucketVersioningState::Enabled)
            == request.commit.version_id.is_null())
    {
        return Err(invalid());
    }
    // These are comparisons between untrusted descriptions, not a storage-minted
    // capability. The receiver must still load and validate the exact session.
    let subject = crate::ObjectEncryptionSubject::standard_object(
        original.session.bucket_incarnation_generation,
        &original.session.bucket,
        &original.session.key,
        original.generation,
        provisional,
    );
    if !subject.matches_committed_encryption(&request.commit.encryption) {
        return Err(invalid());
    }
    Ok(original.window.route)
}

/// Hash the canonical *nested* finalization snapshot response, excluding SPSR's
/// request digest and the transport success envelope. Both peers use this exact
/// representation; the admitted receiver must rederive it inside its read scope.
pub(crate) fn snapshot_digest(
    snapshot: &StreamPutFinalizeStorageSnapshot,
) -> Result<[u8; 32], StorageRpcPayloadError> {
    let bytes = encode_stream_put_finalize_storage_snapshot(snapshot)?;
    Ok(complete_stream_allocation::digest(&bytes))
}

pub(crate) fn encode_request(
    request: &Request<'_>,
) -> Result<EncodedRequest, StorageRpcPayloadError> {
    let primary = validate(request)?;
    let mut commit = Vec::new();
    put_stream_put_commit_input(&mut commit, &request.commit);
    bounded(commit.len(), MAX_INPUT_BYTES)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_bytes(&mut bytes, request.snapshot_request);
    bytes.extend_from_slice(&request.snapshot_sha256);
    put_bytes(&mut bytes, &commit);
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    Ok(EncodedRequest {
        digest: complete_stream_allocation::digest(&bytes),
        bytes,
        primary,
    })
}

fn read_bounded<'a>(
    input: &mut StorageRpcDecoder<'a>,
    limit: usize,
) -> Result<&'a [u8], StorageRpcPayloadError> {
    let len = input.read_u32()? as usize;
    bounded(len, limit)?;
    input.read_exact(len)
}
pub(crate) fn decode_request(bytes: &[u8]) -> Result<Request<'_>, StorageRpcPayloadError> {
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let snapshot_request = read_bounded(&mut input, snapshot::MAX_REQUEST_BYTES)?;
    let snapshot_sha256 = input.read_exact(32)?.try_into().map_err(|_| invalid())?;
    let commit = read_bounded(&mut input, MAX_INPUT_BYTES)?;
    input.finish()?;
    let mut input = StorageRpcDecoder::new(commit);
    let commit = input.read_stream_put_commit_input()?;
    input.finish()?;
    let request = Request {
        snapshot_request,
        snapshot_sha256,
        commit,
    };
    validate(&request)?;
    Ok(request)
}

fn require_reply(
    primary: complete_settled_prefix::Request,
    reply: &command::BorrowedRequest<'_>,
) -> Result<(), StorageRpcPayloadError> {
    if primary.node != reply.node_id || primary.pg != reply.pg_id || primary.epoch != reply.epoch {
        return Err(invalid());
    }
    Ok(())
}
pub(crate) fn encode_response(
    request: &[u8],
    prepared: command::BorrowedRequest<'_>,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    require_reply(validate(&decode_request(request)?)?, &prepared)?;
    let body = command::encode(prepared)?;
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&complete_stream_allocation::digest(request));
    bytes.extend_from_slice(&body);
    Ok(bytes)
}
impl EncodedRequest {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(crate) fn decode_response<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<command::BorrowedRequest<'a>, StorageRpcPayloadError> {
        bounded(bytes.len(), MAX_RESPONSE_BYTES)?;
        let mut input = StorageRpcDecoder::new(bytes);
        if input.read_exact(4)? != REPLY
            || input.read_u16()? != VERSION
            || input.read_exact(32)? != self.digest
        {
            return Err(invalid());
        }
        let reply = command::decode(&bytes[38..])?;
        require_reply(self.primary, &reply)?;
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "complete_stream_put_prepare_tests.rs"]
mod tests;
