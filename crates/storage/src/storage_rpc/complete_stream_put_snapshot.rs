// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate read-only streamed-PUT snapshot exchange. Framing and exact request
//! correspondence are not admission, window confirmation or publication authority.
//! Only candidate-test dispatch selects the admitted read-only receiver. The
//! consuming remote sender retains original custody; live selection remains gated.
use super::complete_window_primary as window;
use super::*;

const MAGIC: &[u8; 4] = b"SPSQ";
const REPLY: &[u8; 4] = b"SPSR";
const VERSION: u16 = 1;
const MAX_SESSION_BYTES: usize = crate::metadata_command::MAX_METADATA_COMMAND_BYTES;
pub(crate) const MAX_REQUEST_BYTES: usize =
    6 + 4 + window::MAX_REQUEST_BYTES + 34 + 8 + 4 + MAX_SESSION_BYTES;
const RESPONSE_HEADER_BYTES: usize = 42;
const MAX_SNAPSHOT_BYTES: usize = STORAGE_RPC_MAX_PAYLOAD_LEN - 6 - RESPONSE_HEADER_BYTES;
pub(crate) const MAX_RESPONSE_BYTES: usize = RESPONSE_HEADER_BYTES + MAX_SNAPSHOT_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES < STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) window: window::Request<'a>,
    pub(crate) prefix: MetadataCommandReplicaState,
    pub(crate) session: StreamUploadRecord,
    pub(crate) generation: GenerationId,
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    digest: [u8; 32],
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("confirmed stream PUT snapshot")
}
fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
    } else {
        Ok(())
    }
}
fn validate(request: &Request<'_>) -> Result<(), StorageRpcPayloadError> {
    if request.prefix.cluster_epoch != request.window.route.epoch
        || request.prefix.applied_log_index == 0
        || request.window.route.deadline.portable_wall_valid_until_ms == 0
        || request.session.bucket_incarnation_generation == 0
        || request.session.target != StreamUploadTarget::PutObject
        || request.session.state != StreamUploadState::InProgress
    {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn encode_request(
    request: &Request<'_>,
) -> Result<EncodedRequest, StorageRpcPayloadError> {
    validate(request)?;
    let window = window::encode_request(request.window)?;
    let mut session = Vec::new();
    put_stream_upload_record(&mut session, &request.session);
    bounded(session.len(), MAX_SESSION_BYTES)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_bytes(&mut bytes, &window);
    bytes.extend_from_slice(&encode_metadata_command_state_response(
        &StorageRpcMetadataCommandStateResponse {
            state: request.prefix,
        },
    ));
    put_u64(&mut bytes, request.generation.get());
    put_bytes(&mut bytes, &session);
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    Ok(EncodedRequest {
        digest: complete_stream_allocation::digest(&bytes),
        bytes,
    })
}

pub(crate) fn decode_request(bytes: &[u8]) -> Result<Request<'_>, StorageRpcPayloadError> {
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let len = input.read_u32()? as usize;
    bounded(len, window::MAX_REQUEST_BYTES)?;
    let window = window::decode_request(input.read_exact(len)?)?;
    let prefix = decode_metadata_command_state_response(input.read_exact(34)?)?.state;
    let generation = GenerationId::new(input.read_u64()?).ok_or_else(invalid)?;
    let len = input.read_u32()? as usize;
    bounded(len, MAX_SESSION_BYTES)?;
    let mut session = StorageRpcDecoder::new(input.read_exact(len)?);
    let session_record = session.read_stream_upload_record()?;
    session.finish()?;
    input.finish()?;
    let request = Request {
        window,
        prefix,
        session: session_record,
        generation,
    };
    validate(&request)?;
    Ok(request)
}

fn require_snapshot(
    request: &Request<'_>,
    snapshot: &StreamPutFinalizeStorageSnapshot,
) -> Result<(), StorageRpcPayloadError> {
    // Use the same stable-session comparison as embedded finalization: proof
    // lease refresh is not a new identity, but encryption, cursor and cleanup
    // deadline are immutable. The receiver still validates the durable window.
    if !request.session.has_same_stable_identity(&snapshot.session)
        || request.generation != snapshot.generation_id
    {
        return Err(invalid());
    }
    validate_stream_put_finalize_snapshot_identity(
        &StorageRpcObjectRequest {
            node_id: request.window.route.node,
            cluster_epoch: request.window.route.epoch,
            pg_id: request.window.route.pg,
            bucket: request.session.bucket.clone(),
            key: request.session.key.clone(),
        },
        &request.session.session_id,
        snapshot,
    )
}

/// The owning receiver must load these facts under its admitted primary section;
/// this function only checks their wire correspondence, never durable custody.
pub(crate) fn encode_response(
    request: &[u8],
    snapshot: StreamPutFinalizeStorageSnapshot,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    let decoded = decode_request(request)?;
    require_snapshot(&decoded, &snapshot)?;
    let body = encode_stream_put_finalize_snapshot_response(
        &StorageRpcStreamPutFinalizeSnapshotResponse { snapshot },
    )?;
    bounded(body.len(), MAX_SNAPSHOT_BYTES)?;
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&complete_stream_allocation::digest(request));
    put_bytes(&mut bytes, &body);
    Ok(bytes)
}

impl EncodedRequest {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn decode_response(
        &self,
        bytes: &[u8],
    ) -> Result<StreamPutFinalizeStorageSnapshot, StorageRpcPayloadError> {
        bounded(bytes.len(), MAX_RESPONSE_BYTES)?;
        let mut input = StorageRpcDecoder::new(bytes);
        if input.read_exact(4)? != REPLY
            || input.read_u16()? != VERSION
            || input.read_exact(32)? != self.digest
        {
            return Err(invalid());
        }
        let len = input.read_u32()? as usize;
        bounded(len, MAX_SNAPSHOT_BYTES)?;
        let snapshot =
            decode_stream_put_finalize_snapshot_response(input.read_exact(len)?)?.snapshot;
        input.finish()?;
        require_snapshot(&decode_request(&self.bytes)?, &snapshot)?;
        Ok(snapshot)
    }
}

#[cfg(test)]
#[path = "complete_stream_put_snapshot_tests.rs"]
mod tests;
