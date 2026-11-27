// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate UploadPart finalization snapshot framing. These descriptions are
//! comparison evidence, not admission or durable custody. Candidate tests select
//! the admitted receiver and owning sender; live selection remains gated.
use super::complete_window_primary as window;
use super::*;

const MAGIC: &[u8; 4] = b"SUSQ";
const REPLY: &[u8; 4] = b"SUSR";
const VERSION: u16 = 1;
const MAX_RECORD_BYTES: usize = crate::metadata_command::MAX_METADATA_COMMAND_BYTES;
pub(crate) const MAX_REQUEST_BYTES: usize =
    6 + 4 + window::MAX_REQUEST_BYTES + 34 + 8 + 2 * (4 + MAX_RECORD_BYTES);
const RESPONSE_HEADER_BYTES: usize = 42;
pub(super) const MAX_SNAPSHOT_BYTES: usize =
    STORAGE_RPC_MAX_PAYLOAD_LEN - 6 - RESPONSE_HEADER_BYTES;
pub(crate) const MAX_RESPONSE_BYTES: usize = RESPONSE_HEADER_BYTES + MAX_SNAPSHOT_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES < STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) window: window::Request<'a>,
    pub(crate) prefix: MetadataCommandReplicaState,
    pub(crate) session: StreamUploadRecord,
    pub(crate) upload: MultipartUploadRecord,
    pub(crate) part_generation: GenerationId,
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    digest: [u8; 32],
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("confirmed stream UploadPart snapshot")
}

fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
    } else {
        Ok(())
    }
}

fn validate(request: &Request<'_>) -> Result<(), StorageRpcPayloadError> {
    let StreamUploadTarget::UploadPart {
        upload_id,
        part_number,
    } = &request.session.target
    else {
        return Err(invalid());
    };
    if request.prefix.cluster_epoch != request.window.route.epoch
        || request.prefix.applied_log_index == 0
        || request.window.route.deadline.portable_wall_valid_until_ms == 0
        || request.session.bucket_incarnation_generation == 0
        || request.session.state != StreamUploadState::InProgress
        || request.upload.state != UploadState::InProgress
        || request.upload.upload_id != *upload_id
        || !(1..=10_000).contains(part_number)
        || request.session.bucket != request.upload.bucket
        || request.session.key != request.upload.key
        || request.session.encryption != request.upload.encryption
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
    bounded(session.len(), MAX_RECORD_BYTES)?;
    let mut upload = Vec::new();
    put_multipart_upload_record(&mut upload, &request.upload);
    bounded(upload.len(), MAX_RECORD_BYTES)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_bytes(&mut bytes, &window);
    bytes.extend_from_slice(&encode_metadata_command_state_response(
        &StorageRpcMetadataCommandStateResponse {
            state: request.prefix,
        },
    ));
    put_u64(&mut bytes, request.part_generation.get());
    put_bytes(&mut bytes, &session);
    put_bytes(&mut bytes, &upload);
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
    let part_generation = GenerationId::new(input.read_u64()?).ok_or_else(invalid)?;
    let len = input.read_u32()? as usize;
    bounded(len, MAX_RECORD_BYTES)?;
    let mut record = StorageRpcDecoder::new(input.read_exact(len)?);
    let session = record.read_stream_upload_record()?;
    record.finish()?;
    let len = input.read_u32()? as usize;
    bounded(len, MAX_RECORD_BYTES)?;
    let mut record = StorageRpcDecoder::new(input.read_exact(len)?);
    let upload = record.read_multipart_upload_record()?;
    record.finish()?;
    input.finish()?;
    let request = Request {
        window,
        prefix,
        session,
        upload,
        part_generation,
    };
    validate(&request)?;
    Ok(request)
}

fn require_snapshot(
    request: &Request<'_>,
    snapshot: &StreamUploadPartStorageSnapshot,
) -> Result<(), StorageRpcPayloadError> {
    let auth = &snapshot.auth_snapshot;
    // Only renewable session proof lease fields may differ. MPU comparison is
    // exact, including provisional encryption, owner, metadata and generation.
    if !request.session.has_same_stable_identity(&auth.session)
        || request.upload != auth.upload
        || request.part_generation != snapshot.part_generation_id
        || auth.existing_part_generation != snapshot.existing_part.as_ref().map(|p| p.generation)
        || (snapshot.existing_part.is_none() && !snapshot.displaced_segments.is_empty())
    {
        return Err(invalid());
    }
    let StreamUploadTarget::UploadPart {
        upload_id,
        part_number,
    } = &request.session.target
    else {
        return Err(invalid());
    };
    validate_stream_part_finalize_snapshot_identity(
        &StorageRpcObjectRequest {
            node_id: request.window.route.node,
            cluster_epoch: request.window.route.epoch,
            pg_id: request.window.route.pg,
            bucket: request.session.bucket.clone(),
            key: request.session.key.clone(),
        },
        upload_id,
        &request.session.session_id,
        *part_number,
        snapshot,
    )
}

/// The admitted receiver must derive this snapshot from durable state. Encoding
/// only validates correspondence; it does not confer loading or effect authority.
pub(crate) fn encode_response(
    request: &[u8],
    snapshot: &StreamUploadPartStorageSnapshot,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    require_snapshot(&decode_request(request)?, snapshot)?;
    let mut body = Vec::new();
    put_stream_part_finalize_storage_snapshot(&mut body, snapshot);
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
    ) -> Result<StreamUploadPartStorageSnapshot, StorageRpcPayloadError> {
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
        let mut body = StorageRpcDecoder::new(input.read_exact(len)?);
        let snapshot = body.read_stream_part_finalize_storage_snapshot()?;
        body.finish()?;
        input.finish()?;
        require_snapshot(&decode_request(&self.bytes)?, &snapshot)?;
        Ok(snapshot)
    }
}

#[cfg(test)]
#[path = "complete_stream_part_snapshot_tests.rs"]
mod tests;
