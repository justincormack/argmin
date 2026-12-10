// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Logical stream introduction preparation, not command minting authority.
//! The candidate receiver retains its exact response in the original primary
//! session before replying. Kind 197 selects it only behind the test gate.
use super::*;
use super::{complete_applied as command, complete_settled_prefix as route};

const MAGIC: &[u8; 4] = b"SINQ";
const REPLY: &[u8; 4] = b"SINR";
const VERSION: u16 = 1;
// Separately bound the logical request and expected metadata. A preparation
// carries both, in addition to its proof; the encoded-command cap is not a
// valid cap for the complete request-only overhead.
const MAX_LOGICAL_BYTES: usize = STORAGE_RPC_MAX_OBJECT_METADATA_COMMAND_BUILD_REQUEST_PAYLOAD_LEN;
const MAX_PRECONDITION_BYTES: usize =
    STORAGE_RPC_MAX_OBJECT_METADATA_COMMAND_BUILD_REQUEST_PAYLOAD_LEN;
pub(crate) const MAX_REQUEST_BYTES: usize = 6
    + route::REQUEST_BYTES
    + 4
    + MAX_LOGICAL_BYTES
    + 9
    + 4
    + MAX_PRECONDITION_BYTES
    + STORAGE_RPC_BUCKET_WRITE_RECORD_MAX_LEN;
pub(super) const RESPONSE_HEADER_BYTES: usize = 6 + 32 + 32 + 8;
pub(crate) const MAX_RESPONSE_BYTES: usize = RESPONSE_HEADER_BYTES + command::MAX_REQUEST_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Clone)]
pub(crate) struct Request {
    pub(crate) route: route::Request,
    pub(crate) logical: CreateStreamUploadReq,
    pub(crate) cleanup_after: Option<u64>,
    pub(crate) precondition: StorageRpcCreateStreamUploadPrecondition,
    pub(crate) proof: BucketWriteReservationProof,
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    route: route::Request,
    digest: [u8; 32],
}

pub(crate) struct Response<'a> {
    pub(crate) command: command::BorrowedRequest<'a>,
    pub(crate) command_sha256: [u8; 32],
    pub(crate) cutoff: StorageRpcOperationDeadline,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream introduction preparation")
}
fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        Err(StorageRpcPayloadError::PayloadTooLarge { len, limit })
    } else {
        Ok(())
    }
}

fn validate(request: &Request) -> Result<(), StorageRpcPayloadError> {
    let logical = &request.logical;
    match (&logical.target, &request.precondition) {
        (
            StreamUploadTarget::PutObject,
            StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {},
        ) => {}
        (
            StreamUploadTarget::PutObject,
            StorageRpcCreateStreamUploadPrecondition::PutObject { expected_current },
        ) => {
            if expected_current.as_ref().is_some_and(|object| {
                object.bucket() != &logical.bucket || object.key() != &logical.key
            }) {
                return Err(invalid());
            }
        }
        (
            StreamUploadTarget::UploadPart {
                upload_id,
                part_number,
            },
            StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload },
        ) => {
            if !(1..=10_000).contains(part_number)
                || expected_upload.upload_id != *upload_id
                || expected_upload.bucket != logical.bucket
                || expected_upload.key != logical.key
                || expected_upload.state != UploadState::InProgress
                || expected_upload.encryption != logical.encryption
            {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    };
    validate_subject(
        request.route,
        logical,
        request.cleanup_after,
        &request.proof,
    )
}

// Shared logical/proof contract for preparation with caller-supplied facts and
// the candidate preparation which returns storage-loaded facts. No authority
// or decoded command is produced by either framing validator.
pub(super) fn validate_subject(
    route: route::Request,
    logical: &CreateStreamUploadReq,
    cleanup_after: Option<u64>,
    proof: &BucketWriteReservationProof,
) -> Result<(), StorageRpcPayloadError> {
    let operation = match logical.target {
        StreamUploadTarget::PutObject => {
            crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
        }
        StreamUploadTarget::UploadPart { part_number, .. } => {
            if !(1..=10_000).contains(&part_number) {
                return Err(invalid());
            }
            crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
        }
    };
    if !proof.matches_exact_mutation_subject(
        route.epoch,
        &logical.bucket,
        operation,
        Some(logical.key.as_str()),
    ) || !(1..=256).contains(&proof.reservation_id.len())
        || !(1..=256).contains(&proof.owner_token.len())
        || proof.reservation_id.starts_with('\0')
        || proof.owner_token.starts_with('\0')
        || proof.bucket_incarnation_generation == 0
        || proof.bucket_execution_generation < proof.bucket_incarnation_generation
        || proof.bucket_execution_generation > i64::MAX as u64
        || proof.cluster_epoch.get() > i64::MAX as u64
        || proof.lease_deadline <= proof.created_at
        || proof.lease_deadline > i64::MAX as u64
        || route.deadline.portable_wall_valid_until_ms == 0
        || cleanup_after.is_some_and(|v| v > i64::MAX as u64)
    {
        return Err(invalid());
    }
    // No clock checks: the receiver must intersect this absolute conservative
    // cutoff with its own route authority and bind it once to monotonic time.
    Ok(())
}

pub(crate) fn encode_request(request: &Request) -> Result<EncodedRequest, StorageRpcPayloadError> {
    validate(request)?;
    let mut logical = Vec::new();
    put_create_stream_upload_req(&mut logical, &request.logical);
    bounded(logical.len(), MAX_LOGICAL_BYTES)?;
    let mut precondition = Vec::new();
    put_create_stream_upload_precondition(&mut precondition, &request.precondition);
    bounded(precondition.len(), MAX_PRECONDITION_BYTES)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&route::encode_request(request.route));
    put_bytes(&mut bytes, &logical);
    put_optional_u64(&mut bytes, request.cleanup_after);
    put_bytes(&mut bytes, &precondition);
    put_bucket_write_reservation_proof(&mut bytes, &request.proof);
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    Ok(EncodedRequest {
        digest: complete_stream_allocation::digest(&bytes),
        route: request.route,
        bytes,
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
pub(crate) fn decode_request(bytes: &[u8]) -> Result<Request, StorageRpcPayloadError> {
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    let mut input = StorageRpcDecoder::new(bytes);
    if input.read_exact(4)? != MAGIC || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    let route = route::decode_request(input.read_exact(route::REQUEST_BYTES)?)?;
    let mut nested = StorageRpcDecoder::new(read_bounded(&mut input, MAX_LOGICAL_BYTES)?);
    let logical = nested.read_create_stream_upload_req()?;
    nested.finish()?;
    let cleanup_after = input.read_optional_u64()?;
    let mut nested = StorageRpcDecoder::new(read_bounded(&mut input, MAX_PRECONDITION_BYTES)?);
    let precondition = nested.read_create_stream_upload_precondition()?;
    nested.finish()?;
    let proof = input.read_bucket_write_reservation_proof()?;
    input.finish()?;
    let request = Request {
        route,
        logical,
        cleanup_after,
        precondition,
        proof,
    };
    validate(&request)?;
    Ok(request)
}

fn require_reply(
    primary: route::Request,
    reply: &command::BorrowedRequest<'_>,
    cutoff: StorageRpcOperationDeadline,
) -> Result<(), StorageRpcPayloadError> {
    if primary.node != reply.node_id
        || primary.pg != reply.pg_id
        || primary.epoch != reply.epoch
        || cutoff.portable_wall_valid_until_ms == 0
        || cutoff.portable_wall_valid_until_ms > primary.deadline.portable_wall_valid_until_ms
    {
        return Err(invalid());
    }
    Ok(())
}
pub(crate) fn encode_response(
    request: &EncodedRequest,
    prepared: command::BorrowedRequest<'_>,
    cutoff: StorageRpcOperationDeadline,
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    require_reply(request.route, &prepared, cutoff)?;
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&request.digest);
    bytes.extend_from_slice(&complete_stream_allocation::digest(prepared.command));
    put_u64(&mut bytes, cutoff.portable_wall_valid_until_ms);
    bytes.extend_from_slice(&command::encode(prepared)?);
    Ok(bytes)
}
impl EncodedRequest {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub(crate) fn route(&self) -> route::Request {
        self.route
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
        let command_sha256 = input.read_exact(32)?.try_into().map_err(|_| invalid())?;
        let cutoff = StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: input.read_u64()?,
        };
        let command = command::decode(&bytes[RESPONSE_HEADER_BYTES..])?;
        require_reply(self.route, &command, cutoff)?;
        if command_sha256 != complete_stream_allocation::digest(command.command) {
            return Err(invalid());
        }
        Ok(Response {
            command,
            command_sha256,
            cutoff,
        })
    }
}

#[cfg(test)]
#[path = "complete_stream_introduction_tests.rs"]
pub(super) mod tests;
