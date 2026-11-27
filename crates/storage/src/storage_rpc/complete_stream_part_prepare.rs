// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only terminal preparation framing, not command minting or installation
//! authority. The receiver must compare the canonical snapshot digest under its
//! original held section before deriving a command with storage-owned timestamps.
use super::*;
use super::{complete_applied as command, complete_stream_part_snapshot as snapshot};

const MAGIC: &[u8; 4] = b"SUTQ";
const REPLY: &[u8; 4] = b"SUTR";
const VERSION: u16 = 1;
// Includes request-only snapshot/proof overhead, not just command size.
pub(crate) const MAX_REQUEST_BYTES: usize = 6
    + 4
    + snapshot::MAX_REQUEST_BYTES
    + 32
    + 16
    + 1
    + 4
    + ChecksumBytes::MAX_LEN
    + STORAGE_RPC_BUCKET_WRITE_RECORD_MAX_LEN;
pub(crate) const MAX_RESPONSE_BYTES: usize = 38 + command::MAX_REQUEST_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES < STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

pub(crate) struct Request<'a> {
    pub(crate) snapshot_request: &'a [u8],
    pub(crate) snapshot_sha256: [u8; 32],
    pub(crate) total_size: u64,
    pub(crate) payload_crc64: u64,
    pub(crate) checksum: Option<ChecksumBytes>,
    pub(crate) proof: BucketWriteReservationProof,
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    digest: [u8; 32],
    primary: complete_settled_prefix::Request,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream UploadPart terminal preparation")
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
    let proof = &request.proof;
    if !proof.matches_exact_mutation_subject(
        original.window.route.epoch,
        &original.session.bucket,
        crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
        Some(original.session.key.as_str()),
    ) || proof.bucket_incarnation_generation != original.session.bucket_incarnation_generation
        || !(1..=256).contains(&proof.reservation_id.len())
        || !(1..=256).contains(&proof.owner_token.len())
        || proof.reservation_id.starts_with('\0')
        || proof.owner_token.starts_with('\0')
        || proof.bucket_execution_generation < proof.bucket_incarnation_generation
        || proof.bucket_execution_generation > i64::MAX as u64
        || proof.cluster_epoch.get() > i64::MAX as u64
        || proof.lease_deadline <= proof.created_at
        || proof.lease_deadline > i64::MAX as u64
        || request.total_size > i64::MAX as u64
    {
        return Err(invalid());
    }
    // No current-clock checks here: only the admitted request owner can enforce
    // the intersection of immutable window, work and reservation authority.
    Ok(original.window.route)
}

/// Hash the canonical nested UploadPart snapshot body, excluding SUSR's request
/// correlation and success envelope. The receiver must reload these exact facts.
pub(crate) fn snapshot_digest(
    snapshot: &StreamUploadPartStorageSnapshot,
) -> Result<[u8; 32], StorageRpcPayloadError> {
    let auth = &snapshot.auth_snapshot;
    let StreamUploadTarget::UploadPart {
        upload_id,
        part_number,
    } = &auth.session.target
    else {
        return Err(invalid());
    };
    validate_stream_part_finalize_snapshot_identity(
        &StorageRpcObjectRequest {
            node_id: NodeId::new(0),
            cluster_epoch: ClusterEpoch::new(1).expect("nonzero"),
            pg_id: PgId::new(0),
            bucket: auth.session.bucket.clone(),
            key: auth.session.key.clone(),
        },
        upload_id,
        &auth.session.session_id,
        *part_number,
        snapshot,
    )?;
    let mut bytes = Vec::new();
    put_stream_part_finalize_storage_snapshot(&mut bytes, snapshot);
    bounded(bytes.len(), snapshot::MAX_SNAPSHOT_BYTES)?;
    Ok(complete_stream_allocation::digest(&bytes))
}

pub(crate) fn encode_request(
    request: &Request<'_>,
) -> Result<EncodedRequest, StorageRpcPayloadError> {
    let primary = validate(request)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    put_bytes(&mut bytes, request.snapshot_request);
    bytes.extend_from_slice(&request.snapshot_sha256);
    put_u64(&mut bytes, request.total_size);
    put_u64(&mut bytes, request.payload_crc64);
    put_optional_bytes(
        &mut bytes,
        request.checksum.as_ref().map(ChecksumBytes::as_slice),
    );
    put_bucket_write_reservation_proof(&mut bytes, &request.proof);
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
    let total_size = input.read_u64()?;
    let payload_crc64 = input.read_u64()?;
    let checksum = match input.read_u8()? {
        0 => None,
        1 => Some(
            ChecksumBytes::new(read_bounded(&mut input, ChecksumBytes::MAX_LEN)?)
                .map_err(invalid_checksum_metadata_error)?,
        ),
        _ => return Err(invalid()),
    };
    let proof = input.read_bucket_write_reservation_proof()?;
    input.finish()?;
    let request = Request {
        snapshot_request,
        snapshot_sha256,
        total_size,
        payload_crc64,
        checksum,
        proof,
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
#[path = "complete_stream_part_prepare_tests.rs"]
mod tests;
