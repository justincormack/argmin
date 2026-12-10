// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate read/prepare response with storage-selected request facts. Kind 199
//! selects it only through the test-gated receiver. Deserialization yields descriptions, never
//! installation authority; the receiver must park the exact preparation under
//! the original primary section before replying.
use super::*;
use super::{complete_settled_prefix as route, complete_stream_introduction as prepare};

const MAGIC: &[u8; 4] = b"SICQ";
const REPLY: &[u8; 4] = b"SICR";
const VERSION: u16 = 1;
const MAX_LOGICAL_BYTES: usize = STORAGE_RPC_MAX_OBJECT_METADATA_COMMAND_BUILD_REQUEST_PAYLOAD_LEN;
const MAX_SNAPSHOT_BYTES: usize = STORAGE_RPC_MAX_OBJECT_METADATA_COMMAND_BUILD_REQUEST_PAYLOAD_LEN;
pub(crate) const MAX_REQUEST_BYTES: usize =
    6 + route::REQUEST_BYTES + 4 + MAX_LOGICAL_BYTES + 9 + STORAGE_RPC_BUCKET_WRITE_RECORD_MAX_LEN;
pub(crate) const MAX_RESPONSE_BYTES: usize =
    6 + 32 + 4 + MAX_SNAPSHOT_BYTES + 4 + prepare::MAX_RESPONSE_BYTES;
const _: () = assert!(MAX_REQUEST_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);
const _: () = assert!(MAX_RESPONSE_BYTES + 6 <= STORAGE_RPC_MAX_PAYLOAD_LEN);

#[derive(Clone)]
pub(crate) struct Request {
    pub(crate) route: route::Request,
    pub(crate) logical: CreateStreamUploadReq,
    pub(crate) cleanup_after: Option<u64>,
    pub(crate) proof: BucketWriteReservationProof,
}

/// Logical facts only. There is deliberately no unchecked-current-object arm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Snapshot {
    PutObject(Option<StoredObject>),
    UploadPart(MultipartUploadRecord),
}

impl Snapshot {
    pub(crate) fn precondition(&self) -> StorageRpcCreateStreamUploadPrecondition {
        match self {
            Self::PutObject(current) => StorageRpcCreateStreamUploadPrecondition::PutObject {
                expected_current: current.clone(),
            },
            Self::UploadPart(upload) => StorageRpcCreateStreamUploadPrecondition::UploadPart {
                expected_upload: upload.clone(),
            },
        }
    }
    fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        let mut input = StorageRpcDecoder::new(bytes);
        let result = match input.read_create_stream_upload_precondition()? {
            StorageRpcCreateStreamUploadPrecondition::PutObject { expected_current } => {
                Self::PutObject(expected_current)
            }
            StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } => {
                Self::UploadPart(expected_upload)
            }
            StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {} => {
                return Err(invalid())
            }
        };
        input.finish()?;
        Ok(result)
    }
}

pub(crate) struct EncodedRequest {
    bytes: Vec<u8>,
    logical: Request,
    digest: [u8; 32],
}

pub(crate) struct Response<'a> {
    pub(crate) snapshot: Snapshot,
    pub(crate) preparation: prepare::EncodedRequest,
    pub(crate) preparation_response: &'a [u8],
    pub(crate) prepared: prepare::Response<'a>,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("stream introduction decision")
}
fn bounded(len: usize, limit: usize) -> Result<(), StorageRpcPayloadError> {
    if len > limit {
        return Err(StorageRpcPayloadError::PayloadTooLarge { len, limit });
    }
    Ok(())
}
fn read_bounded<'a>(
    input: &mut StorageRpcDecoder<'a>,
    limit: usize,
) -> Result<&'a [u8], StorageRpcPayloadError> {
    let len = input.read_u32()? as usize;
    bounded(len, limit)?;
    input.read_exact(len)
}

pub(crate) fn encode_request(request: &Request) -> Result<EncodedRequest, StorageRpcPayloadError> {
    prepare::validate_subject(
        request.route,
        &request.logical,
        request.cleanup_after,
        &request.proof,
    )?;
    let mut logical = Vec::new();
    put_create_stream_upload_req(&mut logical, &request.logical);
    bounded(logical.len(), MAX_LOGICAL_BYTES)?;
    let mut bytes = MAGIC.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&route::encode_request(request.route));
    put_bytes(&mut bytes, &logical);
    put_optional_u64(&mut bytes, request.cleanup_after);
    put_bucket_write_reservation_proof(&mut bytes, &request.proof);
    bounded(bytes.len(), MAX_REQUEST_BYTES)?;
    Ok(EncodedRequest {
        digest: complete_stream_allocation::digest(&bytes),
        bytes,
        logical: request.clone(),
    })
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
    let proof = input.read_bucket_write_reservation_proof()?;
    input.finish()?;
    prepare::validate_subject(route, &logical, cleanup_after, &proof)?;
    Ok(Request {
        route,
        logical,
        cleanup_after,
        proof,
    })
}

impl EncodedRequest {
    pub(crate) fn upload_id(&self) -> Option<&crate::UploadId> {
        match &self.logical.logical.target {
            crate::StreamUploadTarget::PutObject => None,
            crate::StreamUploadTarget::UploadPart { upload_id, .. } => Some(upload_id),
        }
    }

    pub(crate) fn route(&self) -> route::Request {
        self.logical.route
    }
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Reconstruct the existing preparation identity using the receiver's exact
    /// facts, never a caller-selected replacement for an accepted response.
    pub(crate) fn preparation(
        &self,
        snapshot: &Snapshot,
    ) -> Result<prepare::EncodedRequest, StorageRpcPayloadError> {
        prepare::encode_request(&prepare::Request {
            route: self.logical.route,
            logical: self.logical.logical.clone(),
            cleanup_after: self.logical.cleanup_after,
            precondition: snapshot.precondition(),
            proof: self.logical.proof.clone(),
        })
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
        let snapshot = Snapshot::decode(read_bounded(&mut input, MAX_SNAPSHOT_BYTES)?)?;
        let preparation = self.preparation(&snapshot)?;
        let preparation_response = read_bounded(&mut input, prepare::MAX_RESPONSE_BYTES)?;
        input.finish()?;
        // SINR's SHA binds the entire reconstructed SINQ, including the facts,
        // proof and logical input. Its own cutoff may only shorten this request.
        let prepared = preparation.decode_response(preparation_response)?;
        Ok(Response {
            snapshot,
            preparation,
            preparation_response,
            prepared,
        })
    }
}

pub(crate) fn encode_response(
    request: &EncodedRequest,
    snapshot: &Snapshot,
    preparation_response: &[u8],
) -> Result<Vec<u8>, StorageRpcPayloadError> {
    let preparation = request.preparation(snapshot)?;
    preparation.decode_response(preparation_response)?;
    let mut facts = Vec::new();
    put_create_stream_upload_precondition(&mut facts, &snapshot.precondition());
    bounded(facts.len(), MAX_SNAPSHOT_BYTES)?;
    let mut bytes = REPLY.to_vec();
    put_u16(&mut bytes, VERSION);
    bytes.extend_from_slice(&request.digest);
    put_bytes(&mut bytes, &facts);
    put_bytes(&mut bytes, preparation_response);
    bounded(bytes.len(), MAX_RESPONSE_BYTES)?;
    Ok(bytes)
}

#[cfg(test)]
pub(crate) fn test_prepared_command(bytes: &[u8]) -> super::complete_applied::BorrowedRequest<'_> {
    let mut input = StorageRpcDecoder::new(bytes);
    assert_eq!(input.read_exact(4).unwrap(), REPLY);
    assert_eq!(input.read_u16().unwrap(), VERSION);
    input.read_exact(32).unwrap();
    read_bounded(&mut input, MAX_SNAPSHOT_BYTES).unwrap();
    let prepared = read_bounded(&mut input, prepare::MAX_RESPONSE_BYTES).unwrap();
    input.finish().unwrap();
    super::complete_applied::decode(&prepared[prepare::RESPONSE_HEADER_BYTES..]).unwrap()
}

#[cfg(test)]
#[path = "complete_stream_introduction_decision_tests.rs"]
mod tests;
