// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate retirement correlation. The payload is neither authentication
//! nor bucket release evidence by itself.

use super::{
    complete_peering_finalizer_preparation as preparation,
    complete_peering_finalizer_release as release, *,
};
use std::num::NonZeroU64;

const VERSION: u16 = 1;
const HEADER_BYTES: usize = 6;
pub(super) const REQUEST_BYTES: usize = HEADER_BYTES + preparation::REQUEST_BYTES + 4 + 8 + 4 + 32;
const CONFIRMATION_BYTES: usize = HEADER_BYTES + 32;
const _: () = assert!(REQUEST_BYTES <= 4096);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) preparation: preparation::Request,
    pub(crate) bucket_target: preparation::BucketTarget,
    pub(crate) release_sha256: [u8; 32],
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering finalizer retirement")
}

fn header(
    input: &mut StorageRpcDecoder<'_>,
    magic: &[u8; 4],
) -> Result<(), StorageRpcPayloadError> {
    if input.read_exact(4)? != magic || input.read_u16()? != VERSION {
        return Err(invalid());
    }
    Ok(())
}

impl Request {
    fn validate_target(self) -> Result<(), StorageRpcPayloadError> {
        if self.bucket_target.node == self.preparation.applied.restart.route().node {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn encode(self) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.validate_target()?;
        let mut out = Vec::with_capacity(REQUEST_BYTES);
        out.extend_from_slice(b"PFTQ");
        put_u16(&mut out, VERSION);
        out.extend(self.preparation.encode()?);
        put_u32(&mut out, self.bucket_target.node.as_u32());
        put_u64(&mut out, self.bucket_target.process.get());
        put_u32(&mut out, self.bucket_target.pg.get());
        out.extend_from_slice(&self.release_sha256);
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() != REQUEST_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFTQ")?;
        let preparation =
            preparation::Request::decode(input.read_exact(preparation::REQUEST_BYTES)?)?;
        let bucket_target = preparation::BucketTarget {
            node: NodeId::new(input.read_u32()?),
            process: NonZeroU64::new(input.read_u64()?).ok_or_else(invalid)?,
            pg: PgId::new(input.read_u32()?),
        };
        let release_sha256 = input.read_exact(32)?.try_into().map_err(|_| invalid())?;
        input.finish()?;
        let request = Self {
            preparation,
            bucket_target,
            release_sha256,
        };
        request.validate_target()?;
        Ok(request)
    }

    /// The receiver supplies the proof from the exact durable successor or
    /// retained applied history. The proof itself is not sent back to it.
    pub(crate) fn require_release(
        self,
        proof: &BucketWriteReservationProof,
        topology: &crate::PgTopology,
    ) -> Result<(), StorageRpcPayloadError> {
        let release = release::Request::encode_correlated(
            self.preparation,
            self.bucket_target,
            proof,
            topology,
        )?;
        if checksum::sha256::digest(&release) != self.release_sha256 {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn encode_confirmation(self) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let mut out = Vec::with_capacity(CONFIRMATION_BYTES);
        out.extend_from_slice(b"PFTR");
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&checksum::sha256::digest(&self.encode()?));
        Ok(out)
    }

    pub(crate) fn require_confirmation(self, bytes: &[u8]) -> Result<(), StorageRpcPayloadError> {
        if bytes.len() != CONFIRMATION_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFTR")?;
        if input.read_exact(32)? != checksum::sha256::digest(&self.encode()?) {
            return Err(invalid());
        }
        input.finish()
    }
}

#[cfg(test)]
#[path = "complete_peering_finalizer_retirement_tests.rs"]
mod tests;
