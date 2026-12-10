// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Test-only grammar for the bucket-side release exchange. These methods
//! perform shape validation and correlation only, not issuer authentication,
//! PG admission, or proof release.

use super::{complete_peering_finalizer_preparation as preparation, *};

const VERSION: u16 = 1;
const HEADER_BYTES: usize = 6;
const EVIDENCE_OFFSET: usize = HEADER_BYTES + preparation::REQUEST_BYTES;
pub(crate) const MAX_REQUEST_BYTES: usize = EVIDENCE_OFFSET + preparation::MAX_RESPONSE_BYTES;
const REPLY_BYTES: usize = HEADER_BYTES + 32;
const _: () = assert!(MAX_REQUEST_BYTES <= 4096);

// A release subject contains sensitive proof material. No Debug or raw
// proof mutator. Decoding does not confer any authority to use it.
pub(crate) struct Request {
    evidence: preparation::Evidence,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering finalizer release")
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
    pub(crate) fn from_evidence(evidence: preparation::Evidence) -> Self {
        Self { evidence }
    }

    pub(crate) fn encode(
        &self,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        Self::encode_evidence(&self.evidence, topology)
    }

    pub(crate) fn encode_evidence(
        evidence: &preparation::Evidence,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        Self::encode_correlated(
            evidence.request(),
            evidence.bucket_target(),
            evidence.proof(),
            topology,
        )
    }

    pub(super) fn encode_correlated(
        prepare: preparation::Request,
        target: preparation::BucketTarget,
        proof: &BucketWriteReservationProof,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let preparation = prepare.encode()?;
        let evidence = prepare.encode_response(target, proof, topology)?;
        let mut out = Vec::with_capacity(EVIDENCE_OFFSET + evidence.len());
        out.extend_from_slice(b"PFLQ");
        put_u16(&mut out, VERSION);
        out.extend(preparation);
        out.extend(evidence);
        Ok(out)
    }

    pub(crate) fn decode(
        bytes: &[u8],
        topology: &crate::PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        if !(EVIDENCE_OFFSET..=MAX_REQUEST_BYTES).contains(&bytes.len()) {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFLQ")?;
        let prepare = preparation::Request::decode(input.read_exact(preparation::REQUEST_BYTES)?)?;
        let evidence = prepare.decode_response(&bytes[EVIDENCE_OFFSET..], topology)?;
        Ok(Self::from_evidence(evidence))
    }

    pub(crate) fn subject(
        &self,
    ) -> (
        preparation::Request,
        preparation::BucketTarget,
        &BucketName,
        ClusterEpoch,
    ) {
        let (bucket, epoch) = self.evidence.proof_route_subject();
        (
            self.evidence.request(),
            self.evidence.bucket_target(),
            bucket,
            epoch,
        )
    }

    pub(crate) fn proof(&self) -> &BucketWriteReservationProof {
        self.evidence.proof()
    }

    /// Correlation only. A real receiver may return this payload only after
    /// its own authorization and confirmed exact release (or exact absence).
    pub(crate) fn encode_confirmation(
        &self,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let mut out = Vec::with_capacity(REPLY_BYTES);
        out.extend_from_slice(b"PFLR");
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&checksum::sha256::digest(&self.encode(topology)?));
        Ok(out)
    }

    pub(crate) fn require_confirmation(
        &self,
        bytes: &[u8],
        topology: &crate::PgTopology,
    ) -> Result<(), StorageRpcPayloadError> {
        if bytes.len() != REPLY_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFLR")?;
        if input.read_exact(32)? != checksum::sha256::digest(&self.encode(topology)?) {
            return Err(invalid());
        }
        input.finish()
    }
}

#[cfg(test)]
#[path = "complete_peering_finalizer_release_tests.rs"]
mod tests;
