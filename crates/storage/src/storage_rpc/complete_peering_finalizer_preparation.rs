// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate payloads only. Correlation and canonical encoding do not
//! authenticate the preparer or authorize a reservation release.

use super::{complete_peering_successor_handoff as handoff, *};
use crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND;
use crate::node_runtime::PeeringSuccessorPhase;
use std::num::NonZeroU64;

const VERSION: u16 = 1;
pub(crate) const REQUEST_BYTES: usize = 6 + 16 + handoff::REQUEST_BYTES;
const PROOF_OFFSET: usize = 6 + 32 + 4 + 8 + 4 + 32;
pub(super) const MAX_RESPONSE_BYTES: usize = PROOF_OFFSET + STORAGE_RPC_BUCKET_WRITE_RECORD_MAX_LEN;
const _: () = assert!(MAX_RESPONSE_BYTES <= 4096);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) applied: handoff::Request,
    pub(crate) nonce: [u8; 16],
}

/// The authority must derive the expected historical target separately
/// from its current map. A payload assertion cannot select its own peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketTarget {
    pub(crate) node: NodeId,
    pub(crate) process: NonZeroU64,
    pub(crate) pg: PgId,
}

// Proof material is deliberately not Debug.
pub(crate) struct Evidence {
    request: Request,
    target: BucketTarget,
    proof: BucketWriteReservationProof,
}

fn invalid() -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope("Peering finalizer preparation")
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
    pub(crate) fn encode(self) -> Result<Vec<u8>, StorageRpcPayloadError> {
        if self.applied.phase != PeeringSuccessorPhase::Applied || self.nonce == [0; 16] {
            return Err(invalid());
        }
        let mut out = Vec::with_capacity(REQUEST_BYTES);
        out.extend_from_slice(b"PFRQ");
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&self.nonce);
        out.extend(self.applied.encode()?);
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageRpcPayloadError> {
        if bytes.len() != REQUEST_BYTES {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFRQ")?;
        let nonce = input.read_exact(16)?.try_into().map_err(|_| invalid())?;
        let applied = handoff::Request::decode(input.read_exact(handoff::REQUEST_BYTES)?)?;
        input.finish()?;
        let request = Self { applied, nonce };
        if request.applied.phase != PeeringSuccessorPhase::Applied || request.nonce == [0; 16] {
            return Err(invalid());
        }
        Ok(request)
    }

    fn validate_subject(
        self,
        target: BucketTarget,
        proof: &BucketWriteReservationProof,
        topology: &crate::PgTopology,
    ) -> Result<(), StorageRpcPayloadError> {
        let route = self.applied.restart.route();
        let key = ObjectKey::try_from(proof.target_context.as_deref().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        // The same PG can have different primaries at the source and
        // destination epochs. Remoteness is a node constraint, not a PG one.
        if complete_settled_prefix::topology_digest(topology) != route.topology
            || target.node == route.node
            || target.pg.get() != topology.bucket_pg_for(&proof.bucket)
            || route.pg.get() != topology.object_pg_for(&proof.bucket, &key)
            || proof.cluster_epoch != self.applied.restart.source().pending().cluster_epoch()
            || proof.operation_kind != UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND
            || [proof.reservation_id.as_str(), proof.owner_token.as_str()]
                .iter()
                .any(|text| !(1..=256).contains(&text.len()) || text.starts_with('\0'))
            || proof.bucket_incarnation_generation == 0
            || proof.bucket_execution_generation < proof.bucket_incarnation_generation
            || proof.bucket_execution_generation > i64::MAX as u64
            || proof.created_at >= proof.lease_deadline
            || proof.lease_deadline > i64::MAX as u64
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn encode_response(
        self,
        target: BucketTarget,
        proof: &BucketWriteReservationProof,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        let request = self.encode()?;
        self.validate_subject(target, proof, topology)?;
        let mut out = Vec::new();
        out.extend_from_slice(b"PFRR");
        put_u16(&mut out, VERSION);
        out.extend_from_slice(&checksum::sha256::digest(&request));
        put_u32(&mut out, target.node.as_u32());
        put_u64(&mut out, target.process.get());
        put_u32(&mut out, target.pg.get());
        let digest_offset = out.len();
        out.extend_from_slice(&[0; 32]);
        put_bucket_write_reservation_proof(&mut out, proof);
        let digest = checksum::sha256::digest(&out[PROOF_OFFSET..]);
        out[digest_offset..PROOF_OFFSET].copy_from_slice(&digest);
        if out.len() > MAX_RESPONSE_BYTES {
            return Err(invalid());
        }
        Ok(out)
    }

    pub(crate) fn decode_response(
        self,
        bytes: &[u8],
        topology: &crate::PgTopology,
    ) -> Result<Evidence, StorageRpcPayloadError> {
        if !(PROOF_OFFSET..=MAX_RESPONSE_BYTES).contains(&bytes.len()) {
            return Err(invalid());
        }
        let mut input = StorageRpcDecoder::new(bytes);
        header(&mut input, b"PFRR")?;
        if input.read_exact(32)? != checksum::sha256::digest(&self.encode()?) {
            return Err(invalid());
        }
        let target = BucketTarget {
            node: NodeId::new(input.read_u32()?),
            process: NonZeroU64::new(input.read_u64()?).ok_or_else(invalid)?,
            pg: PgId::new(input.read_u32()?),
        };
        if input.read_exact(32)? != checksum::sha256::digest(&bytes[PROOF_OFFSET..]) {
            return Err(invalid());
        }
        let proof = input.read_bucket_write_reservation_proof()?;
        input.finish()?;
        self.validate_subject(target, &proof, topology)?;
        Ok(Evidence {
            request: self,
            target,
            proof,
        })
    }
}

impl Evidence {
    pub(super) fn proof(&self) -> &BucketWriteReservationProof {
        &self.proof
    }

    pub(super) fn bucket_target(&self) -> BucketTarget {
        self.target
    }

    pub(super) fn request(&self) -> Request {
        self.request
    }

    pub(super) fn encode_correlated_response(
        &self,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, StorageRpcPayloadError> {
        self.request
            .encode_response(self.target, &self.proof, topology)
    }

    pub(crate) fn proof_route_subject(&self) -> (&BucketName, ClusterEpoch) {
        (&self.proof.bucket, self.proof.cluster_epoch)
    }

    pub(crate) fn require_target(
        &self,
        expected: BucketTarget,
    ) -> Result<(), StorageRpcPayloadError> {
        if self.target != expected {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn matches_proof(
        &self,
        request: Request,
        proof: &BucketWriteReservationProof,
    ) -> bool {
        self.request == request && self.proof == *proof
    }
}

#[cfg(test)]
#[path = "complete_peering_finalizer_preparation_tests.rs"]
mod tests;
