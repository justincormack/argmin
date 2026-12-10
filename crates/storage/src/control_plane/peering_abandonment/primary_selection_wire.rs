// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fixed-size V1 inner payloads. Decode checks correspondence, not
//! authentication. The transport must authenticate both envelopes before
//! passing their payloads to this module.

use super::*;

const REQUEST_HEADER: &[u8; 5] = b"PSLQ\x01";
const REPLY_HEADER: &[u8; 5] = b"PSLR\x01";
const REQUEST_LEN: usize = 105;
const REPLY_LEN: usize = 123;
const V1_HISTORICAL_TIP_LEN: usize = 26;

#[derive(Debug, thiserror::Error)]
pub(in crate::control_plane) enum WireError {
    #[error("invalid Peering selection {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Nomination(#[from] PeeringAbandonmentDestinationError),
}

/// The transport uses a fresh random attempt ID on each dispatch. It does
/// not appear in the nomination or renew the query's absolute cutoff.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::control_plane) struct Request {
    attempt_id: [u8; 16],
    query: PrimarySelectionQuery,
}

impl Request {
    pub(in crate::control_plane) fn new(
        query: PrimarySelectionQuery,
        attempt_id: [u8; 16],
    ) -> Result<Self, WireError> {
        if attempt_id == [0; 16]
            || query.source.cluster_epoch() >= query.destination_epoch
            || query.not_after_ms == 0
        {
            return Err(WireError::Invalid("request fields"));
        }
        Ok(Self { query, attempt_id })
    }

    pub(in crate::control_plane) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(REQUEST_LEN);
        bytes.extend_from_slice(REQUEST_HEADER);
        bytes.extend_from_slice(&self.attempt_id);
        bytes.extend_from_slice(&self.query.pg.get().to_be_bytes());
        for val in [
            self.query.destination_epoch.get(),
            self.query.node_incarnation.get(),
            self.query.source.cluster_epoch().get(),
            self.query.source.log_index(),
            self.query.source.command_checksum(),
        ] {
            bytes.extend_from_slice(&val.to_be_bytes());
        }
        bytes.extend_from_slice(&self.query.source.command_sha256());
        bytes.extend_from_slice(&self.query.not_after_ms.to_be_bytes());
        debug_assert_eq!(bytes.len(), REQUEST_LEN);
        bytes
    }

    pub(in crate::control_plane) fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut input = Reader::new(bytes, REQUEST_LEN, REQUEST_HEADER)?;
        let attempt_id = input.take()?;
        let pg = PgId::new(input.u32()?);
        let destination_epoch = input.epoch()?;
        let node_incarnation = input.nonzero()?;
        let source = PendingMetadataCommandObservation::new(
            input.epoch()?,
            input.nonzero()?,
            input.u64()?,
            input.take()?,
        );
        let not_after_ms = input.u64()?;
        Self::new(
            PrimarySelectionQuery {
                pg,
                destination_epoch,
                node_incarnation,
                source,
                not_after_ms,
            },
            attempt_id,
        )
    }

    /// Returns data for inspection, never an authority-side issued selection
    /// or a receiver mutation capability.
    pub(in crate::control_plane) fn decode_reply(
        &self,
        bytes: &[u8],
        expected_primary: NodeId,
    ) -> Result<PrimarySelectionFields, WireError> {
        let mut input = Reader::new(bytes, REPLY_LEN, REPLY_HEADER)?;
        if input.take::<32>()? != self.binding() {
            return Err(WireError::Invalid("reply request binding"));
        }
        let primary = NodeId::new(input.u32()?);
        let authority_incarnation = AuthorityIncarnation::new(input.u64()?)
            .ok_or(WireError::Invalid("authority incarnation"))?;
        let historical_tip = read_exact_pg_metadata_proof(&input.take::<V1_HISTORICAL_TIP_LEN>()?)
            .map_err(|_| WireError::Invalid("historical tip encoding"))?;
        let cohort_sha256 = input.take()?;
        let issued_at_ms = input.u64()?;
        let valid_until_ms = input.u64()?;
        if primary != expected_primary
            || historical_tip.applied_log_index() != self.query.source.log_index()
            || historical_tip.applied_log_hash().value() == 0
            || valid_until_ms <= issued_at_ms
            || valid_until_ms > self.query.not_after_ms
        {
            return Err(WireError::Invalid("reply fields"));
        }
        Ok(PrimarySelectionFields {
            authority_incarnation,
            primary,
            query: self.query,
            historical_tip,
            cohort_sha256,
            issued_at_ms,
            valid_until_ms,
        })
    }

    fn binding(&self) -> [u8; 32] {
        checksum::sha256::digest(&self.encode())
    }

    fn encode_reply(&self, issued: &IssuedPrimarySelection) -> Result<Vec<u8>, WireError> {
        let fields = issued.fields();
        if fields.query != self.query {
            return Err(WireError::Invalid("issuer request binding"));
        }
        let mut bytes = Vec::with_capacity(REPLY_LEN);
        bytes.extend_from_slice(REPLY_HEADER);
        bytes.extend_from_slice(&self.binding());
        bytes.extend_from_slice(&fields.primary.as_u32().to_be_bytes());
        bytes.extend_from_slice(&fields.authority_incarnation.get().to_be_bytes());
        write_pg_metadata_proof(&mut bytes, fields.historical_tip);
        bytes.extend_from_slice(&fields.cohort_sha256);
        bytes.extend_from_slice(&fields.issued_at_ms.to_be_bytes());
        bytes.extend_from_slice(&fields.valid_until_ms.to_be_bytes());
        debug_assert_eq!(bytes.len(), REPLY_LEN);
        Ok(bytes)
    }
}

impl Request {
    pub(in crate::control_plane) fn issue(
        &self,
        snapshot: &ClusterControlSnapshot,
        authenticated_node: NodeId,
        authenticated_incarnation: u64,
        now_ms: u64,
    ) -> Result<(Vec<u8>, u64), WireError> {
        if self.query.node_incarnation.get() != authenticated_incarnation {
            return Err(WireError::Invalid("request principal incarnation"));
        }
        let issued =
            snapshot.issue_peering_primary_selection(authenticated_node, self.query, now_ms)?;
        Ok((self.encode_reply(&issued)?, issued.fields().valid_until_ms))
    }
}

#[cfg(test)]
pub(in crate::control_plane::peering_abandonment) fn issue_reply(
    snapshot: &ClusterControlSnapshot,
    authenticated_node: NodeId,
    authenticated_incarnation: u64,
    bytes: &[u8],
    mut authority_now_ms: impl FnMut() -> u64,
) -> Result<Vec<u8>, WireError> {
    let now = authority_now_ms();
    let (reply, cutoff) = Request::decode(bytes)?.issue(
        snapshot,
        authenticated_node,
        authenticated_incarnation,
        now,
    )?;
    let after = authority_now_ms();
    if after < now || after >= cutoff {
        return Err(PeeringAbandonmentDestinationError::Expired.into());
    }
    Ok(reply)
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8], len: usize, header: &[u8; 5]) -> Result<Self, WireError> {
        if bytes.len() != len {
            return Err(WireError::Invalid("payload length"));
        }
        bytes
            .strip_prefix(header)
            .map(Self)
            .ok_or(WireError::Invalid("payload magic or version"))
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let (value, tail) = self
            .0
            .split_first_chunk()
            .ok_or(WireError::Invalid("payload length"))?;
        self.0 = tail;
        Ok(*value)
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_be_bytes(self.take()?))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_be_bytes(self.take()?))
    }

    fn nonzero(&mut self) -> Result<NonZeroU64, WireError> {
        NonZeroU64::new(self.u64()?).ok_or(WireError::Invalid("zero identity"))
    }

    fn epoch(&mut self) -> Result<ClusterEpoch, WireError> {
        ClusterEpoch::new(self.u64()?).ok_or(WireError::Invalid("zero epoch"))
    }
}
