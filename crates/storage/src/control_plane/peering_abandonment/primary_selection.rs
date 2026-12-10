// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authority-side projection for a future storage-node-only read. An issued
//! selection is not a storage mutation permit or replica verification.

use super::*;

#[path = "primary_selection_wire.rs"]
pub(in crate::control_plane) mod wire;

/// The RPC adapter must supply the node from transport authentication, not
/// from this query. The process incarnation comes from the query and is
/// checked against that authenticated node's current authority record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::control_plane) struct PrimarySelectionQuery {
    pub(in crate::control_plane) pg: PgId,
    pub(in crate::control_plane) destination_epoch: ClusterEpoch,
    pub(in crate::control_plane) node_incarnation: NonZeroU64,
    pub(in crate::control_plane) source: PendingMetadataCommandObservation,
    pub(in crate::control_plane) not_after_ms: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PrimarySelectionFields {
    pub(crate) authority_incarnation: AuthorityIncarnation,
    pub(crate) primary: NodeId,
    pub(in crate::control_plane) query: PrimarySelectionQuery,
    pub(crate) historical_tip: PgMetadataProof,
    pub(crate) cohort_sha256: [u8; 32],
    pub(crate) issued_at_ms: u64,
    pub(crate) valid_until_ms: u64,
}

// Only the authority-side issuer can construct this type. Decoding future
// wire bytes must not be another way to construct it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct IssuedPrimarySelection(PrimarySelectionFields);

impl IssuedPrimarySelection {
    pub(super) fn fields(&self) -> &PrimarySelectionFields {
        &self.0
    }
}

impl ClusterControlSnapshot {
    pub(super) fn issue_peering_primary_selection(
        &self,
        authenticated_node: NodeId,
        query: PrimarySelectionQuery,
        now_ms: u64,
    ) -> Result<IssuedPrimarySelection, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        if query.not_after_ms <= now_ms {
            return Err(Error::Expired);
        }
        if query.destination_epoch != self.cluster_epoch() {
            return Err(Error::Changed);
        }
        if self
            .node(authenticated_node)
            .is_none_or(|node| node.node_incarnation() != query.node_incarnation.get())
        {
            return Err(Error::Process);
        }
        // In particular, do not take the first acting-set member from an
        // ordinary runtime-map projection as evidence of Peering selection.
        let nomination = self.nominate_peering_abandonment_destination(
            query.pg,
            PendingMetadataCommandRecovery::new(authenticated_node, query.source),
            now_ms,
        )?;
        Ok(IssuedPrimarySelection(PrimarySelectionFields {
            authority_incarnation: self.authority_incarnation,
            primary: authenticated_node,
            query,
            historical_tip: nomination.tip,
            cohort_sha256: cohort_sha256(
                nomination
                    .members
                    .iter()
                    .map(|node| (node.node_id(), node.node_incarnation(), node.endpoint())),
            ),
            issued_at_ms: now_ms,
            valid_until_ms: query.not_after_ms.min(nomination.valid_until_ms),
        }))
    }
}

/// Acting-set order, including process and endpoint identities. A future
/// receiver can recompute this from its installed route; unlike the full map
/// digest, it is independent of unrelated PGs and retained route history.
pub(crate) fn cohort_sha256<'a>(
    members: impl ExactSizeIterator<Item = (NodeId, u64, &'a str)>,
) -> [u8; 32] {
    let mut hasher = ChecksumHasher::new(ChecksumAlgorithm::Sha256);
    digest_bytes(&mut hasher, b"argmin-peering-primary-selection-cohort-v1");
    digest_len(&mut hasher, members.len());
    for (node, incarnation, endpoint) in members {
        digest_u32(&mut hasher, node.as_u32());
        digest_u64(&mut hasher, incarnation);
        digest_bytes(&mut hasher, endpoint.as_bytes());
    }
    hasher
        .finalize()
        .bytes()
        .try_into()
        .expect("SHA-256 length")
}
