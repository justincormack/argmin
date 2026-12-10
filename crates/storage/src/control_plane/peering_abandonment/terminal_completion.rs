// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Deterministic candidate transition. The projected snapshot and bounded
//! replay receipts cannot be separated or installed as ordinary Raft state.

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetirePeeringMarkerAuthorization {
    pub(super) receipt: PeeringRetirementReceiptQuery,
    pub(super) prune_sha256: [u8; 32],
    pub(super) access_epoch: ClusterEpoch,
    pub(super) authority: AuthorityIncarnation,
    pub(super) reporter_incarnation: u64,
    pub(super) endpoint_sha256: [u8; 32],
    pub(super) accepted_at_ms: u64,
    pub(super) valid_until_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TerminalReceipt {
    receipt: PeeringRetirementReceiptQuery,
    prune_sha256: [u8; 32],
    completion_sha256: [u8; 32],
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PeeringTerminalLedger {
    terminal: BTreeMap<(PgId, NodeId), TerminalReceipt>,
    retired_source_epochs: BTreeMap<PgId, ClusterEpoch>,
}

impl PeeringTerminalLedger {
    pub(crate) fn completed(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
    ) -> bool {
        self.terminal
            .get(&(receipt.pg, receipt.source.reporting_node_id()))
            .is_some_and(|record| record.receipt == receipt && record.prune_sha256 == prune_sha256)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.retired_source_epochs.is_empty() && self.terminal.is_empty()
    }

    pub(crate) fn check_pending(
        &self,
        pg: PgId,
        node: NodeId,
        pending: PendingMetadataCommandObservation,
    ) -> Result<(), Error> {
        if let Some(&floor) = self.retired_source_epochs.get(&pg) {
            check_source_epoch(pg, node, pending, floor)?;
        }
        Ok(())
    }
}

impl ClusterControlSnapshot {
    pub(crate) fn has_exact_peering_marker_completion(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
    ) -> bool {
        self.peering_terminal_retirements
            .completed(receipt, prune_sha256)
    }
}

fn check_source_epoch(
    pg: PgId,
    node: NodeId,
    pending: PendingMetadataCommandObservation,
    retired_through: ClusterEpoch,
) -> Result<(), Error> {
    let source_epoch = pending.cluster_epoch();
    if source_epoch <= retired_through {
        return Err(Error::RetiredSourceEpochReported {
            pg,
            node,
            source_epoch,
            retired_through,
        });
    }
    Ok(())
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PeeringCompletionTrial {
    snapshot: ClusterControlSnapshot,
    ledger: PeeringTerminalLedger,
}

#[cfg(test)]
impl PeeringCompletionTrial {
    pub(crate) fn prepare(
        snapshot: &ClusterControlSnapshot,
        command: RetirePeeringMarkerAuthorization,
    ) -> Result<Self, ControlPlaneError> {
        let mut snapshot = snapshot.clone();
        let ledger = std::mem::take(&mut snapshot.peering_terminal_retirements);
        let mut trial = Self { snapshot, ledger };
        let changed = trial.apply(command).map_err(rejected)?;
        if !changed {
            return Err(ControlPlaneError::invariant_failure(
                "admitted Peering marker retirement did not retire its authorization",
            ));
        }
        Ok(trial)
    }

    pub(crate) fn replay(&mut self, bytes: &[u8]) -> Result<bool, ControlPlaneError> {
        let command = RetirePeeringMarkerAuthorization::decode(bytes).map_err(rejected)?;
        self.apply(command).map_err(rejected)
    }

    pub(crate) fn completed(
        &self,
        receipt: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
    ) -> bool {
        self.ledger.completed(receipt, prune_sha256)
    }

    pub(crate) fn retains_active_authorization(
        &self,
        receipt: PeeringRetirementReceiptQuery,
    ) -> bool {
        self.snapshot
            .test_authorizes_peering_marker_deletion(receipt)
    }

    pub(crate) fn pins_route(&self, epoch: ClusterEpoch, pg: PgId) -> bool {
        self.snapshot
            .peering_retirement_acknowledgements
            .history_route_keys()
            .any(|key| key == (epoch, pg))
    }

    fn validate_retained_sources(
        &self,
        pg: PgId,
        retired_through: ClusterEpoch,
    ) -> Result<(), Error> {
        for (&node, record) in &self.snapshot.nodes {
            if let Some(pending) = record
                .pg_observation(pg)
                .and_then(NodePgObservationRecord::pending_metadata_command)
            {
                check_source_epoch(pg, node, pending, retired_through)?;
            }
        }
        Ok(())
    }

    pub(crate) fn apply_heartbeat(
        &mut self,
        heartbeat: NodeHeartbeat,
        heartbeat_at_ms: u64,
    ) -> Result<(), ControlPlaneError> {
        // Reject the report itself before ordinary heartbeat validation can
        // reconstruct a sparse historical route or accept any lease changes.
        for observation in &heartbeat.pg_observations {
            if let (Some(&retired_through), Some(pending)) = (
                self.ledger.retired_source_epochs.get(&observation.pg_id),
                observation.pending_metadata_command,
            ) {
                check_source_epoch(
                    observation.pg_id,
                    heartbeat.node_id,
                    pending,
                    retired_through,
                )
                .map_err(rejected)?;
            }
        }
        let lease_deadline_ms = self.snapshot.heartbeat_lease_deadline(
            heartbeat.node_id,
            heartbeat_at_ms,
            heartbeat.requested_lease_duration_ms,
        )?;
        self.snapshot = self
            .snapshot
            .apply_control_plane_command(ControlPlaneCommand::RecordNodeHeartbeat {
                heartbeat,
                heartbeat_at_ms,
                lease_deadline_ms,
                lease_horizon_authority: None,
            })?
            .into_snapshot();
        Ok(())
    }

    pub(crate) fn pending_recovery(
        &self,
        pg: PgId,
    ) -> Result<Option<PendingMetadataCommandRecovery>, ControlPlaneError> {
        if let Some(&retired_through) = self.ledger.retired_source_epochs.get(&pg) {
            self.validate_retained_sources(pg, retired_through)
                .map_err(rejected)?;
        }
        let record = self
            .snapshot
            .pg(pg)
            .ok_or(ControlPlaneError::UnknownPg { pg_id: pg.get() })?;
        self.snapshot
            .pending_metadata_command_recovery_for_pg(record)
    }

    fn apply(&mut self, command: RetirePeeringMarkerAuthorization) -> Result<bool, Error> {
        let mut seed = self.snapshot.clone();
        seed.peering_terminal_retirements = self.ledger.clone();
        let (mut next, changed) = command.apply(&seed)?;
        self.ledger = std::mem::take(&mut next.peering_terminal_retirements);
        self.snapshot = next;
        Ok(changed)
    }
}

impl RetirePeeringMarkerAuthorization {
    pub(crate) fn require_proposal_time(self, now_ms: u64) -> Result<(), ControlPlaneError> {
        if (self.accepted_at_ms..self.valid_until_ms).contains(&now_ms) {
            Ok(())
        } else {
            Err(rejected(Error::Expired))
        }
    }

    pub(crate) fn apply(
        self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<(ClusterControlSnapshot, bool), Error> {
        let ledger = &snapshot.peering_terminal_retirements;
        let receipt = self.receipt;
        let reporter = receipt.source.reporting_node_id();
        let key = (receipt.pg, reporter);
        let source_epoch = receipt.source.pending().cluster_epoch();
        let completion_sha256 = checksum::sha256::digest(&self.encode());
        if let Some(old) = ledger.terminal.get(&key) {
            if old.completion_sha256 == completion_sha256 {
                return Ok((snapshot.clone(), false));
            }
            // A new exact local singleton can only prove progress if both
            // epochs moved forward. Never let a crossed replay replace it.
            if receipt.source.pending().cluster_epoch()
                <= old.receipt.source.pending().cluster_epoch()
                || receipt.successor.cluster_epoch() <= old.receipt.successor.cluster_epoch()
            {
                return Err(Error::Changed);
            }
        }
        if ledger
            .retired_source_epochs
            .get(&receipt.pg)
            .is_some_and(|&old| source_epoch <= old)
        {
            return Err(Error::Changed);
        }
        let now = self.accepted_at_ms;
        if now == 0
            || now >= self.valid_until_ms
            || snapshot
                .max_committed_timestamp_ms()
                .is_some_and(|watermark| now < watermark)
        {
            return Err(Error::Expired);
        }
        if self.access_epoch != snapshot.cluster_epoch()
            || self.authority != snapshot.authority_incarnation
            || !snapshot.node(reporter).is_some_and(|node| {
                node.node_incarnation() == self.reporter_incarnation
                    && checksum::sha256::digest(node.endpoint().as_bytes()) == self.endpoint_sha256
            })
        {
            return Err(Error::Changed);
        }
        for (&node, record) in &snapshot.nodes {
            if let Some(pending) = record
                .pg_observation(receipt.pg)
                .and_then(NodePgObservationRecord::pending_metadata_command)
            {
                check_source_epoch(receipt.pg, node, pending, source_epoch)?;
            }
        }
        if snapshot.peering_marker_deletion_authorization_at(
            receipt,
            self.reporter_incarnation,
            now,
            self.valid_until_ms,
        )? != Some(self.prune_sha256)
        {
            return Err(Error::Changed);
        }
        let mut next = snapshot.clone();
        next.peering_retirement_acknowledgements
            .0
            .remove(&receipt.pg);
        next.peering_terminal_retirements
            .retired_source_epochs
            .insert(receipt.pg, source_epoch);
        next.peering_terminal_retirements.terminal.insert(
            key,
            TerminalReceipt {
                receipt,
                prune_sha256: self.prune_sha256,
                completion_sha256,
            },
        );
        next.record_committed_timestamp(now);
        next.prune_retained_cluster_map_history();
        Ok((next, true))
    }
}

#[path = "terminal_completion_snapshot.rs"]
mod snapshot;

fn rejected(error: impl std::fmt::Display) -> ControlPlaneError {
    ControlPlaneError::PeeringRetirementRejected {
        reason: error.to_string(),
    }
}

#[cfg(test)]
#[path = "terminal_completion_tests.rs"]
mod tests;
