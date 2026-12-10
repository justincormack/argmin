// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Replicated retirement transition and durable snapshot ledger. This
//! transition does not authorize receipt pruning.

use super::*;
use crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS;

type Error = PeeringAbandonmentDestinationError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RetirementIdentity {
    pg: PgId,
    source: PendingMetadataCommandRecovery,
    successor: PendingMetadataCommandObservation,
    prefix: PgMetadataProof,
    authority: AuthorityIncarnation,
    cohort_sha256: [u8; 32],
}

/// Read-only lookup subject for the node-local receipt. Constructing a query
/// is not proof that retirement occurred or authority to remove any evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeeringRetirementReceiptQuery {
    pub(crate) pg: PgId,
    pub(crate) source: PendingMetadataCommandRecovery,
    pub(crate) successor: PendingMetadataCommandObservation,
    pub(crate) prefix: PgMetadataProof,
}

/// A scheduler hint, never application or submission authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeeringRetirementAuthorityWork {
    Prune(PeeringRetirementReceiptQuery),
    Complete(PeeringRetirementReceiptQuery, [u8; 32]),
}

impl PeeringRetirementAuthorityWork {
    pub(crate) fn pg(self) -> PgId {
        match self {
            Self::Prune(query) | Self::Complete(query, _) => query.pg,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedRetirement {
    identity: RetirementIdentity,
    successor_order_sha256: [u8; 32],
    phase: RetirementLedgerPhase,
}

impl RecordedRetirement {
    fn new(identity: RetirementIdentity, acting_set: &[NodeId]) -> Self {
        Self {
            identity,
            successor_order_sha256: successor_order_sha256(acting_set),
            phase: RetirementLedgerPhase::Acknowledged,
        }
    }

    fn matches_receipt(&self, query: PeeringRetirementReceiptQuery) -> bool {
        self.identity.pg == query.pg
            && self.identity.source == query.source
            && self.identity.successor == query.successor
            && self.identity.prefix == query.prefix
    }

    fn is_acknowledged(&self) -> bool {
        self.phase == RetirementLedgerPhase::Acknowledged
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetirementLedgerPhase {
    Acknowledged,
    MarkerDeletionAuthorized { prune_command_sha256: [u8; 32] },
}

/// Deterministic log input, not a live proposal. Only the Raft
/// admission owner uses authenticated observations to prepare a submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrunePeeringRetirement {
    receipt: PeeringRetirementReceiptQuery,
    acknowledgement_sha256: [u8; 32],
    access_epoch: ClusterEpoch,
    authority: AuthorityIncarnation,
    reporter_incarnation: u64,
    endpoint_sha256: [u8; 32],
    accepted_at_ms: u64,
    valid_until_ms: u64,
}

fn successor_order_sha256(acting_set: &[NodeId]) -> [u8; 32] {
    let mut hasher = checksum::ChecksumHasher::new(checksum::ChecksumAlgorithm::Sha256);
    hasher.update(b"argmin-peering-retirement-successor-order-v1\0");
    for node in acting_set {
        hasher.update(&node.as_u32().to_be_bytes());
    }
    hasher
        .finalize()
        .bytes()
        .try_into()
        .expect("SHA-256 length")
}

pub(super) struct RetirementBinding {
    identity: RetirementIdentity,
    observed_at_ms: u64,
    valid_until_ms: u64,
}

impl RetirementBinding {
    pub(super) fn capture(
        snapshot: &ClusterControlSnapshot,
        probe: &PeeringAbandonmentRestartProbe<'_>,
        task: &PeeringAbandonmentRecoveryTask,
        now_ms: u64,
    ) -> Result<Self, Error> {
        let record = snapshot.pg(task.pg).ok_or(Error::Changed)?;
        let (cohort_sha256, cutoff) = bound_cohort(snapshot, record, now_ms)?;
        let prior = probe.snapshot.pg(task.pg).ok_or(Error::Changed)?;
        let (prior_cohort, prior_cutoff) = bound_cohort(probe.snapshot, prior, probe.issued_at_ms)?;
        if prior_cohort != cohort_sha256 {
            return Err(Error::Changed);
        }
        let valid_until_ms = cutoff
            .min(prior_cutoff)
            .min(probe.request.route().deadline.portable_wall_valid_until_ms);
        if now_ms >= valid_until_ms {
            return Err(Error::Expired);
        }
        Ok(Self {
            identity: RetirementIdentity {
                pg: task.pg,
                source: task.source,
                successor: task.successor,
                prefix: task.prefix,
                authority: snapshot.authority_incarnation,
                cohort_sha256,
            },
            observed_at_ms: now_ms,
            valid_until_ms,
        })
    }
}

fn bound_cohort(
    snapshot: &ClusterControlSnapshot,
    record: &PgControlRecord,
    now_ms: u64,
) -> Result<([u8; 32], u64), Error> {
    let mut cutoff = snapshot
        .unavailable_replacement_grace_cutoff_for_pg(record)
        .unwrap_or(u64::MAX);
    let mut members = Vec::with_capacity(record.acting_set().len());
    for &member in record.acting_set() {
        let process = snapshot.node(member).ok_or(Error::Lease(member))?;
        if !process.can_serve_primary(snapshot.cluster_epoch(), now_ms) {
            return Err(Error::Lease(member));
        }
        cutoff = cutoff.min(process.lease_deadline_ms().ok_or(Error::Lease(member))?);
        members.push((member, process.node_incarnation(), process.endpoint()));
    }
    Ok((
        primary_selection::cohort_sha256(members.into_iter()),
        cutoff.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS),
    ))
}

/// An opaque replicated log input. Application uses its captured time,
/// never a replica's wall clock. Decoding cannot qualify a live proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcknowledgePeeringRetirement {
    identity: RetirementIdentity,
    observed_at_ms: u64,
    accepted_at_ms: u64,
    valid_until_ms: u64,
}

impl QualifiedPeeringRetirement {
    #[cfg(test)]
    pub(crate) fn into_acknowledgement(self) -> Result<AcknowledgePeeringRetirement, Error> {
        self.into_acknowledgement_at(crate::clock::current_time_millis())
    }

    pub(crate) fn into_acknowledgement_at(
        self,
        accepted_at_ms: u64,
    ) -> Result<AcknowledgePeeringRetirement, Error> {
        let RetirementBinding {
            identity,
            observed_at_ms,
            valid_until_ms,
        } = self.binding;
        if Instant::now() >= self.deadline
            || !(observed_at_ms..valid_until_ms).contains(&accepted_at_ms)
        {
            return Err(Error::Expired);
        }
        Ok(AcknowledgePeeringRetirement {
            identity,
            observed_at_ms,
            accepted_at_ms,
            valid_until_ms,
        })
    }
}

impl AcknowledgePeeringRetirement {
    pub(crate) fn proposal_cutoff_ms(self) -> u64 {
        self.valid_until_ms
    }

    pub(crate) fn require_proposal_time(self, now_ms: u64) -> Result<(), ControlPlaneError> {
        if (self.accepted_at_ms..self.valid_until_ms).contains(&now_ms) {
            Ok(())
        } else {
            Err(ControlPlaneError::PeeringRetirementRejected {
                reason: Error::Expired.to_string(),
            })
        }
    }
}

/// One positive acknowledgement per PG until the explicit prune handshake.
/// A later recovery cannot overwrite the acknowledgement of an earlier one.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct PeeringRetirementAcknowledgements(BTreeMap<PgId, RecordedRetirement>);

impl ClusterControlSnapshot {
    pub(crate) fn peering_retirement_authority_work(
        &self,
        after: Option<PgId>,
        limit: usize,
    ) -> Vec<PeeringRetirementAuthorityWork> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let ledger = &self.peering_retirement_acknowledgements.0;
        let end = after.map_or(Unbounded, Included);
        let start = after.map_or(Unbounded, Excluded);
        ledger
            .range((start, Unbounded))
            .chain(
                after
                    .into_iter()
                    .flat_map(|_| ledger.range((Unbounded, end))),
            )
            .take(limit)
            .map(|(_, entry)| {
                let identity = entry.identity;
                let query = PeeringRetirementReceiptQuery {
                    pg: identity.pg,
                    source: identity.source,
                    successor: identity.successor,
                    prefix: identity.prefix,
                };
                match entry.phase {
                    RetirementLedgerPhase::Acknowledged => {
                        PeeringRetirementAuthorityWork::Prune(query)
                    }
                    RetirementLedgerPhase::MarkerDeletionAuthorized {
                        prune_command_sha256,
                    } => PeeringRetirementAuthorityWork::Complete(query, prune_command_sha256),
                }
            })
            .collect()
    }

    pub(crate) fn validate_live_peering_retirement_acknowledgement(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> Result<bool, ControlPlaneError> {
        let Some(record) = self
            .peering_retirement_acknowledgements
            .acknowledged_receipt(query)
        else {
            return Ok(false);
        };
        PeeringRetirementAcknowledgements::validate_record_history_routes(record, self)
            .map_err(ControlPlaneError::rpc_remote)?;
        Ok(true)
    }

    /// A retained committed record proves completion of the retirement
    /// subject, not delivery of any particular retirement RPC reply.
    #[cfg(test)]
    pub(crate) fn reconcile_peering_retirement_acknowledgement(
        &self,
        query: PeeringRetirementReceiptQuery,
        authority: AuthorityIncarnation,
        cohort: [u8; 32],
    ) -> Result<bool, ControlPlaneError> {
        if self.authority_incarnation != authority {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        let Some(record) = self
            .peering_retirement_acknowledgements
            .0
            .get(&query.pg)
            .filter(|record| {
                record.matches_receipt(query)
                    && record.identity.authority == authority
                    && record.identity.cohort_sha256 == cohort
            })
        else {
            return Ok(false);
        };
        PeeringRetirementAcknowledgements::validate_record_history_routes(record, self)
            .map_err(ControlPlaneError::rpc_remote)?;
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn acknowledges_peering_retirement(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> bool {
        self.peering_retirement_acknowledgements
            .acknowledged_receipt(query)
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn test_authorizes_peering_marker_deletion(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> bool {
        self.peering_retirement_acknowledgements
            .authorizes_marker_deletion(query)
    }

    pub(crate) fn peering_marker_deletion_authorization_at(
        &self,
        query: PeeringRetirementReceiptQuery,
        incarnation: u64,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<Option<[u8; 32]>, ControlPlaneError> {
        self.require_peering_marker_reporter_at(query, incarnation, now_ms, not_after_ms)?;
        let Some(record) = self
            .peering_retirement_acknowledgements
            .0
            .get(&query.pg)
            .filter(|record| record.matches_receipt(query))
        else {
            return Ok(None);
        };
        let RetirementLedgerPhase::MarkerDeletionAuthorized {
            prune_command_sha256,
        } = record.phase
        else {
            return Ok(None);
        };
        PeeringRetirementAcknowledgements::validate_record_history_routes(record, self)
            .map_err(ControlPlaneError::rpc_remote)?;
        Ok(Some(prune_command_sha256))
    }

    pub(crate) fn require_peering_marker_reporter_at(
        &self,
        query: PeeringRetirementReceiptQuery,
        incarnation: u64,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<(), ControlPlaneError> {
        let valid = self
            .node(query.source.reporting_node_id())
            .is_some_and(|node| {
                node.node_incarnation() == incarnation
                    && node.can_serve_primary(self.cluster_epoch(), now_ms)
                    && now_ms < not_after_ms
                    && node.lease_deadline_ms().is_some_and(|lease| {
                        not_after_ms <= lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS)
                    })
            });
        if !valid {
            return Err(ControlPlaneError::rpc_remote(
                "marker deletion query requires the current leased reporter",
            ));
        }
        Ok(())
    }
}

impl PrunePeeringRetirement {
    pub(crate) fn apply(
        self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<(ClusterControlSnapshot, bool), Error> {
        let record = snapshot
            .peering_retirement_acknowledgements
            .0
            .get(&self.receipt.pg)
            .filter(|record| record.matches_receipt(self.receipt))
            .ok_or(Error::Changed)?;
        if record.acknowledgement_sha256() != self.acknowledgement_sha256 {
            return Err(Error::Changed);
        }
        PeeringRetirementAcknowledgements::validate_record_history_routes(record, snapshot)
            .map_err(|_| Error::Changed)?;
        let prune_command_sha256 = checksum::sha256::digest(&self.encode());
        if let RetirementLedgerPhase::MarkerDeletionAuthorized {
            prune_command_sha256: retained,
        } = record.phase
        {
            return if retained == prune_command_sha256 {
                Ok((snapshot.clone(), false))
            } else {
                Err(Error::Changed)
            };
        }
        let now = self.accepted_at_ms;
        if now >= self.valid_until_ms
            || snapshot
                .max_committed_timestamp_ms()
                .is_some_and(|watermark| now < watermark)
        {
            return Err(Error::Expired);
        }
        let node = self.receipt.source.reporting_node_id();
        if self.access_epoch != snapshot.cluster_epoch()
            || self.authority != snapshot.authority_incarnation
            || !snapshot.node(node).is_some_and(|reporter| {
                reporter.node_incarnation() == self.reporter_incarnation
                    && reporter.can_serve_primary(self.access_epoch, now)
                    && checksum::sha256::digest(reporter.endpoint().as_bytes())
                        == self.endpoint_sha256
                    && reporter.lease_deadline_ms().is_some_and(|lease| {
                        self.valid_until_ms
                            <= lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS)
                    })
            })
            || (self.access_epoch == self.receipt.successor.cluster_epoch()
                && !snapshot.pg(self.receipt.pg).is_some_and(|pg| {
                    pg.state() == PgState::Peering
                        && peering_pg_primary_for_snapshot(snapshot, pg, now) == Some(node)
                }))
        {
            return Err(Error::Changed);
        }
        let mut next = snapshot.clone();
        next.peering_retirement_acknowledgements
            .0
            .get_mut(&self.receipt.pg)
            .expect("validated retirement row")
            .phase = RetirementLedgerPhase::MarkerDeletionAuthorized {
            prune_command_sha256,
        };
        next.record_committed_timestamp(now);
        Ok((next, true))
    }

    pub(crate) fn require_proposal_time(self, now_ms: u64) -> Result<(), ControlPlaneError> {
        if (self.accepted_at_ms..self.valid_until_ms).contains(&now_ms) {
            Ok(())
        } else {
            Err(ControlPlaneError::PeeringRetirementRejected {
                reason: Error::Expired.to_string(),
            })
        }
    }
}

impl PeeringRetirementAcknowledgements {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn acknowledged_receipt(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> Option<&RecordedRetirement> {
        self.0
            .get(&query.pg)
            .filter(|record| record.is_acknowledged() && record.matches_receipt(query))
    }

    #[cfg(test)]
    fn authorizes_marker_deletion(&self, query: PeeringRetirementReceiptQuery) -> bool {
        self.0.get(&query.pg).is_some_and(|record| {
            matches!(
                record.phase,
                RetirementLedgerPhase::MarkerDeletionAuthorized { .. }
            ) && record.matches_receipt(query)
        })
    }

    pub(crate) fn history_route_keys(&self) -> impl Iterator<Item = (ClusterEpoch, PgId)> + '_ {
        self.0.values().flat_map(|record| {
            let entry = record.identity;
            [
                (entry.source.pending().cluster_epoch(), entry.pg),
                (entry.successor.cluster_epoch(), entry.pg),
            ]
        })
    }

    pub(crate) fn pins_successor_route(&self, pg: PgId, epoch: ClusterEpoch) -> bool {
        self.0
            .get(&pg)
            .is_some_and(|entry| entry.identity.successor.cluster_epoch() == epoch)
    }

    /// Retention roots do not prove their routes exist. Check the same
    /// source/receiver placement that admitted the acknowledgement, without
    /// consulting a live lease or clock during snapshot restore.
    pub(crate) fn validate_history_routes(
        &self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<(), String> {
        for record in self.0.values() {
            Self::validate_record_history_routes(record, snapshot)?;
        }
        Ok(())
    }

    fn validate_record_history_routes(
        record: &RecordedRetirement,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<(), String> {
        let identity = record.identity;
        let pg = identity.pg;
        let reporter = identity.source.reporting_node_id();
        let source_epoch = identity.source.pending().cluster_epoch();
        let successor_epoch = identity.successor.cluster_epoch();
        let reconstruct = |role, epoch| {
            snapshot.reconstructed_pg_route_at_epoch(pg, epoch).map_err(|error| {
                    format!("Peering retirement acknowledgement {role} route for PG {} at epoch {}: {error}", pg.get(), epoch.get())
                })
        };
        let source = reconstruct("source", source_epoch)?;
        if source.state() != PgState::Active || source.primary_node_id() != reporter {
            return Err(format!(
                    "Peering retirement acknowledgement source route for PG {} at epoch {} does not name the historical primary",
                    pg.get(), source_epoch.get()
                ));
        }
        let successor = if successor_epoch == snapshot.cluster_epoch() {
            reconstruct("successor", successor_epoch)?
        } else {
            // The signed cohort covers acting-set order. A sparse epoch
            // marker alone cannot show its order at acknowledgement; a
            // later route can have the same primary and member set.
            let exact = snapshot.cluster_map_at_epoch(successor_epoch)
                    .filter(|record| record.pg(pg).is_some())
                    .ok_or_else(|| format!(
                        "Peering retirement acknowledgement successor route for PG {} at epoch {} lacks an exact historical route",
                        pg.get(), successor_epoch.get()
                    ))?;
            exact.reconstructed_pg_route(pg).map_err(|error| format!(
                    "Peering retirement acknowledgement successor route for PG {} at epoch {}: {error}",
                    pg.get(), successor_epoch.get()
                ))?
        };
        // The historical route preserves order, not the lease preference
        // that selected the reporter at acknowledgement time.
        if successor.state() != PgState::Peering
            || !successor.acting_set().contains(&reporter)
            || successor
                .acting_set()
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
                != source.acting_set().iter().copied().collect()
        {
            return Err(format!(
                    "Peering retirement acknowledgement successor route for PG {} at epoch {} is not a Peering route with the reporter and source cohort",
                    pg.get(), successor_epoch.get()
                ));
        }
        if successor_order_sha256(successor.acting_set()) != record.successor_order_sha256 {
            return Err(format!(
                    "Peering retirement acknowledgement successor route for PG {} at epoch {} has a different acting-set order",
                    pg.get(), successor_epoch.get()
                ));
        }
        Ok(())
    }

    /// Update copies so an error cannot partially change either state.
    /// Exact replay never edits a subsequent anchor.
    pub(crate) fn apply(
        &self,
        snapshot: &ClusterControlSnapshot,
        command: AcknowledgePeeringRetirement,
    ) -> Result<(ClusterControlSnapshot, Self, bool), Error> {
        let expected = command.identity;
        snapshot.peering_terminal_retirements.check_pending(
            expected.pg,
            expected.source.reporting_node_id(),
            expected.source.pending(),
        )?;
        if *self != snapshot.peering_retirement_acknowledgements {
            return Err(Error::Changed);
        }
        if let Some(existing) = self.0.get(&expected.pg) {
            return if existing.identity == expected {
                Ok((snapshot.clone(), self.clone(), false))
            } else {
                Err(Error::RetirementAlreadyAcknowledged)
            };
        }
        let now = command.accepted_at_ms;
        if !(command.observed_at_ms..command.valid_until_ms).contains(&now)
            || snapshot
                .max_committed_timestamp_ms()
                .is_some_and(|watermark| now < watermark)
        {
            return Err(Error::Expired);
        }
        if snapshot.authority_incarnation != expected.authority
            || snapshot.cluster_epoch() != expected.successor.cluster_epoch()
        {
            return Err(Error::Changed);
        }
        let (record, primary) =
            snapshot.require_peering_restart_primary(expected.pg, expected.source, now)?;
        let (cohort, cutoff) = bound_cohort(snapshot, record, now)?;
        if cohort != expected.cohort_sha256 || now >= cutoff {
            return Err(Error::Changed);
        }
        snapshot.require_peering_successor_prefix(
            primary,
            expected.pg,
            expected.successor,
            expected.prefix,
            now,
        )?;
        let mut next = snapshot.clone();
        let mut acknowledgements = self.clone();
        let observation = next
            .nodes
            .get_mut(&expected.source.reporting_node_id())
            .and_then(|node| node.pg_observations.get_mut(&expected.pg))
            .ok_or(Error::Changed)?;
        if observation.pending_metadata_command != Some(expected.source.pending()) {
            return Err(Error::Report);
        }
        observation.pending_metadata_command = None;
        // Never erase another node's custody.
        if next
            .pending_metadata_command_recovery_for_pg(record)?
            .is_some()
        {
            return Err(Error::Report);
        }
        next.record_committed_timestamp(now);
        // Apply has matched the command's ordered process-cohort hash. Record
        // its node order separately so restore need not use today's processes.
        acknowledgements.0.insert(
            expected.pg,
            RecordedRetirement::new(expected, record.acting_set()),
        );
        next.peering_retirement_acknowledgements = acknowledgements.clone();
        Ok((next, acknowledgements, true))
    }

    /// Reject a conflicting report before applying the heartbeat. Without
    /// freshness evidence an old report and a reappeared slot look alike;
    /// neither may be rewritten into an observation of absence.
    pub(crate) fn check_retired_source_report(
        &self,
        node: NodeId,
        observation: &NodePgHeartbeatObservation,
    ) -> Result<(), Error> {
        if self.0.get(&observation.pg_id).is_some_and(|record| {
            let ack = record.identity;
            node == ack.source.reporting_node_id()
                && observation.pending_metadata_command == Some(ack.source.pending())
        }) {
            return Err(Error::RetiredSourceReported {
                pg: observation.pg_id,
                node,
            });
        }
        Ok(())
    }
}

#[path = "terminal_acknowledgement_codec.rs"]
mod codec;
pub(crate) use codec::exchange as retirement_exchange;
#[path = "terminal_completion.rs"]
mod completion;
#[cfg(test)]
pub(crate) use completion::PeeringCompletionTrial;
pub(crate) use completion::PeeringTerminalLedger;
pub use completion::RetirePeeringMarkerAuthorization;
#[path = "terminal_acknowledgement_tests.rs"]
#[cfg(test)]
mod tests;

pub(crate) struct PeeringReceiptRemovalProbe {
    request: crate::storage_rpc::complete_peering_receipt_removal::Request,
    endpoint: String,
    authority: AuthorityIncarnation,
    deadline: Instant,
}

impl PeeringReceiptRemovalProbe {
    pub(crate) fn completion_log_input(
        &self,
        snapshot: &ClusterControlSnapshot,
        accepted_at_ms: u64,
    ) -> Result<RetirePeeringMarkerAuthorization, ControlPlaneError> {
        let prune_sha256 = self.request.prune_sha256().ok_or_else(|| {
            ControlPlaneError::rpc_protocol("expected Peering marker deletion receipt")
        })?;
        let receipt = self.validate_at(snapshot, accepted_at_ms)?;
        let route = self.request.route();
        Ok(RetirePeeringMarkerAuthorization {
            receipt,
            prune_sha256,
            access_epoch: route.epoch,
            authority: self.authority,
            reporter_incarnation: self.request.incarnation(),
            endpoint_sha256: checksum::sha256::digest(self.endpoint.as_bytes()),
            accepted_at_ms,
            valid_until_ms: route.deadline.portable_wall_valid_until_ms,
        })
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn transport(
        &self,
    ) -> (
        crate::storage_rpc::complete_peering_receipt_removal::Request,
        &str,
        Instant,
    ) {
        (self.request, &self.endpoint, self.deadline)
    }

    pub(crate) fn require_live(&self) -> Result<(), ControlPlaneError> {
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis()
                >= self.request.route().deadline.portable_wall_valid_until_ms
        {
            return Err(ControlPlaneError::rpc_remote(
                "Peering removal observation expired",
            ));
        }
        Ok(())
    }

    pub(crate) fn prune_log_input(
        &self,
        snapshot: &ClusterControlSnapshot,
        accepted_at_ms: u64,
    ) -> Result<PrunePeeringRetirement, ControlPlaneError> {
        if self.request.prune_sha256().is_some() {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering marker deletion evidence cannot authorize a prune",
            ));
        }
        let receipt = self.validate_at(snapshot, accepted_at_ms)?;
        let route = self.request.route();
        Ok(PrunePeeringRetirement {
            receipt,
            acknowledgement_sha256: snapshot.peering_retirement_acknowledgements.0[&receipt.pg]
                .acknowledgement_sha256(),
            access_epoch: route.epoch,
            authority: self.authority,
            reporter_incarnation: self.request.incarnation(),
            endpoint_sha256: checksum::sha256::digest(self.endpoint.as_bytes()),
            accepted_at_ms,
            valid_until_ms: route.deadline.portable_wall_valid_until_ms,
        })
    }

    pub(crate) fn validate(
        &self,
        snapshot: &ClusterControlSnapshot,
    ) -> Result<PeeringRetirementReceiptQuery, ControlPlaneError> {
        self.validate_at(snapshot, crate::clock::current_time_millis())
    }

    pub(crate) fn validate_at(
        &self,
        snapshot: &ClusterControlSnapshot,
        now_ms: u64,
    ) -> Result<PeeringRetirementReceiptQuery, ControlPlaneError> {
        self.require_live()?;
        let query = self.request.query();
        let route = self.request.route();
        if now_ms >= route.deadline.portable_wall_valid_until_ms {
            return Err(ControlPlaneError::rpc_remote(
                "Peering removal observation expired",
            ));
        }
        let reporter = snapshot.node(route.node).filter(|node| {
            node.node_incarnation() == self.request.incarnation()
                && node.endpoint() == self.endpoint
                && node.can_serve_primary(route.epoch, now_ms)
                && node.lease_deadline_ms().is_some_and(|lease| {
                    route.deadline.portable_wall_valid_until_ms
                        <= lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS)
                })
        });
        let phase_matches = if let Some(digest) = self.request.prune_sha256() {
            snapshot.peering_marker_deletion_authorization_at(
                query,
                self.request.incarnation(),
                now_ms,
                route.deadline.portable_wall_valid_until_ms,
            )? == Some(digest)
        } else {
            snapshot.validate_live_peering_retirement_acknowledgement(query)?
        };
        let selected = if self.request.prune_sha256().is_some() || self.request.is_historical() {
            // The phase check validates both historical routes. The receipt
            // belongs to the original reporter, not today's primary.
            true
        } else {
            snapshot.pg(route.pg).is_some_and(|pg| {
                pg.state() == PgState::Peering
                    && peering_pg_primary_for_snapshot(snapshot, pg, now_ms) == Some(route.node)
            })
        };
        if snapshot.authority_incarnation != self.authority
            || snapshot.cluster_epoch() != route.epoch
            || reporter.is_none()
            || !selected
            || !phase_matches
        {
            return Err(ControlPlaneError::rpc_remote(
                "Peering removal observation no longer matches the acknowledged reporter",
            ));
        }
        Ok(query)
    }
}

impl ClusterControlSnapshot {
    #[cfg(test)]
    pub(crate) fn test_advance_peering_receipt_access(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> (Self, NodeId) {
        assert!(self.acknowledges_peering_retirement(query));
        let mut next = self.clone();
        next.cluster_epoch =
            ClusterEpoch::new(self.cluster_epoch().get() + CLUSTER_MAP_HISTORY_LIMIT as u64 + 2)
                .unwrap();
        let pg = next.pgs.get_mut(&query.pg).unwrap();
        let new_primary = pg
            .acting_set
            .iter()
            .copied()
            .find(|node| *node != query.source.reporting_node_id())
            .unwrap();
        pg.state = PgState::Active;
        pg.active_primary = Some(new_primary);
        pg.active_metadata_proof = Some(query.prefix);
        pg.active_metadata_proof_epoch = Some(query.successor.cluster_epoch());
        pg.active_metadata_log_epoch = Some(query.successor.cluster_epoch());
        pg.previous_primary_lease = None;
        pg.peering_metadata_proof_floor = None;
        pg.peering_metadata_proof_floor_epoch = None;
        pg.peering_metadata_proof_floor_imported = false;
        let now = crate::clock::current_time_millis();
        for node in next.nodes.values_mut() {
            node.pg_observations.clear();
            node.last_observed_epoch = Some(next.cluster_epoch);
            node.last_heartbeat_ms = Some(now);
            node.lease_deadline_ms = Some(now + MAX_HEARTBEAT_LEASE_MS);
        }
        next.record_history_from(self);
        (next, new_primary)
    }

    pub(crate) fn prepare_peering_receipt_removal_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
    ) -> Result<PeeringReceiptRemovalProbe, ControlPlaneError> {
        self.prepare_peering_receipt_probe(query, deadline, false)
    }

    pub(crate) fn prepare_peering_marker_deletion_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
    ) -> Result<PeeringReceiptRemovalProbe, ControlPlaneError> {
        self.prepare_peering_receipt_probe(query, deadline, true)
    }

    fn prepare_peering_receipt_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
        deletion: bool,
    ) -> Result<PeeringReceiptRemovalProbe, ControlPlaneError> {
        let changed = || {
            ControlPlaneError::rpc_remote(
                "Peering removal probe requires an exact acknowledged reporter",
            )
        };
        let node = self
            .node(query.source.reporting_node_id())
            .ok_or_else(changed)?;
        let now_ms = crate::clock::current_time_millis();
        if (!deletion && !self.validate_live_peering_retirement_acknowledgement(query)?)
            || !node.can_serve_primary(self.cluster_epoch(), now_ms)
        {
            return Err(changed());
        }
        let topology =
            crate::PgTopology::new(&self.pgs.keys().map(|pg| pg.get()).collect::<Vec<_>>())
                .map_err(|_| changed())?;
        let mut wire_deadline =
            crate::storage_rpc::StorageRpcOperationDeadline::from_instant(deadline);
        wire_deadline.portable_wall_valid_until_ms =
            wire_deadline.portable_wall_valid_until_ms.min(
                node.lease_deadline_ms()
                    .ok_or_else(changed)?
                    .saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS),
            );
        let mut attempt = [0; 16];
        argmin_crypto::random::fill(&mut attempt).map_err(|_| {
            ControlPlaneError::rpc_protocol("could not generate Peering removal probe identity")
        })?;
        let mut request = crate::storage_rpc::complete_peering_receipt_removal::Request::new(
            crate::storage_rpc::complete_settled_prefix::Request {
                node: node.node_id(),
                pg: query.pg,
                epoch: self.cluster_epoch(),
                deadline: wire_deadline,
                topology: crate::storage_rpc::complete_settled_prefix::topology_digest(&topology),
            },
            node.node_incarnation(),
            attempt,
            query,
        )
        .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
        if deletion {
            let digest = self
                .peering_marker_deletion_authorization_at(
                    query,
                    node.node_incarnation(),
                    now_ms,
                    wire_deadline.portable_wall_valid_until_ms,
                )?
                .ok_or_else(|| {
                    ControlPlaneError::rpc_remote(
                        "no exact committed marker deletion authorization",
                    )
                })?;
            request = request.for_deletion(digest);
        }
        let probe = PeeringReceiptRemovalProbe {
            request,
            endpoint: node.endpoint().to_owned(),
            authority: self.authority_incarnation,
            deadline: deadline.min(wire_deadline.local_deadline()),
        };
        probe.validate(self)?;
        Ok(probe)
    }
}
