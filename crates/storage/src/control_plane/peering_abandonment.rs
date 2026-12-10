// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only destination nomination. A heartbeat is not durable evidence of
//! its tombstone or an authorization to install a command.

use super::*;
use crate::node_runtime::{AuthenticatedPeeringAbandonmentRestart, PeeringSuccessorPhase};
use crate::storage_rpc::{
    complete_peering_abandonment_restart as wire, complete_settled_prefix,
    StorageRpcOperationDeadline,
};
use std::time::{Duration, Instant};

#[path = "peering_abandonment/primary_selection.rs"]
#[allow(dead_code)] // Candidate authority projection; no network reader selects it yet.
pub(super) mod primary_selection;

#[path = "peering_abandonment/successor_selection.rs"]
mod successor_selection;
pub(crate) use successor_selection::{PeeringRestartDecision, PeeringSuccessorSelection};

#[path = "peering_abandonment/terminal_acknowledgement.rs"]
mod terminal_acknowledgement;
pub(crate) use terminal_acknowledgement::retirement_exchange;
pub use terminal_acknowledgement::AcknowledgePeeringRetirement;
#[cfg(test)]
pub(crate) use terminal_acknowledgement::PeeringCompletionTrial;
pub(crate) use terminal_acknowledgement::PeeringReceiptRemovalProbe;
pub use terminal_acknowledgement::PeeringRetirementReceiptQuery;
pub use terminal_acknowledgement::PrunePeeringRetirement;
pub use terminal_acknowledgement::RetirePeeringMarkerAuthorization;
pub(crate) use terminal_acknowledgement::{
    PeeringRetirementAcknowledgements, PeeringRetirementAuthorityWork, PeeringTerminalLedger,
};

#[cfg(test)]
use crate::node_runtime::PeeringAbandonmentSuccessorReport;

#[derive(Debug, thiserror::Error)]
pub(crate) enum PeeringAbandonmentDestinationError {
    #[error("read Peering abandonment source: {0}")]
    Source(#[from] ControlPlaneError),
    #[error("Peering abandonment requires the exact current historical recovery report")]
    Report,
    #[error(
        "Peering abandonment requires the unchanged cohort and the original slot owner as primary"
    )]
    Placement,
    #[error("Peering abandonment cannot cross another metadata or placement transition")]
    CompetingTransition,
    #[error("Peering abandonment requires a current lease on node {0:?}")]
    Lease(NodeId),
    #[error("Peering abandonment requires the same observed historical tip on node {0:?}")]
    Tip(NodeId),
    #[error(
        "Peering abandonment successor differs from the observed destination prefix on node {0:?}"
    )]
    SuccessorPrefix(NodeId),
    #[error("Peering abandonment destination changed after nomination")]
    Changed,
    #[error("Peering abandonment requires the selected storage node's current process")]
    Process,
    #[error("Peering abandonment destination nomination expired")]
    Expired,
    #[error("another Peering retirement for this PG is already acknowledged")]
    RetirementAlreadyAcknowledged,
    #[error("node {node:?} reported the acknowledged retired source for PG {pg:?}")]
    RetiredSourceReported { pg: PgId, node: NodeId },
    #[error(
        "node {node:?} reported a pending command at epoch {source_epoch} for PG {pg:?}, retired through epoch {retired_through}"
    )]
    RetiredSourceEpochReported {
        pg: PgId,
        node: NodeId,
        source_epoch: ClusterEpoch,
        retired_through: ClusterEpoch,
    },
}

/// Qualified discovery only; no mutation permit or claim of cohort convergence.
#[derive(Debug)]
#[allow(dead_code)] // No heartbeat carrier or recovery worker selects this yet.
pub(crate) struct PeeringAbandonmentRecoveryTask {
    pg: PgId,
    source: PendingMetadataCommandRecovery,
    successor: PendingMetadataCommandObservation,
    prefix: PgMetadataProof,
    phase: PeeringSuccessorPhase,
}

impl PeeringAbandonmentRecoveryTask {
    #[cfg(test)]
    pub(crate) fn successor_for_test(&self) -> PendingMetadataCommandObservation {
        self.successor
    }
}

/// The authority's current snapshot qualifies a positive retirement
/// observation. This is not a committed acknowledgement.
pub(crate) struct QualifiedPeeringRetirement {
    #[cfg(test)]
    task: PeeringAbandonmentRecoveryTask,
    binding: terminal_acknowledgement::RetirementBinding,
    deadline: Instant,
}

#[cfg(test)]
impl QualifiedPeeringRetirement {
    pub(crate) fn successor(&self) -> PendingMetadataCommandObservation {
        self.task.successor
    }
}

#[derive(Debug)]
#[allow(dead_code)] // No production recovery worker selects this yet.
pub(crate) enum PeeringAbandonmentRestartDiscovery {
    NoPendingEvidence,
    OriginalSourcePending,
    Successor(PeeringAbandonmentRecoveryTask),
}

/// Owns the exact query and before-RPC authority snapshot. A decoded payload
/// cannot replace the receipt returned by the authenticated client.
#[allow(dead_code)]
pub(crate) struct PeeringAbandonmentRestartProbe<'a> {
    snapshot: &'a ClusterControlSnapshot,
    primary: &'a NodeControlRecord,
    request: wire::Request,
    issued_at_ms: u64,
    lease_cutoff_ms: u64,
    deadline: Instant,
}

impl PeeringAbandonmentRestartProbe<'_> {
    pub(crate) fn request(&self) -> wire::Request {
        self.request
    }

    pub(crate) fn endpoint(&self) -> &str {
        self.primary.endpoint()
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn require_live(
        &self,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        if now_ms < self.issued_at_ms
            || now_ms >= self.request.route().deadline.portable_wall_valid_until_ms
            || Instant::now() >= self.deadline
        {
            return Err(PeeringAbandonmentDestinationError::Expired);
        }
        Ok(())
    }
}

/// Binds the destination to the same authority snapshot that contains the
/// exact report. The members include process incarnations and endpoints.
/// No receiver permit or detached route can be constructed from this view.
#[allow(dead_code)] // The dedicated Peering receiver is not yet wired.
pub(crate) struct PeeringAbandonmentDestination<'a> {
    snapshot: &'a ClusterControlSnapshot,
    pg: PgId,
    source: PendingMetadataCommandRecovery,
    members: Vec<&'a NodeControlRecord>,
    tip: PgMetadataProof,
    issued_at_ms: u64,
    valid_until_ms: u64,
}

impl PeeringAbandonmentDestination<'_> {
    pub(crate) fn require_map(
        &self,
        epoch: ClusterEpoch,
        freshness: RuntimeMapFreshnessProof,
        digest: RuntimeMapContentDigest,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        if epoch != self.snapshot.cluster_epoch()
            || freshness.authority_incarnation() != self.snapshot.authority_incarnation
            || matches!(freshness, RuntimeMapFreshnessProof::Reconstructed { .. })
            || self
                .snapshot
                .runtime_map(self.issued_at_ms)?
                .content_digest()
                != digest
        {
            return Err(PeeringAbandonmentDestinationError::Changed);
        }
        Ok(())
    }

    pub(crate) fn require_source_member(
        &self,
        node: NodeId,
        pg: PgId,
        now_ms: u64,
    ) -> Result<
        (
            PendingMetadataCommandRecovery,
            PgMetadataProof,
            ClusterEpoch,
            u64,
        ),
        PeeringAbandonmentDestinationError,
    > {
        use PeeringAbandonmentDestinationError as Error;
        if now_ms < self.issued_at_ms || now_ms >= self.valid_until_ms {
            return Err(Error::Expired);
        }
        if pg != self.pg || !self.members.iter().any(|member| member.node_id() == node) {
            return Err(Error::Placement);
        }
        Ok((
            self.source,
            self.tip,
            self.snapshot.cluster_epoch(),
            self.valid_until_ms,
        ))
    }

    /// A shortened lease invalidates this nomination. A longer lease never
    /// renews the original attempt or permits switching processes.
    #[allow(dead_code)] // Used by the next step's destination admission.
    pub(crate) fn require_current(
        &self,
        current: &ClusterControlSnapshot,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        if now_ms < self.issued_at_ms || now_ms >= self.valid_until_ms {
            return Err(Error::Expired);
        }
        if current.authority_incarnation != self.snapshot.authority_incarnation
            || current.cluster_epoch() != self.snapshot.cluster_epoch()
            || current.initial_topology != self.snapshot.initial_topology
        {
            return Err(Error::Changed);
        }
        let fresh =
            current.nominate_peering_abandonment_destination(self.pg, self.source, now_ms)?;
        if fresh.tip != self.tip
            || fresh.valid_until_ms < self.valid_until_ms
            || !fresh
                .members
                .iter()
                .map(|node| (node.node_id(), node.node_incarnation(), node.endpoint()))
                .eq(self
                    .members
                    .iter()
                    .map(|node| (node.node_id(), node.node_incarnation(), node.endpoint())))
        {
            return Err(Error::Changed);
        }
        Ok(())
    }
}

impl ClusterControlSnapshot {
    /// Bounded directory walk, not authorization. Kind 206 can inspect only
    /// the original reporter projected as the Peering primary. The durable
    /// command family and exact authority are checked by the observation,
    /// not inferred from a heartbeat.
    pub(crate) fn peering_restart_candidates(
        &self,
        after: Option<PgId>,
        limit: usize,
    ) -> Vec<(PgId, Option<PendingMetadataCommandRecovery>)> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let start = after.map_or(Unbounded, Excluded);
        let end = after.map_or(Unbounded, Included);
        self.pgs
            .range((start, Unbounded))
            .chain(
                after
                    .into_iter()
                    .flat_map(|_| self.pgs.range((Unbounded, end))),
            )
            .take(limit)
            .map(|(&pg, record)| {
                let report = (|| {
                    if record.state() != PgState::Peering {
                        return None;
                    }
                    let primary = *record.acting_set().first()?;
                    let pending = self
                        .node(primary)?
                        .pg_observation(pg)?
                        .pending_metadata_command()?;
                    (pending.cluster_epoch() < self.cluster_epoch())
                        .then(|| PendingMetadataCommandRecovery::new(primary, pending))
                })();
                (pg, report)
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn qualify_peering_retirement(
        &self,
        authenticated: crate::node_runtime::AuthenticatedPeeringRetirement<'_>,
    ) -> Result<QualifiedPeeringRetirement, PeeringAbandonmentDestinationError> {
        self.qualify_peering_retirement_at(authenticated, crate::clock::current_time_millis())
    }

    pub(crate) fn qualify_peering_retirement_at(
        &self,
        authenticated: crate::node_runtime::AuthenticatedPeeringRetirement<'_>,
        now_ms: u64,
    ) -> Result<QualifiedPeeringRetirement, PeeringAbandonmentDestinationError> {
        let (probe, observation) = authenticated.into_parts();
        let state = observation.state;
        let PeeringAbandonmentRestartDiscovery::Successor(task) = self
            .qualify_peering_abandonment_restart_at(
                &probe,
                wire::Observation::Successor {
                    successor: observation.successor,
                    prefix: PgMetadataProof::from_carriers(
                        state.applied_log_index,
                        state.applied_log_hash,
                        state.state_digest,
                    ),
                    phase: PeeringSuccessorPhase::Applied,
                },
                now_ms,
            )?
        else {
            return Err(PeeringAbandonmentDestinationError::Report);
        };
        let binding =
            terminal_acknowledgement::RetirementBinding::capture(self, &probe, &task, now_ms)?;
        probe.require_live(now_ms)?;
        Ok(QualifiedPeeringRetirement {
            #[cfg(test)]
            task,
            binding,
            deadline: probe.deadline(),
        })
    }

    #[allow(dead_code)] // Used by the next step's destination admission.
    pub(crate) fn nominate_peering_abandonment_destination(
        &self,
        pg: PgId,
        expected: PendingMetadataCommandRecovery,
        now_ms: u64,
    ) -> Result<PeeringAbandonmentDestination<'_>, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        let (record, primary_node) =
            self.require_peering_abandonment_placement(pg, expected, now_ms)?;
        let pending = expected.pending();
        let primary = expected.reporting_node_id();
        let primary_observation = primary_node.pg_observation(pg).ok_or(Error::Tip(primary))?;
        let tip = primary_observation.metadata_proof();
        if tip.applied_log_index() != pending.log_index() || tip.applied_log_hash().value() == 0 {
            return Err(Error::Tip(primary));
        }
        let mut valid_until_ms = u64::MAX;
        let mut members = Vec::with_capacity(record.acting_set().len());
        for &member in record.acting_set() {
            let node = self.node(member).ok_or(Error::Lease(member))?;
            if !node.can_serve_primary(self.cluster_epoch(), now_ms) {
                return Err(Error::Lease(member));
            }
            let observation = node.pg_observation(pg).ok_or(Error::Tip(member))?;
            if observation.state() != PgState::Peering
                || observation.observed_epoch() != self.cluster_epoch()
                || observation.observed_at_ms() > now_ms
                || observation.metadata_log_epoch() != pending.cluster_epoch()
                || observation.metadata_proof() != tip
                || observation.pending_metadata_command() != (member == primary).then_some(pending)
            {
                return Err(Error::Tip(member));
            }
            valid_until_ms =
                valid_until_ms.min(node.lease_deadline_ms().ok_or(Error::Lease(member))?);
            members.push(node);
        }
        // Unlike a projected Peering route's first acting-set member, this
        // accounts for reactivation preference and current serving leases.
        if peering_pg_primary_for_snapshot(self, record, now_ms) != Some(primary) {
            return Err(Error::Placement);
        }
        if deterministic_pg_primary_for_snapshot(self, record.acting_set(), now_ms) != Some(primary)
        {
            // The election above could only have selected this node through
            // the previous-primary preference. Its expiry can change the
            // result even while every member's current process lease is live.
            let previous = record
                .previous_primary_lease
                .as_ref()
                .ok_or(Error::Placement)?;
            valid_until_ms = valid_until_ms.min(previous.lease_deadline_ms);
        }
        if let Some(cutoff) = self.unavailable_replacement_grace_cutoff_for_pg(record) {
            valid_until_ms = valid_until_ms.min(cutoff);
        }
        Ok(PeeringAbandonmentDestination {
            snapshot: self,
            pg,
            source: expected,
            members,
            tip,
            issued_at_ms: now_ms,
            valid_until_ms,
        })
    }

    pub(crate) fn prepare_peering_abandonment_restart(
        &self,
        pg: PgId,
        source: PendingMetadataCommandRecovery,
        deadline: Instant,
    ) -> Result<PeeringAbandonmentRestartProbe<'_>, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        // Capture the local anchor before sampling wall time. No later
        // wall-clock observation can extend the original lease allowance.
        let started = Instant::now();
        let now_ms = crate::clock::current_time_millis();
        let (record, primary) = self.require_peering_restart_primary(pg, source, now_ms)?;
        if record.acting_set().first() != Some(&primary.node_id()) {
            // The read-only receiver only supports the conservative intersection
            // of actual selection and its installed Peering projection.
            return Err(Error::Placement);
        }
        let topology =
            crate::PgTopology::new(&self.pgs.keys().map(|pg| pg.get()).collect::<Vec<_>>())
                .map_err(|_| Error::Placement)?;
        let lease_cutoff_ms = primary
            .lease_deadline_ms()
            .ok_or(Error::Lease(primary.node_id()))?;
        let mut cutoff = StorageRpcOperationDeadline::from_instant(deadline);
        cutoff.portable_wall_valid_until_ms =
            cutoff
                .portable_wall_valid_until_ms
                .min(lease_cutoff_ms.saturating_sub(
                    crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS,
                ));
        if cutoff.portable_wall_valid_until_ms <= now_ms {
            return Err(Error::Expired);
        }
        let request = wire::Request::new(
            complete_settled_prefix::Request {
                node: primary.node_id(),
                pg,
                epoch: self.cluster_epoch(),
                deadline: cutoff,
                topology: complete_settled_prefix::topology_digest(&topology),
            },
            source,
        )
        .map_err(|_| Error::Report)?;
        let probe = PeeringAbandonmentRestartProbe {
            snapshot: self,
            primary,
            request,
            issued_at_ms: now_ms,
            lease_cutoff_ms,
            deadline: deadline.min(
                started
                    .checked_add(Duration::from_millis(
                        cutoff.portable_wall_valid_until_ms - now_ms,
                    ))
                    .ok_or(Error::Expired)?,
            ),
        };
        probe.require_live(crate::clock::current_time_millis())?;
        Ok(probe)
    }

    #[cfg(test)]
    pub(crate) fn qualify_peering_abandonment_restart(
        &self,
        authenticated: AuthenticatedPeeringAbandonmentRestart<'_>,
    ) -> Result<PeeringAbandonmentRestartDiscovery, PeeringAbandonmentDestinationError> {
        let (probe, observation) = authenticated.into_parts();
        let now_ms = crate::clock::current_time_millis();
        let result = self.qualify_peering_abandonment_restart_at(&probe, observation, now_ms)?;
        probe.require_live(crate::clock::current_time_millis())?;
        Ok(result)
    }

    fn qualify_peering_abandonment_restart_at(
        &self,
        probe: &PeeringAbandonmentRestartProbe<'_>,
        observation: wire::Observation,
        now_ms: u64,
    ) -> Result<PeeringAbandonmentRestartDiscovery, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        probe.require_live(now_ms)?;
        let route = probe.request.route();
        let source = probe.request.source();
        if self.authority_incarnation != probe.snapshot.authority_incarnation
            || self.cluster_epoch() != probe.snapshot.cluster_epoch()
            || self.initial_topology != probe.snapshot.initial_topology
            || !self.pgs.keys().eq(probe.snapshot.pgs.keys())
        {
            return Err(Error::Changed);
        }
        let (record, node) = self.require_peering_restart_primary(route.pg, source, now_ms)?;
        let prior_record = probe.snapshot.pg(route.pg).ok_or(Error::Changed)?;
        if node.node_incarnation() != probe.primary.node_incarnation()
            || node.endpoint() != probe.primary.endpoint()
            || node
                .lease_deadline_ms()
                .is_none_or(|deadline| deadline < probe.lease_cutoff_ms)
            || record.acting_set() != prior_record.acting_set()
            || record.acting_set().iter().any(|&member| {
                let Some(prior) = probe.snapshot.node(member) else {
                    return true;
                };
                self.node(member).is_none_or(|current| {
                    current.node_incarnation() != prior.node_incarnation()
                        || current.endpoint() != prior.endpoint()
                })
            })
        {
            return Err(Error::Changed);
        }
        Ok(match observation {
            wire::Observation::NoPendingEvidence => {
                PeeringAbandonmentRestartDiscovery::NoPendingEvidence
            }
            wire::Observation::OriginalSourcePending => {
                PeeringAbandonmentRestartDiscovery::OriginalSourcePending
            }
            wire::Observation::Successor {
                successor,
                prefix,
                phase,
            } => {
                self.require_peering_successor_prefix(node, route.pg, successor, prefix, now_ms)?;
                PeeringAbandonmentRestartDiscovery::Successor(PeeringAbandonmentRecoveryTask {
                    pg: route.pg,
                    source,
                    successor,
                    prefix,
                    phase,
                })
            }
        })
    }

    #[cfg(test)]
    fn discover_peering_abandonment_successor(
        &self,
        report: PeeringAbandonmentSuccessorReport,
        now_ms: u64,
    ) -> Result<PeeringAbandonmentRecoveryTask, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        let pg = report.pg();
        let source = report.source();
        let successor = report.successor();
        if successor.cluster_epoch() != self.cluster_epoch() || successor.log_index() != 1 {
            return Err(Error::Report);
        }
        let (_, primary_node) = self.require_peering_restart_primary(pg, source, now_ms)?;
        self.require_peering_successor_prefix(
            primary_node,
            pg,
            successor,
            report.prefix(),
            now_ms,
        )?;
        Ok(PeeringAbandonmentRecoveryTask {
            pg,
            source,
            successor,
            prefix: report.prefix(),
            phase: report.phase(),
        })
    }

    fn require_peering_restart_primary(
        &self,
        pg: PgId,
        source: PendingMetadataCommandRecovery,
        now_ms: u64,
    ) -> Result<(&PgControlRecord, &NodeControlRecord), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        let (record, primary_node) =
            self.require_peering_abandonment_placement(pg, source, now_ms)?;
        let primary = source.reporting_node_id();
        if !primary_node.can_serve_primary(self.cluster_epoch(), now_ms) {
            return Err(Error::Lease(primary));
        }
        if peering_pg_primary_for_snapshot(self, record, now_ms) != Some(primary) {
            return Err(Error::Placement);
        }
        Ok((record, primary_node))
    }

    fn require_peering_successor_prefix(
        &self,
        primary_node: &NodeControlRecord,
        pg: PgId,
        successor: PendingMetadataCommandObservation,
        prefix: PgMetadataProof,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        if successor.cluster_epoch() != self.cluster_epoch() || successor.log_index() != 1 {
            return Err(Error::Report);
        }
        let primary = primary_node.node_id();
        let observation = primary_node
            .pg_observation(pg)
            .ok_or(Error::SuccessorPrefix(primary))?;
        if observation.state() != PgState::Peering
            || observation.observed_epoch() != self.cluster_epoch()
            || observation.observed_at_ms() > now_ms
            || observation.metadata_log_epoch() != successor.cluster_epoch()
            || observation.metadata_proof() != prefix
        {
            return Err(Error::SuccessorPrefix(primary));
        }
        // Other members can still be at the source prefix. This discovery
        // result is not evidence that they applied or even installed it.
        Ok(())
    }

    fn require_peering_abandonment_placement(
        &self,
        pg: PgId,
        expected: PendingMetadataCommandRecovery,
        now_ms: u64,
    ) -> Result<(&PgControlRecord, &NodeControlRecord), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        let record = self.pg(pg).ok_or(Error::Report)?;
        let pending = expected.pending();
        if record.state() != PgState::Peering
            || pending.cluster_epoch() >= self.cluster_epoch()
            || self.pending_metadata_command_recovery_for_pg(record)? != Some(expected)
        {
            return Err(Error::Report);
        }
        let source = self.reconstructed_pg_route_at_epoch(pg, pending.cluster_epoch())?;
        let primary = expected.reporting_node_id();
        let source_set: BTreeSet<_> = source.acting_set().iter().copied().collect();
        let destination_set: BTreeSet<_> = record.acting_set().iter().copied().collect();
        if source.state() != PgState::Active
            || source.primary_node_id() != primary
            || !source_set.contains(&primary)
            || source_set.len() != source.acting_set().len()
            || destination_set.len() != record.acting_set().len()
            || source_set != destination_set
        {
            return Err(Error::Placement);
        }
        if record.metadata_transfer_fenced()
            || record.peering_metadata_transfer().is_some()
            || self.unavailable_pg_placement_transitions.contains_key(&pg)
            || self.unavailable_replacement_grace_elapsed_for_pg(record, now_ms)
        {
            return Err(Error::CompetingTransition);
        }
        let primary_node = self.node(primary).ok_or(Error::Lease(primary))?;
        if record
            .previous_primary_lease
            .as_ref()
            .is_some_and(|previous| {
                previous.blocks_activation(
                    primary,
                    primary_node.node_incarnation(),
                    primary_node.endpoint(),
                    now_ms,
                )
            })
        {
            return Err(Error::CompetingTransition);
        }
        Ok((record, primary_node))
    }
}

#[cfg(test)]
mod tests;
