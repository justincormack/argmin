// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Selects a successor-phase restart candidate from an authenticated primary
//! observation. This is neither the pre-reset installation selection nor
//! permission to mutate storage.

use super::*;
use crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS;
use crate::node_runtime::PeeringAbandonmentSuccessorReport;

pub(crate) enum PeeringRestartDecision {
    NoPendingEvidence,
    OriginalSourcePending,
    Successor(Box<PeeringSuccessorSelection>),
}

#[derive(Debug)]
#[allow(dead_code)] // Remote handoff does not consume the selection yet.
pub(crate) struct PeeringSuccessorSelection {
    task: PeeringAbandonmentRecoveryTask,
    authority_incarnation: AuthorityIncarnation,
    primary_process: NonZeroU64,
    primary_endpoint: String,
    cohort_sha256: [u8; 32],
    topology_sha256: [u8; 32],
    issued_at_ms: u64,
    valid_until_ms: u64,
    deadline: Instant,
}

impl PeeringSuccessorSelection {
    pub(crate) fn primary_endpoint(&self) -> &str {
        &self.primary_endpoint
    }

    pub(crate) fn handoff_request(
        &self,
        term: NonZeroU64,
    ) -> Result<
        crate::storage_rpc::complete_peering_successor_handoff::Request,
        crate::storage_rpc::StorageRpcPayloadError,
    > {
        use crate::storage_rpc::complete_peering_successor_handoff::Request;
        let route = complete_settled_prefix::Request {
            node: self.task.source.reporting_node_id(),
            pg: self.task.pg,
            epoch: self.task.successor.cluster_epoch(),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: self.valid_until_ms,
            },
            topology: self.topology_sha256,
        };
        Ok(Request {
            restart: wire::Request::new(route, self.task.source)?,
            authority: self.authority_incarnation,
            term,
            process: self.primary_process,
            issued_at_ms: self.issued_at_ms,
            cohort: self.cohort_sha256,
            successor: self.task.successor,
            prefix: self.task.prefix,
            phase: self.task.phase,
        })
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// An authority re-read can verify the report and destination prefix,
    /// but cannot tell Installed from PublicationStarted. Only a fresh
    /// durable storage read can verify the exact phase before any effect.
    pub(crate) fn require_current(
        &self,
        snapshot: &ClusterControlSnapshot,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        self.require_live(now_ms)?;
        if self.authority_incarnation != snapshot.authority_incarnation
            || self.task.successor.cluster_epoch() != snapshot.cluster_epoch()
        {
            return Err(Error::Changed);
        }
        let topology =
            crate::PgTopology::new(&snapshot.pgs.keys().map(|pg| pg.get()).collect::<Vec<_>>())
                .map_err(|_| Error::Changed)?;
        if self.topology_sha256 != complete_settled_prefix::topology_digest(&topology) {
            return Err(Error::Changed);
        }
        let (record, primary) =
            snapshot.require_peering_restart_primary(self.task.pg, self.task.source, now_ms)?;
        if record.acting_set().first() != Some(&primary.node_id())
            || primary.node_incarnation() != self.primary_process.get()
        {
            return Err(Error::Changed);
        }
        let (cohort, cutoff) = current_successor_cohort(snapshot, record, now_ms)?;
        if cohort != self.cohort_sha256 || cutoff < self.valid_until_ms {
            return Err(Error::Changed);
        }
        snapshot.require_peering_successor_prefix(
            primary,
            self.task.pg,
            self.task.successor,
            self.task.prefix,
            now_ms,
        )
    }

    pub(crate) fn phase(&self) -> PeeringSuccessorPhase {
        self.task.phase
    }

    #[cfg(test)]
    pub(crate) fn qualify_finalizer_bucket(
        &self,
        snapshot: &ClusterControlSnapshot,
        evidence: &crate::storage_rpc::complete_peering_finalizer_preparation::Evidence,
        now_ms: u64,
    ) -> Result<
        (
            crate::storage_rpc::complete_peering_finalizer_preparation::BucketTarget,
            String,
        ),
        PeeringAbandonmentDestinationError,
    > {
        use crate::storage_rpc::complete_peering_finalizer_preparation::BucketTarget;
        use PeeringAbandonmentDestinationError as Error;
        self.require_current(snapshot, now_ms)?;
        if self.phase() != PeeringSuccessorPhase::Applied {
            return Err(Error::Changed);
        }
        let (bucket, proof_epoch) = evidence.proof_route_subject();
        if proof_epoch != self.task.source.pending().cluster_epoch() {
            return Err(Error::Changed);
        }
        let topology =
            crate::PgTopology::new(&snapshot.pgs.keys().map(|pg| pg.get()).collect::<Vec<_>>())
                .map_err(|_| Error::Changed)?;
        let pg = PgId::new(topology.bucket_pg_for(bucket));
        // Require evidence the installed projection can actually carry:
        // an explicit historical entry or its synthesized retained baseline,
        // not an arbitrary epoch reconstructed from a current-route fallback.
        if !snapshot
            .cluster_map_at_epoch(proof_epoch)
            .is_some_and(|history| history.pg(pg).is_some())
            && snapshot.earliest_retained_pg_epoch(pg) != Some(proof_epoch)
        {
            return Err(Error::Changed);
        }
        let historical = snapshot
            .reconstructed_pg_route_at_epoch(pg, proof_epoch)
            .map_err(|_| Error::Changed)?;
        let node = historical.primary_node_id();
        if historical.state() != PgState::Active
            || !historical.acting_set().contains(&node)
            || node == self.task.source.reporting_node_id()
        {
            return Err(Error::Changed);
        }
        let peer = snapshot.node(node).ok_or(Error::Changed)?;
        if !peer.can_serve_primary(snapshot.cluster_epoch(), now_ms)
            || peer.lease_deadline_ms().is_none_or(|lease| {
                lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS) < self.valid_until_ms
            })
        {
            return Err(Error::Lease(node));
        }
        let process = NonZeroU64::new(peer.node_incarnation()).ok_or(Error::Process)?;
        let target = BucketTarget { node, process, pg };
        if peer.endpoint().is_empty() || evidence.require_target(target).is_err() {
            return Err(Error::Changed);
        }
        Ok((target, peer.endpoint().to_owned()))
    }

    #[cfg(test)]
    pub(crate) fn subject(&self) -> (PgId, PendingMetadataCommandRecovery, ClusterEpoch) {
        (
            self.task.pg,
            self.task.source,
            self.task.successor.cluster_epoch(),
        )
    }

    #[cfg(test)]
    pub(crate) fn require_local_projection(
        &self,
        authority: AuthorityIncarnation,
        process: u64,
        cohort_sha256: [u8; 32],
    ) -> Result<(Instant, u64), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        self.require_live(crate::clock::current_time_millis())?;
        if authority != self.authority_incarnation
            || process != self.primary_process.get()
            || cohort_sha256 != self.cohort_sha256
        {
            return Err(Error::Changed);
        }
        Ok((self.deadline, self.valid_until_ms))
    }

    pub(crate) fn require_live(
        &self,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        if now_ms < self.issued_at_ms
            || now_ms >= self.valid_until_ms
            || Instant::now() >= self.deadline
        {
            return Err(PeeringAbandonmentDestinationError::Expired);
        }
        Ok(())
    }

    /// Compare with fresh durable evidence, not just the position or CRC.
    /// A changed phase requires a fresh selection rather than renewing this
    /// one. The caller must still establish local route and process authority.
    #[allow(dead_code)] // Remote handoff will require fresh storage evidence.
    pub(crate) fn require_report(
        &self,
        report: PeeringAbandonmentSuccessorReport,
        now_ms: u64,
    ) -> Result<(), PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        self.require_live(now_ms)?;
        if report.pg() != self.task.pg
            || report.source() != self.task.source
            || report.successor() != self.task.successor
            || report.prefix() != self.task.prefix
            || report.phase() != self.task.phase
        {
            return Err(Error::Report);
        }
        Ok(())
    }
}

fn current_successor_cohort(
    snapshot: &ClusterControlSnapshot,
    record: &PgControlRecord,
    now_ms: u64,
) -> Result<([u8; 32], u64), PeeringAbandonmentDestinationError> {
    use PeeringAbandonmentDestinationError as Error;
    let mut cutoff = u64::MAX;
    let mut members = Vec::with_capacity(record.acting_set().len());
    for &member in record.acting_set() {
        let node = snapshot.node(member).ok_or(Error::Changed)?;
        if !node.can_serve_primary(snapshot.cluster_epoch(), now_ms) {
            return Err(Error::Lease(member));
        }
        if node.node_incarnation() == 0 || node.endpoint().is_empty() {
            return Err(Error::Process);
        }
        let lease = node.lease_deadline_ms().ok_or(Error::Lease(member))?;
        cutoff = cutoff.min(lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS));
        members.push((member, node.node_incarnation(), node.endpoint()));
    }
    if let Some(grace) = snapshot.unavailable_replacement_grace_cutoff_for_pg(record) {
        cutoff = cutoff.min(grace.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS));
    }
    Ok((
        primary_selection::cohort_sha256(members.into_iter()),
        cutoff,
    ))
}

impl ClusterControlSnapshot {
    #[cfg(test)]
    pub(crate) fn select_peering_abandonment_successor(
        &self,
        authenticated: AuthenticatedPeeringAbandonmentRestart<'_>,
    ) -> Result<PeeringSuccessorSelection, PeeringAbandonmentDestinationError> {
        match self.decide_peering_abandonment_restart(authenticated)? {
            PeeringRestartDecision::Successor(selection) => Ok(*selection),
            _ => Err(PeeringAbandonmentDestinationError::Report),
        }
    }

    pub(crate) fn decide_peering_abandonment_restart(
        &self,
        authenticated: AuthenticatedPeeringAbandonmentRestart<'_>,
    ) -> Result<PeeringRestartDecision, PeeringAbandonmentDestinationError> {
        use PeeringAbandonmentDestinationError as Error;
        let (probe, observation) = authenticated.into_parts();
        let started = Instant::now();
        let now_ms = crate::clock::current_time_millis();
        let task = match self.qualify_peering_abandonment_restart_at(&probe, observation, now_ms)? {
            PeeringAbandonmentRestartDiscovery::Successor(task) => task,
            PeeringAbandonmentRestartDiscovery::NoPendingEvidence => {
                probe.require_live(crate::clock::current_time_millis())?;
                return Ok(PeeringRestartDecision::NoPendingEvidence);
            }
            PeeringAbandonmentRestartDiscovery::OriginalSourcePending => {
                probe.require_live(crate::clock::current_time_millis())?;
                return Ok(PeeringRestartDecision::OriginalSourcePending);
            }
        };
        let record = self.pg(task.pg).ok_or(Error::Changed)?;
        let primary_process =
            NonZeroU64::new(probe.primary.node_incarnation()).ok_or(Error::Process)?;
        let (cohort_sha256, current_cutoff) = current_successor_cohort(self, record, now_ms)?;
        let mut valid_until_ms =
            current_cutoff.min(probe.request.route().deadline.portable_wall_valid_until_ms);
        for &member in record.acting_set() {
            let previous = probe.snapshot.node(member).ok_or(Error::Changed)?;
            let lease = previous.lease_deadline_ms().ok_or(Error::Lease(member))?;
            valid_until_ms =
                valid_until_ms.min(lease.saturating_sub(CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS));
        }
        // The probe required the selected primary to be first in the acting
        // set; with all member leases live, its election doesn't depend on an
        // expiring previous-primary preference.
        let remaining_ms = valid_until_ms
            .checked_sub(now_ms)
            .filter(|&remaining| remaining != 0)
            .ok_or(Error::Expired)?;
        let deadline = probe.deadline().min(
            started
                .checked_add(Duration::from_millis(remaining_ms))
                .ok_or(Error::Expired)?,
        );
        let selection = PeeringSuccessorSelection {
            task,
            authority_incarnation: self.authority_incarnation,
            primary_process,
            primary_endpoint: probe.primary.endpoint().to_owned(),
            cohort_sha256,
            topology_sha256: probe.request.route().topology,
            issued_at_ms: now_ms,
            valid_until_ms,
            deadline,
        };
        let checked_at_ms = crate::clock::current_time_millis();
        if checked_at_ms < now_ms || checked_at_ms >= valid_until_ms || Instant::now() >= deadline {
            return Err(Error::Expired);
        }
        Ok(PeeringRestartDecision::Successor(Box::new(selection)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_command::{metadata_command_log_hash, MetadataCommandLogIndex};

    #[test]
    fn peering_abandonment_successor_selection_binds_exact_report_and_cohort() {
        use PeeringAbandonmentDestinationError as Error;
        let (mut before, source, _) = super::super::tests::setup();
        let primary = source.reporting_node_id();
        let (&pg, record) = before.pgs.iter().next().unwrap();
        let witness = record.acting_set()[1];
        let epoch = before.cluster_epoch();
        let now = crate::clock::current_time_millis();
        for node in before.nodes.values_mut() {
            node.lease_deadline_ms = Some(now + 120_000);
            node.pg_observations.get_mut(&pg).unwrap().observed_at_ms = now;
        }
        let witness_cutoff = now + 60_000;
        before.nodes.get_mut(&witness).unwrap().lease_deadline_ms = Some(witness_cutoff);
        let successor = PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 42, [7; 32]);
        let equal_crc = PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 42, [8; 32]);
        let applied_hash =
            metadata_command_log_hash(epoch, pg, MetadataCommandLogIndex::new(1).unwrap(), 0, 42);
        for phase in [
            PeeringSuccessorPhase::Installed,
            PeeringSuccessorPhase::PublicationStarted,
            PeeringSuccessorPhase::Applied,
        ] {
            let prefix = match phase {
                PeeringSuccessorPhase::Applied => {
                    PgMetadataProof::current(1, applied_hash.value(), 23)
                }
                _ => PgMetadataProof::current(0, 0, 23),
            };
            let observation = before
                .nodes
                .get_mut(&primary)
                .unwrap()
                .pg_observations
                .get_mut(&pg)
                .unwrap();
            observation.metadata_log_epoch = epoch;
            observation.metadata_proof = prefix;
            // The witness is deliberately still at the old prefix.
            let probe = || {
                before
                    .prepare_peering_abandonment_restart(
                        pg,
                        source,
                        Instant::now() + Duration::from_secs(90),
                    )
                    .unwrap()
            };
            let receipt = || {
                AuthenticatedPeeringAbandonmentRestart::for_test(
                    probe(),
                    wire::Observation::Successor {
                        successor,
                        prefix,
                        phase,
                    },
                )
            };
            let mut renewed = before.clone();
            renewed.nodes.get_mut(&witness).unwrap().lease_deadline_ms = Some(now + 120_000);
            let selection = renewed
                .select_peering_abandonment_successor(receipt())
                .unwrap();
            let report = |id, phase| {
                PeeringAbandonmentSuccessorReport::successor_for_test(pg, source, id, prefix, phase)
            };
            let exact = report(successor, phase);
            selection
                .require_report(exact, selection.issued_at_ms)
                .unwrap();
            assert_eq!(
                selection.primary_process.get(),
                before.node(primary).unwrap().node_incarnation()
            );
            assert_eq!(
                selection.authority_incarnation,
                before.authority_incarnation
            );
            assert_eq!(
                selection.cohort_sha256,
                primary_selection::cohort_sha256(before.pg(pg).unwrap().acting_set().iter().map(
                    |&member| {
                        let node = before.node(member).unwrap();
                        (member, node.node_incarnation(), node.endpoint())
                    }
                ))
            );
            assert_eq!(
                selection.valid_until_ms,
                witness_cutoff - CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS
            );
            let request = selection.handoff_request(NonZeroU64::MIN).unwrap();
            assert_eq!(
                request
                    .restart
                    .route()
                    .deadline
                    .portable_wall_valid_until_ms,
                selection.valid_until_ms,
            );
            selection
                .require_current(&renewed, selection.issued_at_ms)
                .unwrap();
            let mut shortened = renewed.clone();
            shortened.nodes.get_mut(&witness).unwrap().lease_deadline_ms = Some(witness_cutoff - 1);
            assert!(matches!(
                selection.require_current(&shortened, selection.issued_at_ms),
                Err(Error::Changed),
            ));
            let mut crossed_prefix = renewed.clone();
            crossed_prefix
                .nodes
                .get_mut(&primary)
                .unwrap()
                .pg_observations
                .get_mut(&pg)
                .unwrap()
                .metadata_proof = PgMetadataProof::current(0, 0, 43);
            assert!(matches!(
                selection.require_current(&crossed_prefix, selection.issued_at_ms),
                Err(Error::SuccessorPrefix(id)) if id == primary,
            ));
            assert!(matches!(
                selection.require_current(&renewed, selection.valid_until_ms),
                Err(Error::Expired),
            ));
            assert!(matches!(
                selection.require_report(exact, selection.valid_until_ms),
                Err(Error::Expired)
            ));
            assert!(matches!(
                selection.require_report(report(equal_crc, phase), selection.issued_at_ms),
                Err(Error::Report)
            ));
            let different_phase = if phase == PeeringSuccessorPhase::Installed {
                PeeringSuccessorPhase::PublicationStarted
            } else {
                PeeringSuccessorPhase::Installed
            };
            assert!(matches!(
                selection
                    .require_report(report(successor, different_phase), selection.issued_at_ms),
                Err(Error::Report)
            ));

            for change in 0..3 {
                let mut changed = renewed.clone();
                let node = changed.nodes.get_mut(&witness).unwrap();
                match change {
                    0 => node.node_incarnation += 1,
                    1 => node.endpoint.push_str("-replacement"),
                    _ => node.lease_deadline_ms = Some(now),
                }
                let result = changed.select_peering_abandonment_successor(receipt());
                assert!(
                    match change {
                        0 | 1 => matches!(result, Err(Error::Changed)),
                        _ => matches!(result, Err(Error::Lease(id)) if id == witness),
                    },
                    "{result:?}"
                );
                assert!(matches!(
                    selection.require_current(&changed, selection.issued_at_ms),
                    Err(Error::Changed | Error::Lease(_)),
                ));
            }
            for observation in [
                wire::Observation::NoPendingEvidence,
                wire::Observation::OriginalSourcePending,
            ] {
                assert!(matches!(
                    before.select_peering_abandonment_successor(
                        AuthenticatedPeeringAbandonmentRestart::for_test(probe(), observation)
                    ),
                    Err(Error::Report)
                ));
            }
            let mut expired = probe();
            expired.deadline = Instant::now();
            assert!(matches!(
                before.select_peering_abandonment_successor(
                    AuthenticatedPeeringAbandonmentRestart::for_test(
                        expired,
                        wire::Observation::Successor {
                            successor,
                            prefix,
                            phase
                        }
                    )
                ),
                Err(Error::Expired)
            ));
        }
    }
}
