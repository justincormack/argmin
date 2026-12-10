// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::{
    openraft_client_write_error, submitted_control_plane_command,
    validate_control_plane_command_replication_size_detailed, ControlPlaneRaftCommandOutcome,
    ControlPlaneRaftLogId, ControlPlaneRaftProposalAttempt, ControlPlaneRaftSnapshotGeneration,
    SubmittedControlPlaneRaftCommand,
};
use super::{ControlPlaneRaftAuthority, ControlPlaneRaftTerm};
#[cfg(test)]
use crate::control_plane::PeeringCompletionTrial;
use crate::control_plane::{
    ClusterControlSnapshot, ControlPlaneError, PeeringReceiptRemovalProbe,
    PeeringRetirementAuthorityWork, PeeringRetirementReceiptQuery, PrunePeeringRetirement,
    RetirePeeringMarkerAuthorization,
};
use crate::control_plane_command::{ControlPlaneCommand, ControlPlaneCommandStateMachine};
use crate::control_plane_raft_host::PeeringRetirementProposalClock;
use crate::node_runtime::{AuthenticatedPeeringReceiptRemoval, PeeringReceiptRemovalReader};
use std::time::Instant;
use tokio::sync::MutexGuard;

pub(crate) struct PreparedPeeringReceiptRemoval<'a> {
    authority: &'a ControlPlaneRaftAuthority,
    term: ControlPlaneRaftTerm,
    probe: PeeringReceiptRemovalProbe,
}

pub(crate) struct ObservedPeeringReceiptRemoval<'a> {
    authority: &'a ControlPlaneRaftAuthority,
    term: ControlPlaneRaftTerm,
    authenticated: AuthenticatedPeeringReceiptRemoval,
}

impl<'a> PreparedPeeringReceiptRemoval<'a> {
    pub(crate) fn inspect(
        self,
        reader: &PeeringReceiptRemovalReader,
    ) -> Result<ObservedPeeringReceiptRemoval<'a>, ControlPlaneError> {
        let authenticated = reader
            .inspect(self.probe)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(ObservedPeeringReceiptRemoval {
            authority: self.authority,
            term: self.term,
            authenticated,
        })
    }
}

impl<'a> ObservedPeeringReceiptRemoval<'a> {
    pub(crate) async fn qualify(
        self,
    ) -> Result<QualifiedPeeringReceiptRemoval<'a>, ControlPlaneError> {
        if self.authenticated.prune_sha256().is_some() {
            return Err(ControlPlaneError::rpc_protocol(
                "expected Peering removal marker observation, not deletion",
            ));
        }
        self.authority
            .qualify_peering_receipt_removal(self.authenticated, self.term)
            .await
    }

    pub(crate) async fn qualify_deletion(
        self,
    ) -> Result<QualifiedPeeringMarkerDeletion<'a>, ControlPlaneError> {
        let prune_sha256 = self.authenticated.prune_sha256().ok_or_else(|| {
            ControlPlaneError::rpc_protocol("expected Peering marker deletion receipt")
        })?;
        let qualified = self
            .authority
            .qualify_peering_receipt_removal(self.authenticated, self.term)
            .await?;
        Ok(QualifiedPeeringMarkerDeletion {
            qualified,
            prune_sha256,
        })
    }
}

/// A request-bound positive marker read qualified by this Raft process in
/// this term. It is not a command and confers no mutation authority.
pub(crate) struct QualifiedPeeringReceiptRemoval<'a> {
    authority: &'a ControlPlaneRaftAuthority,
    term: ControlPlaneRaftTerm,
    authenticated: AuthenticatedPeeringReceiptRemoval,
    // The authenticated holder remains the authority at submission time.
    #[cfg(test)]
    receipt: PeeringRetirementReceiptQuery,
}

/// Authenticated durable deletion, under the same serving term and lease as
/// the probe. This is not an active marker observation or proposal authority.
pub(crate) struct QualifiedPeeringMarkerDeletion<'a> {
    qualified: QualifiedPeeringReceiptRemoval<'a>,
    prune_sha256: [u8; 32],
}

impl<'a> QualifiedPeeringMarkerDeletion<'a> {
    pub(crate) fn subject(&self) -> (PeeringRetirementReceiptQuery, [u8; 32]) {
        (self.qualified.authenticated.receipt(), self.prune_sha256)
    }

    #[cfg(test)]
    /// Exercise the last pre-dispatch boundary without publishing or
    /// exporting a capability that could later dispatch a command.
    pub(crate) async fn test_trial_retirement_on(
        self,
        authority: &'a ControlPlaneRaftAuthority,
        clock: PeeringRetirementProposalClock<'_>,
    ) -> Result<(ControlPlaneRaftLogId, Vec<u8>, PeeringCompletionTrial), ControlPlaneError> {
        clock.require_authority(authority)?;
        let admission = self
            .qualified
            .admit_proposal(authority, ReceiptProposal::RetireAuthorization)
            .await?;
        let (command, _) = admission.trial_completion(&clock)?;
        let trial = PeeringCompletionTrial::prepare(admission.durable.arc(), command)?;
        let base = admission
            .require_current_tip(ReceiptProposal::RetireAuthorization)
            .await?
            .ok_or(ControlPlaneError::AuthorityNotServing)?;
        command.require_proposal_time(admission.sample_time(&clock)?)?;
        admission.observation.authenticated.require_live()?;
        Ok((base, command.encode(), trial))
    }

    pub(crate) async fn submit_retirement_on(
        self,
        authority: &'a ControlPlaneRaftAuthority,
        clock: PeeringRetirementProposalClock<'_>,
    ) -> Result<SubmittedControlPlaneRaftCommand, ControlPlaneError> {
        clock.require_authority(authority)?;
        let admission = self
            .qualified
            .admit_proposal(authority, ReceiptProposal::RetireAuthorization)
            .await?;
        let (completion, rebase) = admission.trial_completion(&clock)?;
        let command = ControlPlaneCommand::RetirePeeringMarkerAuthorization(completion);
        validate_control_plane_command_replication_size_detailed(&command)?;
        admission
            .require_current_tip(ReceiptProposal::RetireAuthorization)
            .await?;
        completion.require_proposal_time(admission.sample_time(&clock)?)?;
        admission.observation.authenticated.require_live()?;
        admission
            .dispatch(command, rebase, "Peering marker retirement client-write")
            .await
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReceiptProposal {
    Prune,
    RetireAuthorization,
}

impl ReceiptProposal {
    fn expects_deletion(self) -> bool {
        match self {
            Self::Prune => false,
            Self::RetireAuthorization => true,
        }
    }

    fn expired(self, phase: &str) -> ControlPlaneError {
        match self {
            Self::Prune => prune_expired(phase),
            Self::RetireAuthorization => ControlPlaneError::rpc_remote(format!(
                "Peering marker deletion completion expired while {phase}"
            )),
        }
    }
}

/// Closed submission section. Only this module can pair qualified
/// evidence with command serialization and the checked writable Raft tip.
/// Only the consuming authenticated submission path below can dispatch.
struct PeeringReceiptProposalAdmission<'a> {
    _serialization: MutexGuard<'a, ()>,
    observation: QualifiedPeeringReceiptRemoval<'a>,
    proposal: ControlPlaneRaftProposalAttempt,
    durable: ControlPlaneRaftSnapshotGeneration,
}

#[cfg(test)]
impl QualifiedPeeringReceiptRemoval<'_> {
    pub(crate) fn receipt(&self) -> PeeringRetirementReceiptQuery {
        self.receipt
    }

    /// Exercise the prospective handoff without authorizing a proposal.
    /// A future mutation must revalidate under its own submission boundary.
    pub(crate) async fn revalidate_on(
        self,
        authority: &ControlPlaneRaftAuthority,
    ) -> Result<Self, ControlPlaneError> {
        if !std::ptr::eq(self.authority, authority) {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        self.authority
            .qualify_peering_receipt_removal(self.authenticated, self.term)
            .await
    }
}

impl<'a> QualifiedPeeringReceiptRemoval<'a> {
    async fn admit_prune(
        self,
        authority: &'a ControlPlaneRaftAuthority,
    ) -> Result<PeeringReceiptProposalAdmission<'a>, ControlPlaneError> {
        self.admit_proposal(authority, ReceiptProposal::Prune).await
    }

    async fn admit_proposal(
        self,
        authority: &'a ControlPlaneRaftAuthority,
        purpose: ReceiptProposal,
    ) -> Result<PeeringReceiptProposalAdmission<'a>, ControlPlaneError> {
        if self.authenticated.prune_sha256().is_some() != purpose.expects_deletion() {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering receipt observation does not match proposal purpose",
            ));
        }
        if !std::ptr::eq(self.authority, authority) {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        self.authenticated.require_live()?;
        let deadline = self.authenticated.deadline();
        let serialization = tokio::time::timeout_at(
            deadline.into(),
            authority.volatile_heartbeat_update_gate.lock(),
        )
        .await
        .map_err(|_| purpose.expired("waiting for command serialization"))?;
        self.authenticated.require_live()?;
        let (base, durable) = tokio::time::timeout_at(deadline.into(), async {
            let status = authority.confirmed_linearized_authority_status().await?;
            if status.current_term() != Some(self.term) {
                return Err(ControlPlaneError::AuthorityNotServing);
            }
            let (durable, applied, _) = authority
                .retained_state_machine_snapshot_generation()
                .await?;
            let base = applied
                .filter(|tip| Some(*tip) == status.applied())
                .ok_or(ControlPlaneError::AuthorityNotServing)?;
            // Uncommitted heartbeat leases may not authorize a proposal. They
            // may also contradict previously acknowledged reporter evidence.
            self.authenticated.validate(durable.arc())?;
            if let Some(overlay) = authority.volatile_heartbeat_overlay_arc(self.term, base)? {
                self.authenticated.validate(&overlay)?;
            }
            if purpose.expects_deletion() {
                authority.require_durable_marker_deletion_read(base)?;
            }
            Ok::<_, ControlPlaneError>((base, durable))
        })
        .await
        .map_err(|_| purpose.expired("checking committed evidence"))??;
        let proposal = tokio::time::timeout_at(deadline.into(), async {
            let proposal = authority.prepare_writable_proposal(deadline).await?;
            let current = authority.status().await?;
            if proposal.leader_id.term != self.term
                || proposal.last_log_id != Some(base)
                || !current.linearized_authority_serving()
                || current.current_term() != Some(self.term)
                || current.applied() != Some(base)
                || current.last_log_id() != Some(base)
            {
                return Err(ControlPlaneError::AuthorityNotServing);
            }
            Ok::<_, ControlPlaneError>(proposal)
        })
        .await
        .map_err(|_| purpose.expired("preparing the writable proposal"))??;
        self.authenticated.require_live()?;
        Ok(PeeringReceiptProposalAdmission {
            _serialization: serialization,
            observation: self,
            proposal,
            durable,
        })
    }

    /// Exercise the exact pre-proposal path, then release serialization. The
    /// observed receipt and tip cannot reconstruct a submission capability.
    #[cfg(test)]
    pub(crate) async fn test_admit_prune_on(
        self,
        authority: &'a ControlPlaneRaftAuthority,
    ) -> Result<(PeeringRetirementReceiptQuery, Option<ControlPlaneRaftLogId>), ControlPlaneError>
    {
        let admission = self.admit_prune(authority).await?;
        Ok((
            admission.observation.receipt(),
            admission.proposal.last_log_id,
        ))
    }

    #[cfg(test)]
    pub(crate) async fn test_trial_prune_on(
        self,
        authority: &'a ControlPlaneRaftAuthority,
        clock: PeeringRetirementProposalClock<'_>,
    ) -> Result<(Vec<u8>, ClusterControlSnapshot), ControlPlaneError> {
        clock.require_authority(authority)?;
        let admission = self.admit_prune(authority).await?;
        let (command, trial, _) = admission.trial(&clock)?;
        Ok((command.encode(), trial))
    }

    pub(crate) async fn submit_prune_on(
        self,
        authority: &'a ControlPlaneRaftAuthority,
        clock: PeeringRetirementProposalClock<'_>,
    ) -> Result<SubmittedControlPlaneRaftCommand, ControlPlaneError> {
        clock.require_authority(authority)?;
        self.admit_prune(authority).await?.submit(&clock).await
    }
}

impl PeeringReceiptProposalAdmission<'_> {
    fn sample_time(
        &self,
        clock: &PeeringRetirementProposalClock<'_>,
    ) -> Result<u64, ControlPlaneError> {
        clock.sample(
            self.proposal.leader_id.term,
            self.durable.arc().max_committed_timestamp_ms(),
        )
    }

    async fn require_current_tip(
        &self,
        purpose: ReceiptProposal,
    ) -> Result<Option<ControlPlaneRaftLogId>, ControlPlaneError> {
        let base = self.proposal.last_log_id;
        let status = tokio::time::timeout_at(
            self.observation.authenticated.deadline().into(),
            self.observation.authority.status(),
        )
        .await
        .map_err(|_| purpose.expired("checking the final proposal tip"))??;
        if !status.linearized_authority_serving()
            || status.current_term() != Some(self.proposal.leader_id.term)
            || status.applied() != base
            || status.last_log_id() != base
        {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        Ok(base)
    }

    fn trial_completion(
        &self,
        clock: &PeeringRetirementProposalClock<'_>,
    ) -> Result<
        (
            RetirePeeringMarkerAuthorization,
            Option<ClusterControlSnapshot>,
        ),
        ControlPlaneError,
    > {
        let snapshot = self.durable.arc();
        let command = self
            .observation
            .authenticated
            .completion_log_input(snapshot, self.sample_time(clock)?)?;
        let apply = |snapshot: &ClusterControlSnapshot| {
            let result = snapshot.apply_control_plane_command(
                ControlPlaneCommand::RetirePeeringMarkerAuthorization(command),
            )?;
            if !result.changed() {
                return Err(ControlPlaneError::invariant_failure(
                    "admitted Peering marker retirement did not retire its authorization",
                ));
            }
            Ok(result.into_snapshot())
        };
        apply(snapshot)?;
        let base = self
            .proposal
            .last_log_id
            .ok_or(ControlPlaneError::AuthorityNotServing)?;
        let rebase = self
            .observation
            .authority
            .volatile_heartbeat_overlay_arc(self.proposal.leader_id.term, base)?
            .map(|overlay| apply(&overlay))
            .transpose()?;
        Ok((command, rebase))
    }

    fn trial(
        &self,
        clock: &PeeringRetirementProposalClock<'_>,
    ) -> Result<
        (
            PrunePeeringRetirement,
            ClusterControlSnapshot,
            Option<ClusterControlSnapshot>,
        ),
        ControlPlaneError,
    > {
        let snapshot = self.durable.arc();
        let term = self.proposal.leader_id.term;
        let now = clock.sample(term, snapshot.max_committed_timestamp_ms())?;
        let auth = &self.observation.authenticated;
        let prune = auth.prune_log_input(snapshot, now)?;
        let command = ControlPlaneCommand::PrunePeeringRetirement(prune);
        let trial = snapshot.apply_control_plane_command(command.clone())?;
        if !trial.changed() {
            return Err(ControlPlaneError::invariant_failure(
                "admitted Peering receipt prune did not advance its ledger phase",
            ));
        }
        let base = self
            .proposal
            .last_log_id
            .ok_or(ControlPlaneError::AuthorityNotServing)?;
        let rebase = self
            .observation
            .authority
            .volatile_heartbeat_overlay_arc(term, base)?
            .map(|overlay| {
                let applied = overlay.apply_control_plane_command(command)?;
                if !applied.changed() {
                    return Err(ControlPlaneError::invariant_failure(
                        "Peering receipt prune outcome changed in the heartbeat overlay",
                    ));
                }
                Ok::<_, ControlPlaneError>(applied.into_snapshot())
            })
            .transpose()?;
        auth.require_live()?;
        Ok((prune, trial.into_snapshot(), rebase))
    }

    async fn submit(
        self,
        clock: &PeeringRetirementProposalClock<'_>,
    ) -> Result<SubmittedControlPlaneRaftCommand, ControlPlaneError> {
        let (prune, _trial, rebase) = self.trial(clock)?;
        let command = ControlPlaneCommand::PrunePeeringRetirement(prune);
        validate_control_plane_command_replication_size_detailed(&command)?;
        self.require_current_tip(ReceiptProposal::Prune).await?;
        prune.require_proposal_time(self.sample_time(clock)?)?;
        self.observation.authenticated.require_live()?;
        self.dispatch(command, rebase, "Peering receipt prune client-write")
            .await
    }

    async fn dispatch(
        self,
        command: ControlPlaneCommand,
        rebase: Option<ClusterControlSnapshot>,
        operation: &'static str,
    ) -> Result<SubmittedControlPlaneRaftCommand, ControlPlaneError> {
        let authority = self.observation.authority;
        let term = self.proposal.leader_id.term;
        // Once handed to Raft, expiry is no longer a pre-dispatch rejection.
        // Do not cancel or retry a command whose outcome may be ambiguous.
        let response = authority
            .raft
            .client_write(command)
            .await
            .map_err(|error| openraft_client_write_error(operation, error))?;
        let submitted = submitted_control_plane_command(response)?;
        if let (Some(snapshot), ControlPlaneRaftCommandOutcome::Applied(_)) =
            (rebase, submitted.outcome())
        {
            authority
                .publish_rebased_volatile_heartbeat_overlay(term, submitted.log_id(), snapshot)
                .await?;
        }
        Ok(submitted)
    }
}

fn expired() -> ControlPlaneError {
    ControlPlaneError::rpc_remote("Peering removal observation expired")
}

fn prune_expired(phase: &str) -> ControlPlaneError {
    ControlPlaneError::rpc_remote(format!("Peering receipt prune expired while {phase}"))
}

impl ControlPlaneRaftAuthority {
    pub(crate) async fn select_peering_retirement_work(
        &self,
        after: Option<crate::PgId>,
        limit: usize,
        deadline: Instant,
    ) -> Result<Vec<PeeringRetirementAuthorityWork>, ControlPlaneError> {
        tokio::time::timeout_at(deadline.into(), async {
            let selected = self.linearized_control_plane_snapshot_selection().await?;
            Self::derive_linearized_snapshot(
                selected,
                "Peering retirement selection",
                move |snapshot, _| Ok(snapshot.peering_retirement_authority_work(after, limit)),
            )
            .await
        })
        .await
        .map_err(|_| expired())?
    }

    /// Read-only reconciliation. Negative evidence never proves deletion;
    /// a positive answer is returned only once the exact receipt is durable.
    #[cfg(test)]
    pub(crate) async fn linearized_peering_marker_completion(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: Instant,
    ) -> Result<bool, ControlPlaneError> {
        self.read_durable_peering_marker_completion(deadline, move |snapshot| {
            Ok(snapshot.has_exact_peering_marker_completion(query, prune_sha256))
        })
        .await
    }

    pub(crate) async fn linearized_peering_marker_completion_for_reporter(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        incarnation: u64,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<bool, ControlPlaneError> {
        let deadline = not_after_ms
            .checked_sub(now_ms)
            .filter(|remaining| *remaining > 0)
            .and_then(|remaining| {
                Instant::now().checked_add(std::time::Duration::from_millis(remaining))
            })
            .ok_or_else(|| ReceiptProposal::RetireAuthorization.expired("checking reporter"))?;
        self.read_durable_peering_marker_completion(deadline, move |snapshot| {
            snapshot.require_peering_marker_reporter_at(
                query,
                incarnation,
                now_ms,
                not_after_ms,
            )?;
            Ok(snapshot.has_exact_peering_marker_completion(query, prune_sha256))
        })
        .await
    }

    async fn read_durable_peering_marker_completion(
        &self,
        deadline: Instant,
        check: impl FnOnce(&ClusterControlSnapshot) -> Result<bool, ControlPlaneError> + Send + 'static,
    ) -> Result<bool, ControlPlaneError> {
        let expired =
            || ReceiptProposal::RetireAuthorization.expired("reconciling durable completion");
        if Instant::now() >= deadline {
            return Err(expired());
        }
        tokio::time::timeout_at(deadline.into(), async {
            let selected = self.linearized_control_plane_snapshot_selection().await?;
            let applied = selected.applied;
            let completed = Self::derive_linearized_snapshot(
                selected,
                "Peering marker completion",
                move |snapshot, _| check(snapshot),
            )
            .await?;
            if completed {
                self.require_durable_marker_deletion_read(applied)?;
            }
            if Instant::now() >= deadline {
                return Err(expired());
            }
            Ok(completed)
        })
        .await
        .map_err(|_| expired())?
    }
}

impl ControlPlaneRaftAuthority {
    pub(crate) async fn linearized_peering_receipt_removal_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
    ) -> Result<PreparedPeeringReceiptRemoval<'_>, ControlPlaneError> {
        self.linearized_peering_receipt_probe(query, deadline, false)
            .await
    }

    pub(crate) async fn linearized_peering_marker_deletion_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
    ) -> Result<PreparedPeeringReceiptRemoval<'_>, ControlPlaneError> {
        self.linearized_peering_receipt_probe(query, deadline, true)
            .await
    }

    async fn linearized_peering_receipt_probe(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
        deletion: bool,
    ) -> Result<PreparedPeeringReceiptRemoval<'_>, ControlPlaneError> {
        if Instant::now() >= deadline {
            return Err(expired());
        }
        tokio::time::timeout_at(deadline.into(), async {
            let selected = self.linearized_control_plane_snapshot_selection().await?;
            let term = selected.applied.committed_leader_id().term;
            let probe = Self::derive_linearized_snapshot(
                selected,
                "Peering receipt removal probe",
                move |snapshot, _| {
                    if deletion {
                        snapshot.prepare_peering_marker_deletion_probe(query, deadline)
                    } else {
                        snapshot.prepare_peering_receipt_removal_probe(query, deadline)
                    }
                },
            )
            .await?;
            probe.require_live()?;
            Ok(PreparedPeeringReceiptRemoval {
                authority: self,
                term,
                probe,
            })
        })
        .await
        .map_err(|_| expired())?
    }

    async fn qualify_peering_receipt_removal(
        &self,
        authenticated: AuthenticatedPeeringReceiptRemoval,
        required_term: ControlPlaneRaftTerm,
    ) -> Result<QualifiedPeeringReceiptRemoval<'_>, ControlPlaneError> {
        authenticated.require_live()?;
        let deadline = authenticated.deadline();
        let (authenticated, _receipt) = tokio::time::timeout_at(deadline.into(), async {
            let selected = self.linearized_control_plane_snapshot_selection().await?;
            // Selection requires an applied and committed tip in the serving term.
            let term = selected.applied.committed_leader_id().term;
            if required_term != term {
                return Err(ControlPlaneError::AuthorityNotServing);
            }
            let (authenticated, receipt) = Self::derive_linearized_snapshot(
                selected,
                "Peering receipt removal observation",
                move |snapshot, _| {
                    let receipt = authenticated.validate(snapshot)?;
                    Ok((authenticated, receipt))
                },
            )
            .await?;
            Ok::<_, ControlPlaneError>((authenticated, receipt))
        })
        .await
        .map_err(|_| expired())??;
        authenticated.require_live()?;
        Ok(QualifiedPeeringReceiptRemoval {
            authority: self,
            term: required_term,
            authenticated,
            #[cfg(test)]
            receipt: _receipt,
        })
    }
}

#[test]
fn peering_receipt_removal_times_out_during_raft_snapshot_selection() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(test_raft_selection_timeout());
}

#[cfg(test)]
async fn test_raft_selection_timeout() {
    use crate::control_plane::{
        ClusterControlSnapshot, PendingMetadataCommandObservation, PendingMetadataCommandRecovery,
        PgMetadataProof,
    };
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::time::Duration;

    let (snapshot, _, reporter, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let epoch = snapshot.cluster_epoch();
    let query = PeeringRetirementReceiptQuery {
        pg,
        source: PendingMetadataCommandRecovery::new(
            reporter,
            PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 1, [1; 32]),
        ),
        successor: PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 2, [2; 32]),
        prefix: PgMetadataProof::empty(),
    };
    let dir = test_util::tempdir();
    let authority = ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
        snapshot,
        &dir.path().join("authority.state"),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !authority
            .status()
            .await
            .unwrap()
            .linearized_authority_serving()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let log = authority.status().await.unwrap().last_log_id();
    authority
        .set_linearized_read_after_snapshot_gate_for_test(Arc::new(tokio::sync::Barrier::new(2)));
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        authority.linearized_peering_receipt_removal_probe(
            query,
            Instant::now() + Duration::from_millis(500),
        ),
    )
    .await
    .expect("the outer canary timeout must not be the source of the error");
    let error = result.err().expect("held ReadIndex gate must time out");
    assert!(error
        .retained_diagnostic_message()
        .contains("Peering removal observation expired"));
    assert!(
        authority
            .linearized_read_after_snapshot_gate
            .lock()
            .unwrap()
            .is_none(),
        "the query must reach the deliberately held gate"
    );
    assert_eq!(authority.status().await.unwrap().last_log_id(), log);
    authority.shutdown().await.unwrap();
}
