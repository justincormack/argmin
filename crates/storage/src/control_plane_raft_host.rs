// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use placement::NodeId;
use tokio::runtime::Handle;

use crate::control_plane::{
    load_authority_clock_restart_checkpoint_for_startup, ClusterControlSnapshot,
    ClusterRuntimeMapSnapshot, ControlPlaneAdmin, ControlPlaneAuthorityClock,
    ControlPlaneAuthorityClockCheckpointBinding, ControlPlaneAuthorityClockContext,
    ControlPlaneAuthorityClockRestartCheckpoint, ControlPlaneError, ControlPlaneHeartbeatRefresh,
    ControlPlaneHeartbeatRuntimeMapSource, ControlPlaneRpcResponsePublication,
    ControlPlaneRuntimeMapDiagnosticSnapshot, ControlPlaneRuntimeMapSource,
    ControlPlaneRuntimeMapStatus, FencedPgMetadataTransferSnapshot, LeaseHorizonAuthorityBinding,
    NodeHeartbeat, PgMetadataTransferProof, UnavailablePgReconciliationCandidate,
    UnavailablePgReconciliationCursor, UnavailablePgReconciliationStage,
    UnavailablePgReconciliationWork,
};
use crate::control_plane_command::{ControlPlaneCommand, ControlPlaneCommandResponse};
use crate::control_plane_raft::{
    ControlPlaneRaftAuthority, ControlPlaneRaftAuthorityStatus, ControlPlaneRaftCommandOutcome,
    ControlPlaneRaftNodeId, SubmittedControlPlaneRaftCommand,
};
use crate::control_plane_raft_durability::ControlPlaneRaftAuthorityDurability;
use crate::control_plane_server_bootstrap::{
    ControlPlaneRpcServerBootstrap, ControlPlaneRpcServerLoops,
};
use crate::static_topology::UncertifiedInitialControlPlaneTopology;
use crate::types::{ClusterEpoch, PgId, PgState};

#[path = "control_plane_raft_host/peering_retirement_worker.rs"]
mod peering_retirement_worker;
pub(crate) use peering_retirement_worker::PeeringRetirementAuthorityWorker;
#[cfg(test)]
pub(crate) use peering_retirement_worker::{
    ReportedPeeringRecoveryProgress, RetainedAppliedPeeringPass, RetainedPeeringWorkerEvent,
};

/// Located and selected in one serving term, but not handed to any mutator.
#[derive(Debug)]
pub(crate) enum PeeringRestartObservation {
    NoPendingEvidence,
    OriginalSourcePending,
    Successor(TermBoundPeeringSuccessor),
}

#[derive(Debug)]
pub(crate) struct TermBoundPeeringSuccessor {
    origin: std::sync::Weak<ControlPlaneRaftAuthority>,
    term: crate::control_plane_raft::ControlPlaneRaftTerm,
    selection: Box<crate::control_plane::PeeringSuccessorSelection>,
}

/// The exact selection has survived a fresh authority read. Not a wire
/// credential or a storage-effect permit; the receiver still needs its own
/// process, route, deadline and exact durable-phase validation.
#[derive(Debug)]
pub(crate) struct PreparedPeeringSuccessorHandoff(TermBoundPeeringSuccessor);

/// Owns the exact selection after the signed primary reply and a fresh
/// authority read in the original term. This is still only an observation:
/// a later effect must be admitted against current storage state and cutoff.
#[derive(Debug)]
pub(crate) struct ConfirmedPeeringSuccessorHandoff(TermBoundPeeringSuccessor);

/// An authenticated all-member Applied observation requalified in the
/// issuing term. It is not interchangeable with a primary-only confirmation.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct ConfirmedPeeringAppliedCohort(TermBoundPeeringSuccessor);

/// Exact signed preparation and the independently qualified historical
/// receiver. Neither raw response bytes nor a decoded proof can mint this.
#[cfg(test)]
pub(crate) struct QualifiedPeeringFinalizerPreparation {
    selected: TermBoundPeeringSuccessor,
    request: crate::storage_rpc::complete_peering_finalizer_preparation::Request,
    evidence: crate::storage_rpc::complete_peering_finalizer_preparation::Evidence,
    target: crate::storage_rpc::complete_peering_finalizer_preparation::BucketTarget,
    endpoint: String,
    release: PeeringFinalizerReleaseState,
}

#[cfg(test)]
enum PeeringFinalizerReleaseState {
    NotSent,
    Unconfirmed,
    Confirmed { request_sha256: [u8; 32] },
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeeringFinalizerReleaseObservation {
    NotSent,
    Unconfirmed,
    Confirmed,
}

#[cfg(test)]
pub(crate) struct PreparedPeeringFinalizerReleaseDispatch {
    payload: Vec<u8>,
    deadline: std::time::Instant,
}

#[cfg(test)]
impl PreparedPeeringFinalizerReleaseDispatch {
    pub(crate) fn into_transport(self) -> (Vec<u8>, std::time::Instant) {
        (self.payload, self.deadline)
    }
}

/// An issuer-bound retirement payload, not an authenticated frame, signed
/// reply, or object-store admission. Retries retain the original bytes and cutoff.
#[cfg(test)]
pub(crate) struct PreparedPeeringFinalizerRetirement {
    payload: Vec<u8>,
    deadline: std::time::Instant,
    observation: PeeringFinalizerRetirementObservation,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeeringFinalizerRetirementObservation {
    NotSent,
    Unconfirmed,
    Confirmed,
    /// Raft acknowledged the exact subject. This does not claim PFTR delivery.
    Acknowledged,
}

/// One selected Applied successor owns its exact release and retirement
/// requests across attempts. Only the test-gated periodic worker selects it.
#[cfg(test)]
pub(crate) struct AppliedPeeringFinalizerRecovery {
    release: QualifiedPeeringFinalizerPreparation,
    retirement: Option<PreparedPeeringFinalizerRetirement>,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AppliedPeeringFinalizerProgress {
    ReleaseConfirmed,
    RetirementPrepared,
    Retired(PeeringFinalizerRetirementObservation),
    HandedOff,
    ExpiredBeforeDispatch,
}

#[cfg(test)]
impl AppliedPeeringFinalizerRecovery {
    fn pg(&self) -> PgId {
        self.release.request.applied.restart.route().pg
    }

    fn resume_pass<C: std::borrow::Borrow<crate::node_client::UnixStorageNodeClient>>(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        object_client: impl FnOnce(NodeId, ClusterEpoch, &str) -> Result<C, ControlPlaneError>,
        pass_deadline: std::time::Instant,
        running: impl Fn() -> bool,
    ) -> Result<AppliedPeeringFinalizerProgress, ControlPlaneError> {
        use PeeringFinalizerRetirementObservation as Observation;
        if let Some(retirement) = &self.retirement {
            match retirement.observation() {
                Observation::Acknowledged => {
                    return Ok(AppliedPeeringFinalizerProgress::HandedOff);
                }
                Observation::Confirmed => {
                    let observed = if self.reconcile(host, pass_deadline, &running)? {
                        Observation::Acknowledged
                    } else {
                        Observation::Confirmed
                    };
                    return Ok(AppliedPeeringFinalizerProgress::Retired(observed));
                }
                Observation::Unconfirmed => {
                    if self.reconcile(host, pass_deadline, &running)? {
                        return Ok(AppliedPeeringFinalizerProgress::Retired(
                            Observation::Acknowledged,
                        ));
                    }
                }
                Observation::NotSent => {}
            }
        }
        // Drop an expired qualification only if it never dispatched a
        // mutation. In particular, a confirmed release still has an unfinished
        // object retirement, and an unconfirmed release may already be durable.
        let effect_deadline = self.release.selected.selection.deadline();
        let expired = std::time::Instant::now() >= effect_deadline
            || crate::clock::current_time_millis()
                >= self
                    .release
                    .request
                    .applied
                    .restart
                    .route()
                    .deadline
                    .portable_wall_valid_until_ms;
        if expired
            && self.retirement.is_none()
            && self.release.release_observation() == PeeringFinalizerReleaseObservation::NotSent
        {
            return Ok(AppliedPeeringFinalizerProgress::ExpiredBeforeDispatch);
        }
        // A short visit cannot evict or renew even an undispatched owner.
        if expired || effect_deadline > pass_deadline {
            return Err(ControlPlaneError::rpc_remote(
                "retained Peering effect cutoff is outside the pass",
            ));
        }
        let route = self.release.request.applied.restart.route();
        let client = object_client(
            route.node,
            route.epoch,
            self.release.selected.selection.primary_endpoint(),
        )?;
        self.advance(host, client.borrow(), running)
    }

    pub(crate) fn qualified(&self) -> &QualifiedPeeringFinalizerPreparation {
        &self.release
    }

    pub(crate) fn retirement(&self) -> Option<&PreparedPeeringFinalizerRetirement> {
        self.retirement.as_ref()
    }

    pub(crate) fn test_effect_bounds(&self) -> (std::time::Instant, u64) {
        (
            self.release.selected.selection.deadline(),
            self.release
                .request
                .applied
                .restart
                .route()
                .deadline
                .portable_wall_valid_until_ms,
        )
    }

    /// Advance at most one stage. Errors retain the owner and its original
    /// selection and cutoff, including when the prior effect may have applied.
    fn advance(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        object_client: &crate::node_client::UnixStorageNodeClient,
        running: impl Fn() -> bool,
    ) -> Result<AppliedPeeringFinalizerProgress, ControlPlaneError> {
        if !running() {
            return Err(ControlPlaneError::rpc_remote(
                "Applied Peering recovery stopped",
            ));
        }
        use PeeringFinalizerRetirementObservation as Observation;
        if let Some(retirement) = &self.retirement {
            let observed = retirement.observation();
            if matches!(observed, Observation::Confirmed | Observation::Acknowledged) {
                return Ok(AppliedPeeringFinalizerProgress::Retired(observed));
            }
        }
        object_client
            .require_peering_finalizer_retirement_connector(
                self.release.request.applied.restart.route(),
                self.release.selected.selection.primary_endpoint(),
            )
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        if self.release.release_observation() != PeeringFinalizerReleaseObservation::Confirmed {
            host.test_relay_peering_finalizer_release(&mut self.release, running)?;
            return Ok(AppliedPeeringFinalizerProgress::ReleaseConfirmed);
        }
        let Some(retirement) = self.retirement.as_mut() else {
            let prepared = host.test_prepare_remote_finalizer_retirement(&self.release);
            if !running() {
                return Err(ControlPlaneError::rpc_remote(
                    "Applied Peering recovery stopped",
                ));
            }
            self.retirement = Some(prepared?);
            return Ok(AppliedPeeringFinalizerProgress::RetirementPrepared);
        };
        host.test_relay_remote_finalizer_retirement(
            &self.release,
            retirement,
            object_client,
            running,
        )?;
        Ok(AppliedPeeringFinalizerProgress::Retired(
            retirement.observation(),
        ))
    }

    fn reconcile(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        deadline: std::time::Instant,
        running: impl Fn() -> bool,
    ) -> Result<bool, ControlPlaneError> {
        let Some(retirement) = self.retirement.as_mut() else {
            return Ok(false);
        };
        host.test_reconcile_remote_finalizer_retirement(retirement, deadline, running)
    }
}

#[cfg(test)]
pub(crate) struct PreparedPeeringFinalizerRetirementDispatch<'a> {
    prepared: &'a PreparedPeeringFinalizerRetirement,
    endpoint: &'a str,
}

#[cfg(test)]
impl<'a> PreparedPeeringFinalizerRetirementDispatch<'a> {
    pub(crate) fn into_transport(self) -> (&'a [u8], std::time::Instant, &'a str) {
        (
            &self.prepared.payload,
            self.prepared.deadline,
            self.endpoint,
        )
    }
}

#[cfg(test)]
impl PreparedPeeringFinalizerRetirement {
    pub(crate) fn observation(&self) -> PeeringFinalizerRetirementObservation {
        self.observation
    }

    pub(crate) fn test_view(&self) -> (&[u8], std::time::Instant) {
        (&self.payload, self.deadline)
    }
}

#[cfg(test)]
impl QualifiedPeeringFinalizerPreparation {
    pub(crate) fn release_observation(&self) -> PeeringFinalizerReleaseObservation {
        match self.release {
            PeeringFinalizerReleaseState::NotSent => PeeringFinalizerReleaseObservation::NotSent,
            PeeringFinalizerReleaseState::Unconfirmed => {
                PeeringFinalizerReleaseObservation::Unconfirmed
            }
            PeeringFinalizerReleaseState::Confirmed { .. } => {
                PeeringFinalizerReleaseObservation::Confirmed
            }
        }
    }

    pub(crate) fn test_matches(
        &self,
        term: crate::control_plane_raft::ControlPlaneRaftTerm,
        deadline: std::time::Instant,
        target: crate::storage_rpc::complete_peering_finalizer_preparation::BucketTarget,
        endpoint: &str,
        proof: &crate::BucketWriteReservationProof,
    ) -> bool {
        self.selected.term == term
            && self.selected.selection.deadline() == deadline
            && self.target == target
            && self.endpoint == endpoint
            && std::num::NonZeroU64::new(term)
                .and_then(|term| self.selected.selection.handoff_request(term).ok())
                == Some(self.request.applied)
            && self.evidence.matches_proof(self.request, proof)
    }
}

#[cfg(test)]
impl ConfirmedPeeringAppliedCohort {
    pub(crate) fn test_view(&self) -> &TermBoundPeeringSuccessor {
        &self.0
    }
}

#[derive(Clone, Copy)]
enum PeeringHandoffScope {
    Primary,
    #[cfg(test)]
    AppliedCohort,
}

#[cfg(test)]
impl ConfirmedPeeringSuccessorHandoff {
    pub(crate) fn test_selection(&self) -> &crate::control_plane::PeeringSuccessorSelection {
        &self.0.selection
    }
}

/// Outer signing input, not an authenticated frame. Retains
/// the preflight's captured deadline; encoding does not renew it.
pub(crate) struct EncodedPeeringSuccessorHandoff {
    bytes: Vec<u8>,
    deadline: std::time::Instant,
    endpoint: String,
}

impl PreparedPeeringSuccessorHandoff {
    fn encode_payload(&self) -> Result<EncodedPeeringSuccessorHandoff, ControlPlaneError> {
        let TermBoundPeeringSuccessor {
            term, selection, ..
        } = &self.0;
        let require_live = || {
            selection
                .require_live(crate::clock::current_time_millis())
                .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))
        };
        require_live()?;
        let term =
            std::num::NonZeroU64::new(*term).ok_or(ControlPlaneError::AuthorityNotServing)?;
        let bytes = selection
            .handoff_request(term)
            .and_then(|request| request.encode())
            .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
        require_live()?;
        Ok(EncodedPeeringSuccessorHandoff {
            bytes,
            deadline: selection.deadline(),
            endpoint: selection.primary_endpoint().to_owned(),
        })
    }

    #[cfg(test)]
    pub(crate) fn into_payload(self) -> Result<EncodedPeeringSuccessorHandoff, ControlPlaneError> {
        self.encode_payload()
    }
}

impl EncodedPeeringSuccessorHandoff {
    pub(crate) fn into_transport(self) -> (Vec<u8>, std::time::Instant, String) {
        (self.bytes, self.deadline, self.endpoint)
    }
}

#[cfg(test)]
impl EncodedPeeringSuccessorHandoff {
    pub(crate) fn test_view(&self) -> (&[u8], std::time::Instant) {
        (&self.bytes, self.deadline)
    }
}

#[cfg(test)]
impl PreparedPeeringSuccessorHandoff {
    pub(crate) fn test_selection(&self) -> &crate::control_plane::PeeringSuccessorSelection {
        &self.0.selection
    }
}

#[cfg(test)]
impl TermBoundPeeringSuccessor {
    pub(crate) fn test_view(
        &self,
    ) -> (
        crate::control_plane_raft::ControlPlaneRaftTerm,
        &crate::control_plane::PeeringSuccessorSelection,
    ) {
        (self.term, &self.selection)
    }
}
#[cfg(test)]
pub(crate) use peering_retirement_worker::{
    PeeringRestartAuthorityCursor, PeeringRestartOutcome, PeeringRetirementAuthorityCursor,
};

#[cfg(test)]
type UnavailableReconciliationCommandDerivedHook = Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>;
#[cfg(test)]
type UnavailableReconciliationTimeSampledHook = Arc<Mutex<Option<Arc<dyn Fn(u64) + Send + Sync>>>>;

/// Storage-owned logical host for one durable Raft control-plane authority.
///
/// The host derives its durability lifecycle and authority clock from the exact
/// retained authority. Callers cannot pair an authority with an independent
/// checkpoint domain, clock checkpoint, or response-publication capability.
#[derive(Clone)]
pub struct ControlPlaneRaftAuthorityHost {
    runtime: Handle,
    authority: Arc<ControlPlaneRaftAuthority>,
    durability: Option<ControlPlaneRaftAuthorityDurability>,
    resample_authority_time: bool,
    authority_clock: Option<Arc<Mutex<ControlPlaneAuthorityClock>>>,
    peering_receipt_reader: Option<crate::node_runtime::PeeringReceiptRemovalReader>,
    peering_finalizer_connectors: Option<crate::node_client::PeeringFinalizerConnectors>,
    #[cfg(any(test, feature = "test-hooks"))]
    after_heartbeat_commit_term: Arc<Mutex<Option<u64>>>,
    #[cfg(test)]
    after_unavailable_reconciliation_command_derived: UnavailableReconciliationCommandDerivedHook,
    #[cfg(test)]
    after_unavailable_reconciliation_time_sampled: UnavailableReconciliationTimeSampledHook,
}

/// Clock sampling for this host's exact Raft authority. The proposal owner
/// cannot supply its own timestamps or borrow another authority's clock.
pub(crate) struct PeeringRetirementProposalClock<'a>(&'a ControlPlaneRaftAuthorityHost);

impl PeeringRetirementProposalClock<'_> {
    pub(crate) fn require_authority(
        &self,
        authority: &ControlPlaneRaftAuthority,
    ) -> Result<(), ControlPlaneError> {
        if std::ptr::eq(self.0.authority.as_ref(), authority) {
            Ok(())
        } else {
            Err(ControlPlaneError::AuthorityNotServing)
        }
    }

    pub(crate) fn sample(
        &self,
        term: u64,
        watermark: Option<u64>,
    ) -> Result<u64, ControlPlaneError> {
        self.0.ensure_not_durably_poisoned()?;
        let Some(clock) = &self.0.authority_clock else {
            #[cfg(any(test, feature = "test-hooks"))]
            return Ok(crate::clock::current_time_millis());
            #[cfg(not(any(test, feature = "test-hooks")))]
            return Err(ControlPlaneError::AuthorityNotServing);
        };
        let mut clock = clock
            .lock()
            .expect("control-plane authority clock mutex poisoned");
        clock.observe_committed_timestamp_high_water(watermark);
        clock.validate_raft_leadership_term(term)?;
        clock.effective_process_now_ms()
    }
}

pub(crate) struct DurableAuthorityHostLifecycle {
    runtime: Handle,
    durability: ControlPlaneRaftAuthorityDurability,
    authority_clock: Arc<Mutex<ControlPlaneAuthorityClock>>,
}

/// Authority-clock restart evidence classified before a durable Raft
/// authority is opened or any of its listeners are published.
///
/// The binding is retained so this capability cannot be consumed by a
/// different cluster/node authority after preflight.
pub(crate) struct PreparedControlPlaneRaftAuthorityClock {
    binding: ControlPlaneAuthorityClockCheckpointBinding,
    restart_checkpoint: Option<ControlPlaneAuthorityClockRestartCheckpoint>,
}

/// A host whose checkpoint and clock state have been validated, but whose
/// fresh-cluster leadership-term decision may still depend on startup
/// membership convergence.
pub(crate) struct PreparedControlPlaneRaftAuthorityHost {
    host: ControlPlaneRaftAuthorityHost,
    initial_term_binding_pending: bool,
}

impl PreparedControlPlaneRaftAuthorityHost {
    pub(crate) fn finish_startup(self) -> Result<ControlPlaneRaftAuthorityHost, ControlPlaneError> {
        if self.initial_term_binding_pending {
            let status =
                block_on_control_plane_raft(&self.host.runtime, self.host.authority.status())?;
            let mut authority_clock = self
                .host
                .authority_clock
                .as_ref()
                .expect("prepared durable host must retain its authority clock")
                .lock()
                .expect("control-plane authority clock mutex poisoned");
            if status.local_leader() {
                let current_term = status.current_term().ok_or_else(|| {
                    ControlPlaneError::invariant_failure(
                        "local OpenRaft leader has no current term at startup",
                    )
                })?;
                authority_clock.bind_initial_raft_leadership_term(Some(current_term));
            } else {
                // A fresh joining follower must not retain the first-term
                // allowance after startup convergence.
                authority_clock.bind_initial_raft_leadership_term(None);
            }
        }
        Ok(self.host)
    }
}

impl PreparedControlPlaneRaftAuthorityClock {
    pub(crate) fn load(
        artifact_path: &Path,
        cluster_name: &str,
        node_id: ControlPlaneRaftNodeId,
    ) -> Result<Self, ControlPlaneError> {
        let binding = ControlPlaneAuthorityClockCheckpointBinding::for_raft(cluster_name, node_id);
        Self::load_for_binding(artifact_path, binding)
    }

    fn load_for_binding(
        artifact_path: &Path,
        binding: ControlPlaneAuthorityClockCheckpointBinding,
    ) -> Result<Self, ControlPlaneError> {
        let restart_checkpoint =
            load_authority_clock_restart_checkpoint_for_startup(artifact_path, binding)?;
        Ok(Self {
            binding,
            restart_checkpoint,
        })
    }

    fn into_restart_checkpoint(
        self,
        authority: &ControlPlaneRaftAuthority,
    ) -> Result<Option<ControlPlaneAuthorityClockRestartCheckpoint>, ControlPlaneError> {
        if self.binding != authority.authority_clock_checkpoint_binding() {
            return Err(ControlPlaneError::invariant_failure(
                "prepared authority-clock restart evidence belongs to another Raft authority",
            ));
        }
        Ok(self.restart_checkpoint)
    }
}

impl std::fmt::Debug for ControlPlaneRaftAuthorityHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneRaftAuthorityHost")
            .field("durable", &self.durability.is_some())
            .field("authority_clock", &self.authority_clock.is_some())
            .field("peering_receipt_reader", &self.peering_receipt_reader)
            .field(
                "peering_finalizer_connectors",
                &self.peering_finalizer_connectors,
            )
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlPlaneRaftHeartbeatLeaseExpiry {
    cluster_epoch: ClusterEpoch,
    expired_nodes: usize,
    peering_pgs: usize,
}

impl ControlPlaneRaftHeartbeatLeaseExpiry {
    #[must_use]
    pub fn cluster_epoch(self) -> ClusterEpoch {
        self.cluster_epoch
    }

    #[must_use]
    pub fn expired_nodes(self) -> usize {
        self.expired_nodes
    }

    #[must_use]
    pub fn peering_pgs(self) -> usize {
        self.peering_pgs
    }
}

impl ControlPlaneRaftAuthorityHost {
    pub(crate) fn start_prepared(
        runtime: Handle,
        authority: Arc<ControlPlaneRaftAuthority>,
        prepared_clock: PreparedControlPlaneRaftAuthorityClock,
    ) -> Result<PreparedControlPlaneRaftAuthorityHost, ControlPlaneError> {
        let restart_checkpoint = prepared_clock.into_restart_checkpoint(&authority)?;
        Self::start_with_restart_checkpoint(runtime, authority, restart_checkpoint)
    }

    #[cfg(test)]
    pub(crate) fn start_durable(
        runtime: Handle,
        authority: Arc<ControlPlaneRaftAuthority>,
    ) -> Result<Self, ControlPlaneError> {
        let artifact_path = authority
            .configured_durable_artifact_path()
            .map_err(|error| {
                error.into_durability_failure(
                    "control-plane Raft authority host requires configured durable state",
                )
            })?;
        let prepared_clock = PreparedControlPlaneRaftAuthorityClock::load_for_binding(
            &artifact_path,
            authority.authority_clock_checkpoint_binding(),
        )?;
        Self::start_prepared(runtime, authority, prepared_clock)?.finish_startup()
    }

    fn start_with_restart_checkpoint(
        runtime: Handle,
        authority: Arc<ControlPlaneRaftAuthority>,
        restart_checkpoint: Option<ControlPlaneAuthorityClockRestartCheckpoint>,
    ) -> Result<PreparedControlPlaneRaftAuthorityHost, ControlPlaneError> {
        if let Some(lifecycle) = authority
            .authority_host_lifecycle_slot()
            .get()
            .map(Arc::clone)
        {
            return Ok(PreparedControlPlaneRaftAuthorityHost {
                host: Self::from_durable_lifecycle(authority, &lifecycle),
                initial_term_binding_pending: false,
            });
        }
        let durability = authority.durability_lifecycle(runtime)?;
        let runtime = durability.runtime();
        let initial_snapshot =
            block_on_control_plane_raft(&runtime, authority.current_control_plane_snapshot())?;
        let initial_status = block_on_control_plane_raft(&runtime, authority.status())?;
        let mut authority_clock =
            ControlPlaneAuthorityClock::new_from_process_clock_with_restart_checkpoint(
                initial_snapshot.max_committed_timestamp_ms(),
                restart_checkpoint,
            )?;
        if !authority_clock.is_established() {
            durability.invalidate_authority_clock_restart_checkpoint()?;
        }
        if let Some(previous_authority) = initial_snapshot.lease_grant_horizon_authority() {
            authority_clock.advance_generation_past_lease_horizon(previous_authority)?;
        }
        let initial_term_binding_pending = prepare_initial_raft_leadership_term(
            &mut authority_clock,
            initial_status.local_leader(),
            initial_status.current_term(),
        )?;
        let lifecycle = Arc::new(DurableAuthorityHostLifecycle {
            runtime,
            durability,
            authority_clock: Arc::new(Mutex::new(authority_clock)),
        });
        let lifecycle = Arc::clone(
            authority
                .authority_host_lifecycle_slot()
                .get_or_init(|| lifecycle),
        );
        Ok(PreparedControlPlaneRaftAuthorityHost {
            host: Self::from_durable_lifecycle(authority, &lifecycle),
            initial_term_binding_pending,
        })
    }

    fn from_durable_lifecycle(
        authority: Arc<ControlPlaneRaftAuthority>,
        lifecycle: &Arc<DurableAuthorityHostLifecycle>,
    ) -> Self {
        Self {
            runtime: lifecycle.runtime.clone(),
            authority,
            durability: Some(lifecycle.durability.clone()),
            resample_authority_time: true,
            authority_clock: Some(Arc::clone(&lifecycle.authority_clock)),
            peering_receipt_reader: None,
            peering_finalizer_connectors: None,
            #[cfg(any(test, feature = "test-hooks"))]
            after_heartbeat_commit_term: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            after_unavailable_reconciliation_command_derived: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            after_unavailable_reconciliation_time_sampled: Arc::new(Mutex::new(None)),
        }
    }

    pub fn serve_rpc(
        &self,
        server: ControlPlaneRpcServerBootstrap,
        terminal_failure_handler: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<ControlPlaneRpcServerLoops, ControlPlaneError> {
        let authority_clock = Arc::clone(self.authority_clock.as_ref().ok_or_else(|| {
            ControlPlaneError::invariant_failure(
                "durable Raft authority host has no authority clock",
            )
        })?);
        let durability = self.durability.as_ref().ok_or_else(|| {
            ControlPlaneError::invariant_failure(
                "durable Raft authority host has no durability lifecycle",
            )
        })?;
        let checkpoint_target = durability.authority_clock_checkpoint_target();
        let runtime = self.runtime.clone();
        let authority = Arc::clone(&self.authority);
        let authority_confirmation: Arc<dyn Fn() -> Result<(), ControlPlaneError> + Send + Sync> =
            Arc::new(move || {
                block_on_control_plane_raft(
                    &runtime,
                    authority.confirmed_linearized_authority_status(),
                )
                .map(|_| ())
            });
        let response_publication: Arc<dyn ControlPlaneRpcResponsePublication> =
            Arc::new(self.authority.durability_publication()?);
        Ok(server.serve_cloned_raft_authority(
            self.clone(),
            authority_clock,
            checkpoint_target,
            authority_confirmation,
            response_publication,
            terminal_failure_handler,
        ))
    }

    pub fn establish_uncertified_initial_topology(
        &self,
        topology: &UncertifiedInitialControlPlaneTopology,
    ) -> Result<Option<u64>, ControlPlaneError> {
        self.block_on(
            self.authority
                .establish_uncertified_initial_control_plane_topology(topology),
        )
    }

    pub fn linearized_authority_serving(&self) -> Result<bool, ControlPlaneError> {
        Ok(self
            .block_on(self.authority.status())?
            .linearized_authority_serving())
    }

    pub fn invalidate_blocked_authority_clock_checkpoint(&self) -> Result<(), ControlPlaneError> {
        let authority_clock = self
            .authority_clock
            .as_ref()
            .ok_or_else(|| {
                ControlPlaneError::invariant_failure(
                    "durable Raft authority host has no authority clock",
                )
            })?
            .lock()
            .expect("control-plane authority clock mutex poisoned");
        self.durability
            .as_ref()
            .ok_or_else(|| {
                ControlPlaneError::invariant_failure(
                    "durable Raft authority host has no durability lifecycle",
                )
            })?
            .authority_clock_checkpoint_target()
            .invalidate_if_blocked(&authority_clock)
    }

    pub fn expire_heartbeat_leases(
        &mut self,
        now_ms: u64,
    ) -> Result<ControlPlaneRaftHeartbeatLeaseExpiry, ControlPlaneError> {
        let (preflight_now_ms, preflight_authority) =
            self.local_authority_time_and_lease_horizon_binding(now_ms)?;
        let preflight_snapshot = self.current_snapshot()?;
        let preflight_expired = preflight_snapshot.expired_node_heartbeat_leases(
            preflight_snapshot.heartbeat_lease_expiry_timestamp(preflight_now_ms),
        );
        if preflight_expired.is_empty() {
            return Ok(ControlPlaneRaftHeartbeatLeaseExpiry {
                cluster_epoch: preflight_snapshot.cluster_epoch(),
                expired_nodes: 0,
                peering_pgs: 0,
            });
        }
        let preflight_authority = preflight_authority.ok_or_else(|| {
            ControlPlaneError::invariant_failure(
                "OpenRaft heartbeat expiry has no serving lease-horizon authority",
            )
        })?;
        preflight_snapshot
            .validate_lease_grant_horizon_rebinding(preflight_authority, preflight_now_ms)?;

        let (now_ms, lease_horizon_authority) =
            self.authority_time_and_lease_horizon_binding(now_ms)?;
        let snapshot = self.current_snapshot()?;
        let expire_at_ms = snapshot.heartbeat_lease_expiry_timestamp(now_ms);
        let expired = snapshot.expired_node_heartbeat_leases(expire_at_ms);
        if expired.is_empty() {
            return Ok(ControlPlaneRaftHeartbeatLeaseExpiry {
                cluster_epoch: snapshot.cluster_epoch(),
                expired_nodes: 0,
                peering_pgs: 0,
            });
        }
        let authority = lease_horizon_authority.ok_or_else(|| {
            ControlPlaneError::invariant_failure(
                "OpenRaft heartbeat expiry has no serving lease-horizon authority",
            )
        })?;
        snapshot.validate_lease_grant_horizon_rebinding(authority, now_ms)?;
        let response =
            self.submit_raft_liveness_command(ControlPlaneCommand::ExpireNodeHeartbeatLeases {
                authority,
                expire_at_ms,
                expired,
            })?;
        let ControlPlaneCommandResponse::ExpireHeartbeatLeases {
            expired_nodes,
            peering_pgs,
        } = response
        else {
            unreachable!("heartbeat lease expiry command returned the wrong response");
        };
        Ok(ControlPlaneRaftHeartbeatLeaseExpiry {
            cluster_epoch: self.current_snapshot()?.cluster_epoch(),
            expired_nodes: expired_nodes.len(),
            peering_pgs: peering_pgs.len(),
        })
    }

    pub fn poll_unavailable_pg_reconciliation(
        &mut self,
        cursor: &mut UnavailablePgReconciliationCursor,
        supplied_now_ms: u64,
    ) -> Result<Option<UnavailablePgReconciliationWork>, ControlPlaneError> {
        let now_ms = self.authority_now_ms(supplied_now_ms)?;
        let snapshot = self.current_snapshot()?;
        let scan = snapshot.scan_unavailable_pg_reconciliation(*cursor, now_ms);
        *cursor = scan.next_cursor;
        match scan.candidate {
            None => Ok(None),
            Some(UnavailablePgReconciliationCandidate::Resume(work)) => Ok(Some(work)),
            Some(UnavailablePgReconciliationCandidate::Begin {
                pg_id,
                unavailable_node_id,
            }) => {
                #[cfg(test)]
                self.run_after_unavailable_reconciliation_time_sampled_hook(now_ms);
                #[cfg(test)]
                let after_derived = self.take_unavailable_reconciliation_command_derived_hook();
                self.submit_raft_command_derived(|current| {
                    let command_now_ms = authority_time_not_before_snapshot(current, now_ms);
                    let command = current.begin_unavailable_pg_placement_transition_command(
                        pg_id,
                        unavailable_node_id,
                        command_now_ms,
                    )?;
                    #[cfg(test)]
                    if let Some(after_derived) = after_derived {
                        after_derived();
                    }
                    Ok(command)
                })?;
                let current = self.current_snapshot()?;
                let transition = current
                    .unavailable_pg_placement_transition(pg_id)
                    .ok_or_else(|| {
                        ControlPlaneError::invariant_failure(
                            "committed unavailable PG transition is absent from current state",
                        )
                    })?;
                Ok(Some(UnavailablePgReconciliationWork::from_transition(
                    transition,
                    UnavailablePgReconciliationStage::MetadataTransfer,
                )))
            }
        }
    }

    pub fn complete_unavailable_pg_reconciliation(
        &mut self,
        work: &UnavailablePgReconciliationWork,
        supplied_now_ms: u64,
    ) -> Result<bool, ControlPlaneError> {
        let now_ms = self.authority_now_ms(supplied_now_ms)?;
        let snapshot = self.current_snapshot()?;
        let Some(transition) = snapshot.unavailable_pg_placement_transition(work.pg_id()) else {
            return Ok(false);
        };
        if !work.mutation_binding().matches_transition(transition) {
            return Ok(false);
        }
        #[cfg(test)]
        self.run_after_unavailable_reconciliation_time_sampled_hook(now_ms);
        #[cfg(test)]
        let after_derived = self.take_unavailable_reconciliation_command_derived_hook();
        self.submit_raft_command_derived(|current| {
            let command_now_ms = authority_time_not_before_snapshot(current, now_ms);
            let command = current
                .complete_unavailable_pg_placement_transition_command(work, command_now_ms)?;
            #[cfg(test)]
            if let Some(after_derived) = after_derived {
                after_derived();
            }
            Ok(command)
        })?;
        Ok(true)
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        block_on_control_plane_raft(&self.runtime, future)
    }

    fn authority_now_ms(&self, supplied_now_ms: u64) -> Result<u64, ControlPlaneError> {
        Ok(self
            .authority_time_and_lease_horizon_binding(supplied_now_ms)?
            .0)
    }

    fn authority_time_and_lease_horizon_binding(
        &self,
        supplied_now_ms: u64,
    ) -> Result<(u64, Option<LeaseHorizonAuthorityBinding>), ControlPlaneError> {
        if !self.resample_authority_time {
            #[cfg(any(test, feature = "test-hooks"))]
            {
                let status = self.block_on(self.authority.status())?;
                let term = status
                    .local_leader()
                    .then(|| status.current_term())
                    .flatten()
                    .ok_or(ControlPlaneError::AuthorityNotServing)?;
                return Ok((
                    supplied_now_ms,
                    LeaseHorizonAuthorityBinding::checked_new(1, Some(term)),
                ));
            }
            #[cfg(not(any(test, feature = "test-hooks")))]
            return Ok((supplied_now_ms, None));
        }
        let status = self.block_on(self.authority.confirmed_linearized_authority_status())?;
        self.authority_time_and_lease_horizon_binding_for_status(status)
    }

    fn local_authority_time_and_lease_horizon_binding(
        &self,
        supplied_now_ms: u64,
    ) -> Result<(u64, Option<LeaseHorizonAuthorityBinding>), ControlPlaneError> {
        if !self.resample_authority_time {
            return self.authority_time_and_lease_horizon_binding(supplied_now_ms);
        }
        let status = self.block_on(self.authority.status())?;
        if !status.linearized_authority_serving() {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        self.authority_time_and_lease_horizon_binding_for_status(status)
    }

    fn authority_time_and_lease_horizon_binding_for_status(
        &self,
        status: ControlPlaneRaftAuthorityStatus,
    ) -> Result<(u64, Option<LeaseHorizonAuthorityBinding>), ControlPlaneError> {
        let current_term = status.current_term().ok_or_else(|| {
            ControlPlaneError::invariant_failure("local OpenRaft leader has no current term")
        })?;
        self.authority_time_and_lease_horizon_binding_for_term(current_term)
    }

    fn authority_time_and_lease_horizon_binding_for_term(
        &self,
        current_term: u64,
    ) -> Result<(u64, Option<LeaseHorizonAuthorityBinding>), ControlPlaneError> {
        let max_committed_timestamp_ms = self.current_snapshot()?.max_committed_timestamp_ms();
        let mut authority_clock = self
            .authority_clock
            .as_ref()
            .expect("resampled authority time requires a clock gate")
            .lock()
            .expect("control-plane authority clock mutex poisoned");
        authority_clock.observe_committed_timestamp_high_water(max_committed_timestamp_ms);
        authority_clock.validate_raft_leadership_term(current_term)?;
        let authority_now_ms = authority_clock.effective_process_now_ms()?;
        let authority = authority_clock.lease_horizon_authority_binding(Some(current_term))?;
        Ok((authority_now_ms, Some(authority)))
    }

    fn ensure_not_durably_poisoned(&self) -> Result<(), ControlPlaneError> {
        self.authority.durability_publication()?.ensure_available()
    }

    fn poison_durable_authority(&self, message: String) {
        self.authority
            .durability_publication()
            .expect("Raft durability publication should already be initialized")
            .poison(message);
    }

    fn store_durable_restart_artifact(&self) -> Result<(), ControlPlaneError> {
        let Some(durability) = &self.durability else {
            return Ok(());
        };
        durability.store_restart_artifact()
    }

    fn checkpoint_successful_linearized_read(&self) -> Result<(), ControlPlaneError> {
        let Some(durability) = &self.durability else {
            return self.ensure_not_durably_poisoned();
        };
        durability.checkpoint_successful_linearized_read()
    }

    fn submit_raft_command(
        &mut self,
        command: ControlPlaneCommand,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        self.submit_raft_command_with_checkpoint_policy(command, true)
    }

    fn submit_raft_command_derived<F>(
        &mut self,
        derive_command: F,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError>
    where
        F: FnOnce(&ClusterControlSnapshot) -> Result<ControlPlaneCommand, ControlPlaneError>,
    {
        self.ensure_not_durably_poisoned()?;
        let submitted = self.block_on(
            self.authority
                .submit_control_plane_command_derived(derive_command),
        )?;
        self.finish_submitted_raft_command(submitted, true)
    }

    /// Authority-side entry for a locally authenticated retirement read.
    /// No frontend-provided bytes or detached decoded command are accepted.
    #[allow(dead_code)] // The production collector and receipt retention handshake are gated.
    pub(crate) fn acknowledge_peering_retirement(
        &mut self,
        observation: crate::node_runtime::AuthenticatedPeeringRetirement<'_>,
    ) -> Result<(), ControlPlaneError> {
        self.acknowledge_peering_retirement_while(observation, || true)
    }

    fn acknowledge_peering_retirement_while(
        &self,
        observation: crate::node_runtime::AuthenticatedPeeringRetirement<'_>,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let submitted = self.block_on(self.authority.submit_authenticated_peering_retirement(
            observation,
            PeeringRetirementProposalClock(self),
            running,
        ))?;
        match self.finish_submitted_raft_command(submitted, true)? {
            ControlPlaneCommandResponse::AcknowledgePeeringRetirement => Ok(()),
            _ => Err(ControlPlaneError::invariant_failure(
                "Peering retirement submission returned the wrong response",
            )),
        }
    }

    /// Recover the acknowledgement from the durable receipt alone. This path
    /// cannot release a proof or retire a slot, and does not accept an RPC
    /// sender's volatile confirmation in place of a fresh receipt read.
    #[cfg(test)]
    pub(crate) fn test_recover_reported_peering_retirement(
        &self,
        pg: PgId,
        source: crate::control_plane::PendingMetadataCommandRecovery,
        deadline: std::time::Instant,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        let require_live = || {
            if !running() || std::time::Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "Peering retirement receipt recovery stopped or expired",
                ));
            }
            Ok(())
        };
        require_live()?;
        self.ensure_not_durably_poisoned()?;
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        let current = self.block_on(self.authority.linearized_peering_restart_snapshot(deadline));
        require_live()?;
        let (_, snapshot) = current?;
        let probe = snapshot
            .prepare_peering_abandonment_restart(pg, source, deadline)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        let observed = reader.inspect_reported_retirement(probe);
        require_live()?;
        let observed =
            observed.map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        self.acknowledge_peering_retirement_while(observed, running)
    }

    /// Observe a committed acknowledgement, not merely an absent recovery
    /// anchor. Neither result authorizes mutation of the node-local receipt.
    pub(crate) fn peering_retirement_acknowledged(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        incarnation: u64,
    ) -> Result<bool, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let acknowledged = self.block_on(
            self.authority
                .linearized_peering_retirement_acknowledged(query, incarnation),
        )?;
        if acknowledged {
            self.checkpoint_successful_linearized_read()?;
        }
        Ok(acknowledged)
    }

    /// Keep the configured reader for this authority process. This only
    /// provisions credentials and endpoints; it does not run a recovery pass.
    pub fn install_peering_receipt_reader(
        &mut self,
        reader: crate::PeeringReceiptRemovalReader,
    ) -> Result<(), ControlPlaneError> {
        if self.peering_receipt_reader.is_some() {
            return Err(ControlPlaneError::rpc_protocol(
                "cannot replace the authority reader",
            ));
        }
        self.peering_receipt_reader = Some(reader);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_with_peering_receipt_reader(
        mut self,
        reader: crate::PeeringReceiptRemovalReader,
    ) -> Self {
        self.install_peering_receipt_reader(reader).unwrap();
        self
    }

    /// One advisory restart observation in the same serving term before and
    /// after the signed storage read. No proposal or checkpoint is emitted.
    fn observe_peering_abandonment_restart(
        &self,
        pg: PgId,
        source: crate::control_plane::PendingMetadataCommandRecovery,
        deadline: std::time::Instant,
        running: impl Fn() -> bool,
    ) -> Result<PeeringRestartObservation, ControlPlaneError> {
        use crate::control_plane::PeeringRestartDecision;
        self.ensure_not_durably_poisoned()?;
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        let (term, before) =
            self.block_on(self.authority.linearized_peering_restart_snapshot(deadline))?;
        let probe = before
            .prepare_peering_abandonment_restart(pg, source, deadline)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        let deadline = probe.deadline();
        if !running() {
            return Err(ControlPlaneError::rpc_remote(
                "Peering restart observation stopped",
            ));
        }
        let observed = reader
            .inspect_restart(probe)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        if !running() {
            return Err(ControlPlaneError::rpc_remote(
                "Peering restart observation stopped",
            ));
        }
        self.ensure_not_durably_poisoned()?;
        let (observed_term, after) =
            self.block_on(self.authority.linearized_peering_restart_snapshot(deadline))?;
        if term != observed_term {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        let decision = after
            .decide_peering_abandonment_restart(observed)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        self.ensure_not_durably_poisoned()?;
        Ok(match decision {
            PeeringRestartDecision::NoPendingEvidence => {
                PeeringRestartObservation::NoPendingEvidence
            }
            PeeringRestartDecision::OriginalSourcePending => {
                PeeringRestartObservation::OriginalSourcePending
            }
            PeeringRestartDecision::Successor(selection) => {
                PeeringRestartObservation::Successor(TermBoundPeeringSuccessor {
                    origin: Arc::downgrade(&self.authority),
                    term,
                    selection,
                })
            }
        })
    }

    pub(crate) fn prepare_peering_successor_handoff(
        &self,
        selected: TermBoundPeeringSuccessor,
    ) -> Result<PreparedPeeringSuccessorHandoff, ControlPlaneError> {
        self.revalidate_peering_successor_handoff(&selected)?;
        Ok(PreparedPeeringSuccessorHandoff(selected))
    }

    fn revalidate_peering_successor_handoff(
        &self,
        selected: &TermBoundPeeringSuccessor,
    ) -> Result<(), ControlPlaneError> {
        self.peering_successor_snapshot(selected).map(|_| ())
    }

    fn peering_successor_snapshot(
        &self,
        selected: &TermBoundPeeringSuccessor,
    ) -> Result<Arc<crate::control_plane::ClusterControlSnapshot>, ControlPlaneError> {
        if !selected.origin.ptr_eq(&Arc::downgrade(&self.authority)) {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        self.ensure_not_durably_poisoned()?;
        let (term, snapshot) = self.block_on(
            self.authority
                .linearized_peering_restart_snapshot(selected.selection.deadline()),
        )?;
        if term != selected.term {
            return Err(ControlPlaneError::AuthorityNotServing);
        }
        selected
            .selection
            .require_current(&snapshot, crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        self.ensure_not_durably_poisoned()?;
        selected
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(snapshot)
    }

    #[cfg(test)]
    fn test_start_applied_peering_finalizer_recovery(
        &self,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
    ) -> Result<AppliedPeeringFinalizerRecovery, ControlPlaneError> {
        let release = self.test_qualify_peering_finalizer_preparation(selected, running)?;
        Ok(AppliedPeeringFinalizerRecovery {
            release,
            retirement: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn test_qualify_peering_finalizer_preparation(
        &self,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
    ) -> Result<QualifiedPeeringFinalizerPreparation, ControlPlaneError> {
        use crate::storage_rpc::complete_peering_finalizer_preparation::Request;
        let require_running = || {
            if running() {
                Ok(())
            } else {
                Err(ControlPlaneError::rpc_remote(
                    "Peering finalizer preparation stopped",
                ))
            }
        };
        require_running()?;
        if selected.selection.phase() != crate::node_runtime::PeeringSuccessorPhase::Applied {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering finalizer preparation requires an Applied selection",
            ));
        }
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        self.revalidate_peering_successor_handoff(&selected)?;
        let term = std::num::NonZeroU64::new(selected.term)
            .ok_or(ControlPlaneError::AuthorityNotServing)?;
        let applied = selected
            .selection
            .handoff_request(term)
            .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
        let mut nonce = [0; 16];
        argmin_crypto::random::fill(&mut nonce).map_err(|_| {
            ControlPlaneError::rpc_protocol(
                "could not generate Peering finalizer preparation nonce",
            )
        })?;
        let request = Request { applied, nonce };
        require_running()?;
        let evidence = reader
            .test_prepare_peering_finalizer(
                request,
                selected.selection.deadline(),
                selected.selection.primary_endpoint(),
            )
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        let current = self.peering_successor_snapshot(&selected)?;
        let (target, endpoint) = selected
            .selection
            .qualify_finalizer_bucket(&current, &evidence, crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        self.ensure_not_durably_poisoned()?;
        selected
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(QualifiedPeeringFinalizerPreparation {
            selected,
            request,
            evidence,
            target,
            endpoint,
            release: PeeringFinalizerReleaseState::NotSent,
        })
    }

    /// Installs prepared finalizer connectors without starting a worker or
    /// changing the operations admitted by storage-node listeners.
    pub fn install_peering_finalizer_connectors(
        &mut self,
        directory: crate::node_client::PeeringFinalizerConnectors,
    ) -> Result<(), ControlPlaneError> {
        if self.peering_finalizer_connectors.is_some() {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering finalizer connectors are already configured",
            ));
        }
        self.peering_finalizer_connectors = Some(directory);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_with_peering_finalizer_connectors(
        mut self,
        clients: impl IntoIterator<Item = crate::node_client::UnixStorageNodeClient>,
    ) -> Result<Self, ControlPlaneError> {
        self.install_peering_finalizer_connectors(
            crate::node_client::PeeringFinalizerConnectors::from_clients(clients)?,
        )?;
        Ok(self)
    }

    #[cfg(test)]
    fn peering_finalizer_connector(
        &self,
        node: NodeId,
        epoch: ClusterEpoch,
        endpoint: &str,
    ) -> Result<crate::node_client::UnixStorageNodeClient, ControlPlaneError> {
        self.peering_finalizer_connectors
            .as_ref()
            .ok_or_else(|| {
                ControlPlaneError::rpc_protocol(
                    "no authority-owned Peering finalizer connectors are configured",
                )
            })?
            .bind_selected_route(node, epoch, endpoint)
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))
    }

    /// One candidate bucket dispatch. Retry borrows the same retained
    /// preparation rather than minting a new request after uncertainty.
    #[cfg(test)]
    pub(crate) fn test_relay_peering_finalizer_release(
        &self,
        prepared: &mut QualifiedPeeringFinalizerPreparation,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        let require_running = || {
            if running() {
                Ok(())
            } else {
                Err(ControlPlaneError::rpc_remote(
                    "Peering finalizer release stopped",
                ))
            }
        };
        require_running()?;
        self.revalidate_remote_finalizer_bucket(prepared)?;
        if matches!(
            prepared.release,
            PeeringFinalizerReleaseState::Confirmed { .. }
        ) {
            require_running()?;
            return Ok(());
        }
        let client = self.peering_finalizer_connector(
            prepared.target.node,
            prepared.request.applied.restart.route().epoch,
            &prepared.endpoint,
        )?;
        let payload = client
            .prepare_requalified_peering_finalizer_release(
                &prepared.evidence,
                prepared.target,
                prepared.request.applied.restart.route().epoch,
                &prepared.endpoint,
            )
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        prepared
            .selected
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        // Conservative until signed exact success AND post-reply ReadIndex.
        // No automatic retry or fallback after the dispatch boundary.
        let request_sha256 = checksum::sha256::digest(&payload);
        prepared.release = PeeringFinalizerReleaseState::Unconfirmed;
        client
            .send_peering_finalizer_release(PreparedPeeringFinalizerReleaseDispatch {
                payload,
                deadline: prepared.selected.selection.deadline(),
            })
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        self.revalidate_remote_finalizer_bucket(prepared)?;
        require_running()?;
        self.ensure_not_durably_poisoned()?;
        prepared
            .selected
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        prepared.release = PeeringFinalizerReleaseState::Confirmed { request_sha256 };
        Ok(())
    }

    #[cfg(test)]
    fn revalidate_remote_finalizer_bucket(
        &self,
        prepared: &QualifiedPeeringFinalizerPreparation,
    ) -> Result<(), ControlPlaneError> {
        let current = self.peering_successor_snapshot(&prepared.selected)?;
        let (target, endpoint) = prepared
            .selected
            .selection
            .qualify_finalizer_bucket(
                &current,
                &prepared.evidence,
                crate::clock::current_time_millis(),
            )
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        if target != prepared.target || endpoint != prepared.endpoint {
            return Err(ControlPlaneError::rpc_remote(
                "qualified Peering bucket receiver changed",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_prepare_remote_finalizer_retirement(
        &self,
        prepared: &QualifiedPeeringFinalizerPreparation,
    ) -> Result<PreparedPeeringFinalizerRetirement, ControlPlaneError> {
        let PeeringFinalizerReleaseState::Confirmed { request_sha256 } = prepared.release else {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering retirement requires confirmed remote finalizer release",
            ));
        };
        self.revalidate_remote_finalizer_bucket(prepared)?;
        let payload = crate::storage_rpc::complete_peering_finalizer_retirement::Request {
            preparation: prepared.request,
            bucket_target: prepared.target,
            release_sha256: request_sha256,
        }
        .encode()
        .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
        self.ensure_not_durably_poisoned()?;
        prepared
            .selected
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(PreparedPeeringFinalizerRetirement {
            payload,
            deadline: prepared.selected.selection.deadline(),
            observation: PeeringFinalizerRetirementObservation::NotSent,
        })
    }

    #[cfg(test)]
    pub(crate) fn test_relay_remote_finalizer_retirement(
        &self,
        release: &QualifiedPeeringFinalizerPreparation,
        prepared: &mut PreparedPeeringFinalizerRetirement,
        client: &crate::node_client::UnixStorageNodeClient,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        use PeeringFinalizerRetirementObservation as Observation;
        let require_running = || {
            if running() {
                Ok(())
            } else {
                Err(ControlPlaneError::rpc_remote(
                    "Peering finalizer retirement stopped",
                ))
            }
        };
        require_running()?;
        if prepared.observation() == Observation::Acknowledged {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering retirement is already reconciled from Raft",
            ));
        }
        let endpoint = release.selected.selection.primary_endpoint();
        let route = release.request.applied.restart.route();
        if prepared.observation() != Observation::Confirmed {
            client
                .require_peering_finalizer_retirement_connector(route, endpoint)
                .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        }
        require_running()?;
        let expected = self.test_prepare_remote_finalizer_retirement(release);
        require_running()?;
        let expected = expected?;
        if expected.payload != prepared.payload || expected.deadline != prepared.deadline {
            return Err(ControlPlaneError::rpc_protocol(
                "retirement differs from the exact confirmed release",
            ));
        }
        if prepared.observation() == Observation::Confirmed {
            return Ok(());
        }
        prepared.observation = Observation::Unconfirmed;
        client
            .send_peering_finalizer_retirement(PreparedPeeringFinalizerRetirementDispatch {
                prepared,
                endpoint,
            })
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        let qualified = self.revalidate_remote_finalizer_bucket(release);
        require_running()?;
        qualified?;
        prepared.observation = Observation::Confirmed;
        Ok(())
    }

    /// Establish a durable authority handoff, whether or not PFTR arrived,
    /// even after the object receipt has become a removal marker.
    /// The deadline bounds this read only; it never renews dispatch authority.
    #[cfg(test)]
    pub(crate) fn test_reconcile_remote_finalizer_retirement(
        &self,
        prepared: &mut PreparedPeeringFinalizerRetirement,
        deadline: std::time::Instant,
        running: impl Fn() -> bool,
    ) -> Result<bool, ControlPlaneError> {
        use crate::control_plane::PeeringRetirementReceiptQuery;
        use crate::storage_rpc::complete_peering_finalizer_retirement::Request;
        use PeeringFinalizerRetirementObservation as Observation;
        let require_live = || {
            if !running() || std::time::Instant::now() >= deadline {
                return Err(ControlPlaneError::rpc_remote(
                    "Peering retirement reconciliation stopped or expired",
                ));
            }
            self.ensure_not_durably_poisoned()
        };
        require_live()?;
        match prepared.observation() {
            Observation::NotSent => return Ok(false),
            Observation::Acknowledged => return Ok(true),
            Observation::Confirmed | Observation::Unconfirmed => {}
        }
        let request = Request::decode(&prepared.payload)
            .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?;
        let applied = request.preparation.applied;
        let query = PeeringRetirementReceiptQuery {
            pg: applied.restart.route().pg,
            source: applied.restart.source(),
            successor: applied.successor,
            prefix: applied.prefix,
        };
        let observed = self.block_on(self.authority.linearized_peering_restart_snapshot(deadline));
        require_live()?;
        let (_, snapshot) = observed?;
        if !snapshot.reconcile_peering_retirement_acknowledgement(
            query,
            applied.authority,
            applied.cohort,
        )? {
            return Ok(false);
        }
        prepared.observation = Observation::Acknowledged;
        Ok(true)
    }

    /// One signed, read-only handoff to the exact storage primary.
    pub(crate) fn confirm_peering_successor_handoff(
        &self,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
    ) -> Result<ConfirmedPeeringSuccessorHandoff, ControlPlaneError> {
        self.confirm_peering_handoff(selected, running, PeeringHandoffScope::Primary)
            .map(ConfirmedPeeringSuccessorHandoff)
    }

    #[cfg(test)]
    pub(crate) fn test_confirm_peering_applied_cohort(
        &self,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
    ) -> Result<ConfirmedPeeringAppliedCohort, ControlPlaneError> {
        if selected.selection.phase() != crate::node_runtime::PeeringSuccessorPhase::Applied {
            return Err(ControlPlaneError::rpc_protocol(
                "Peering cohort confirmation requires an Applied selection",
            ));
        }
        self.confirm_peering_handoff(selected, running, PeeringHandoffScope::AppliedCohort)
            .map(ConfirmedPeeringAppliedCohort)
    }

    fn confirm_peering_handoff(
        &self,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
        scope: PeeringHandoffScope,
    ) -> Result<TermBoundPeeringSuccessor, ControlPlaneError> {
        let require_running = || {
            if running() {
                Ok(())
            } else {
                Err(ControlPlaneError::rpc_remote(
                    "Peering successor handoff stopped",
                ))
            }
        };
        require_running()?;
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        let prepared = self.prepare_peering_successor_handoff(selected)?;
        let payload = prepared.encode_payload()?;
        require_running()?;
        match scope {
            PeeringHandoffScope::Primary => reader.confirm_successor_handoff(payload),
            #[cfg(test)]
            PeeringHandoffScope::AppliedCohort => reader.confirm_applied_cohort_handoff(payload),
        }
        .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        require_running()?;
        self.revalidate_peering_successor_handoff(&prepared.0)?;
        require_running()?;
        prepared
            .0
            .selection
            .require_live(crate::clock::current_time_millis())
            .map_err(|error| ControlPlaneError::rpc_remote(error.to_string()))?;
        Ok(prepared.0)
    }

    #[cfg(test)]
    pub(crate) fn test_revalidate_peering_successor_handoff(
        &self,
        selected: &TermBoundPeeringSuccessor,
    ) -> Result<(), ControlPlaneError> {
        self.revalidate_peering_successor_handoff(selected)
    }

    /// One read-only observation for the scheduler.
    pub(crate) fn observe_peering_receipt_removal(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        deadline: std::time::Instant,
    ) -> Result<crate::control_plane_raft::QualifiedPeeringReceiptRemoval<'_>, ControlPlaneError>
    {
        self.ensure_not_durably_poisoned()?;
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        let prepared = self.block_on(
            self.authority
                .linearized_peering_receipt_removal_probe(query, deadline),
        )?;
        // Both quorum reads release serialization before the external RPC.
        let observed = prepared.inspect(reader)?;
        self.ensure_not_durably_poisoned()?;
        let qualified = self.block_on(observed.qualify())?;
        self.ensure_not_durably_poisoned()?;
        Ok(qualified)
    }

    /// One read-only observation of completed deletion, not a proposal.
    pub(crate) fn observe_peering_marker_deletion(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        deadline: std::time::Instant,
    ) -> Result<crate::control_plane_raft::QualifiedPeeringMarkerDeletion<'_>, ControlPlaneError>
    {
        self.ensure_not_durably_poisoned()?;
        let reader = self.peering_receipt_reader.as_ref().ok_or_else(|| {
            ControlPlaneError::rpc_protocol(
                "no authority-owned Peering receipt reader is configured",
            )
        })?;
        let prepared = self.block_on(
            self.authority
                .linearized_peering_marker_deletion_probe(query, deadline),
        )?;
        let observed = prepared.inspect(reader)?;
        self.ensure_not_durably_poisoned()?;
        let qualified = self.block_on(observed.qualify_deletion())?;
        self.ensure_not_durably_poisoned()?;
        Ok(qualified)
    }

    #[cfg(test)]
    pub(crate) fn test_trial_peering_marker_deletion(
        &self,
        observation: crate::control_plane_raft::QualifiedPeeringMarkerDeletion<'_>,
    ) -> Result<
        (
            crate::control_plane_raft::ControlPlaneRaftLogId,
            Vec<u8>,
            crate::control_plane::PeeringCompletionTrial,
        ),
        ControlPlaneError,
    > {
        self.block_on(observation.test_trial_retirement_on(
            self.authority.as_ref(),
            PeeringRetirementProposalClock(self),
        ))
    }

    /// Finalize the exact deletion authorization from one qualified local receipt.
    pub(crate) fn submit_peering_marker_completion(
        &self,
        observation: crate::control_plane_raft::QualifiedPeeringMarkerDeletion<'_>,
    ) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let submitted = self.block_on(observation.submit_retirement_on(
            self.authority.as_ref(),
            PeeringRetirementProposalClock(self),
        ))?;
        // The WAL-backed authority already durably recorded committed apply.
        // A checkpoint-backed fixture must establish durability before reply.
        let checkpoint = self.authority.durability_metric_snapshots().wal.is_none();
        match self.finish_submitted_raft_command(submitted, checkpoint)? {
            ControlPlaneCommandResponse::RetirePeeringMarkerAuthorization => Ok(()),
            _ => Err(ControlPlaneError::invariant_failure(
                "Peering marker completion returned an unexpected response",
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn test_reconcile_peering_marker_completion(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: std::time::Instant,
    ) -> Result<bool, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let completed = self.block_on(self.authority.linearized_peering_marker_completion(
            query,
            prune_sha256,
            deadline,
        ))?;
        self.ensure_not_durably_poisoned()?;
        Ok(completed)
    }

    #[cfg(test)]
    pub(crate) fn test_trial_peering_receipt_prune(
        &self,
        observation: crate::control_plane_raft::QualifiedPeeringReceiptRemoval<'_>,
    ) -> Result<(Vec<u8>, ClusterControlSnapshot), ControlPlaneError> {
        self.block_on(observation.test_trial_prune_on(
            self.authority.as_ref(),
            PeeringRetirementProposalClock(self),
        ))
    }

    /// Consume exact removal evidence once.
    pub(crate) fn submit_peering_receipt_prune(
        &self,
        observation: crate::control_plane_raft::QualifiedPeeringReceiptRemoval<'_>,
    ) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let submitted = self.block_on(observation.submit_prune_on(
            self.authority.as_ref(),
            PeeringRetirementProposalClock(self),
        ))?;
        let checkpoint = self.authority.durability_metric_snapshots().wal.is_none();
        match self.finish_submitted_raft_command(submitted, checkpoint)? {
            ControlPlaneCommandResponse::PrunePeeringRetirement => Ok(()),
            _ => Err(ControlPlaneError::invariant_failure(
                "Peering receipt prune returned an unexpected response",
            )),
        }
    }

    fn submit_raft_liveness_command(
        &mut self,
        command: ControlPlaneCommand,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        let wal_backed = self.authority.durability_metric_snapshots().wal.is_some();
        self.submit_raft_command_with_checkpoint_policy(command, !wal_backed)
    }

    fn submit_raft_command_with_checkpoint_policy(
        &mut self,
        command: ControlPlaneCommand,
        checkpoint_after_commit: bool,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let submitted = self.block_on(self.authority.submit_control_plane_command(command))?;
        self.finish_submitted_raft_command(submitted, checkpoint_after_commit)
    }

    fn finish_submitted_raft_command(
        &self,
        submitted: SubmittedControlPlaneRaftCommand,
        checkpoint_after_commit: bool,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        let outcome = submitted.into_outcome();
        if checkpoint_after_commit {
            self.checkpoint_committed_raft_command()?;
        }
        match outcome {
            ControlPlaneRaftCommandOutcome::Applied(response) => Ok(response),
            ControlPlaneRaftCommandOutcome::Rejected(error) => Err(error),
        }
    }

    fn checkpoint_committed_raft_command(&self) -> Result<(), ControlPlaneError> {
        if let Err(error) = self.store_durable_restart_artifact() {
            self.poison_durable_authority(format!(
                "OpenRaft control-plane durability checkpoint failed after a committed command; \
                 refusing to serve until restart: {error}"
            ));
            return Err(error);
        }
        Ok(())
    }

    fn current_snapshot(&self) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        self.block_on(self.authority.current_control_plane_snapshot())
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn run_after_heartbeat_commit_hook(&self) -> Option<u64> {
        self.after_heartbeat_commit_term
            .lock()
            .expect("OpenRaft heartbeat test hook mutex poisoned")
            .take()
    }
}

fn prepare_initial_raft_leadership_term(
    authority_clock: &mut ControlPlaneAuthorityClock,
    local_leader: bool,
    current_term: Option<u64>,
) -> Result<bool, ControlPlaneError> {
    if !local_leader {
        // The authority may be fresh, restored, or joining. Startup owns the
        // first point at which its converged local role is known, so defer
        // binding or closing the one-shot allowance until then.
        return Ok(true);
    }
    let current_term = current_term.ok_or_else(|| {
        ControlPlaneError::invariant_failure("local OpenRaft leader has no current term at startup")
    })?;
    authority_clock.bind_initial_raft_leadership_term(Some(current_term));
    Ok(false)
}

#[cfg(any(test, feature = "test-hooks"))]
impl ControlPlaneRaftAuthorityHost {
    pub fn new_for_test(
        runtime: Handle,
        authority: Arc<ControlPlaneRaftAuthority>,
        durable: bool,
    ) -> Result<Self, ControlPlaneError> {
        let durability = durable
            .then(|| authority.durability_lifecycle(runtime.clone()))
            .transpose()?;
        Ok(Self {
            runtime,
            authority,
            durability,
            resample_authority_time: false,
            authority_clock: None,
            peering_receipt_reader: None,
            peering_finalizer_connectors: None,
            after_heartbeat_commit_term: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            after_unavailable_reconciliation_command_derived: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            after_unavailable_reconciliation_time_sampled: Arc::new(Mutex::new(None)),
        })
    }

    pub fn enable_resampled_authority_time_for_test(
        &mut self,
        now_ms: u64,
    ) -> Result<(), ControlPlaneError> {
        let max_committed_timestamp_ms = self.current_snapshot()?.max_committed_timestamp_ms();
        let status = self.block_on(self.authority.status())?;
        let mut authority_clock =
            ControlPlaneAuthorityClock::new(max_committed_timestamp_ms, now_ms, Some(now_ms))?;
        authority_clock.bind_initial_raft_leadership_term(
            status
                .local_leader()
                .then(|| status.current_term())
                .flatten(),
        );
        self.authority_clock = Some(Arc::new(Mutex::new(authority_clock)));
        self.resample_authority_time = true;
        Ok(())
    }

    pub fn block_on_for_test<F: Future>(&self, future: F) -> F::Output {
        self.block_on(future)
    }

    pub fn authority_for_test(&self) -> &Arc<ControlPlaneRaftAuthority> {
        &self.authority
    }

    pub fn durability_for_test(&self) -> Option<&ControlPlaneRaftAuthorityDurability> {
        self.durability.as_ref()
    }

    pub fn current_snapshot_for_test(&self) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.current_snapshot()
    }

    pub fn store_restart_artifact_for_test(&self) -> Result<(), ControlPlaneError> {
        self.store_durable_restart_artifact()
    }

    pub fn submit_command_for_test(
        &mut self,
        command: ControlPlaneCommand,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        self.submit_raft_command(command)
    }

    pub fn submit_liveness_command_for_test(
        &mut self,
        command: ControlPlaneCommand,
    ) -> Result<ControlPlaneCommandResponse, ControlPlaneError> {
        self.submit_raft_liveness_command(command)
    }

    pub fn ensure_available_for_test(&self) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()
    }

    pub fn poison_for_test(&self, message: String) {
        self.poison_durable_authority(message);
    }

    pub fn lease_horizon_authority_for_test(
        &self,
        raft_term: Option<u64>,
    ) -> Result<LeaseHorizonAuthorityBinding, ControlPlaneError> {
        self.authority_clock
            .as_ref()
            .ok_or_else(|| {
                ControlPlaneError::invariant_failure("test authority host has no authority clock")
            })?
            .lock()
            .expect("authority clock mutex should not be poisoned")
            .lease_horizon_authority_binding(raft_term)
    }

    pub fn set_after_heartbeat_commit_term_for_test(&self, raft_term: u64) {
        *self
            .after_heartbeat_commit_term
            .lock()
            .expect("heartbeat test hook mutex should not be poisoned") = Some(raft_term);
    }

    #[cfg(test)]
    pub(crate) fn set_after_unavailable_reconciliation_command_derived_for_test(
        &self,
        hook: Arc<dyn Fn() + Send + Sync>,
    ) {
        *self
            .after_unavailable_reconciliation_command_derived
            .lock()
            .expect("unavailable reconciliation test hook mutex should not be poisoned") =
            Some(hook);
    }

    #[cfg(test)]
    fn take_unavailable_reconciliation_command_derived_hook(
        &self,
    ) -> Option<Arc<dyn Fn() + Send + Sync>> {
        self.after_unavailable_reconciliation_command_derived
            .lock()
            .expect("unavailable reconciliation test hook mutex should not be poisoned")
            .take()
    }

    #[cfg(test)]
    fn set_after_unavailable_reconciliation_time_sampled_for_test(
        &self,
        hook: Arc<dyn Fn(u64) + Send + Sync>,
    ) {
        *self
            .after_unavailable_reconciliation_time_sampled
            .lock()
            .expect(
                "unavailable reconciliation time-sampled test hook mutex should not be poisoned",
            ) = Some(hook);
    }

    #[cfg(test)]
    fn run_after_unavailable_reconciliation_time_sampled_hook(&self, now_ms: u64) {
        let hook = self
            .after_unavailable_reconciliation_time_sampled
            .lock()
            .expect(
                "unavailable reconciliation time-sampled test hook mutex should not be poisoned",
            )
            .take();
        if let Some(hook) = hook {
            hook(now_ms);
        }
    }

    pub fn shares_lifecycle_for_test(&self, other: &Self) -> bool {
        self.authority_clock
            .as_ref()
            .zip(other.authority_clock.as_ref())
            .is_some_and(|(left, right)| Arc::ptr_eq(left, right))
            && self
                .durability
                .as_ref()
                .zip(other.durability.as_ref())
                .is_some_and(|(left, right)| left.shares_lifecycle_for_test(right))
    }
}

impl ControlPlaneRuntimeMapSource for ControlPlaneRaftAuthorityHost {
    fn read_peering_retirement_acknowledgement(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        incarnation: u64,
    ) -> Result<bool, ControlPlaneError> {
        self.peering_retirement_acknowledged(query, incarnation)
    }

    fn read_peering_marker_deletion_authorization(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        incarnation: u64,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<Option<[u8; 32]>, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let observed = self.block_on(
            self.authority
                .linearized_peering_marker_deletion_authorization(
                    query,
                    incarnation,
                    now_ms,
                    not_after_ms,
                ),
        )?;
        self.ensure_not_durably_poisoned()?;
        Ok(observed)
    }

    fn read_peering_marker_completion(
        &self,
        query: crate::control_plane::PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        incarnation: u64,
        now_ms: u64,
        not_after_ms: u64,
    ) -> Result<bool, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let observed = self.block_on(
            self.authority
                .linearized_peering_marker_completion_for_reporter(
                    query,
                    prune_sha256,
                    incarnation,
                    now_ms,
                    not_after_ms,
                ),
        )?;
        self.ensure_not_durably_poisoned()?;
        Ok(observed)
    }

    fn prepare_peering_primary_selection(
        &self,
        request: crate::control_plane::PeeringPrimarySelectionIssue,
    ) -> Result<crate::control_plane::PreparedPeeringPrimarySelection, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let request = request.with_authority_clock(|now_ms| self.authority_now_ms(now_ms))?;
        let selection =
            self.block_on(self.authority.linearized_peering_primary_selection(request))?;
        self.checkpoint_successful_linearized_read()?;
        Ok(selection)
    }

    fn runtime_map_snapshot(
        &self,
        authority_now_ms: u64,
    ) -> Result<ClusterRuntimeMapSnapshot, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let authority_now_ms = self.authority_now_ms(authority_now_ms)?;
        let snapshot = self.block_on(
            self.authority
                .linearized_runtime_map_snapshot(authority_now_ms),
        )?;
        self.checkpoint_successful_linearized_read()?;
        Ok(snapshot)
    }

    fn runtime_map_status(
        &self,
        authority_now_ms: u64,
    ) -> Result<ControlPlaneRuntimeMapStatus, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let authority_now_ms = self.authority_now_ms(authority_now_ms)?;
        let status = self.block_on(
            self.authority
                .linearized_runtime_map_status(authority_now_ms),
        )?;
        self.checkpoint_successful_linearized_read()?;
        Ok(status)
    }

    fn runtime_map_diagnostics_snapshot(
        &self,
        authority_now_ms: u64,
    ) -> Result<ControlPlaneRuntimeMapDiagnosticSnapshot, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let authority_now_ms = self.authority_now_ms(authority_now_ms)?;
        let diagnostics = self.block_on(
            self.authority
                .linearized_runtime_map_diagnostics_snapshot(authority_now_ms),
        )?;
        self.checkpoint_successful_linearized_read()?;
        Ok(diagnostics)
    }

    fn pg_runtime_map_snapshot(
        &self,
        pg_id: PgId,
        authority_now_ms: u64,
    ) -> Result<ClusterRuntimeMapSnapshot, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let authority_now_ms = self.authority_now_ms(authority_now_ms)?;
        let snapshot = self.block_on(
            self.authority
                .linearized_pg_runtime_map_snapshot(pg_id, authority_now_ms),
        )?;
        self.checkpoint_successful_linearized_read()?;
        Ok(snapshot)
    }

    fn serving_pg_runtime_map_snapshot(
        &self,
        pg_id: PgId,
        authority_now_ms: u64,
    ) -> Result<ClusterRuntimeMapSnapshot, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let authority_now_ms = self.authority_now_ms(authority_now_ms)?;
        let snapshot = self.block_on(
            self.authority
                .linearized_serving_pg_runtime_map_snapshot(pg_id, authority_now_ms),
        )?;
        self.checkpoint_successful_linearized_read()?;
        Ok(snapshot)
    }
}

impl ControlPlaneHeartbeatRuntimeMapSource for ControlPlaneRaftAuthorityHost {
    fn refresh_node_heartbeat(
        &mut self,
        heartbeat: NodeHeartbeat,
        authority_now_ms: u64,
    ) -> Result<ControlPlaneHeartbeatRefresh, ControlPlaneError> {
        let refresh_started = std::time::Instant::now();
        let (authority_now_ms, lease_horizon_authority) =
            self.authority_time_and_lease_horizon_binding(authority_now_ms)?;
        let node_id = heartbeat.node_id;
        let requested_observed_epoch = heartbeat.observed_epoch;
        let requested_lease_duration_ms = heartbeat.requested_lease_duration_ms;
        let pre_record_snapshot = self.current_snapshot()?;
        let previous_observed_epoch = pre_record_snapshot
            .node(node_id)
            .and_then(|node| node.last_observed_epoch());
        let carries_peering_evidence = heartbeat
            .pg_observations
            .iter()
            .any(|observation| observation.state == PgState::Peering);
        let lease_deadline_ms = pre_record_snapshot.heartbeat_lease_deadline(
            node_id,
            authority_now_ms,
            requested_lease_duration_ms,
        )?;
        let pre_record_epoch = pre_record_snapshot.cluster_epoch();
        let command = ControlPlaneCommand::RecordNodeHeartbeat {
            heartbeat,
            heartbeat_at_ms: authority_now_ms,
            lease_deadline_ms,
            lease_horizon_authority,
        };
        let mut volatile_snapshot = if carries_peering_evidence {
            None
        } else {
            self.block_on(self.authority.try_apply_volatile_heartbeat(command.clone()))?
        };
        if volatile_snapshot.as_ref().is_some_and(|snapshot| {
            snapshot
                .ready_pg_peering_completions(authority_now_ms)
                .is_ok_and(|ready| !ready.is_empty())
        }) {
            volatile_snapshot = None;
        }
        if volatile_snapshot.is_none() {
            self.submit_raft_liveness_command(command)?;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        let post_commit_term_override = if volatile_snapshot.is_none() {
            self.run_after_heartbeat_commit_hook()
        } else {
            None
        };
        let snapshot = match volatile_snapshot {
            Some(snapshot) => snapshot,
            None => self.current_snapshot()?,
        };
        if let Some(expected_authority) = lease_horizon_authority {
            #[cfg(any(test, feature = "test-hooks"))]
            let current_authority = match post_commit_term_override {
                Some(current_term) => {
                    self.authority_time_and_lease_horizon_binding_for_term(current_term)?
                        .1
                }
                None => {
                    self.authority_time_and_lease_horizon_binding(authority_now_ms)?
                        .1
                }
            };
            #[cfg(not(any(test, feature = "test-hooks")))]
            let current_authority = self
                .authority_time_and_lease_horizon_binding(authority_now_ms)?
                .1;
            if current_authority != Some(expected_authority) {
                return Err(ControlPlaneError::LeaseGrantHorizonAuthorityTermMismatch {
                    authority_term: expected_authority.raft_term(),
                    committed_term: current_authority.and_then(|authority| authority.raft_term()),
                });
            }
            if !snapshot.lease_grant_horizon_covers(expected_authority, lease_deadline_ms) {
                return Err(ControlPlaneError::SnapshotInvariantViolation {
                    context: "committed Raft heartbeat horizon does not cover its lease",
                    message: format!(
                        "lease deadline {lease_deadline_ms} is outside the committed horizon"
                    ),
                });
            }
        }
        let mut lease = snapshot.heartbeat_lease_after_record(
            node_id,
            requested_observed_epoch,
            pre_record_epoch,
            lease_deadline_ms,
            authority_now_ms,
        )?;
        let ready = snapshot.ready_pg_peering_completions(authority_now_ms)?;
        if !ready.is_empty() {
            self.submit_raft_liveness_command(ControlPlaneCommand::CompleteReadyPgPeerings {
                ready_at_ms: authority_now_ms,
                ready,
            })?;
            lease = self
                .current_snapshot()?
                .current_heartbeat_lease_for_node(node_id, authority_now_ms)?;
        }
        let current_snapshot = self.current_snapshot()?;
        let current_epoch = current_snapshot.cluster_epoch();
        let observed_epoch = [Some(requested_observed_epoch), previous_observed_epoch]
            .into_iter()
            .flatten()
            .filter(|observed_epoch| *observed_epoch <= current_epoch)
            .max()
            .unwrap_or(requested_observed_epoch);
        let mut runtime_map = current_snapshot.runtime_map_for_storage_node_refresh(
            authority_now_ms,
            node_id,
            observed_epoch,
        )?;
        // Only the locally nominated Peering reporter needs term evidence.
        // Never relabel the above snapshot using a separately sampled term.
        if runtime_map.pg_routes().iter().any(|route| {
            route.state() == PgState::Peering
                && route.primary_node_id() == node_id
                && route
                    .pending_metadata_command_recovery()
                    .is_some_and(|report| {
                        report.reporting_node_id() == node_id
                            && report.pending().cluster_epoch() < runtime_map.cluster_epoch()
                    })
        }) {
            let deadline = refresh_started
                .checked_add(Duration::from_millis(requested_lease_duration_ms))
                .unwrap_or(refresh_started);
            runtime_map =
                self.block_on(self.authority.linearized_peering_storage_node_refresh_map(
                    authority_now_ms,
                    node_id,
                    observed_epoch,
                    lease_horizon_authority.and_then(|binding| binding.raft_term()),
                    deadline,
                ))?;
        }
        Ok(ControlPlaneHeartbeatRefresh::new(
            lease,
            runtime_map,
            pre_record_epoch,
        ))
    }
}

impl ControlPlaneAdmin for ControlPlaneRaftAuthorityHost {
    fn authority_clock_context(
        &self,
    ) -> Result<ControlPlaneAuthorityClockContext, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        self.block_on(self.authority.authority_clock_context())
    }

    fn set_pg_acting_set(
        &mut self,
        pg_id: PgId,
        acting_set: Vec<NodeId>,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.submit_raft_command(ControlPlaneCommand::SetPgActingSet { pg_id, acting_set })?;
        self.current_snapshot()
    }

    fn begin_unavailable_pg_placement_transition(
        &mut self,
        pg_id: PgId,
        unavailable_node_id: NodeId,
        begin_at_ms: u64,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.submit_raft_command_derived(|current| {
            current.begin_unavailable_pg_placement_transition_command(
                pg_id,
                unavailable_node_id,
                authority_time_not_before_snapshot(current, begin_at_ms),
            )
        })?;
        self.current_snapshot()
    }

    fn complete_unavailable_pg_placement_transition(
        &mut self,
        work: &UnavailablePgReconciliationWork,
        ready_at_ms: u64,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.submit_raft_command_derived(|current| {
            current.complete_unavailable_pg_placement_transition_command(
                work,
                authority_time_not_before_snapshot(current, ready_at_ms),
            )
        })?;
        self.current_snapshot()
    }

    fn fence_pg_for_metadata_transfer(
        &mut self,
        pg_id: PgId,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        Ok(self
            .fence_pg_for_metadata_transfer_with_source_lease(pg_id)?
            .into_parts()
            .0)
    }

    fn fence_pg_for_metadata_transfer_with_source_lease(
        &mut self,
        pg_id: PgId,
    ) -> Result<FencedPgMetadataTransferSnapshot, ControlPlaneError> {
        let response =
            self.submit_raft_command(ControlPlaneCommand::FencePgForMetadataTransfer {
                pg_id,
                source_primary_lease_deadline_ms: None,
                lease_horizon_authority: None,
                unavailable_transition: None,
            })?;
        let ControlPlaneCommandResponse::FencePgForMetadataTransfer {
            source_primary_lease_deadline_ms,
        } = response
        else {
            unreachable!("metadata transfer fence command returned the wrong response");
        };
        Ok(FencedPgMetadataTransferSnapshot::new(
            self.current_snapshot()?,
            source_primary_lease_deadline_ms,
        ))
    }

    fn fence_unavailable_pg_transition_with_source_lease(
        &mut self,
        binding: crate::control_plane::UnavailablePgTransitionMutationBinding,
    ) -> Result<FencedPgMetadataTransferSnapshot, ControlPlaneError> {
        let response =
            self.submit_raft_command(ControlPlaneCommand::FencePgForMetadataTransfer {
                pg_id: binding.pg_id(),
                source_primary_lease_deadline_ms: None,
                lease_horizon_authority: None,
                unavailable_transition: Some(binding),
            })?;
        let ControlPlaneCommandResponse::FencePgForMetadataTransfer {
            source_primary_lease_deadline_ms,
        } = response
        else {
            unreachable!("metadata transfer fence command returned the wrong response");
        };
        Ok(FencedPgMetadataTransferSnapshot::new(
            self.current_snapshot()?,
            source_primary_lease_deadline_ms,
        ))
    }

    fn set_pg_acting_set_with_metadata_transfer(
        &mut self,
        pg_id: PgId,
        acting_set: Vec<NodeId>,
        transfer: PgMetadataTransferProof,
        expected_destination_epoch: ClusterEpoch,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.submit_raft_command(ControlPlaneCommand::SetPgActingSetWithMetadataTransfer {
            pg_id,
            acting_set,
            transfer,
            expected_destination_epoch,
            unavailable_transition: None,
        })?;
        self.current_snapshot()
    }

    fn install_unavailable_pg_transition_metadata_transfer(
        &mut self,
        binding: crate::control_plane::UnavailablePgTransitionMutationBinding,
        transfer: PgMetadataTransferProof,
        expected_destination_epoch: ClusterEpoch,
    ) -> Result<ClusterControlSnapshot, ControlPlaneError> {
        self.submit_raft_command(ControlPlaneCommand::SetPgActingSetWithMetadataTransfer {
            pg_id: binding.pg_id(),
            acting_set: binding.destination_acting_set().to_vec(),
            transfer,
            expected_destination_epoch,
            unavailable_transition: Some(binding),
        })?;
        self.current_snapshot()
    }

    fn transfer_raft_leadership_to(
        &mut self,
        node_id: ControlPlaneRaftNodeId,
    ) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        self.block_on(self.authority.transfer_leadership_to(node_id))
    }

    fn trigger_raft_snapshot_and_purge(&mut self) -> Result<Option<u64>, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let snapshot_log_id = self.block_on(self.authority.trigger_snapshot_applied())?;
        if let Err(error) = self.store_durable_restart_artifact() {
            self.poison_durable_authority(format!(
                "OpenRaft control-plane durability checkpoint failed before a snapshot purge; \
                 refusing to serve until restart: {error}"
            ));
            return Err(error);
        }
        let Some(snapshot_log_id) = snapshot_log_id else {
            return Ok(None);
        };
        let purge_result =
            self.block_on(self.authority.purge_log_through_snapshot(snapshot_log_id));
        if let Err(error) = self.store_durable_restart_artifact() {
            self.poison_durable_authority(format!(
                "OpenRaft control-plane durability checkpoint failed after a snapshot purge \
                 attempt; refusing to serve until restart: {error}"
            ));
            return Err(error);
        }
        purge_result?;
        Ok(Some(snapshot_log_id.index()))
    }

    fn trigger_raft_election(&mut self) -> Result<(), ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        self.block_on(
            self.authority
                .trigger_pre_vote_election_until_serving(Duration::from_secs(10)),
        )?;
        if let Err(error) = self.store_durable_restart_artifact() {
            self.poison_durable_authority(format!(
                "OpenRaft control-plane durability checkpoint failed after an election trigger; \
                 refusing to serve until restart: {error}"
            ));
            return Err(error);
        }
        Ok(())
    }
}

fn authority_time_not_before_snapshot(
    snapshot: &ClusterControlSnapshot,
    sampled_now_ms: u64,
) -> u64 {
    snapshot
        .max_committed_timestamp_ms()
        .map_or(sampled_now_ms, |committed| committed.max(sampled_now_ms))
}

fn block_on_control_plane_raft<F: Future>(runtime: &Handle, future: F) -> F::Output {
    if Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| runtime.block_on(future))
    } else {
        runtime.block_on(future)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::thread;

    struct ReconciliationCommandRelease(Option<mpsc::SyncSender<()>>);

    impl ReconciliationCommandRelease {
        fn release(&mut self) {
            if let Some(release) = self.0.take() {
                let _ = release.send(());
            }
        }
    }

    impl Drop for ReconciliationCommandRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    fn wall_clock_sample_after(timestamp_ms: u64) -> u64 {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let now_ms = crate::clock::current_time_millis();
            if now_ms > timestamp_ms {
                return now_ms;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "wall clock did not advance beyond the paused authority sample"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn assert_committed_timestamp_advanced_past(
        host: &ControlPlaneRaftAuthorityHost,
        previous_timestamp_ms: u64,
    ) -> u64 {
        let committed_timestamp_ms = host
            .current_snapshot_for_test()
            .unwrap()
            .max_committed_timestamp_ms()
            .expect("durable heartbeat must publish a committed timestamp");
        assert!(
            committed_timestamp_ms > previous_timestamp_ms,
            "durable heartbeat did not advance committed authority time: \
             committed={committed_timestamp_ms} previous={previous_timestamp_ms}"
        );
        committed_timestamp_ms
    }

    fn run_reconciliation_across_durable_heartbeat_races<T: Send>(
        host: &mut ControlPlaneRaftAuthorityHost,
        reconcile: impl FnOnce(&mut ControlPlaneRaftAuthorityHost) -> T + Send,
        commit_before_derivation: impl FnOnce(&mut ControlPlaneRaftAuthorityHost, u64),
        wait_after_derivation: impl FnOnce(&mut ControlPlaneRaftAuthorityHost, u64) + Send,
    ) -> T {
        let (sampled_tx, sampled_rx) = mpsc::sync_channel(1);
        let (sampled_release_tx, sampled_release_rx) = mpsc::sync_channel(1);
        let sampled_release_rx = Arc::new(Mutex::new(sampled_release_rx));
        host.set_after_unavailable_reconciliation_time_sampled_for_test(Arc::new({
            let sampled_release_rx = Arc::clone(&sampled_release_rx);
            move |now_ms| {
                sampled_tx.send(now_ms).unwrap();
                sampled_release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(2))
                    .expect("reconciliation time sample was not released");
            }
        }));
        let (derived_tx, derived_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let release_rx = Arc::new(Mutex::new(release_rx));
        host.set_after_unavailable_reconciliation_command_derived_for_test(Arc::new({
            let release_rx = Arc::clone(&release_rx);
            move || {
                derived_tx.send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(2))
                    .expect("reconciliation command derivation was not released");
            }
        }));
        let mut committed_heartbeat_host = host.clone();
        let mut waiting_heartbeat_host = host.clone();
        let authority = Arc::clone(&host.authority);
        thread::scope(|scope| {
            let mut sampled_release = ReconciliationCommandRelease(Some(sampled_release_tx));
            let mut release = ReconciliationCommandRelease(Some(release_tx));
            let reconciliation = scope.spawn(|| reconcile(host));
            let sampled_now_ms = sampled_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("reconciliation authority time was not sampled");
            let heartbeat_at_ms = wall_clock_sample_after(sampled_now_ms);
            commit_before_derivation(&mut committed_heartbeat_host, heartbeat_at_ms);
            let first_committed_timestamp_ms =
                assert_committed_timestamp_advanced_past(&committed_heartbeat_host, sampled_now_ms);
            sampled_release.release();
            derived_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("reconciliation command was not derived");
            let (heartbeat_arrived_tx, heartbeat_arrived_rx) = mpsc::sync_channel(1);
            authority.set_before_heartbeat_update_gate_hook_for_test(Arc::new(move || {
                heartbeat_arrived_tx.send(()).unwrap();
            }));
            let (heartbeat_done_tx, heartbeat_done_rx) = mpsc::sync_channel(1);
            let renewing_heartbeat = scope.spawn(move || {
                let heartbeat_at_ms = wall_clock_sample_after(first_committed_timestamp_ms);
                wait_after_derivation(&mut waiting_heartbeat_host, heartbeat_at_ms);
                heartbeat_done_tx.send(()).unwrap();
                waiting_heartbeat_host
            });
            heartbeat_arrived_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("concurrent heartbeat did not reach the update gate");
            assert!(matches!(
                heartbeat_done_rx.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            release.release();
            let result = reconciliation
                .join()
                .expect("reconciliation thread panicked");
            let waiting_heartbeat_host = renewing_heartbeat
                .join()
                .expect("concurrent heartbeat thread panicked");
            heartbeat_done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("concurrent heartbeat did not complete after command submission");
            assert_committed_timestamp_advanced_past(
                &waiting_heartbeat_host,
                first_committed_timestamp_ms,
            );
            result
        })
    }

    fn run_admin_derivation_after_durable_heartbeat<T: Send>(
        host: &mut ControlPlaneRaftAuthorityHost,
        command_time_ms: u64,
        operation: impl FnOnce(&mut ControlPlaneRaftAuthorityHost) -> T + Send,
        renew: impl FnOnce(&mut ControlPlaneRaftAuthorityHost, u64),
    ) -> T {
        let (arrived_tx, arrived_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let release_rx = Arc::new(Mutex::new(release_rx));
        host.authority
            .set_before_heartbeat_update_gate_hook_for_test(Arc::new({
                let release_rx = Arc::clone(&release_rx);
                move || {
                    arrived_tx.send(()).unwrap();
                    release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(2))
                        .expect("admin command gate arrival was not released");
                }
            }));
        let mut heartbeat_host = host.clone();
        thread::scope(|scope| {
            let mut release = ReconciliationCommandRelease(Some(release_tx));
            let command = scope.spawn(|| operation(host));
            arrived_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("admin command did not reach the update gate");
            let heartbeat_at_ms = wall_clock_sample_after(command_time_ms);
            renew(&mut heartbeat_host, heartbeat_at_ms);
            assert_committed_timestamp_advanced_past(&heartbeat_host, command_time_ms);
            release.release();
            command.join().expect("admin command thread panicked")
        })
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("test runtime should build")
    }

    #[test]
    fn durable_raft_host_poll_commits_grace_expired_unavailable_pg_transition() {
        let tmp = test_util::tempdir();
        let artifact_path = tmp.path().join("authority.state");
        let runtime = runtime();
        let authority = Arc::new(
            runtime
                .block_on(ControlPlaneRaftAuthority::new_single_node_durable(
                    "unavailable-pg-reconciliation-raft-host",
                    1,
                    &artifact_path,
                ))
                .unwrap(),
        );
        runtime
            .block_on(authority.initialize_single_node_membership(1))
            .unwrap();
        runtime
            .block_on(authority.wait_for_current_leader(
                1,
                Duration::from_secs(1),
                "unavailable-PG reconciliation test authority startup",
            ))
            .unwrap();
        runtime.block_on(async {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                match authority.confirmed_linearized_authority_status().await {
                    Ok(_) => break,
                    Err(error)
                        if error.is_control_plane_leader_routing_rejection()
                            && std::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(error) => {
                        panic!(
                            "unavailable-PG reconciliation test authority did not become serving: {error:?}"
                        );
                    }
                }
            }
        });
        let mut host = ControlPlaneRaftAuthorityHost::start_durable(
            runtime.handle().clone(),
            Arc::clone(&authority),
        )
        .unwrap();
        let pg_id = PgId::new(7);
        let admin_pg_id = PgId::new(8);
        let nodes = (1..=5)
            .map(|node_id| {
                (
                    NodeId::new(node_id),
                    tmp.path()
                        .join(format!("node-{node_id}.sock"))
                        .display()
                        .to_string(),
                )
            })
            .collect::<Vec<_>>();
        let source_acting_set = vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)];
        let pgs = vec![
            (pg_id, source_acting_set.clone()),
            (admin_pg_id, source_acting_set),
        ];
        let topology =
            crate::control_plane::InitialClusterTopologyCertificate::new_for_bootstrap_map(
                7,
                [0x4d; crate::control_plane::CONTROL_PLANE_TOPOLOGY_DIGEST_LEN],
                vec![1],
                &nodes,
                &pgs,
                crate::control_plane::test_certified_storage_placement_policy(
                    (1..=5).map(NodeId::new),
                    3,
                    2_000,
                ),
            )
            .unwrap();
        host.submit_command_for_test(ControlPlaneCommand::BootstrapCertifiedInitialClusterMap {
            nodes: nodes.clone(),
            pg_acting_sets: pgs,
            topology,
        })
        .unwrap();

        let scoped_before_activation = ControlPlaneRuntimeMapSource::pg_runtime_map_snapshot(
            &host,
            pg_id,
            crate::clock::current_time_millis(),
        )
        .unwrap();
        assert_eq!(scoped_before_activation.pg_routes().len(), 1);
        assert_eq!(scoped_before_activation.pg_routes()[0].pg_id(), pg_id);
        assert_eq!(scoped_before_activation.nodes().len(), nodes.len());

        let heartbeat = |host: &mut ControlPlaneRaftAuthorityHost,
                         node_id: u32,
                         lease_ms: u64,
                         state: Option<PgState>,
                         heartbeat_at_ms: u64,
                         observed_pg_ids: &[PgId]| {
            for _ in 0..4 {
                let observed_epoch = host.current_snapshot_for_test().unwrap().cluster_epoch();
                let refresh = match host.refresh_node_heartbeat(
                    NodeHeartbeat {
                        node_id: NodeId::new(node_id),
                        node_incarnation: 1,
                        endpoint: nodes[usize::try_from(node_id - 1).unwrap()].1.clone(),
                        observed_epoch,
                        requested_lease_duration_ms: lease_ms,
                        cluster_map_history_route_scan_generation: std::num::NonZeroU64::new(1)
                            .unwrap(),
                        cluster_map_history_route_references: Default::default(),
                        pg_observations: state
                            .into_iter()
                            .flat_map(|state| {
                                observed_pg_ids.iter().copied().map(move |pg_id| {
                                    crate::control_plane::NodePgHeartbeatObservation {
                                        pg_id,
                                        state,
                                        metadata_proof:
                                            crate::control_plane::PgMetadataProof::empty(),
                                        metadata_log_epoch: ClusterEpoch::INITIAL,
                                        pending_metadata_command: None,
                                    }
                                })
                            })
                            .collect(),
                    },
                    heartbeat_at_ms,
                ) {
                    Ok(refresh) => refresh,
                    Err(ControlPlaneError::PgPrimaryObservationNotActive { .. })
                        if state == Some(PgState::Active) =>
                    {
                        continue;
                    }
                    Err(ControlPlaneError::PgPrimaryObservationNotActive { .. })
                        if state == Some(PgState::Peering) =>
                    {
                        return;
                    }
                    Err(error) => {
                        panic!("node {node_id} {state:?} heartbeat failed: {error:?}")
                    }
                };
                if refresh.lease().serving() {
                    return;
                }
            }
            panic!("node {node_id} did not receive a serving lease");
        };
        heartbeat(
            &mut host,
            2,
            3_000,
            Some(PgState::Peering),
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        heartbeat(
            &mut host,
            2,
            3_000,
            Some(PgState::Active),
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        heartbeat(
            &mut host,
            1,
            50,
            Some(PgState::Active),
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        heartbeat(
            &mut host,
            3,
            10_000,
            Some(PgState::Active),
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        heartbeat(
            &mut host,
            4,
            10_000,
            None,
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        heartbeat(
            &mut host,
            5,
            10_000,
            None,
            crate::clock::current_time_millis(),
            &[pg_id, admin_pg_id],
        );
        thread::sleep(Duration::from_millis(60));
        host.expire_heartbeat_leases(crate::clock::current_time_millis())
            .unwrap();
        thread::sleep(Duration::from_millis(
            crate::control_plane::CONTROL_PLANE_AUTHORITY_CLOCK_SKEW_BUDGET_MS + 10,
        ));
        for (node_id, lease_ms, state) in [
            (2, 3_000, None),
            (3, 10_000, None),
            (4, 10_000, None),
            (5, 10_000, None),
            (2, 3_000, Some(PgState::Peering)),
            (3, 10_000, Some(PgState::Peering)),
            (2, 3_000, Some(PgState::Active)),
            (3, 10_000, Some(PgState::Active)),
            (4, 10_000, None),
            (5, 10_000, None),
        ] {
            heartbeat(
                &mut host,
                node_id,
                lease_ms,
                state,
                crate::clock::current_time_millis(),
                &[pg_id, admin_pg_id],
            );
        }
        let reactivated = host.current_snapshot_for_test().unwrap();
        assert_eq!(
            reactivated.pg(pg_id).unwrap().state(),
            PgState::Active,
            "surviving primary must reactivate the degraded source before reconciliation"
        );
        let grace_cutoff_ms = reactivated
            .unavailable_node_observation(NodeId::new(1))
            .unwrap()
            .observed_at_ms()
            .saturating_add(2_000);
        thread::sleep(Duration::from_millis(
            grace_cutoff_ms
                .saturating_sub(crate::clock::current_time_millis())
                .saturating_add(2),
        ));

        let mut cursor = UnavailablePgReconciliationCursor::start();
        let work = run_reconciliation_across_durable_heartbeat_races(
            &mut host,
            |host| {
                host.poll_unavailable_pg_reconciliation(
                    &mut cursor,
                    crate::clock::current_time_millis(),
                )
                .unwrap()
                .expect("grace-expired unavailable actor should atomically produce Raft work")
            },
            |host, now_ms| heartbeat(host, 3, 10_000, Some(PgState::Peering), now_ms, &[pg_id]),
            |host, now_ms| heartbeat(host, 3, 10_000, Some(PgState::Peering), now_ms, &[pg_id]),
        );
        assert_eq!(
            host.current_snapshot_for_test()
                .unwrap()
                .pg(pg_id)
                .unwrap()
                .state(),
            PgState::Peering
        );
        assert_eq!(work.pg_id(), pg_id);
        assert_eq!(
            work.stage(),
            UnavailablePgReconciliationStage::MetadataTransfer
        );
        assert_eq!(
            work.destination_acting_set(),
            &[NodeId::new(4), NodeId::new(2), NodeId::new(3)]
        );
        let snapshot = host.current_snapshot_for_test().unwrap();
        let transition = snapshot
            .unavailable_pg_placement_transition(pg_id)
            .expect("Raft poll must durably install the exact transition");
        assert_eq!(transition.transition_epoch(), work.transition_epoch());
        assert_eq!(
            transition.destination_acting_set(),
            work.destination_acting_set()
        );

        let source_lease_deadline_ms = snapshot
            .node(NodeId::new(2))
            .unwrap()
            .lease_deadline_ms()
            .unwrap();
        thread::sleep(Duration::from_millis(
            source_lease_deadline_ms
                .saturating_sub(crate::clock::current_time_millis())
                .saturating_add(
                    crate::control_plane::CONTROL_PLANE_AUTHORITY_CLOCK_SKEW_BUDGET_MS + 10,
                ),
        ));

        let transfer = PgMetadataTransferProof::new(
            snapshot.cluster_epoch(),
            crate::control_plane::PgMetadataProof::empty(),
        );
        let destination_epoch = ClusterEpoch::new(snapshot.cluster_epoch().get() + 1).unwrap();
        host.install_unavailable_pg_transition_metadata_transfer(
            work.mutation_binding().clone(),
            transfer,
            destination_epoch,
        )
        .unwrap();
        for &node_id in work.destination_acting_set() {
            heartbeat(
                &mut host,
                node_id.as_u32(),
                10_000,
                Some(PgState::Peering),
                crate::clock::current_time_millis(),
                &[pg_id],
            );
        }
        let readiness_work = UnavailablePgReconciliationWork::from_transition(
            host.current_snapshot_for_test()
                .unwrap()
                .unavailable_pg_placement_transition(pg_id)
                .unwrap(),
            UnavailablePgReconciliationStage::PayloadReadiness,
        );
        assert!(run_reconciliation_across_durable_heartbeat_races(
            &mut host,
            |host| {
                host.complete_unavailable_pg_reconciliation(
                    &readiness_work,
                    crate::clock::current_time_millis(),
                )
                .unwrap()
            },
            |host, now_ms| { heartbeat(host, 3, 10_000, Some(PgState::Peering), now_ms, &[pg_id]) },
            |host, now_ms| { heartbeat(host, 3, 10_000, Some(PgState::Peering), now_ms, &[pg_id]) },
        ));
        assert_eq!(
            host.current_snapshot_for_test()
                .unwrap()
                .pg(pg_id)
                .unwrap()
                .state(),
            PgState::Active
        );

        for (node_id, lease_ms, state) in [
            (2, 3_000, Some(PgState::Peering)),
            (3, 10_000, Some(PgState::Peering)),
            (2, 3_000, Some(PgState::Active)),
            (3, 10_000, Some(PgState::Active)),
            (5, 10_000, None),
        ] {
            heartbeat(
                &mut host,
                node_id,
                lease_ms,
                state,
                crate::clock::current_time_millis(),
                state.map_or(&[], |_| std::slice::from_ref(&admin_pg_id)),
            );
        }
        let direct_begin_at_ms = crate::clock::current_time_millis();
        run_admin_derivation_after_durable_heartbeat(
            &mut host,
            direct_begin_at_ms,
            |host| {
                <ControlPlaneRaftAuthorityHost as ControlPlaneAdmin>::begin_unavailable_pg_placement_transition(
                    host,
                    admin_pg_id,
                    NodeId::new(1),
                    direct_begin_at_ms,
                )
                .unwrap()
            },
            |host, now_ms| {
                heartbeat(
                    host,
                    3,
                    10_000,
                    Some(PgState::Peering),
                    now_ms,
                    &[admin_pg_id],
                )
            },
        );
        let direct_begin_snapshot = host.current_snapshot_for_test().unwrap();
        assert_eq!(
            direct_begin_snapshot.pg(admin_pg_id).unwrap().state(),
            PgState::Peering
        );
        let direct_work = UnavailablePgReconciliationWork::from_transition(
            direct_begin_snapshot
                .unavailable_pg_placement_transition(admin_pg_id)
                .expect("direct admin begin must install the exact transition"),
            UnavailablePgReconciliationStage::MetadataTransfer,
        );
        let direct_source_lease_deadline_ms = direct_begin_snapshot
            .node(NodeId::new(2))
            .unwrap()
            .lease_deadline_ms()
            .unwrap();
        thread::sleep(Duration::from_millis(
            direct_source_lease_deadline_ms
                .saturating_sub(crate::clock::current_time_millis())
                .saturating_add(
                    crate::control_plane::CONTROL_PLANE_AUTHORITY_CLOCK_SKEW_BUDGET_MS + 10,
                ),
        ));
        host.install_unavailable_pg_transition_metadata_transfer(
            direct_work.mutation_binding().clone(),
            PgMetadataTransferProof::new(
                direct_begin_snapshot.cluster_epoch(),
                crate::control_plane::PgMetadataProof::empty(),
            ),
            ClusterEpoch::new(direct_begin_snapshot.cluster_epoch().get() + 1).unwrap(),
        )
        .unwrap();
        for &node_id in direct_work.destination_acting_set() {
            heartbeat(
                &mut host,
                node_id.as_u32(),
                10_000,
                Some(PgState::Peering),
                crate::clock::current_time_millis(),
                &[admin_pg_id],
            );
        }
        let direct_readiness_work = UnavailablePgReconciliationWork::from_transition(
            host.current_snapshot_for_test()
                .unwrap()
                .unavailable_pg_placement_transition(admin_pg_id)
                .unwrap(),
            UnavailablePgReconciliationStage::PayloadReadiness,
        );
        let direct_ready_at_ms = crate::clock::current_time_millis();
        host.current_snapshot_for_test()
            .unwrap()
            .complete_unavailable_pg_placement_transition_command(
                &direct_readiness_work,
                direct_ready_at_ms,
            )
            .expect("direct admin destination must be ready before the renewal race");
        run_admin_derivation_after_durable_heartbeat(
            &mut host,
            direct_ready_at_ms,
            |host| {
                <ControlPlaneRaftAuthorityHost as ControlPlaneAdmin>::complete_unavailable_pg_placement_transition(
                    host,
                    &direct_readiness_work,
                    direct_ready_at_ms,
                )
                .unwrap()
            },
            |host, now_ms| {
                heartbeat(
                    host,
                    3,
                    10_000,
                    Some(PgState::Peering),
                    now_ms,
                    &[admin_pg_id],
                )
            },
        );
        assert_eq!(
            host.current_snapshot_for_test()
                .unwrap()
                .pg(admin_pg_id)
                .unwrap()
                .state(),
            PgState::Active
        );

        drop(host);
        runtime.block_on(authority.shutdown()).unwrap();
    }

    #[test]
    fn durable_host_is_authority_derived_shared_and_redacted() {
        let tmp = test_util::tempdir();
        let artifact_path = tmp.path().join("authority.state");
        let secret_cluster_name = "secret-authority-host-cluster";
        let runtime = runtime();
        let authority = Arc::new(
            runtime
                .block_on(ControlPlaneRaftAuthority::new_single_node_durable(
                    secret_cluster_name,
                    1,
                    &artifact_path,
                ))
                .expect("durable authority should initialize"),
        );
        let first = ControlPlaneRaftAuthorityHost::start_durable(
            runtime.handle().clone(),
            Arc::clone(&authority),
        )
        .expect("authority should issue its durable host");
        let second = ControlPlaneRaftAuthorityHost::start_durable(
            runtime.handle().clone(),
            Arc::clone(&authority),
        )
        .expect("repeated host issuance should succeed");
        assert!(
            first.shares_lifecycle_for_test(&second),
            "one authority must retain one clock and durability lifecycle"
        );

        let debug = format!("{first:?}");
        assert!(!debug.contains(secret_cluster_name), "{debug}");
        assert!(
            !debug.contains(artifact_path.to_string_lossy().as_ref()),
            "{debug}"
        );
        runtime
            .block_on(authority.shutdown())
            .expect("authority should shut down");
    }

    #[test]
    fn durable_host_uses_the_runtime_retained_by_preissued_durability() {
        let tmp = test_util::tempdir();
        let artifact_path = tmp.path().join("authority.state");
        let authority_runtime = runtime();
        let authority = Arc::new(
            authority_runtime
                .block_on(ControlPlaneRaftAuthority::new_single_node_durable(
                    "crossed-runtime-authority-host",
                    1,
                    &artifact_path,
                ))
                .expect("durable authority should initialize"),
        );
        authority
            .durability_lifecycle(authority_runtime.handle().clone())
            .expect("durability should retain the authority runtime");

        let crossed_runtime = runtime();
        let host = ControlPlaneRaftAuthorityHost::start_durable(
            crossed_runtime.handle().clone(),
            Arc::clone(&authority),
        )
        .expect("host should derive the preissued durability runtime");
        drop(crossed_runtime);

        host.current_snapshot_for_test()
            .expect("host operations must remain on the retained authority runtime");
        host.store_restart_artifact_for_test()
            .expect("checkpointing must use the same retained runtime domain");
        authority_runtime
            .block_on(authority.shutdown())
            .expect("authority should shut down");
    }

    #[test]
    fn durable_host_rejects_an_authority_without_durable_state() {
        let runtime = runtime();
        let authority = Arc::new(
            runtime
                .block_on(ControlPlaneRaftAuthority::new_single_node_in_memory(
                    "in-memory-authority-host",
                    1,
                ))
                .expect("in-memory authority should initialize"),
        );
        let error = ControlPlaneRaftAuthorityHost::start_durable(
            runtime.handle().clone(),
            Arc::clone(&authority),
        )
        .expect_err("durable host requires authority-owned durable state");
        assert!(matches!(error, ControlPlaneError::DurabilityFailure { .. }));
        runtime
            .block_on(authority.shutdown())
            .expect("authority should shut down");
    }

    #[test]
    fn restored_nonleading_clock_defers_term_binding_until_startup_converges() {
        let binding =
            ControlPlaneAuthorityClockCheckpointBinding::for_raft("restored-nonleading-clock", 1);
        let checkpoint =
            ControlPlaneAuthorityClockRestartCheckpoint::new(binding, 4, Some(1_000), 1_000, 50);
        let mut clock = ControlPlaneAuthorityClock::new_with_restart_checkpoint(
            Some(1_000),
            1_001,
            Some(51),
            Some(checkpoint),
        )
        .expect("valid restored clock should initialize");

        assert!(
            prepare_initial_raft_leadership_term(&mut clock, false, Some(3))
                .expect("non-leading preparation should defer"),
            "restored membership must not close term binding before convergence"
        );
        clock.bind_initial_raft_leadership_term(Some(4));
        clock
            .validate_raft_leadership_term(4)
            .expect("converged startup term should remain clock-authorized");
    }

    #[test]
    fn durable_host_rejects_unknown_and_unsupported_clock_checkpoint_formats_without_publication() {
        let tmp = test_util::tempdir();
        let artifact_path = tmp.path().join("authority.state");
        let runtime = runtime();
        let authority = Arc::new(
            runtime
                .block_on(ControlPlaneRaftAuthority::new_single_node_durable(
                    "clock-checkpoint-format-boundary",
                    1,
                    &artifact_path,
                ))
                .expect("durable authority should initialize"),
        );
        authority
            .durability_lifecycle(runtime.handle().clone())
            .expect("authority should issue its durability lifecycle")
            .store_restart_artifact()
            .expect("initial restart artifact and clock checkpoint should persist");
        let artifact_before = std::fs::read(&artifact_path).unwrap();
        let mut checkpoint_path = artifact_path.as_os_str().to_os_string();
        checkpoint_path.push(".clock");
        let checkpoint_path = PathBuf::from(checkpoint_path);
        let current_checkpoint = std::fs::read(&checkpoint_path).unwrap();

        let mut hard_failures = Vec::new();
        let mut bad_magic = current_checkpoint.clone();
        bad_magic[0] ^= 0xff;
        reseal_crc64_suffix_for_test(&mut bad_magic);
        hard_failures.push((bad_magic, "checkpoint magic mismatch".to_owned()));
        for version in [1u16, 3u16] {
            let mut unsupported = current_checkpoint.clone();
            unsupported[8..10].copy_from_slice(&version.to_be_bytes());
            reseal_crc64_suffix_for_test(&mut unsupported);
            hard_failures.push((
                unsupported,
                format!("unsupported checkpoint version {version}"),
            ));
        }

        for (bytes, expected_message) in hard_failures {
            std::fs::write(&checkpoint_path, &bytes).unwrap();
            let error = ControlPlaneRaftAuthorityHost::start_durable(
                runtime.handle().clone(),
                Arc::clone(&authority),
            )
            .expect_err("hard checkpoint formats must prevent durable host publication");
            assert!(matches!(
                error,
                ControlPlaneError::AuthorityClockCheckpoint { message }
                    if message == expected_message
            ));
            assert!(authority.authority_host_lifecycle_slot().get().is_none());
            assert_eq!(std::fs::read(&artifact_path).unwrap(), artifact_before);
            assert_eq!(std::fs::read(&checkpoint_path).unwrap(), bytes);
        }

        runtime
            .block_on(authority.shutdown())
            .expect("authority should shut down");
    }

    fn reseal_crc64_suffix_for_test(bytes: &mut [u8]) {
        let checksum_offset = bytes.len() - std::mem::size_of::<u64>();
        let checksum = checksum::crc64::checksum(&bytes[..checksum_offset]);
        bytes[checksum_offset..].copy_from_slice(&checksum.to_be_bytes());
    }
}
