// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::control_plane::{PeeringRetirementAuthorityWork, PendingMetadataCommandRecovery};
use std::sync::mpsc;
use std::time::Instant;

const INTERVAL: Duration = Duration::from_secs(5);
const PASS_BUDGET: Duration = Duration::from_secs(8);
const ATTEMPT_BUDGET: Duration = Duration::from_secs(2);
const MAX_VISITS: usize = 16;
const RESTART_SCAN_LIMIT: usize = 128;
const RESTART_ATTEMPT_LIMIT: usize = 4;
type RetirementAttempt = (PgId, Result<(), ControlPlaneError>);
type RestartAttempt = (PgId, Result<PeeringRestartOutcome, ControlPlaneError>);
type RestartPass = Result<Vec<RestartAttempt>, ControlPlaneError>;
type RestartCandidates = Vec<(PgId, Option<PendingMetadataCommandRecovery>)>;
#[cfg(test)]
type RestartObservations =
    Result<Vec<(PgId, Result<PeeringRestartObservation, ControlPlaneError>)>, ControlPlaneError>;
#[cfg(test)]
type ReportedRecoveryAttempts = Vec<(
    PgId,
    Result<ReportedPeeringRecoveryProgress, ControlPlaneError>,
)>;
#[cfg(test)]
type RetainedRecoveryAttempts = Vec<(
    PgId,
    Result<AppliedPeeringFinalizerProgress, ControlPlaneError>,
)>;
#[cfg(test)]
const RETAINED_RESUME_INTERVAL: Duration = Duration::from_millis(100);

#[cfg(test)]
pub(crate) enum RetainedPeeringWorkerEvent {
    Discovered(Result<ReportedRecoveryAttempts, ControlPlaneError>),
    Resumed(RetainedRecoveryAttempts),
}

#[cfg(test)]
pub(crate) struct RetainedPeeringWorker {
    stop: mpsc::Sender<()>,
    thread: std::thread::JoinHandle<RetainedAppliedPeeringPass>,
}

#[cfg(test)]
impl RetainedPeeringWorker {
    pub(crate) fn stop_and_join(self) -> RetainedAppliedPeeringPass {
        drop(self.stop);
        self.thread.join().unwrap()
    }
}

/// Candidate worker custody. A new report must not overwrite an in-flight
/// operation, and a missing report must not discard it. The bounded queue
/// rotates even on a failed visit. Removal requires a durable handoff or
/// expiry before the first possible mutation.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RetainedAppliedPeeringPass {
    owners: std::collections::VecDeque<(PgId, AppliedPeeringFinalizerRecovery)>,
    discovery: PeeringRestartAuthorityCursor,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReportedPeeringRecoveryProgress {
    RetainedAppliedOwner,
    AcknowledgedRetirement,
}

#[cfg(test)]
impl RetainedAppliedPeeringPass {
    pub(crate) fn discover_reported(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> Result<ReportedRecoveryAttempts, ControlPlaneError> {
        let deadline = deadline.min(Instant::now() + PASS_BUDGET);
        let candidates =
            host.select_peering_restart_candidates(self.discovery.0, deadline, &running)?;
        let mut cursor = std::mem::take(&mut self.discovery);
        let attempts =
            cursor.visit_filtered(candidates, deadline, &running, |pg, report, cutoff| {
                // Advance the scan cursor, but don't spend an attempt on a PG
                // whose exact owner is carried by the separate resume pass.
                if self.owner(pg).is_some() {
                    return None;
                }
                Some(self.restart_reported(host, pg, report, cutoff, &running))
            });
        self.discovery = cursor;
        Ok(attempts)
    }

    fn can_retain(&self, pg: PgId) -> bool {
        self.owners.len() < MAX_VISITS && self.owner(pg).is_none()
    }

    pub(crate) fn owner(&self, pg: PgId) -> Option<&AppliedPeeringFinalizerRecovery> {
        self.owners
            .iter()
            .find(|(p, _)| *p == pg)
            .map(|(_, owner)| owner)
    }

    pub(crate) fn start(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        selected: TermBoundPeeringSuccessor,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        let term = std::num::NonZeroU64::new(selected.term)
            .ok_or(ControlPlaneError::AuthorityNotServing)?;
        let pg = selected
            .selection
            .handoff_request(term)
            .map_err(|error| ControlPlaneError::rpc_protocol(error.to_string()))?
            .restart
            .route()
            .pg;
        if !self.can_retain(pg) {
            return Err(ControlPlaneError::rpc_protocol(
                "retained Peering pass has no free slot for this PG",
            ));
        }
        let owner = host.test_start_applied_peering_finalizer_recovery(selected, running)?;
        debug_assert_eq!(owner.pg(), pg);
        self.owners.push_back((pg, owner));
        Ok(())
    }

    /// A fresh worker may reconstruct a release attempt only while the
    /// currently reported source still has an exact Applied successor. An
    /// absent slot belongs to receipt recovery, not to a new release attempt.
    fn restart_reported(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        pg: PgId,
        report: PendingMetadataCommandRecovery,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> Result<ReportedPeeringRecoveryProgress, ControlPlaneError> {
        if self.owner(pg).is_some() || !running() || Instant::now() >= deadline {
            return Err(ControlPlaneError::rpc_remote(
                "reported Peering recovery cannot start a new owner",
            ));
        }
        let cutoff = deadline.min(Instant::now() + ATTEMPT_BUDGET);
        let observed = host.observe_peering_abandonment_restart(pg, report, cutoff, &running)?;
        match observed {
            PeeringRestartObservation::Successor(selected) => {
                self.start(host, selected, running)?;
                Ok(ReportedPeeringRecoveryProgress::RetainedAppliedOwner)
            }
            PeeringRestartObservation::NoPendingEvidence => {
                host.test_recover_reported_peering_retirement(pg, report, cutoff, running)?;
                Ok(ReportedPeeringRecoveryProgress::AcknowledgedRetirement)
            }
            PeeringRestartObservation::OriginalSourcePending => Err(ControlPlaneError::rpc_remote(
                "reported Peering recovery requires an Applied successor or an exact retirement receipt",
            )),
        }
    }

    pub(crate) fn run<C: std::borrow::Borrow<crate::node_client::UnixStorageNodeClient>>(
        &mut self,
        host: &ControlPlaneRaftAuthorityHost,
        object_client: impl Fn(NodeId, ClusterEpoch, &str) -> Result<C, ControlPlaneError>,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> RetainedRecoveryAttempts {
        let deadline = deadline.min(Instant::now() + PASS_BUDGET);
        let mut outcomes = Vec::new();
        for _ in 0..self.owners.len().min(RESTART_ATTEMPT_LIMIT) {
            if !running() || Instant::now() >= deadline {
                break;
            }
            let (pg, mut owner) = self.owners.pop_front().expect("known queue length");
            let result = owner.resume_pass(host, &object_client, deadline, &running);
            if !matches!(
                result,
                Ok(AppliedPeeringFinalizerProgress::HandedOff
                    | AppliedPeeringFinalizerProgress::ExpiredBeforeDispatch)
            ) {
                self.owners.push_back((pg, owner));
            }
            outcomes.push((pg, result));
        }
        outcomes
    }
}

#[derive(Clone, Copy)]
enum PeeringWorkerMode {
    RetirementAndPrimaryRestart,
    #[cfg(test)]
    AppliedCohortOnly,
}

impl PeeringWorkerMode {
    fn runs_retirement(self) -> bool {
        match self {
            Self::RetirementAndPrimaryRestart => true,
            #[cfg(test)]
            Self::AppliedCohortOnly => false,
        }
    }
}

/// Advisory result; no selection or storage-effect capability escapes the pass.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PeeringRestartOutcome {
    NoPendingEvidence,
    OriginalSourcePending,
    SuccessorConfirmed {
        term: crate::control_plane_raft::ControlPlaneRaftTerm,
        phase: crate::node_runtime::PeeringSuccessorPhase,
    },
    #[cfg(test)]
    CohortNotApplied {
        term: crate::control_plane_raft::ControlPlaneRaftTerm,
        phase: crate::node_runtime::PeeringSuccessorPhase,
    },
    #[cfg(test)]
    AppliedCohortConfirmed {
        term: crate::control_plane_raft::ControlPlaneRaftTerm,
    },
}

impl ConfirmedPeeringSuccessorHandoff {
    pub(crate) fn into_observation(self) -> PeeringRestartOutcome {
        PeeringRestartOutcome::SuccessorConfirmed {
            term: self.0.term,
            phase: self.0.selection.phase(),
        }
    }
}

#[cfg(test)]
impl ConfirmedPeeringAppliedCohort {
    fn into_observation(self) -> PeeringRestartOutcome {
        PeeringRestartOutcome::AppliedCohortConfirmed { term: self.0.term }
    }
}

#[derive(Default)]
pub(crate) struct PeeringRetirementAuthorityCursor(Option<PgId>);

#[derive(Default)]
pub(crate) struct PeeringRestartAuthorityCursor(Option<PgId>);

impl PeeringRestartAuthorityCursor {
    fn visit<T>(
        &mut self,
        candidates: impl IntoIterator<Item = (PgId, Option<PendingMetadataCommandRecovery>)>,
        deadline: Instant,
        running: impl Fn() -> bool,
        mut observe: impl FnMut(PgId, PendingMetadataCommandRecovery, Instant) -> T,
    ) -> Vec<(PgId, T)> {
        self.visit_filtered(candidates, deadline, running, |pg, report, cutoff| {
            Some(observe(pg, report, cutoff))
        })
    }

    fn visit_filtered<T>(
        &mut self,
        candidates: impl IntoIterator<Item = (PgId, Option<PendingMetadataCommandRecovery>)>,
        deadline: Instant,
        running: impl Fn() -> bool,
        mut observe: impl FnMut(PgId, PendingMetadataCommandRecovery, Instant) -> Option<T>,
    ) -> Vec<(PgId, T)> {
        let mut attempts = Vec::new();
        for (pg, report) in candidates {
            let now = Instant::now();
            if !running() || now >= deadline || attempts.len() == RESTART_ATTEMPT_LIMIT {
                break;
            }
            self.0 = Some(pg);
            if let Some(report) = report {
                let cutoff = deadline.min(now + ATTEMPT_BUDGET);
                if let Some(outcome) = observe(pg, report, cutoff) {
                    attempts.push((pg, outcome));
                }
            }
        }
        attempts
    }
}

/// Dropping the service signals the lane to stop selecting work. It does not
/// cancel a Raft submission already handed off or block service shutdown on it.
pub(crate) struct PeeringRetirementAuthorityWorker {
    _running: mpsc::Sender<()>,
}

impl ControlPlaneRaftAuthorityHost {
    /// Candidate lane only. Keep one queue for the worker lifetime, and
    /// resume it independently of whether a discovery scan succeeds.
    #[cfg(test)]
    pub(crate) fn test_spawn_retained_peering_worker(
        &self,
        mut pass: RetainedAppliedPeeringPass,
        mut complete: impl FnMut(RetainedPeeringWorkerEvent) -> std::ops::ControlFlow<()>
            + Send
            + 'static,
    ) -> Result<RetainedPeeringWorker, ControlPlaneError> {
        let host = self.clone();
        let (stop, stopped) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("argmin-test-retained-peering".into())
            .spawn(move || {
                let active = || matches!(stopped.try_recv(), Err(mpsc::TryRecvError::Empty));
                let mut discovery_at = Instant::now();
                while active() {
                    let resumed = pass.run(
                        &host,
                        |node, epoch, endpoint| {
                            host.peering_finalizer_connector(node, epoch, endpoint)
                        },
                        Instant::now() + PASS_BUDGET,
                        active,
                    );
                    if !resumed.is_empty()
                        && complete(RetainedPeeringWorkerEvent::Resumed(resumed)).is_break()
                    {
                        break;
                    }
                    if active() && Instant::now() >= discovery_at {
                        let discovered =
                            pass.discover_reported(&host, Instant::now() + PASS_BUDGET, active);
                        discovery_at = Instant::now() + INTERVAL;
                        if complete(RetainedPeeringWorkerEvent::Discovered(discovered)).is_break() {
                            break;
                        }
                    }
                    let mut wait = discovery_at.saturating_duration_since(Instant::now());
                    if !pass.owners.is_empty() {
                        // Discovery's five-second cadence is longer than a
                        // selected owner's effect cutoff. Resume on its own
                        // cadence without renewing any deadline.
                        wait = wait.min(RETAINED_RESUME_INTERVAL);
                    }
                    if stopped.recv_timeout(wait) != Err(mpsc::RecvTimeoutError::Timeout) {
                        break;
                    }
                }
                pass
            })
            .map_err(|error| ControlPlaneError::io("spawn retained Peering worker", error))?;
        Ok(RetainedPeeringWorker { stop, thread })
    }

    pub(crate) fn spawn_peering_retirement_worker(
        &self,
    ) -> Result<Option<PeeringRetirementAuthorityWorker>, ControlPlaneError> {
        self.spawn_peering_retirement_worker_inner(
            PeeringWorkerMode::RetirementAndPrimaryRestart,
            #[cfg(test)]
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn test_spawn_peering_retirement_worker(
        &self,
        completed: mpsc::Sender<RestartPass>,
    ) -> Result<Option<PeeringRetirementAuthorityWorker>, ControlPlaneError> {
        self.spawn_peering_retirement_worker_inner(
            PeeringWorkerMode::RetirementAndPrimaryRestart,
            Some(completed),
        )
    }

    #[cfg(test)]
    pub(crate) fn test_spawn_peering_applied_cohort_worker(
        &self,
        completed: mpsc::Sender<RestartPass>,
    ) -> Result<Option<PeeringRetirementAuthorityWorker>, ControlPlaneError> {
        self.spawn_peering_retirement_worker_inner(
            PeeringWorkerMode::AppliedCohortOnly,
            Some(completed),
        )
    }

    fn spawn_peering_retirement_worker_inner(
        &self,
        mode: PeeringWorkerMode,
        #[cfg(test)] completed: Option<mpsc::Sender<RestartPass>>,
    ) -> Result<Option<PeeringRetirementAuthorityWorker>, ControlPlaneError> {
        if self.peering_receipt_reader.is_none() {
            return Ok(None);
        }
        let host = self.clone();
        let (running, stop) = mpsc::channel();
        std::thread::Builder::new()
            .name("argmin-control-plane-peering-retirement".into())
            .spawn(move || {
                let mut cursor = PeeringRetirementAuthorityCursor::default();
                let mut restart_cursor = PeeringRestartAuthorityCursor::default();
                let mut previous_error = None;
                let active = || matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty));
                while active() {
                    if mode.runs_retirement() {
                        let result = host.run_peering_retirement_authority_pass(
                            &mut cursor,
                            Instant::now() + PASS_BUDGET,
                            active,
                        );
                        let error = match result {
                            Ok(attempts) => {
                                attempts.into_iter().find_map(|(_, outcome)| outcome.err())
                            }
                            Err(ControlPlaneError::AuthorityNotServing) => None,
                            Err(error) if error.is_control_plane_leader_routing_rejection() => None,
                            Err(error) => Some(error),
                        }
                        .map(|error| error.to_string());
                        if error != previous_error {
                            if let Some(message) = &error {
                                eprintln!("control-plane Peering retirement: {message}");
                            }
                            previous_error = error;
                        }
                    }
                    // Separate budget and cursor: a failing retirement or
                    // restart observation does not starve the other pass.
                    let restart = host.run_peering_restart_authority_pass(
                        mode,
                        &mut restart_cursor,
                        Instant::now() + PASS_BUDGET,
                        active,
                    );
                    Self::report_peering_restart_attempts(&restart);
                    #[cfg(test)]
                    if let Some(completed) = &completed {
                        let _ = completed.send(restart);
                    }
                    if stop.recv_timeout(INTERVAL) != Err(mpsc::RecvTimeoutError::Timeout) {
                        break;
                    }
                }
            })
            .map_err(|error| ControlPlaneError::io("spawn Peering retirement worker", error))?;
        Ok(Some(PeeringRetirementAuthorityWorker { _running: running }))
    }

    fn run_peering_restart_authority_pass(
        &self,
        mode: PeeringWorkerMode,
        cursor: &mut PeeringRestartAuthorityCursor,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> RestartPass {
        self.visit_peering_restart_candidates(cursor, deadline, &running, |pg, report, cutoff| {
            match self.observe_peering_abandonment_restart(pg, report, cutoff, &running)? {
                PeeringRestartObservation::NoPendingEvidence => {
                    Ok(PeeringRestartOutcome::NoPendingEvidence)
                }
                PeeringRestartObservation::OriginalSourcePending => {
                    Ok(PeeringRestartOutcome::OriginalSourcePending)
                }
                PeeringRestartObservation::Successor(selected) => match mode {
                    PeeringWorkerMode::RetirementAndPrimaryRestart => Ok(self
                        .confirm_peering_successor_handoff(selected, &running)?
                        .into_observation()),
                    #[cfg(test)]
                    PeeringWorkerMode::AppliedCohortOnly => {
                        let phase = selected.selection.phase();
                        if phase != crate::node_runtime::PeeringSuccessorPhase::Applied {
                            return Ok(PeeringRestartOutcome::CohortNotApplied {
                                term: selected.term,
                                phase,
                            });
                        }
                        Ok(self
                            .test_confirm_peering_applied_cohort(selected, &running)?
                            .into_observation())
                    }
                },
            }
        })
    }

    #[cfg(test)]
    pub(crate) fn test_observe_peering_restart_authority_pass(
        &self,
        cursor: &mut PeeringRestartAuthorityCursor,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> RestartObservations {
        self.visit_peering_restart_candidates(cursor, deadline, &running, |pg, report, cutoff| {
            self.observe_peering_abandonment_restart(pg, report, cutoff, &running)
        })
    }

    fn visit_peering_restart_candidates<T>(
        &self,
        cursor: &mut PeeringRestartAuthorityCursor,
        deadline: Instant,
        running: impl Fn() -> bool,
        observe: impl FnMut(PgId, PendingMetadataCommandRecovery, Instant) -> T,
    ) -> Result<Vec<(PgId, T)>, ControlPlaneError> {
        let deadline = deadline.min(Instant::now() + PASS_BUDGET);
        let candidates = self.select_peering_restart_candidates(cursor.0, deadline, &running)?;
        Ok(cursor.visit(candidates, deadline, running, observe))
    }

    fn select_peering_restart_candidates(
        &self,
        after: Option<PgId>,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> Result<RestartCandidates, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        if self.peering_receipt_reader.is_none() || !running() || Instant::now() >= deadline {
            return Ok(Vec::new());
        }
        self.block_on(self.authority.select_peering_restart_candidates(
            after,
            RESTART_SCAN_LIMIT,
            deadline,
        ))
    }

    fn report_peering_restart_attempts(attempts: &RestartPass) {
        match attempts {
            Ok(attempts) => {
                for (pg, result) in attempts {
                    let phase = match result.as_ref() {
                        Ok(PeeringRestartOutcome::NoPendingEvidence) => "no_pending_evidence",
                        Ok(PeeringRestartOutcome::OriginalSourcePending) => "source_pending",
                        #[cfg(test)]
                        Ok(PeeringRestartOutcome::CohortNotApplied { .. }) => "cohort_not_applied",
                        #[cfg(test)]
                        Ok(PeeringRestartOutcome::AppliedCohortConfirmed { .. }) => {
                            "applied_cohort_confirmed"
                        }
                        Ok(PeeringRestartOutcome::SuccessorConfirmed { term, phase }) => {
                            let _ = observability::event(
                                "storage",
                                "peering_restart_observation",
                                Some(format_args!(
                                    "pg={} observation=successor_confirmed term={term} phase={phase:?}",
                                    pg.get()
                                )),
                            );
                            continue;
                        }
                        Err(_) => "rejected",
                    };
                    let _ = observability::event(
                        "storage",
                        "peering_restart_observation",
                        Some(format_args!("pg={} observation={phase}", pg.get())),
                    );
                }
            }
            Err(ControlPlaneError::AuthorityNotServing) => {}
            Err(error) if error.is_control_plane_leader_routing_rejection() => {}
            Err(_) => {
                let _ = observability::event("storage", "peering_restart_listing_failed", None);
            }
        }
    }

    pub(crate) fn run_peering_retirement_authority_pass(
        &self,
        cursor: &mut PeeringRetirementAuthorityCursor,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> Result<Vec<RetirementAttempt>, ControlPlaneError> {
        self.ensure_not_durably_poisoned()?;
        let deadline = deadline.min(Instant::now() + PASS_BUDGET);
        if !running() || Instant::now() >= deadline {
            return Ok(Vec::new());
        }
        let work = self.block_on(
            self.authority
                .select_peering_retirement_work(cursor.0, MAX_VISITS, deadline),
        )?;
        let mut attempts = Vec::new();
        for work in work {
            let now = Instant::now();
            if !running() || now >= deadline {
                break;
            }
            let cutoff = deadline.min(now + ATTEMPT_BUDGET);
            let pg = work.pg();
            cursor.0 = Some(pg);
            let result = self.advance_peering_retirement(work, cutoff, &running);
            attempts.push((pg, result));
        }
        Ok(attempts)
    }

    fn advance_peering_retirement(
        &self,
        work: PeeringRetirementAuthorityWork,
        deadline: Instant,
        running: impl Fn() -> bool,
    ) -> Result<(), ControlPlaneError> {
        match work {
            PeeringRetirementAuthorityWork::Prune(query) => {
                let evidence = self.observe_peering_receipt_removal(query, deadline)?;
                if running() {
                    self.submit_peering_receipt_prune(evidence)?;
                }
            }
            PeeringRetirementAuthorityWork::Complete(query, prune) => {
                let evidence = self.observe_peering_marker_deletion(query, deadline)?;
                if evidence.subject() != (query, prune) {
                    return Err(ControlPlaneError::rpc_remote(
                        "Peering retirement selection no longer matches the deletion authorization",
                    ));
                }
                if running() {
                    self.submit_peering_marker_completion(evidence)?;
                }
            }
        }
        Ok(())
    }
}

#[test]
fn peering_restart_cursor_advances_past_failed_attempts_not_unvisited_candidates() {
    use crate::control_plane::PendingMetadataCommandObservation;
    let report = PendingMetadataCommandRecovery::new(
        NodeId::new(1),
        PendingMetadataCommandObservation::new(
            ClusterEpoch::new(1).unwrap(),
            std::num::NonZeroU64::MIN,
            42,
            [1; 32],
        ),
    );
    let candidates = || {
        [(PgId::new(0), None)]
            .into_iter()
            .chain((1..=6).map(|pg| (PgId::new(pg), Some(report))))
    };
    let mut cursor = PeeringRestartAuthorityCursor::default();
    let deadline = Instant::now() + Duration::from_secs(1);
    let attempt = |pg: PgId, seen, cutoff| {
        assert_eq!(seen, report);
        assert_eq!(cutoff, deadline);
        if pg.get() == 1 {
            Err("failed inspection")
        } else {
            Ok(())
        }
    };
    let attempted = cursor.visit(candidates(), deadline, || true, attempt);
    assert_eq!(
        attempted,
        [
            (PgId::new(1), Err("failed inspection")),
            (PgId::new(2), Ok(())),
            (PgId::new(3), Ok(())),
            (PgId::new(4), Ok(())),
        ]
    );
    assert_eq!(cursor.0, Some(PgId::new(4)));
    assert!(cursor
        .visit(candidates(), deadline, || false, attempt)
        .is_empty());
    assert!(cursor
        .visit(candidates(), Instant::now(), || true, attempt)
        .is_empty());
    assert_eq!(cursor.0, Some(PgId::new(4)));

    // Two PGs already have owners. Skipping them must still advance the
    // cursor and leave all four inspection attempts available to other PGs.
    let filtered = cursor.visit_filtered(
        candidates(),
        deadline,
        || true,
        |pg, seen, cutoff| (pg.get() > 2).then(|| attempt(pg, seen, cutoff)),
    );
    assert_eq!(
        filtered,
        [
            (PgId::new(3), Ok(())),
            (PgId::new(4), Ok(())),
            (PgId::new(5), Ok(())),
            (PgId::new(6), Ok(())),
        ]
    );
    assert_eq!(cursor.0, Some(PgId::new(6)));
}
