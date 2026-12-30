// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageClusterRuntimeMapRefreshLoopSuccess {
    pub cluster_epoch: ClusterEpoch,
    pub route_map_validity: RouteMapValidity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageClusterRuntimeMapRefreshLoopFailure {
    pub attempt: u64,
    pub kind: &'static str,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageClusterRuntimeMapRefreshLoopStatus {
    pub attempts: u64,
    pub successes: u64,
    pub failures: u64,
    pub fallback_recovery_attempts: u64,
    pub fallback_recovery_failures: u64,
    pub last_success: Option<StorageClusterRuntimeMapRefreshLoopSuccess>,
    pub last_failure: Option<StorageClusterRuntimeMapRefreshLoopFailure>,
    pub last_error: Option<String>,
}

pub struct StorageClusterRuntimeMapRefreshLoop {
    stop: Arc<(Mutex<bool>, Condvar)>,
    status: Arc<Mutex<StorageClusterRuntimeMapRefreshLoopStatus>>,
    handles: Vec<JoinHandle<()>>,
}

#[derive(Clone)]
pub struct StorageClusterRuntimeMapRefreshLoopStatusHandle {
    status: Arc<Mutex<StorageClusterRuntimeMapRefreshLoopStatus>>,
}

impl StorageClusterRuntimeMapRefreshLoopStatusHandle {
    #[must_use]
    pub fn status(&self) -> StorageClusterRuntimeMapRefreshLoopStatus {
        self.status
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl StorageClusterRuntimeMapRefreshLoop {
    #[must_use]
    pub fn status_handle(&self) -> StorageClusterRuntimeMapRefreshLoopStatusHandle {
        StorageClusterRuntimeMapRefreshLoopStatusHandle {
            status: Arc::clone(&self.status),
        }
    }

    pub fn status(&self) -> StorageClusterRuntimeMapRefreshLoopStatus {
        self.status_handle().status()
    }

    pub fn stop(&mut self) {
        stop_runtime_map_workers(&self.stop);
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for StorageClusterRuntimeMapRefreshLoop {
    fn drop(&mut self) {
        self.stop();
    }
}

const PENDING_METADATA_COMMAND_FALLBACK_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const PENDING_METADATA_COMMAND_RECOVERY_MAX_IN_FLIGHT: usize = 4;
const PENDING_METADATA_COMMAND_RECOVERY_RETRY_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
struct PendingMetadataCommandRecoveryRetrySchedule {
    attempted: BTreeMap<
        PgId,
        (
            PendingMetadataCommandObservation,
            Instant,
        ),
    >,
}

impl PendingMetadataCommandRecoveryRetrySchedule {
    fn ready(
        &mut self,
        listing: crate::control_plane::PendingMetadataCommandRecoveryListing,
        now: Instant,
    ) -> crate::control_plane::PendingMetadataCommandRecoveryListing {
        let (mut tasks, failures) = listing.into_parts();
        tasks.sort_by_key(|task| task.pg_id());
        let listed = tasks.iter().map(|task| task.pg_id()).collect::<BTreeSet<_>>();
        self.attempted.retain(|pg_id, _| listed.contains(pg_id));
        let ready = tasks
            .into_iter()
            .filter(|task| {
                !self.attempted.get(&task.pg_id()).is_some_and(
                    |(previous, not_before)| {
                        *previous == task.recovery().pending() && now < *not_before
                    },
                )
            })
            .collect();
        crate::control_plane::PendingMetadataCommandRecoveryListing::new(ready, failures)
    }

    fn record_completed(
        &mut self,
        pg_id: PgId,
        pending: PendingMetadataCommandObservation,
        now: Instant,
    ) {
        self.attempted.insert(
            pg_id,
            (pending, now + PENDING_METADATA_COMMAND_RECOVERY_RETRY_INTERVAL),
        );
    }
}

fn with_bounded_pending_recovery_workers<T, O, E, R>(
    task: impl Fn(T) -> Result<O, E> + Sync,
    on_worker_panic: impl Fn() + Sync,
    run: impl FnOnce(
        &std::sync::mpsc::Sender<T>,
        &std::sync::mpsc::Receiver<(T, Instant, Result<O, E>)>,
    ) -> R,
) -> R
where
    T: Copy + Send,
    O: Send,
    E: Send,
{
    let (task_sender, task_receiver) = std::sync::mpsc::channel::<T>();
    let task_receiver = Mutex::new(task_receiver);
    let (completion_sender, completion_receiver) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for _ in 0..PENDING_METADATA_COMMAND_RECOVERY_MAX_IN_FLIGHT {
            let task = &task;
            let on_worker_panic = &on_worker_panic;
            let task_receiver = &task_receiver;
            let completion_sender = completion_sender.clone();
            scope.spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| loop {
                    let received = task_receiver
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .recv();
                    let Ok(item) = received else {
                        break;
                    };
                    let result = task(item);
                    if completion_sender
                        .send((item, Instant::now(), result))
                        .is_err()
                    {
                        break;
                    }
                }));
                if result.is_err() {
                    on_worker_panic();
                }
            });
        }
        drop(completion_sender);
        let result = run(&task_sender, &completion_receiver);
        drop(task_sender);
        result
    })
}

#[derive(Clone, Copy)]
enum PendingMetadataCommandRecoveryWork {
    Target(crate::control_plane::PendingMetadataCommandRecoveryTask),
    Fallback(u64),
    ObserveHandoff(local::MetadataCommandRecoveryKey),
}

struct PendingMetadataCommandRecoveryOutcome {
    recovered: usize,
    skipped_claimed_pgs: usize,
}

impl PendingMetadataCommandRecoveryOutcome {
    fn complete(&self) -> bool {
        self.skipped_claimed_pgs == 0
    }
}

fn pending_metadata_command_recovery_attempt_complete<E>(
    result: &Result<PendingMetadataCommandRecoveryOutcome, E>,
) -> bool {
    result
        .as_ref()
        .is_ok_and(PendingMetadataCommandRecoveryOutcome::complete)
}

#[derive(Clone, Default)]
struct PendingMetadataCommandRecoveryPgClaims(Arc<Mutex<BTreeSet<PgId>>>);

impl PendingMetadataCommandRecoveryPgClaims {
    fn claim(&self, pg_id: PgId) -> Option<PendingMetadataCommandRecoveryPgClaim> {
        let mut claimed = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        claimed.insert(pg_id).then(|| PendingMetadataCommandRecoveryPgClaim {
            claims: self.clone(),
            pg_id,
        })
    }
}

struct PendingMetadataCommandRecoveryPgClaim {
    claims: PendingMetadataCommandRecoveryPgClaims,
    pg_id: PgId,
}

impl Drop for PendingMetadataCommandRecoveryPgClaim {
    fn drop(&mut self) {
        let mut claimed = self
            .claims
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        claimed.remove(&self.pg_id);
    }
}

#[derive(Default)]
struct PendingMetadataCommandRecoveryDispatch {
    active: BTreeMap<
        PgId,
        (
            PendingMetadataCommandObservation,
            PendingMetadataCommandRecoveryPgClaim,
        ),
    >,
    claims: PendingMetadataCommandRecoveryPgClaims,
    last_target_pg: Option<PgId>,
    fallback_active: bool,
    observing_handoff: bool,
    handoffs: Vec<local::MetadataCommandRecoveryKey>,
    next_handoff_scan: Option<Instant>,
    targeted_retry: PendingMetadataCommandRecoveryRetrySchedule,
    fallback_retry: PendingMetadataCommandFallbackSchedule,
}

impl PendingMetadataCommandRecoveryDispatch {
    fn has_capacity(&self) -> bool {
        self.active.len() + usize::from(self.fallback_active) + usize::from(self.observing_handoff)
            < PENDING_METADATA_COMMAND_RECOVERY_MAX_IN_FLIGHT
    }

    fn submit_targets(
        &mut self,
        listing: crate::control_plane::PendingMetadataCommandRecoveryListing,
        now: Instant,
        sender: &std::sync::mpsc::Sender<PendingMetadataCommandRecoveryWork>,
    ) -> Vec<crate::control_plane::PendingMetadataCommandRecoveryDiscoveryFailure> {
        let listing = self.targeted_retry.ready(listing, now);
        let (tasks, failures) = listing.into_parts();
        let start = self.last_target_pg.map_or(0, |last| {
            tasks.partition_point(|task| task.pg_id() <= last)
        });
        for task in tasks[start..].iter().chain(&tasks[..start]).copied() {
            if !self.has_capacity() {
                break;
            }
            if self.active.contains_key(&task.pg_id()) {
                continue;
            }
            let Some(claim) = self.claims.claim(task.pg_id()) else {
                continue;
            };
            sender
                .send(PendingMetadataCommandRecoveryWork::Target(task))
                .expect("pending-command recovery workers must remain alive");
            self.active
                .insert(task.pg_id(), (task.recovery().pending(), claim));
            self.last_target_pg = Some(task.pg_id());
        }
        failures
    }

    // A peer can clear a slot before control-plane discovery. Use at most
    // one spare worker for read-only observations, after authorized tasks.
    fn submit_handoff_observation(
        &mut self,
        cluster: &StorageCluster,
        now: Instant,
        sender: &std::sync::mpsc::Sender<PendingMetadataCommandRecoveryWork>,
    ) {
        if self.observing_handoff || !self.has_capacity() {
            return;
        }
        if self.handoffs.is_empty() {
            if self.next_handoff_scan.is_some_and(|deadline| now < deadline) {
                return;
            }
            self.handoffs = cluster.local_map.runtime_state().pending_handoff_keys();
            self.next_handoff_scan = Some(now + PENDING_METADATA_COMMAND_RECOVERY_RETRY_INTERVAL);
        }
        if let Some(key) = self.handoffs.pop() {
            sender.send(PendingMetadataCommandRecoveryWork::ObserveHandoff(key))
                .expect("pending-command recovery workers must remain alive");
            self.observing_handoff = true;
        }
    }

    fn submit_fallback(
        &mut self,
        generation: u64,
        now: Instant,
        sender: &std::sync::mpsc::Sender<PendingMetadataCommandRecoveryWork>,
    ) {
        if !self.fallback_active
            && self.has_capacity()
            && self.fallback_retry.should_attempt(generation, now)
        {
            sender
                .send(PendingMetadataCommandRecoveryWork::Fallback(generation))
                .expect("pending-command recovery workers must remain alive");
            self.fallback_active = true;
        }
    }

    fn complete(
        &mut self,
        work: PendingMetadataCommandRecoveryWork,
        now: Instant,
        succeeded: bool,
    ) -> bool {
        match work {
            PendingMetadataCommandRecoveryWork::Target(task) => {
                self.active.remove(&task.pg_id());
                self.targeted_retry.record_completed(
                    task.pg_id(),
                    task.recovery().pending(),
                    now,
                );
                false
            }
            PendingMetadataCommandRecoveryWork::ObserveHandoff(_) => {
                self.observing_handoff = false;
                false
            }
            PendingMetadataCommandRecoveryWork::Fallback(generation) => {
                self.fallback_active = false;
                self.fallback_retry.record_attempt(generation, now, succeeded);
                true
            }
        }
    }

    fn has_active_work(&self) -> bool {
        !self.active.is_empty() || self.fallback_active || self.observing_handoff
    }
}

fn emit_pending_metadata_command_recovery_error(
    error: &PendingMetadataCommandRefreshRecoveryError,
) {
    let detail = error.diagnostic_detail();
    let _ = observability::emit_flight_event(
        "storage",
        "pending_metadata_command_recovery_error",
        detail.clone(),
    );
    let _ = observability::event(
        "storage",
        "pending_metadata_command_recovery_error",
        Some(format_args!("{detail}")),
    );
}

#[derive(Default)]
struct PendingMetadataCommandFallbackSchedule {
    attempted_request_generation: u64,
    retry_not_before: Option<Instant>,
}

impl PendingMetadataCommandFallbackSchedule {
    fn should_attempt(&self, request_generation: u64, now: Instant) -> bool {
        request_generation > self.attempted_request_generation
            || self
                .retry_not_before
                .is_some_and(|deadline| now >= deadline)
    }

    fn record_attempt(&mut self, request_generation: u64, now: Instant, succeeded: bool) {
        self.attempted_request_generation = request_generation;
        self.retry_not_before = (!succeeded)
            .then_some(now + PENDING_METADATA_COMMAND_FALLBACK_RETRY_INTERVAL);
    }
}

#[cfg(test)]
mod fallback_schedule_tests {
    use super::*;

    #[test]
    fn failed_fallback_retries_only_after_cooldown_and_new_outages_run_immediately() {
        let started = Instant::now();
        let mut schedule = PendingMetadataCommandFallbackSchedule::default();

        assert!(schedule.should_attempt(1, started));
        schedule.record_attempt(1, started, false);
        assert!(!schedule.should_attempt(
            1,
            started + PENDING_METADATA_COMMAND_FALLBACK_RETRY_INTERVAL - Duration::from_millis(1)
        ));
        assert!(schedule.should_attempt(
            1,
            started + PENDING_METADATA_COMMAND_FALLBACK_RETRY_INTERVAL
        ));

        let retry = started + PENDING_METADATA_COMMAND_FALLBACK_RETRY_INTERVAL;
        schedule.record_attempt(1, retry, true);
        assert!(!schedule.should_attempt(1, retry + Duration::from_secs(30)));
        assert!(
            schedule.should_attempt(2, retry),
            "a new outage must not inherit the previous outage's cooldown"
        );
    }
}

fn stop_runtime_map_workers(stop: &Arc<(Mutex<bool>, Condvar)>) {
    let (lock, cvar) = &**stop;
    let mut stopped = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *stopped = true;
    cvar.notify_all();
}

fn wait_for_runtime_map_worker(
    stop: &Arc<(Mutex<bool>, Condvar)>,
    interval: Duration,
) -> bool {
    let (lock, cvar) = &**stop;
    let stopped = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if *stopped {
        return true;
    }
    let (stopped, _) = cvar
        .wait_timeout(stopped, interval)
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *stopped
}

impl StorageClusterRouteHandle {
    pub(crate) fn from_authorized_cluster(initial: Arc<StorageCluster>) -> Self {
        Self {
            same_epoch_generations: Arc::new(Mutex::new(vec![Arc::downgrade(&initial)])),
            allocation_lifetime_replacement_pending: Arc::new(AtomicBool::new(false)),
            cluster: Arc::new(RwLock::new(initial)),
            route_admission: StorageClusterRouteAdmissionGate::default(),
        }
    }

    /// Construct request-admission capability for a static storage cluster.
    ///
    /// Dynamically published clusters must instead retain a
    /// [`StorageClusterRuntimeMapHandle`] and derive this capability through
    /// [`StorageClusterRuntimeMapHandle::route_handle`].
    pub fn from_static_cluster(initial: Arc<StorageCluster>) -> Result<Self, ClusterBuildError> {
        initial.route_authority.require_static()?;
        Ok(Self::from_authorized_cluster(initial))
    }

    pub fn current(&self) -> Arc<StorageCluster> {
        self.cluster
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Sample the current registry without waiting for route publication or
    /// recovery. Hold the route read guard only across the registry try-lock.
    #[must_use]
    pub fn try_metadata_command_recovery_flight_count(&self) -> Option<usize> {
        let current = self.cluster.try_read().ok()?;
        current.local_map.runtime_state().try_metadata_command_recovery_flight_count()
    }

    /// Revalidate an admission against this exact frontend publication domain
    /// and its currently installed runtime-map generation.
    pub fn require_admission_valid_now(
        &self,
        admission: &StorageClusterRouteAdmission,
    ) -> Result<(), crate::StoreFailure> {
        self.require_admission_valid_now_raw(admission)
            .map_err(Into::into)
    }

    fn require_admission_valid_now_raw(
        &self,
        admission: &StorageClusterRouteAdmission,
    ) -> Result<(), StoreError> {
        let cluster = self.current();
        if !Arc::ptr_eq(&self.route_admission.inner, &admission._permit.gate.inner) {
            return Err(StoreError::RouteAdmissionClusterMismatch {
                admitted_epoch: admission.cluster.cluster_epoch(),
                operation_epoch: cluster.cluster_epoch(),
            });
        }
        admission.require_valid_now_for_raw(&cluster)
    }

    /// Return whether both handles participate in the same frontend
    /// route-publication admission domain.
    ///
    /// A frontend pool must share this domain so one request admission
    /// prevents every worker from switching to a replacement runtime map.
    pub fn shares_route_admission_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.route_admission.inner, &other.route_admission.inner)
    }

    pub(crate) fn route_admission_domain(&self) -> StorageClusterRouteAdmissionDomain {
        StorageClusterRouteAdmissionDomain {
            gate: Arc::downgrade(&self.route_admission.inner),
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn test_wait_until_route_request_is_admitted(&self) {
        self.route_admission.wait_until_request_is_admitted();
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn test_wait_until_route_publication_is_pending(&self) {
        self.route_admission.wait_until_publication_is_pending();
    }

    pub fn admit_current_route(&self) -> Result<StorageClusterRouteAdmission, crate::StoreFailure> {
        self.admit_current_route_raw().map_err(Into::into)
    }

    fn admit_current_route_raw(&self) -> Result<StorageClusterRouteAdmission, StoreError> {
        let permit = self.route_admission.acquire();
        let cluster = self.current();
        let admitted_lease = cluster.local_map.route_map_lease_snapshot();
        let admission = StorageClusterRouteAdmission {
            admitted_lease,
            cluster,
            _permit: permit,
        };
        admission.require_valid_now_raw()?;
        Ok(admission)
    }

    #[cfg(test)]
    fn admit_current_route_with_lease_capture_hook<F>(
        &self,
        after_lease_read_lock: F,
    ) -> Result<StorageClusterRouteAdmission, StoreError>
    where
        F: FnOnce(),
    {
        let permit = self.route_admission.acquire();
        let cluster = self.current();
        let admitted_lease = cluster
            .local_map
            .route_map_lease_snapshot_with_hook(after_lease_read_lock);
        let admission = StorageClusterRouteAdmission {
            admitted_lease,
            cluster,
            _permit: permit,
        };
        admission.require_valid_now_raw()?;
        Ok(admission)
    }

    pub(crate) fn install(
        &self,
        candidate: Arc<StorageCluster>,
    ) -> Result<(), StorageClusterRuntimeMapRefreshError> {
        self.install_with_after_drain(candidate, || {})
    }

    fn install_with_after_drain(
        &self,
        candidate: Arc<StorageCluster>,
        after_drain: impl FnOnce(),
    ) -> Result<(), StorageClusterRuntimeMapRefreshError> {
        self.install_if_current_with_after_drain(None, candidate, after_drain)
            .map(|installed| {
                debug_assert!(installed, "unconditional route publication must install");
            })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn test_install_if_current(
        &self,
        expected_current: &Arc<StorageCluster>,
        candidate: Arc<StorageCluster>,
    ) -> Result<bool, StorageClusterRuntimeMapRefreshError> {
        self.install_if_current_with_after_drain(Some(expected_current), candidate, || {})
    }

    fn install_if_current_with_after_drain(
        &self,
        expected_current: Option<&Arc<StorageCluster>>,
        candidate: Arc<StorageCluster>,
        after_drain: impl FnOnce(),
    ) -> Result<bool, StorageClusterRuntimeMapRefreshError> {
        candidate.route_authority.dynamic_proof()?;
        let publication = self.route_admission.begin_publication();
        after_drain();
        self.install_if_current_during_publication(
            &publication,
            expected_current,
            candidate,
        )
    }

    fn install_if_current_during_publication(
        &self,
        publication: &StorageClusterRoutePublicationGuard,
        expected_current: Option<&Arc<StorageCluster>>,
        candidate: Arc<StorageCluster>,
    ) -> Result<bool, StorageClusterRuntimeMapRefreshError> {
        self.install_during_publication_with_lifetime_hook(
            publication,
            expected_current,
            candidate,
            || {},
        )
    }

    fn install_during_publication_with_lifetime_hook(
        &self,
        publication: &StorageClusterRoutePublicationGuard,
        expected_current: Option<&Arc<StorageCluster>>,
        candidate: Arc<StorageCluster>,
        after_lifetime_replacement: impl FnOnce(),
    ) -> Result<bool, StorageClusterRuntimeMapRefreshError> {
        debug_assert!(Arc::ptr_eq(
            &self.route_admission.inner,
            &publication.gate.inner
        ));
        let candidate_authority = candidate.route_authority.dynamic_proof()?;
        let mut current = self
            .cluster
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        current.route_authority.dynamic_proof()?;
        if expected_current.is_some_and(|expected| !Arc::ptr_eq(expected, &current)) {
            return Ok(false);
        }
        if candidate.cluster_epoch() < current.cluster_epoch() {
            return Err(StorageClusterRuntimeMapRefreshError::EpochDowngrade {
                current: current.cluster_epoch(),
                candidate: candidate.cluster_epoch(),
            });
        }
        let mut generations = self
            .same_epoch_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(error) = candidate.require_route_map_valid_now() {
            let (valid_until_ms, now_ms) = match error {
                StoreError::RouteMapExpired {
                    valid_until_ms,
                    now_ms,
                    ..
                } => (valid_until_ms, now_ms),
                _ => (
                    candidate.route_map_valid_until_ms().unwrap_or(0),
                    crate::clock::current_time_millis(),
                ),
            };
            return Err(
                StorageClusterRuntimeMapRefreshError::ExpiredRouteMapValidity {
                    candidate: candidate.cluster_epoch(),
                    valid_until_ms,
                    now_ms,
                },
            );
        }
        let previous = Arc::clone(&current);
        let retry_failed_replacement = self
            .allocation_lifetime_replacement_pending
            .swap(true, Ordering::SeqCst);
        let result = previous.local_map.with_replaced_allocation_lifetimes(
            &candidate.local_map,
            retry_failed_replacement,
            || {
                after_lifetime_replacement();
                // PG lock acquisition may have waited beyond the captured candidate
                // lease. Never publish it based solely on the pre-lock validity check.
                candidate.require_route_map_valid_now()?;
                if candidate.cluster_epoch() == current.cluster_epoch() {
                    let candidate_digest = candidate_authority.content_digest;
                    let candidate_authority_incarnation =
                        candidate_authority.freshness_proof.authority_incarnation();
                    // Same-epoch authoritative refreshes update matching pinned
                    // dynamic generations only.
                    generations.retain(|generation| {
                        let Some(generation) = generation.upgrade() else {
                            return false;
                        };
                        if generation.cluster_epoch() == candidate.cluster_epoch() {
                            if !matches!(
                                generation.route_authority,
                                StorageClusterRouteAuthority::Dynamic(proof)
                                    if proof.content_digest == candidate_digest
                                        && proof.freshness_proof.authority_incarnation()
                                            == candidate_authority_incarnation
                            ) {
                                return true;
                            }
                            generation
                                .local_map
                                .replace_route_map_lease_from(&candidate.local_map);
                            true
                        } else {
                            false
                        }
                    });
                    generations.push(Arc::downgrade(&candidate));
                } else {
                    generations.clear();
                    generations.push(Arc::downgrade(&candidate));
                }
                *current = Arc::clone(&candidate);
                Ok(())
            },
        );
        if let Err(error) = result {
            return Err(match error {
                StoreError::RouteMapExpired {
                    valid_until_ms,
                    now_ms,
                    ..
                } => {
                    StorageClusterRuntimeMapRefreshError::ExpiredRouteMapValidity {
                        candidate: candidate.cluster_epoch(),
                        valid_until_ms,
                        now_ms,
                    }
                }
                error => StorageClusterRuntimeMapRefreshError::AllocationLifetimeReplacement {
                    failure: error.into(),
                },
            });
        }
        self.allocation_lifetime_replacement_pending
            .store(false, Ordering::SeqCst);
        Ok(true)
    }

    fn renew_from_runtime_map_status(
        &self,
        status: ControlPlaneRuntimeMapStatus,
        local_wall_ms: u64,
        local_monotonic_ms: u64,
    ) -> Result<Option<Arc<StorageCluster>>, StorageClusterRuntimeMapRefreshError> {
        let current = self
            .cluster
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current_authority = current.route_authority.dynamic_proof()?;
        // A failed replacement may have retired the current map's issuers.
        // Fetch/install a full map under the publication barrier to recover;
        // merely extending its lease must not leave those issuers retired.
        if self
            .allocation_lifetime_replacement_pending
            .load(Ordering::SeqCst)
        {
            return Ok(None);
        }
        let Some(renewal) = status.lease_renewal() else {
            return Ok(None);
        };
        if status.cluster_epoch() != current.cluster_epoch()
            || current_authority.content_digest != renewal.content_digest()
            || current_authority.freshness_proof.authority_incarnation()
                != renewal.freshness_proof().authority_incarnation()
        {
            return Ok(None);
        }
        let Some(_) = renewal.validity().valid_until_ms() else {
            return Err(
                StorageClusterRuntimeMapRefreshError::UnboundedRouteMapValidity {
                    candidate: status.cluster_epoch(),
                },
            );
        };
        let bound_lease = renewal
            .bind_process_local_lease_at(local_wall_ms, local_monotonic_ms)
            .map_err(|error| ClusterBuildError::RouteMapLeaseBinding {
                message: error.to_string(),
            })?;
        let validity = renewal.validity();
        let digest = renewal.content_digest();
        let authority_incarnation = renewal.freshness_proof().authority_incarnation();
        let mut generations = self
            .same_epoch_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        generations.retain(|generation| {
            let Some(generation) = generation.upgrade() else {
                return false;
            };
            if generation.cluster_epoch() != status.cluster_epoch()
                || !matches!(
                    generation.route_authority,
                    StorageClusterRouteAuthority::Dynamic(proof)
                        if proof.content_digest == digest
                            && proof.freshness_proof.authority_incarnation()
                                == authority_incarnation
                )
            {
                return true;
            }
            generation.replace_route_map_lease(validity, bound_lease);
            true
        });
        Ok(Some(Arc::clone(&current)))
    }

    fn expire_same_epoch_generations(&self, now_ms: u64) {
        let current_epoch = self.current().cluster_epoch();
        let expiry = RouteMapValidity::until_ms_saturating(now_ms);
        let local_monotonic_ms = crate::clock::monotonic_time_millis();
        let mut generations = self
            .same_epoch_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        generations.retain(|generation| {
            let Some(generation) = generation.upgrade() else {
                return false;
            };
            if generation.cluster_epoch() == current_epoch {
                generation
                    .local_map
                    .expire_route_map_lease_at(expiry, local_monotonic_ms);
                true
            } else {
                false
            }
        });
    }

    pub(crate) fn refresh_from_control_plane_runtime_map(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError> {
        let started = Instant::now();
        let mut first_sample = true;
        self.refresh_from_control_plane_runtime_map_with_authority_clock(control_plane, || {
            if std::mem::take(&mut first_sample) {
                return authority_now_ms;
            }
            let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            authority_now_ms.saturating_add(elapsed_ms)
        })
    }

    pub(crate) fn refresh_from_control_plane_runtime_map_with_authority_clock<F>(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        mut authority_now_ms: F,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError>
    where
        F: FnMut() -> u64,
    {
        let status = control_plane.runtime_map_status(authority_now_ms())?;
        let local_wall_ms = crate::clock::current_time_millis();
        let local_monotonic_ms = crate::clock::monotonic_time_millis();
        if let Some(current) =
            self.renew_from_runtime_map_status(status, local_wall_ms, local_monotonic_ms)?
        {
            return Ok(current);
        }
        let publication = self.route_admission.begin_publication();
        let candidate = self
            .current()
            .refresh_from_control_plane_runtime_map(control_plane, authority_now_ms())?;
        self.install_if_current_during_publication(&publication, None, Arc::clone(&candidate))?;
        Ok(candidate)
    }

    pub(crate) fn refresh_from_control_plane_runtime_map_with_unix_storage_node_clients(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError> {
        let started = Instant::now();
        let mut first_sample = true;
        self.refresh_from_control_plane_runtime_map_with_unix_storage_node_clients_and_authority_clock(
            control_plane,
            admission_settings,
            || {
                if std::mem::take(&mut first_sample) {
                    return authority_now_ms;
                }
                let elapsed_ms =
                    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                authority_now_ms.saturating_add(elapsed_ms)
            },
        )
    }

    pub(crate) fn refresh_from_control_plane_runtime_map_with_unix_storage_node_clients_and_authority_clock<
        F,
    >(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
        mut authority_now_ms: F,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError>
    where
        F: FnMut() -> u64,
    {
        let status = control_plane.runtime_map_status(authority_now_ms())?;
        let local_wall_ms = crate::clock::current_time_millis();
        let local_monotonic_ms = crate::clock::monotonic_time_millis();
        if let Some(current) =
            self.renew_from_runtime_map_status(status, local_wall_ms, local_monotonic_ms)?
        {
            return Ok(current);
        }
        let publication = self.route_admission.begin_publication();
        let candidate = self
            .current()
            .refresh_from_control_plane_runtime_map_with_unix_storage_node_clients(
                control_plane,
                authority_now_ms(),
                admission_settings,
            )?;
        self.install_if_current_during_publication(&publication, None, Arc::clone(&candidate))?;
        Ok(candidate)
    }

    pub(crate) fn spawn_control_plane_refresh_loop<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.spawn_control_plane_refresh_loop_inner(
            control_plane,
            refresh_interval,
            authority_now_ms,
            None,
            true,
        )
    }

    pub(crate) fn spawn_control_plane_refresh_loop_with_unix_storage_node_clients<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.spawn_control_plane_refresh_loop_inner(
            control_plane,
            refresh_interval,
            authority_now_ms,
            Some(admission_settings),
            true,
        )
    }

    pub(crate) fn spawn_control_plane_refresh_only_loop_with_unix_storage_node_clients<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.spawn_control_plane_refresh_loop_inner(
            control_plane,
            refresh_interval,
            authority_now_ms,
            Some(admission_settings),
            false,
        )
    }

    fn spawn_control_plane_refresh_loop_inner<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
        admission_settings: Option<LocalUnixStorageNodeClientAdmissionSettings>,
        recover_pending_commands: bool,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        if refresh_interval.is_zero() {
            return Err(StorageClusterRuntimeMapRefreshError::RefreshLoopZeroInterval);
        }

        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let status = Arc::new(Mutex::new(
            StorageClusterRuntimeMapRefreshLoopStatus::default(),
        ));
        let control_plane = Arc::new(control_plane);
        let authority_now_ms = Arc::new(authority_now_ms);
        let recovery_request_generation = Arc::new(AtomicU64::new(0));
        let refresh_outage_active = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let worker_status = Arc::clone(&status);
        let worker_control_plane = Arc::clone(&control_plane);
        let worker_authority_now_ms = Arc::clone(&authority_now_ms);
        let worker_recovery_request_generation = Arc::clone(&recovery_request_generation);
        let worker_refresh_outage_active = Arc::clone(&refresh_outage_active);
        let refresh_route_handle = self.clone();
        // Lease renewal must never share a worker with metadata recovery. A
        // recovery RPC may consume its full retry budget, which can be longer
        // than the usable route-map lease after the clock-skew reserve.
        let refresh_handle = thread::Builder::new()
            .name("argmin-storage-cluster-control-plane-refresh".to_string())
            .spawn(move || loop {
                let refresh_now_ms = worker_authority_now_ms();
                let result = match admission_settings {
                    Some(admission_settings) => refresh_route_handle
                        .refresh_from_control_plane_runtime_map_with_unix_storage_node_clients(
                            worker_control_plane.as_ref(),
                            refresh_now_ms,
                            admission_settings,
                        ),
                    None => refresh_route_handle.refresh_from_control_plane_runtime_map(
                        worker_control_plane.as_ref(),
                        refresh_now_ms,
                    ),
                };
                if let Err(error) = &result {
                    if recover_pending_commands
                        && !worker_refresh_outage_active.swap(true, Ordering::AcqRel)
                    {
                        let _ = worker_recovery_request_generation.try_update(
                            Ordering::AcqRel,
                            Ordering::Acquire,
                            |generation| generation.checked_add(1),
                        );
                    }
                    if runtime_map_refresh_error_requires_current_map_invalidation(error) {
                        refresh_route_handle.expire_same_epoch_generations(refresh_now_ms);
                    }
                    let _ = observability::emit_flight_event(
                        "storage",
                        "runtime_map_refresh_error",
                        format!(
                            "kind={} error={error}",
                            error.diagnostic_kind()
                        ),
                    );
                    let _ = observability::event(
                        "storage",
                        "runtime_map_refresh_error",
                        Some(format_args!(
                            "kind={} error={error}",
                            error.diagnostic_kind()
                        )),
                    );
                } else {
                    worker_refresh_outage_active.store(false, Ordering::Release);
                }
                {
                    let mut status = worker_status
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    status.attempts += 1;
                    if let Err(error) = &result {
                        status.last_failure =
                            Some(StorageClusterRuntimeMapRefreshLoopFailure {
                                attempt: status.attempts,
                                kind: error.diagnostic_kind(),
                            });
                    }
                    match result {
                        Ok(cluster) => {
                            status.successes += 1;
                            status.last_success =
                                Some(StorageClusterRuntimeMapRefreshLoopSuccess {
                                    cluster_epoch: cluster.cluster_epoch(),
                                    route_map_validity: cluster.route_map_validity(),
                                });
                            status.last_error = None;
                        }
                        Err(error) => {
                            status.failures += 1;
                            status.last_error = Some(error.to_string());
                        }
                    }
                }

                if wait_for_runtime_map_worker(&worker_stop, refresh_interval) {
                    break;
                }
            })
            .map_err(|source| StorageClusterRuntimeMapRefreshError::RefreshLoopSpawn { source })?;

        let mut handles = vec![refresh_handle];
        if recover_pending_commands {
            let worker_stop = Arc::clone(&stop);
            let recovery_status = Arc::clone(&status);
            let worker_control_plane = Arc::clone(&control_plane);
            let worker_authority_now_ms = Arc::clone(&authority_now_ms);
            let recovery_route_handle = self;
            // Recovery deliberately uses a separate control-plane call path
            // and thread so a slow discovery or historical-route operation
            // cannot prevent the refresh worker from renewing request routes.
            let recovery_handle = thread::Builder::new()
                .name("argmin-storage-cluster-pending-command-recovery".to_string())
                .spawn(move || {
                    let mut dispatch = PendingMetadataCommandRecoveryDispatch::default();
                    let claims = dispatch.claims.clone();
                    with_bounded_pending_recovery_workers(
                        |work| match work {
                            PendingMetadataCommandRecoveryWork::Target(task) => {
                                let recovery = task.recovery();
                                recovery_route_handle
                                    .recover_reported_pending_metadata_command(
                                        worker_control_plane.as_ref(),
                                        worker_authority_now_ms(),
                                        admission_settings,
                                        task.pg_id(),
                                        recovery.reporting_node_id(),
                                        recovery.pending(),
                                    )
                                    .map(|recovered| PendingMetadataCommandRecoveryOutcome {
                                        recovered,
                                        skipped_claimed_pgs: 0,
                                    })
                                    .map_err(|error| {
                                        PendingMetadataCommandRefreshRecoveryError::Task {
                                            pg_id: task.pg_id().get(),
                                            source: Box::new(error),
                                        }
                                    })
                            }
                            PendingMetadataCommandRecoveryWork::ObserveHandoff(key) => {
                                recovery_route_handle.current()
                                    .observe_pending_handoff(
                                        key,
                                        worker_control_plane.as_ref(),
                                        worker_authority_now_ms(),
                                        admission_settings,
                                    )
                                    .map(|()| PendingMetadataCommandRecoveryOutcome {
                                        recovered: 0,
                                        skipped_claimed_pgs: 0,
                                    })
                            }
                            PendingMetadataCommandRecoveryWork::Fallback(_) => {
                                recovery_route_handle
                                    .current()
                                    .drain_pending_metadata_commands_for_current_map_with_claims(
                                        &claims,
                                    )
                                    .map_err(PendingMetadataCommandRefreshRecoveryError::Recover)
                            }
                        },
                        || {
                            eprintln!("pending metadata-command recovery worker panicked; aborting");
                            std::process::abort();
                        },
                        |sender, completions| loop {
                            loop {
                                match completions.try_recv() {
                                    Ok((work, completed_at, result)) => {
                                        let complete =
                                            pending_metadata_command_recovery_attempt_complete(&result);
                                        if dispatch.complete(work, completed_at, complete) {
                                            let mut status = recovery_status
                                                .lock()
                                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                                            status.fallback_recovery_attempts += 1;
                                            status.fallback_recovery_failures +=
                                                u64::from(!complete);
                                        }
                                        if let Ok(outcome) = &result {
                                            if outcome.skipped_claimed_pgs != 0 {
                                                let _ = observability::event(
                                                    "storage",
                                                    "pending_metadata_command_fallback_incomplete",
                                                    Some(format_args!(
                                                        "skipped_claimed_pgs={} recovered={}",
                                                        outcome.skipped_claimed_pgs,
                                                        outcome.recovered,
                                                    )),
                                                );
                                            }
                                        }
                                        if let Err(error) = result {
                                            emit_pending_metadata_command_recovery_error(&error);
                                        }
                                    }
                                    Err(std::sync::mpsc::TryRecvError::Empty) => break,
                                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                                        assert!(!dispatch.has_active_work(),
                                            "pending-command recovery workers exited with work active");
                                        break;
                                    }
                                }
                            }

                            let generation = recovery_request_generation.load(Ordering::Acquire);
                            dispatch.submit_fallback(generation, Instant::now(), sender);
                            match worker_control_plane
                                .pending_metadata_command_recoveries(worker_authority_now_ms())
                            {
                                Ok(listing) => {
                                    for failure in dispatch.submit_targets(listing, Instant::now(), sender) {
                                        emit_pending_metadata_command_recovery_error(
                                            &PendingMetadataCommandRefreshRecoveryError::DiscoveryFailure {
                                                pg_id: failure.pg_id().get(),
                                                kind: failure.kind(),
                                                detail: failure.detail().to_owned(),
                                            },
                                        );
                                    }
                                }
                                Err(error) => emit_pending_metadata_command_recovery_error(
                                    &PendingMetadataCommandRefreshRecoveryError::ControlPlane(error),
                                ),
                            }
                            dispatch.submit_handoff_observation(
                                &recovery_route_handle.current(),
                                Instant::now(),
                                sender,
                            );
                            if wait_for_runtime_map_worker(&worker_stop, refresh_interval) {
                                break;
                            }
                        },
                    );
                });
            match recovery_handle {
                Ok(handle) => handles.push(handle),
                Err(source) => {
                    stop_runtime_map_workers(&stop);
                    for handle in handles {
                        let _ = handle.join();
                    }
                    return Err(StorageClusterRuntimeMapRefreshError::RefreshLoopSpawn {
                        source,
                    });
                }
            }
        }

        Ok(StorageClusterRuntimeMapRefreshLoop {
            stop,
            status,
            handles,
        })
    }

    fn recover_reported_pending_metadata_command(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
        admission_settings: Option<LocalUnixStorageNodeClientAdmissionSettings>,
        pg_id: PgId,
        reporting_node: NodeId,
        pending: PendingMetadataCommandObservation,
    ) -> Result<usize, PendingMetadataCommandRefreshRecoveryError> {
        let pg_runtime_map = control_plane.pg_runtime_map_snapshot(pg_id, authority_now_ms)?;
        let expected_recovery =
            crate::control_plane::PendingMetadataCommandRecovery::new(reporting_node, pending);
        let current_route = pg_runtime_map
            .pg_routes()
            .iter()
            .find(|route| route.pg_id() == pg_id)
            .ok_or(ControlPlaneError::UnknownPg { pg_id: pg_id.get() })?;
        let actual_recovery = current_route.pending_metadata_command_recovery();
        let current_active_recovery = current_route.state() == PgState::Active
            && pending.cluster_epoch() == pg_runtime_map.cluster_epoch()
            && current_route.primary_node_id() == reporting_node;
        let historical_peering_recovery = current_route.state() == PgState::Peering
            && pending.cluster_epoch() < pg_runtime_map.cluster_epoch();
        if actual_recovery != Some(expected_recovery)
            || (!current_active_recovery && !historical_peering_recovery)
        {
            return Err(
                PendingMetadataCommandRefreshRecoveryError::AuthorizationChanged {
                    pg_id: pg_id.get(),
                    expected: expected_recovery,
                    actual_state: current_route.state(),
                    actual: actual_recovery,
                },
            );
        }
        let historical_runtime_map = if historical_peering_recovery {
            let historical_route =
                pg_runtime_map.reconstructed_pg_route_at_epoch(pg_id, pending.cluster_epoch())?;
            if historical_route.state() != PgState::Active {
                return Err(
                    PendingMetadataCommandRefreshRecoveryError::HistoricalRouteNotActive {
                        pg_id: pg_id.get(),
                        pending_epoch: pending.cluster_epoch(),
                        state: historical_route.state(),
                    },
                );
            }
            if historical_route.primary_node_id() != reporting_node {
                return Err(
                    PendingMetadataCommandRefreshRecoveryError::ReportingNodeNotHistoricalPrimary {
                        pg_id: pg_id.get(),
                        pending_epoch: pending.cluster_epoch(),
                        reporting_node: reporting_node.as_u32(),
                        actual_primary: historical_route.primary_node_id().as_u32(),
                    },
                );
            }
            Some(pg_runtime_map.runtime_map_at_epoch(pending.cluster_epoch())?)
        } else {
            None
        };
        let recovery_runtime_map = historical_runtime_map.as_ref().unwrap_or(&pg_runtime_map);
        let current = self.current();
        let recovery_cluster = current.recovery_cluster_for_runtime_map(
            recovery_runtime_map,
            admission_settings,
        )?;
        let primary = recovery_cluster
            .local_map
            .metadata_pg_primary_node_for_metadata_command_recovery(
                pending.cluster_epoch(),
                pg_id,
            )?;
        let Some(command) = primary
            .metadata_command_client()
            .pending_metadata_command_envelope(pg_id, pending.cluster_epoch())?
        else {
            return Ok(0);
        };
        let command_id = command.id();
        let observation_matches = |candidate: &MetadataCommandEnvelope| {
            let candidate_id = candidate.id();
            candidate_id.cluster_epoch() == pending.cluster_epoch()
                && candidate_id.pg_id() == pg_id
                && candidate_id.log_index().get() == pending.log_index()
                && candidate.checksum_crc64() == pending.command_checksum()
        };
        let authorized_source = if observation_matches(&command) {
            command.clone()
        } else if let Some(source) = current
            .local_map
            .runtime_state()
            .metadata_command_recovery_handoff_source(pg_id, &command)
            .filter(|source| {
                observation_matches(source)
                    && command.id().cluster_epoch() == source.id().cluster_epoch()
                    && command.id().log_index().get() > source.id().log_index().get()
                    && command
                        .payload()
                        .is_authorized_recovery_derivative_of(source.payload())
            })
        {
            source
        } else {
            return Err(
                PendingMetadataCommandRefreshRecoveryError::IdentityChanged {
                    pg_id: pg_id.get(),
                    expected_epoch: pending.cluster_epoch(),
                    expected_index: pending.log_index(),
                    expected_checksum: pending.command_checksum(),
                    actual_epoch: command_id.cluster_epoch(),
                    actual_index: command_id.log_index().get(),
                    actual_checksum: command.checksum_crc64(),
                },
            );
        };
        let outcome = recovery_cluster
            .drain_pending_metadata_command_with_authorized_recovery_source(
                pg_id,
                &command,
                &authorized_source,
                &current,
            )?;
        Ok(usize::from(outcome.is_terminal()))
    }

}

impl StorageClusterRuntimeMapHandle {
    /// Construct dynamic publication capability for an authoritative runtime
    /// map generation.
    pub fn new(initial: Arc<StorageCluster>) -> Result<Self, StorageClusterRuntimeMapRefreshError> {
        initial.route_authority.dynamic_proof()?;
        Ok(Self {
            route_handle: StorageClusterRouteHandle::from_authorized_cluster(initial),
        })
    }

    /// Return the opaque request-admission capability shared with coordinators
    /// and other consumers that must not publish route maps.
    pub fn route_handle(&self) -> StorageClusterRouteHandle {
        self.route_handle.clone()
    }

    pub fn current(&self) -> Arc<StorageCluster> {
        self.route_handle.current()
    }

    pub fn install(
        &self,
        candidate: Arc<StorageCluster>,
    ) -> Result<(), StorageClusterRuntimeMapRefreshError> {
        self.route_handle.install(candidate)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn test_install_if_current(
        &self,
        expected_current: &Arc<StorageCluster>,
        candidate: Arc<StorageCluster>,
    ) -> Result<bool, StorageClusterRuntimeMapRefreshError> {
        self.route_handle
            .test_install_if_current(expected_current, candidate)
    }

    pub fn refresh_from_control_plane_runtime_map(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError> {
        self.route_handle
            .refresh_from_control_plane_runtime_map(control_plane, authority_now_ms)
    }

    pub fn refresh_from_control_plane_runtime_map_with_unix_storage_node_clients(
        &self,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<Arc<StorageCluster>, StorageClusterRuntimeMapRefreshError> {
        self.route_handle
            .refresh_from_control_plane_runtime_map_with_unix_storage_node_clients(
                control_plane,
                authority_now_ms,
                admission_settings,
            )
    }

    pub fn spawn_control_plane_refresh_loop<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.route_handle.spawn_control_plane_refresh_loop(
            control_plane,
            refresh_interval,
            authority_now_ms,
        )
    }

    pub fn spawn_control_plane_refresh_loop_with_unix_storage_node_clients<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.route_handle
            .spawn_control_plane_refresh_loop_with_unix_storage_node_clients(
                control_plane,
                refresh_interval,
                authority_now_ms,
                admission_settings,
            )
    }

    pub fn spawn_control_plane_refresh_only_loop_with_unix_storage_node_clients<S, F>(
        self,
        control_plane: S,
        refresh_interval: Duration,
        authority_now_ms: F,
        admission_settings: LocalUnixStorageNodeClientAdmissionSettings,
    ) -> Result<StorageClusterRuntimeMapRefreshLoop, StorageClusterRuntimeMapRefreshError>
    where
        S: ControlPlaneRuntimeMapSource + Send + Sync + 'static,
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        self.route_handle
            .spawn_control_plane_refresh_only_loop_with_unix_storage_node_clients(
                control_plane,
                refresh_interval,
                authority_now_ms,
                admission_settings,
            )
    }
}

fn runtime_map_refresh_error_requires_current_map_invalidation(
    error: &StorageClusterRuntimeMapRefreshError,
) -> bool {
    matches!(
        error,
        StorageClusterRuntimeMapRefreshError::ControlPlane(
            ControlPlaneError::PgPeeringPendingMetadataCommand { .. }
        )
    )
}

impl StorageCluster {
    fn recovery_cluster_for_runtime_map(
        &self,
        runtime_map: &ClusterRuntimeMapSnapshot,
        admission_settings: Option<LocalUnixStorageNodeClientAdmissionSettings>,
    ) -> Result<Arc<Self>, ClusterBuildError> {
        if let Some(settings) = admission_settings {
            return self.historical_recovery_cluster_with_storage_rpc_clients(runtime_map, settings);
        }
        let local_map = LocalClusterMap::open_runtime_map_with_existing_local_nodes(
            &self.local_map,
            runtime_map,
        )?;
        Self::from_runtime_local_map(Arc::new(local_map), runtime_map)
    }

    fn observe_pending_handoff(
        &self,
        key: local::MetadataCommandRecoveryKey,
        control_plane: &impl ControlPlaneRuntimeMapSource,
        authority_now_ms: u64,
        admission_settings: Option<LocalUnixStorageNodeClientAdmissionSettings>,
    ) -> Result<(), PendingMetadataCommandRefreshRecoveryError> {
        let Some(command) = self.local_map.runtime_state().pending_handoff_tip(key) else {
            return Ok(());
        };
        let pg_id = command.id().pg_id();
        let epoch = command.id().cluster_epoch();
        let deadline = Instant::now() + PENDING_METADATA_COMMAND_RECOVERY_RETRY_INTERVAL;
        // A peer may already have cleared the slot, so there need not be a
        // pending-command certificate. Reconstruct only for read-only proof.
        if epoch < self.cluster_epoch() {
            let snapshot = control_plane.pg_runtime_map_snapshot(pg_id, authority_now_ms)?;
            let map = snapshot.runtime_map_at_epoch(epoch)?;
            let historical = self.recovery_cluster_for_runtime_map(&map, admission_settings)?;
            return historical.observe_historical_handoff(&command, deadline);
        }
        let outcome = self.pending_command_recovery_waiter_outcome_with_route_mode_until(
            pg_id,
            &command,
            MetadataCommandRouteMode::Normal,
            deadline,
        )?;
        self.emit_metadata_command_recovery_outcome_for_command(
            pg_id, &command, outcome.metric_label(),
        );
        Ok(())
    }

    fn observe_historical_handoff(
        &self,
        command: &MetadataCommandEnvelope,
        deadline: Instant,
    ) -> Result<(), PendingMetadataCommandRefreshRecoveryError> {
        let pg_id = command.id().pg_id();
        let runtime = self.local_map.runtime_state();
        let Some(complete) = runtime.pending_handoff_completion(pg_id, command) else {
            return Ok(());
        };
        let primary = self.local_map.metadata_pg_primary_node_for_metadata_command_recovery(
            command.id().cluster_epoch(),
            pg_id,
        )?;
        // The physical slot may already belong to a newer epoch. Compare
        // without opening or authorizing the replacement on this route.
        if primary.metadata_command_inspection_client()
            .pending_metadata_command_matches_until(pg_id, command, deadline)?
        {
            return Ok(());
        }
        if let Some(proof) = self.metadata_command_terminal_proof_after_slot_change(
            command, MetadataCommandRouteMode::Recovery, deadline, true,
        )? {
            complete(proof);
        }
        Ok(())
    }
}
