// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Process-wide durable discovery metrics. One designated scanner per worker pool.
//! Cursor and pass observations require a single uninterrupted scanner.

use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanStep {
    Continue,
    RefreshRoute,
    RetryPass,
    CleanPass,
}

#[derive(Default)]
struct Discovery {
    scanners: u64,
    denied: u64,
    batches: u64,
    pgs: u64,
    inspection_errors: u64,
    busy: Duration,
    refreshes: u64,
    passes: u64,
    retry_required: u64,
    capacity_reschedules: u64,
    safety_starts: u64,
    safety_finishes: u64,
    safety: bool,
    in_pass: bool,
    cursor: Option<u32>,
    last_progress: Option<Instant>,
    due: Option<Instant>,
}

fn discovery() -> MutexGuard<'static, Discovery> {
    static STATE: LazyLock<Mutex<Discovery>> = LazyLock::new(Mutex::default);
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn scanner_started() {
    let mut state = discovery();
    state.scanners += 1;
    state.in_pass = false;
    state.safety = false;
    state.cursor = None;
    state.last_progress = None;
    state.due = None;
}

pub fn admission_denied(due: Instant) {
    let mut state = discovery();
    state.denied += 1;
    state.due = Some(due);
}

pub fn capacity_rescheduled(due: Instant) {
    discovery().reschedule_for_capacity(due);
}

pub fn batch_started() {
    discovery().start();
}

pub fn batch_finished(
    step: ScanStep,
    pgs: usize,
    inspection_errors: usize,
    cursor: Option<u32>,
    elapsed: Duration,
    due: Instant,
) {
    discovery().finish(step, pgs, inspection_errors, cursor, elapsed, due);
}

impl Discovery {
    fn reschedule_for_capacity(&mut self, due: Instant) {
        self.capacity_reschedules += 1;
        self.safety = false;
        self.due = Some(due);
    }

    fn start(&mut self) {
        if !self.in_pass && self.safety {
            self.safety_starts += 1;
        }
        self.in_pass = true;
        self.due = None;
    }

    fn finish(
        &mut self,
        step: ScanStep,
        pgs: usize,
        inspection_errors: usize,
        cursor: Option<u32>,
        elapsed: Duration,
        due: Instant,
    ) {
        self.batches += 1;
        self.pgs += pgs as u64;
        self.inspection_errors += inspection_errors as u64;
        self.busy += elapsed;
        self.cursor = cursor;
        self.due = Some(due);
        if pgs > 0 {
            self.last_progress = Some(Instant::now());
        }
        match step {
            ScanStep::Continue => {}
            ScanStep::RefreshRoute => self.refreshes += 1,
            ScanStep::RetryPass | ScanStep::CleanPass => {
                self.passes += 1;
                self.safety_finishes += u64::from(self.safety);
                self.retry_required += u64::from(step == ScanStep::RetryPass);
                self.in_pass = false;
                // Only a clean pass arms the periodic safety interval.
                self.safety = step == ScanStep::CleanPass;
            }
        }
    }
}

#[must_use]
pub fn scan_metrics() -> Vec<(&'static str, u128)> {
    let s = discovery();
    let now = Instant::now();
    let mut metrics = vec![
        ("reclaim_scan_scanner_started_total", s.scanners.into()),
        ("reclaim_scan_admission_denied_total", s.denied.into()),
        ("reclaim_scan_batch_total", s.batches.into()),
        ("reclaim_scan_pg_total", s.pgs.into()),
        (
            "reclaim_scan_inspection_error_total",
            s.inspection_errors.into(),
        ),
        ("reclaim_scan_busy_us_total", s.busy.as_micros()),
        ("reclaim_scan_route_refresh_total", s.refreshes.into()),
        ("reclaim_scan_pass_total", s.passes.into()),
        ("reclaim_scan_retry_required_total", s.retry_required.into()),
        (
            "reclaim_scan_capacity_rescheduled_total",
            s.capacity_reschedules.into(),
        ),
        ("reclaim_scan_safety_started_total", s.safety_starts.into()),
        (
            "reclaim_scan_safety_finished_total",
            s.safety_finishes.into(),
        ),
        ("reclaim_scan_in_pass", s.in_pass.into()),
    ];
    if let Some(cursor) = s.cursor {
        metrics.push(("reclaim_scan_next_pg", cursor.into()));
    }
    if let Some(last) = s.last_progress {
        metrics.push((
            "reclaim_scan_progress_age_us",
            now.duration_since(last).as_micros(),
        ));
    }
    if let Some(due) = s.due {
        metrics.push((
            "reclaim_scan_due_in_us",
            due.saturating_duration_since(now).as_micros(),
        ));
    }
    metrics
}

/// Execution outcomes for object payload workers only. Repeated attempts
/// are distinct, even when the same durable generation is retried.
#[derive(Clone, Copy, Debug)]
pub enum Outcome {
    Completed,
    MissingRoot,
    Deferred,
    RecoveryRetry,
    OtherRetry,
    Failed,
}

#[derive(Default)]
struct Execution {
    active: u64,
    busy: Duration,
    completed: u64,
    missing: u64,
    deferred: u64,
    recovery_retry: u64,
    other_retry: u64,
    failed: u64,
    cooldown: u64,
    last_completion: Option<Instant>,
}

fn execution() -> MutexGuard<'static, Execution> {
    static STATE: LazyLock<Mutex<Execution>> = LazyLock::new(Mutex::default);
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn pg_cooldown_deferred() {
    execution().cooldown += 1;
}

#[must_use]
pub struct Attempt {
    started: Instant,
    outcome: Option<Outcome>,
}

impl Attempt {
    pub fn start() -> Self {
        execution().active += 1;
        Self {
            started: Instant::now(),
            outcome: None,
        }
    }

    pub fn finish(mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let now = Instant::now();
        let mut s = execution();
        s.active -= 1;
        s.busy += now - self.started;
        match self.outcome.unwrap_or(Outcome::Failed) {
            Outcome::Completed => {
                s.completed += 1;
                s.last_completion = Some(s.last_completion.map_or(now, |last| last.max(now)));
            }
            Outcome::MissingRoot => s.missing += 1,
            Outcome::Deferred => s.deferred += 1,
            Outcome::RecoveryRetry => s.recovery_retry += 1,
            Outcome::OtherRetry => s.other_retry += 1,
            Outcome::Failed => s.failed += 1,
        }
    }
}

#[must_use]
pub fn worker_metrics() -> Vec<(&'static str, u128)> {
    let s = execution();
    let mut metrics = vec![
        ("reclaim_worker_active", s.active.into()),
        ("reclaim_worker_busy_us_total", s.busy.as_micros()),
        ("reclaim_worker_completed_total", s.completed.into()),
        ("reclaim_worker_missing_root_total", s.missing.into()),
        ("reclaim_worker_deferred_total", s.deferred.into()),
        (
            "reclaim_worker_recovery_retry_total",
            s.recovery_retry.into(),
        ),
        ("reclaim_worker_other_retry_total", s.other_retry.into()),
        ("reclaim_worker_failed_total", s.failed.into()),
        ("reclaim_worker_cooldown_total", s.cooldown.into()),
    ];
    if let Some(last) = s.last_completion {
        metrics.push((
            "reclaim_worker_completion_age_us",
            last.elapsed().as_micros(),
        ));
    }
    metrics
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_successful_worker_attempts_advance_completion() {
        let attempt = Attempt::start();
        assert_eq!(execution().active, 1);
        attempt.finish(Outcome::RecoveryRetry);
        Attempt::start().finish(Outcome::MissingRoot);
        drop(Attempt::start());
        {
            let s = execution();
            assert_eq!((s.active, s.completed, s.last_completion), (0, 0, None));
            assert_eq!((s.recovery_retry, s.missing, s.failed), (1, 1, 1));
        }
        Attempt::start().finish(Outcome::Completed);
        let s = execution();
        assert_eq!((s.active, s.completed), (0, 1));
        assert!(s.last_completion.is_some());
    }

    #[test]
    fn capacity_reschedule_does_not_count_as_periodic_discovery() {
        let mut s = Discovery::default();
        let due = Instant::now();
        s.start();
        s.finish(
            ScanStep::CleanPass,
            8,
            0,
            None,
            Duration::ZERO,
            due + Duration::from_secs(60),
        );
        s.reschedule_for_capacity(due);
        assert_eq!(s.due, Some(due));
        s.start();
        s.finish(ScanStep::CleanPass, 8, 0, None, Duration::ZERO, due);
        assert_eq!(s.capacity_reschedules, 1);
        assert_eq!((s.safety_starts, s.safety_finishes), (0, 0));
        s.start();
        assert_eq!(s.safety_starts, 1);
    }

    #[test]
    fn safety_pass_spans_batches_and_route_refresh_but_excludes_retries() {
        let mut s = Discovery::default();
        let due = Instant::now();
        let elapsed = Duration::from_millis(2);
        s.start();
        s.finish(ScanStep::CleanPass, 8, 0, None, elapsed, due);
        assert_eq!(s.safety_finishes, 0);
        s.start();
        s.finish(ScanStep::Continue, 8, 0, Some(8), elapsed, due);
        let progress = s.last_progress;
        s.start();
        s.finish(ScanStep::RefreshRoute, 0, 0, Some(8), elapsed, due);
        assert_eq!(s.last_progress, progress);
        assert_eq!(s.cursor, Some(8));
        assert_eq!((s.safety_starts, s.safety_finishes), (1, 0));
        s.start();
        s.finish(ScanStep::RetryPass, 4, 1, None, elapsed, due);
        s.start();
        s.finish(ScanStep::CleanPass, 12, 0, None, elapsed, due);
        assert_eq!((s.safety_starts, s.safety_finishes), (1, 1));
        assert_eq!((s.passes, s.retry_required, s.refreshes), (3, 1, 1));
        assert_eq!(s.inspection_errors, 1);
        assert_eq!((s.pgs, s.busy), (32, elapsed * 5));
    }
}
