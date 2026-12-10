// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bounded local retirement under the storage-node refresh lifecycle.

use super::*;

const MAX_VISITS: usize = 16;
const PASS_BUDGET: Duration = Duration::from_secs(8);
const ATTEMPT_BUDGET: Duration = Duration::from_secs(2);
const RETIREMENT_INTERVAL: Duration = Duration::from_secs(5);

/// The worker owns one cursor per storage node. This is only a
/// fairness hint: after restart the durable PG rows still determine all work.
#[derive(Default)]
struct PeeringRetirementCursor {
    last_visited: Option<u32>,
}

type RetirementAttempt = (
    PgId,
    Result<PeeringRetirementResume, PeeringReceiptRetirementError>,
);

impl StorageNodeServer {
    pub(super) fn has_peering_retirement_worker_credentials(&self) -> bool {
        self.peering_retirement_reader.is_some()
            && self
                .rpc_auth
                .as_ref()
                .is_some_and(|auth| auth.has_peering_receipt_reader_credential())
    }

    pub(super) fn run_peering_retirement_worker(
        &self,
        node: NodeId,
        stop: &Arc<(Mutex<bool>, Condvar)>,
    ) {
        let running = || {
            !*stop
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        let mut cursor = PeeringRetirementCursor::default();
        let mut previous_error = None;
        while running() {
            let attempts = self.run_peering_retirement_pass(
                &mut cursor,
                Instant::now() + PASS_BUDGET,
                crate::clock::current_time_millis().saturating_add(millis(PASS_BUDGET)),
                running,
            );
            let first_error = attempts
                .into_iter()
                .find_map(|(pg, outcome)| outcome.err().map(|error| (pg, error.to_string())));
            if let Some((pg, message)) = &first_error {
                if previous_error.as_deref() != Some(message.as_str()) {
                    eprintln!(
                        "storage-node {} Peering retirement PG {}: {message}",
                        node.as_u32(),
                        pg.get()
                    );
                }
            }
            previous_error = first_error.map(|(_, message)| message);
            if wait_for_storage_node_control_plane_worker(stop, RETIREMENT_INTERVAL) {
                break;
            }
        }
    }

    fn run_peering_retirement_pass(
        &self,
        cursor: &mut PeeringRetirementCursor,
        deadline: Instant,
        not_after_ms: u64,
        running: impl FnMut() -> bool,
    ) -> Vec<RetirementAttempt> {
        cursor.run(
            self._node.pg_ids(),
            deadline,
            not_after_ms,
            running,
            || (Instant::now(), crate::clock::current_time_millis()),
            |pg, deadline, not_after_ms| {
                self.resume_peering_retirement_once(pg, deadline, not_after_ms)
            },
        )
    }
}

impl PeeringRetirementCursor {
    fn run<T>(
        &mut self,
        sorted_local_pgs: &[u32],
        deadline: Instant,
        not_after_ms: u64,
        mut running: impl FnMut() -> bool,
        mut clock: impl FnMut() -> (Instant, u64),
        mut resume: impl FnMut(PgId, Instant, u64) -> T,
    ) -> Vec<(PgId, T)> {
        let (start, start_ms) = clock();
        let pass_remaining = PASS_BUDGET
            .min(deadline.saturating_duration_since(start))
            .min(Duration::from_millis(not_after_ms.saturating_sub(start_ms)));
        let deadline = start + pass_remaining;
        let not_after_ms = start_ms.saturating_add(millis(pass_remaining));
        let offset = self
            .last_visited
            .map_or(0, |last| sorted_local_pgs.partition_point(|&pg| pg <= last));
        let (before, after) = sorted_local_pgs.split_at(offset);
        let mut attempted = Vec::new();
        for &pg in after.iter().chain(before).take(MAX_VISITS) {
            if !running() {
                break;
            }
            let (now, now_ms) = clock();
            let remaining = ATTEMPT_BUDGET
                .min(deadline.saturating_duration_since(now))
                .min(Duration::from_millis(not_after_ms.saturating_sub(now_ms)));
            let remaining_ms = millis(remaining);
            if remaining_ms == 0 {
                break;
            }
            // Failure consumes the visit, not the durable work. Do not retry
            // it (or follow a successful transition) in this pass.
            self.last_visited = Some(pg);
            let pg = PgId::new(pg);
            attempted.push((
                pg,
                resume(pg, now + remaining, now_ms.saturating_add(remaining_ms)),
            ));
        }
        attempted
    }
}

fn millis(duration: Duration) -> u64 {
    // Only fixed-budget intersections are projected.
    u64::try_from(duration.as_millis()).expect("retirement budget fits milliseconds")
}

#[test]
fn peering_retirement_pass_rotates_past_failure_with_bounded_visits() {
    let start = Instant::now();
    let mut cursor = PeeringRetirementCursor::default();
    let pgs: Vec<_> = (0..20).map(|pg| pg * 2).collect();
    let mut run = |pgs: &[u32]| {
        cursor.run(
            pgs,
            start + PASS_BUDGET,
            20_000,
            || true,
            || (start, 1_000),
            |pg, end, cutoff| {
                assert_eq!(end, start + ATTEMPT_BUDGET);
                assert_eq!(cutoff, 3_000);
                if pg.get() == 0 {
                    Err("unavailable PG")
                } else {
                    Ok(())
                }
            },
        )
    };
    let first = run(&pgs);
    assert_eq!(first[0], (PgId::new(0), Err("unavailable PG")));
    assert_eq!(first.len(), MAX_VISITS);
    assert_eq!(first.last(), Some(&(PgId::new(30), Ok(()))));
    let second = run(&pgs);
    assert_eq!(second[0], (PgId::new(32), Ok(())));
    assert_eq!(second[4], (PgId::new(0), Err("unavailable PG")));
    assert_eq!(second.len(), MAX_VISITS);
    // A smaller/replaced inventory still visits each local PG only once.
    let small = run(&[0, 8, 38]);
    assert_eq!(
        small
            .into_iter()
            .map(|(pg, _)| pg.get())
            .collect::<Vec<_>>(),
        [38, 0, 8]
    );
}

#[test]
fn peering_retirement_pass_stops_at_either_shared_cutoff_without_consuming_next_pg() {
    use std::cell::Cell;
    let start = Instant::now();
    for wall_expires in [false, true] {
        let mut cursor = PeeringRetirementCursor::default();
        let clock = Cell::new((start, 10_000));
        let first = cursor.run(
            &[1, 3],
            start + Duration::from_millis(750),
            10_500,
            || true,
            || clock.get(),
            |pg, end, cutoff| {
                assert_eq!(pg, PgId::new(1));
                assert_eq!(end, start + Duration::from_millis(500));
                assert_eq!(cutoff, 10_500);
                clock.set(if wall_expires {
                    (start, 10_500)
                } else {
                    // A backwards wall adjustment cannot revive the pass.
                    (end, 9_000)
                });
            },
        );
        assert_eq!(first, [(PgId::new(1), ())]);
        let next = cursor.run(
            &[1, 3],
            start + PASS_BUDGET,
            20_000,
            || true,
            || (start, 10_000),
            |_, _, _| (),
        );
        assert_eq!(next, [(PgId::new(3), ()), (PgId::new(1), ())]);
    }
}

#[test]
fn peering_retirement_pass_shutdown_does_not_start_another_pg() {
    let running = std::cell::Cell::new(true);
    let mut cursor = PeeringRetirementCursor::default();
    let now = Instant::now();
    let attempted = cursor.run(
        &[1, 3],
        now + PASS_BUDGET,
        10_000,
        || running.get(),
        || (now, 1_000),
        |pg, _, _| {
            assert_eq!(pg, PgId::new(1));
            running.set(false);
        },
    );
    assert_eq!(attempted, [(PgId::new(1), ())]);
    assert_eq!(cursor.last_visited, Some(1));
}
