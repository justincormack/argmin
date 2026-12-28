// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::{Completion, Metrics, Schedule};
use crate::{stats::record_time, Result};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

#[derive(Default, Serialize)]
struct Bin {
    scheduled: u64,
    missed: u64,
    #[serde(skip)]
    served: u64,
    dispatched: u64,
    completed: u64,
    failed: u64,
    dispatch_delay_us: BTreeMap<u64, u64>,
    scheduled_to_completion_us: BTreeMap<u64, u64>,
    operations: Metrics,
}

#[derive(Serialize)]
pub(super) struct Timeline {
    #[serde(skip)]
    start: Instant,
    interval_ms: u64,
    start_unix_us: u128,
    start_uncertainty_us: u128,
    end_unix_us: u128,
    end_uncertainty_us: u128,
    bins: Vec<Bin>,
}

// Bracket each wall clock reading. The interval is measured monotonically,
// allowing the collector to detect a wall clock step during the run.
fn anchor(at: Instant) -> Result<(u128, u128)> {
    let before = Instant::now();
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "invalid wall clock")?
        .as_micros();
    let after = Instant::now();
    let span = after - before;
    let elapsed = (before - at + span / 2).as_micros();
    Ok((
        wall.checked_sub(elapsed).ok_or("clock before epoch")?,
        span.as_micros() / 2 + 1,
    ))
}

impl Timeline {
    pub(super) fn new(start: Instant, interval_ms: u64) -> Result<Self> {
        let (start_unix_us, start_uncertainty_us) = anchor(start)?;
        Ok(Self {
            start,
            interval_ms,
            start_unix_us,
            start_uncertainty_us,
            end_unix_us: 0,
            end_uncertainty_us: 0,
            bins: Vec::new(),
        })
    }

    fn at(&mut self, time: Instant) -> &mut Bin {
        let idx = ((time - self.start).as_millis() / u128::from(self.interval_ms)) as usize;
        if self.bins.len() <= idx {
            self.bins.resize_with(idx + 1, Bin::default);
        }
        &mut self.bins[idx]
    }

    pub(super) fn observe(&mut self, done: &Completion, sent: Instant) {
        // Charge a served arrival to its due slot, even if dispatch crossed
        // a bin boundary. Actual sends and responses have separate clocks.
        self.at(done.due).served += 1;
        let dispatched = self.at(sent);
        dispatched.dispatched += 1;
        record_time(&mut dispatched.dispatch_delay_us, sent - done.due);
        let finished = self.at(done.finished);
        finished.completed += 1;
        finished.failed += u64::from(done.failed);
        record_time(
            &mut finished.scheduled_to_completion_us,
            done.finished - done.due,
        );
        for req in &done.requests {
            self.at(req.finished)
                .operations
                .entry(req.op)
                .or_default()
                .record(req.finished - req.started, req.outcome.clone());
        }
    }

    pub(super) fn finish(&mut self, config: &Schedule, end: Instant) -> Result<()> {
        (self.end_unix_us, self.end_uncertainty_us) = anchor(end)?;
        // Count arrivals from the schedule, including slots skipped during
        // stalls. Visit only intersecting bins, never every missed arrival.
        let mut offset = 0;
        let mut base = 0;
        for phase in &config.phases {
            let share = config.share(base);
            base += phase.arrivals;
            let until = offset + phase.duration_ms;
            let mut previous = 0;
            for i in offset / self.interval_ms..until.div_ceil(self.interval_ms) {
                let ms = ((i + 1) * self.interval_ms).min(until) - offset;
                let count = share.before((ms * phase.arrivals).div_ceil(phase.duration_ms));
                let bin = self.at(self.start + Duration::from_millis(i * self.interval_ms));
                bin.scheduled += count - previous;
                previous = count;
            }
            offset = until;
        }
        if end > self.start {
            self.at(end - Duration::from_nanos(1));
        }
        for bin in &mut self.bins {
            bin.missed = bin
                .scheduled
                .checked_sub(bin.served)
                .ok_or("invalid arrival accounting")?;
        }
        Ok(())
    }
}
