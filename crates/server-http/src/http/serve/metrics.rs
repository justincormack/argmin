// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! In-process operational gauges. Keep the debug renderer and its samples
//! out of this interface, including when both consumers are enabled.

use super::{Arc, ServerState, Weak};
use crate::http::admission;

/// A read-only handle to one serving pool. Retaining it cannot keep the
/// frontend, its connections or a retired storage route alive.
#[derive(Clone)]
pub struct FrontendMetrics(Weak<ServerState>);

/// Point observations, not an atomic view of all admission and storage state.
pub struct FrontendMetricsSnapshot {
    flights_max: usize,
    inflight_requests: u64,
    admission: admission::Snapshot,
}

impl ServerState {
    pub(super) fn shared(mut self) -> Arc<Self> {
        let sender = self.config.frontend_metrics.take();
        self.admission_metrics.enabled = sender.is_some();
        #[cfg(any(test, feature = "local-debug-endpoints"))]
        {
            self.admission_metrics.enabled |= self.config.local_debug_endpoint;
        }
        let state = Arc::new(self);
        if let Some(sender) = sender {
            let _ = sender.send(FrontendMetrics(Arc::downgrade(&state)));
        }
        state
    }
}

impl FrontendMetrics {
    /// Never wait for a lock. Return None if the pool is gone or any
    /// source is unavailable. A partial reading cannot establish idle.
    #[must_use]
    pub fn snapshot(&self) -> Option<FrontendMetricsSnapshot> {
        let state = self.0.upgrade()?;
        // Observe admission before downstream recovery so a request racing
        // its handoff cannot disappear between a registry read and permit release.
        let admission = state.admission_metrics.try_snapshot()?;
        let inflight_requests = observability::inflight_requests();
        // Resolve current routes on each read, without fetching command samples.
        let flights = state.pool.iter().map(|frontend| {
            frontend
                .coordinator
                .try_metadata_command_recovery_flight_count()
        });
        FrontendMetricsSnapshot::from_counts(admission, inflight_requests, flights)
    }
}

impl FrontendMetricsSnapshot {
    fn from_counts(
        admission: admission::Snapshot,
        inflight_requests: u64,
        mut flights: impl Iterator<Item = Option<usize>>,
    ) -> Option<Self> {
        // Multiple handles may observe the same registry. Zero requires
        // every runtime to be idle, and an empty pool is never evidence.
        let mut flights_max = flights.next()??;
        for count in flights {
            flights_max = flights_max.max(count?);
        }
        Some(Self {
            admission,
            inflight_requests,
            flights_max,
        })
    }

    /// Process-wide in-flight requests, maximum recovery flights across the
    /// pool and per-method occupancy of this listener's admission semaphore.
    pub fn iter_named(&self) -> impl Iterator<Item = (&'static str, u64)> + '_ {
        [
            (
                "metadata_command_recovery_flights_max",
                self.flights_max as u64,
            ),
            ("inflight_requests", self.inflight_requests),
        ]
        .into_iter()
        .chain(self.admission.iter_named())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operational_gauges_take_the_maximum_across_shared_and_independent_counts() {
        let metrics = admission::Metrics::new(1);
        let snapshot = |counts: &[Option<usize>]| {
            FrontendMetricsSnapshot::from_counts(
                metrics.try_snapshot().unwrap(),
                3,
                counts.iter().copied(),
            )
        };
        assert!(snapshot(&[]).is_none());
        assert!(snapshot(&[None, Some(0)]).is_none());
        assert!(snapshot(&[Some(1), None, Some(2)]).is_none());
        for (counts, expected) in [([0, 0, 0], 0), ([0, 2, 2], 2), ([2, 1, 5], 5)] {
            let reading = snapshot(&counts.map(Some)).unwrap();
            let fields: std::collections::HashMap<_, _> = reading.iter_named().collect();
            assert_eq!(fields.len(), 16);
            assert_eq!(fields["metadata_command_recovery_flights_max"], expected);
            assert_eq!(fields["inflight_requests"], 3);
        }
    }
}
