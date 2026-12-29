// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Pool identity is process-local. A node can have several independent
//! clients, while clients sharing one permit pool must be counted only once.

use super::{UnixStorageNodeRpcAdmission as Pool, UnixStorageNodeRpcAdmissionClass as Class};
use std::fmt::Write;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

pub(super) const CLASSES: [Class; 6] = [
    Class::Control,
    Class::Completion,
    Class::Progress,
    Class::StartWrite,
    Class::Read,
    Class::List,
];

#[derive(Clone, Copy)]
pub(super) enum Constraint {
    Total,
    Shared,
    Class,
    PendingEnvelope,
}

#[derive(Default, Clone, Copy)]
pub(super) struct Timing {
    pub waiting: usize,
    pub admitted: u64,
    pub waited: u64,
    pub admission_time: Duration,
    pub finished: u64,
    pub hold_time: Duration,
    timeout_time: Duration,
    total_full: u64,
    shared_full: u64,
    class_full: u64,
    envelope_full: u64,
    deadline: u64,
}

impl Timing {
    pub fn timeout(&mut self, first: Option<Constraint>, elapsed: Duration) {
        self.timeout_time += elapsed;
        match first {
            Some(Constraint::Total) => self.total_full += 1,
            Some(Constraint::Shared) => self.shared_full += 1,
            Some(Constraint::Class) => self.class_full += 1,
            Some(Constraint::PendingEnvelope) => self.envelope_full += 1,
            None => self.deadline += 1,
        }
    }
}

#[derive(Default)]
struct Registry {
    registrations: u64,
    pools: Vec<(u64, u32, Weak<Pool>)>,
}

impl Registry {
    fn register(&mut self, node: u32, pool: &Arc<Pool>) {
        self.pools.retain(|(_, _, p)| p.strong_count() != 0);
        let weak = Arc::downgrade(pool);
        if self.pools.iter().any(|(_, _, p)| p.ptr_eq(&weak)) {
            return;
        }
        self.registrations += 1;
        self.pools.push((self.registrations, node, weak));
    }

    fn live(&self) -> Vec<(u64, u32, Arc<Pool>)> {
        self.pools
            .iter()
            .filter_map(|(id, node, weak)| Some((*id, *node, weak.upgrade()?)))
            .collect()
    }
}

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(Mutex::default);

pub(crate) fn register(node: u32, pool: &Arc<Pool>) {
    REGISTRY
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .register(node, pool);
}

/// Append fixed-cardinality counters per live storage client pool. The
/// registry lock is released before taking any pool lock.
pub fn write_storage_rpc_admission_metrics(body: &mut String) {
    // Read the registration sequence and membership together. A short-lived
    // pool can disappear between scrapes without changing the live set.
    let (registrations, live) = {
        let registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        (registry.registrations, registry.live())
    };
    let _ = writeln!(body, "storage_rpc_pool_registration_total {registrations}");
    let _ = writeln!(body, "storage_rpc_pool_count {}", live.len());
    for (id, node, pool) in live {
        pool.write_metrics(body, node, id);
    }
}

impl Pool {
    fn write_metrics(&self, body: &mut String, node: u32, id: u64) {
        // Snapshot occupancy, feedback limits and counters under one lock.
        let s = *self.active.lock().unwrap_or_else(|e| e.into_inner());
        let labels = format!("node_id=\"{node}\",pool_id=\"{id}\"");
        for (name, value) in [
            ("limit", self.limit),
            ("active", s.total_sessions),
            ("shared_limit", self.non_reserved_limit),
            ("shared_active", s.non_reserved()),
            ("lease_active", s.object_payload_leases),
            ("lease_limit", self.object_payload_lease_limit),
            (
                "broad_lease_limit",
                self.object_payload_broad_admission_limit,
            ),
            ("pending_envelope_active", s.pending_envelope),
            ("pending_envelope_limit", self.pending_envelope_limit),
            ("start_write_floor", self.start_write_floor),
        ] {
            let _ = writeln!(body, "storage_rpc_pool_{name}{{{labels}}} {value}");
        }
        for class in CLASSES {
            let (active, limit) = match class {
                Class::Control => (
                    s.total_sessions - s.non_reserved() - s.completion,
                    self.limit,
                ),
                Class::Completion => (s.completion, self.completion_limit),
                Class::Progress => (s.progress, self.non_reserved_limit),
                Class::StartWrite => (s.start_write, self.current_start_write_limit(&s)),
                Class::Read => (s.read, self.read_limit),
                Class::List => (s.list, self.list_limit),
            };
            let t = s.timing[class as usize];
            for (name, value) in [
                ("active", active as u128),
                ("limit", limit as u128),
                ("waiting", t.waiting as u128),
                ("budget_us", self.wait_timeout_for_class(class).as_micros()),
                ("admitted_total", t.admitted.into()),
                ("waited_total", t.waited.into()),
                ("admission_us_total", t.admission_time.as_micros()),
                ("finished_total", t.finished.into()),
                ("hold_us_total", t.hold_time.as_micros()),
                ("timeout_us_total", t.timeout_time.as_micros()),
                ("timeout_pool_limit_total", t.total_full.into()),
                ("timeout_shared_limit_total", t.shared_full.into()),
                ("timeout_class_limit_total", t.class_full.into()),
                ("timeout_envelope_limit_total", t.envelope_full.into()),
                ("timeout_deadline_total", t.deadline.into()),
            ] {
                let _ = writeln!(
                    body,
                    "storage_rpc_pool_{name}{{{labels},class=\"{}\"}} {value}",
                    class.as_str()
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_tracks_feedback_limits_and_distinguishes_deadline_from_capacity() {
        use super::super::{
            UnixStorageNodeRpcAdmissionAcquire as Acquire, UnixStorageNodeRpcAdmissionSettings,
        };
        let pool = Arc::new(Pool::new_with_settings(
            UnixStorageNodeRpcAdmissionSettings {
                limit: 8,
                wait_timeout: Duration::from_secs(2),
                control_wait_timeout: Duration::from_secs(2),
            },
        ));
        let acquire = |class| match pool.acquire(class) {
            Acquire::Acquired { permit, .. } => permit,
            Acquire::TimedOut { .. } => panic!("unexpected timeout"),
        };
        let snapshot = || {
            let mut body = String::new();
            pool.write_metrics(&mut body, 7, 9);
            body
        };
        let pressure = [acquire(Class::Completion), acquire(Class::Progress)];
        let writes: Vec<_> = (0..4).map(|_| acquire(Class::StartWrite)).collect();
        assert!(snapshot()
            .contains(r#"storage_rpc_pool_limit{node_id="7",pool_id="9",class="start_write"} 4"#));
        // Record the actual gate without depending on when this thread
        // gets scheduled relative to a short timeout.
        {
            let mut active = pool.active.lock().unwrap();
            let first = pool.blocked_by(&active, Class::StartWrite, false);
            active.timing[Class::StartWrite as usize].timeout(first, Duration::from_millis(20));
        }
        drop(pressure);
        assert!(matches!(
            pool.acquire_with_pending_envelope_until(
                Class::StartWrite,
                false,
                std::time::Instant::now()
            ),
            Acquire::TimedOut { .. }
        ));
        drop(writes);
        let body = snapshot();
        for (name, expected) in [
            ("limit", 6),
            ("active", 0),
            ("waiting", 0),
            ("admitted_total", 4),
            ("finished_total", 4),
            ("timeout_class_limit_total", 1),
            ("timeout_deadline_total", 1),
            ("timeout_shared_limit_total", 0),
        ] {
            let line = format!("storage_rpc_pool_{name}{{node_id=\"7\",pool_id=\"9\",class=\"start_write\"}} {expected}");
            assert!(body.lines().any(|s| s == line), "{line}");
        }
    }

    #[test]
    fn transient_pool_advances_registration_count_without_changing_live_set() {
        let mut registry = Registry::default();
        let stable = Arc::new(Pool::new(8));
        registry.register(1, &stable);
        registry.register(1, &stable);
        assert_eq!(registry.registrations, 1);
        registry.register(1, &Arc::new(Pool::new(8)));
        let live = registry.live();
        assert_eq!(live.len(), 1);
        assert!(Arc::ptr_eq(&live[0].2, &stable));
        assert_eq!(registry.registrations, 2);
    }

    #[test]
    fn shared_pools_count_once_and_replacements_have_new_ids() {
        let mut registry = Registry::default();
        let first = Arc::new(Pool::new(8));
        let other = Arc::new(Pool::new(8));
        registry.register(1, &first);
        registry.register(1, &first);
        registry.register(1, &other);
        assert_eq!(registry.live().len(), 2);
        drop(first);
        assert_eq!(registry.live().len(), 1);
        let replacement = Arc::new(Pool::new(8));
        registry.register(1, &replacement);
        let ids: Vec<_> = registry.live().into_iter().map(|(id, _, _)| id).collect();
        assert_eq!(ids, [2, 3]);
    }
}
