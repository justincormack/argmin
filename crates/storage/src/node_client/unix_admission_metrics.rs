// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Pool identity is process-local. A node can have several independent
//! clients, while clients sharing one permit pool must be counted only once.

use super::{
    LeaseKind, UnixStorageNodeRpcAdmission as Pool, UnixStorageNodeRpcAdmissionClass as Class,
};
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
    pub fn admit(&mut self, elapsed: Duration, waited: bool) {
        self.admitted += 1;
        self.admission_time += elapsed;
        self.waited += u64::from(waited);
    }

    pub fn finish(&mut self, elapsed: Duration) {
        self.finished += 1;
        self.hold_time += elapsed;
    }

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
    pub(crate) fn write_metrics(&self, body: &mut String, node: u32, id: u64) {
        // Snapshot occupancy, feedback limits and counters under one lock.
        let s = *self.active.lock().unwrap_or_else(|e| e.into_inner());
        let labels = format!("node_id=\"{node}\",pool_id=\"{id}\"");
        for (name, value) in [
            ("limit", self.limit),
            ("active", s.total_sessions),
            ("shared_limit", self.non_reserved_limit),
            ("shared_active", s.non_reserved()),
            ("lease_active", s.object_payload_leases()),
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
        s.metadata.write(body, &labels);
        let rpc = CLASSES.into_iter().map(|class| {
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
            (
                class.as_str(),
                active,
                limit,
                self.wait_timeout_for_class(class),
                s.timing[class as usize],
            )
        });
        let leases = [
            ("broad_lease", LeaseKind::BroadSnapshot),
            ("shard_lease", LeaseKind::ShardLocations),
        ]
        .into_iter()
        .map(|(name, kind)| {
            let lease = s.leases[kind as usize];
            (
                name,
                lease.active,
                self.lease_limit(kind),
                self.wait_timeout,
                lease.timing,
            )
        });
        for (class, active, limit, budget, t) in rpc.chain(leases) {
            for (name, value) in [
                ("active", active as u128),
                ("limit", limit as u128),
                ("waiting", t.waiting as u128),
                ("budget_us", budget.as_micros()),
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
                    "storage_rpc_pool_{name}{{{labels},class=\"{class}\"}} {value}"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::super::{
        UnixStorageNodeObjectPayloadLeaseAdmissionAcquire as LeaseAcquire,
        UnixStorageNodeObjectPayloadLeaseAdmissionPermit as LeasePermit,
        UnixStorageNodeRpcAdmissionAcquire as Acquire, UnixStorageNodeRpcAdmissionSettings,
    };

    fn acquire_lease(pool: &Arc<Pool>, kind: LeaseKind) -> LeasePermit {
        match pool.acquire_object_payload_lease(kind) {
            LeaseAcquire::Acquired(permit) => permit,
            LeaseAcquire::TimedOut => panic!("unexpected lease timeout"),
        }
    }

    #[test]
    fn broad_lease_waits_for_shard_capacity_and_records_release() {
        let pool = Arc::new(Pool::new_with_settings(
            UnixStorageNodeRpcAdmissionSettings {
                limit: 8,
                wait_timeout: Duration::from_secs(10),
                control_wait_timeout: Duration::from_secs(10),
            },
        ));
        let mut shards: Vec<_> = (0..pool.object_payload_broad_admission_limit)
            .map(|_| acquire_lease(&pool, LeaseKind::ShardLocations))
            .collect();
        let waiter = Arc::clone(&pool);
        let handle = std::thread::spawn(move || acquire_lease(&waiter, LeaseKind::BroadSnapshot));
        let broad = || pool.active.lock().unwrap().leases[LeaseKind::BroadSnapshot as usize];
        while broad().timing.waiting == 0 {
            assert!(!handle.is_finished(), "broad lease did not wait");
            std::thread::yield_now();
        }
        drop(shards.pop());
        let permit = handle.join().unwrap();
        assert_eq!(broad().active, 1);
        assert_eq!(broad().timing.waiting, 0);
        assert_eq!(broad().timing.waited, 1);
        assert!(!broad().timing.admission_time.is_zero());
        drop(permit);
        drop(shards);
        let mut body = String::new();
        pool.write_metrics(&mut body, 7, 9);
        for (class, count) in [
            ("broad_lease", 1),
            ("shard_lease", pool.object_payload_broad_admission_limit),
        ] {
            for (field, expected) in [
                ("active", 0),
                ("admitted_total", count),
                ("finished_total", count),
            ] {
                let line = format!(
                    r#"storage_rpc_pool_{field}{{node_id="7",pool_id="9",class="{class}"}} {expected}"#
                );
                assert!(body.lines().any(|s| s == line), "{line}");
            }
        }
    }

    #[test]
    fn lease_timeouts_record_first_limit_without_acquiring_a_permit() {
        let pool = Arc::new(Pool::new_with_settings(
            UnixStorageNodeRpcAdmissionSettings {
                limit: 8,
                wait_timeout: Duration::ZERO,
                control_wait_timeout: Duration::from_secs(10),
            },
        ));
        let _shards: Vec<_> = (0..pool.object_payload_lease_limit)
            .map(|_| acquire_lease(&pool, LeaseKind::ShardLocations))
            .collect();
        let blocked = || {
            assert!(matches!(
                pool.acquire_object_payload_lease(LeaseKind::BroadSnapshot),
                LeaseAcquire::TimedOut
            ))
        };
        blocked();
        let hold = |class| match pool.acquire(class) {
            Acquire::Acquired { permit, .. } => permit,
            Acquire::TimedOut { .. } => panic!("unexpected timeout"),
        };
        let _progress = hold(Class::Progress);
        blocked();
        let _control = [hold(Class::Control), hold(Class::Control)];
        blocked();
        let t = pool.active.lock().unwrap().leases[LeaseKind::BroadSnapshot as usize].timing;
        assert_eq!((t.class_full, t.shared_full, t.total_full), (1, 1, 1));
        assert_eq!((t.admitted, t.waiting, t.deadline), (0, 0, 0));
    }

    #[test]
    fn snapshot_tracks_feedback_limits_and_distinguishes_deadline_from_capacity() {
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
