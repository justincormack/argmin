// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::dataset::Dataset;
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Delayed {
    latency_ms: u64,
    fail: Option<Op>,
    calls: Arc<Mutex<Vec<(Instant, Op, String)>>>,
}

impl Endpoint for Delayed {
    async fn send(
        &self,
        m: &Manifest,
        op: Op,
        key: &str,
        payload: Option<Vec<u8>>,
        _evidence: Evidence<'_>,
    ) -> Result<Success> {
        self.calls
            .lock()
            .unwrap()
            .push((Instant::now(), op, key.to_owned()));
        if self.latency_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.latency_ms)).await;
        }
        if self.fail == Some(op) {
            return Err("SlowDown".into());
        }
        Ok(Success {
            bytes: if op == Op::Head {
                0
            } else {
                m.dataset.object_bytes
            },
            verified: op == Op::Get && payload.is_some(),
            first_byte: None,
        })
    }
}

fn dataset() -> Manifest {
    Manifest::new(Dataset {
        endpoint: "http://localhost".into(),
        region: "us-east-1".into(),
        bucket: "test".into(),
        objects: 10,
        object_bytes: 100,
        seed: 42,
    })
    .unwrap()
}

fn config() -> Schedule {
    Schedule {
        partition: None,
        mutation_run: None,
        concurrency: 1,
        max_seconds: 2,
        verify_every: 3,
        sample_ms: None,
        max_payload_bytes_per_second: None,
        phases: vec![Phase {
            name: "steady".into(),
            duration_ms: 1000,
            arrivals: 10,
            workload: Workload::PutGet,
        }],
    }
}

fn check_counts(p: &PhaseReport) {
    assert_eq!(
        p.scheduled,
        p.dispatched + p.missed_busy + p.missed_late + p.missed_bandwidth + p.missed_no_live_key
    );
    assert_eq!(p.dispatched, p.completed);
    for histogram in [
        &p.dispatch_delay_us,
        &p.scheduled_to_completion_us,
        &p.dispatch_to_completion_us,
    ] {
        assert_eq!(histogram.values().sum::<u64>(), p.completed);
    }
}

#[test]
fn nonintegral_spacing_and_stalls() {
    let mut phase = config().phases.remove(0);
    phase.arrivals = 3;
    assert_eq!(phase.offset(1).as_nanos(), 333_333_334);
    for i in 1..=3 {
        assert_eq!(phase.due(phase.offset(i)), i);
        assert_eq!(phase.due(phase.offset(i) - Duration::from_nanos(1)), i - 1);
    }
    assert_eq!(phase.due(Duration::from_secs(5)), 3);
}

#[tokio::test(start_paused = true)]
async fn overload_drops_arrivals_without_shifting_deadlines_or_queuing() {
    let m = dataset();
    let cfg = config();
    let endpoint = Delayed {
        latency_ms: 120,
        ..Default::default()
    };
    let start = Instant::now();
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    let p = &report.phases[0];
    check_counts(p);
    assert_eq!(
        (report.peak_in_flight, p.missed_busy, p.completed),
        (1, 6, 4)
    );
    assert!(!report.success());
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls.len(), 8);
    for (pair, ms) in calls.as_chunks::<2>().0.iter().zip([0, 300, 600, 900]) {
        assert_eq!(pair[0].0 - start, Duration::from_millis(ms));
        assert_eq!((pair[0].1, pair[1].1), (Op::Put, Op::Get));
        assert_eq!(pair[0].2, pair[1].2);
    }
    assert_eq!(p.operations[&Op::Get].verified, 4);
    assert!(report.elapsed_us > 1_000_000);
}

#[tokio::test(start_paused = true)]
async fn paused_driver_skips_stale_slots_without_replaying_them() {
    let endpoint = Delayed::default();
    let c = endpoint.clone();
    let handle = tokio::spawn(async move {
        let m = dataset();
        let cfg = config();
        let report = drive(&c, &m, &cfg, sleep_until).await.unwrap();
        report.phases.into_iter().next().unwrap()
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(755)).await;
    let p = handle.await.unwrap();
    check_counts(&p);
    assert!(p.missed_late >= 6);
    assert!(p.completed <= 4);
    assert!(p.dispatch_delay_us.keys().any(|&delay| delay >= 55000));
    assert_ne!(p.scheduled_to_completion_us, p.dispatch_to_completion_us);
}

#[tokio::test(start_paused = true)]
async fn in_flight_work_keeps_original_phase_and_idle_time_is_observed() {
    let m = dataset();
    let mut cfg = config();
    cfg.phases[0].duration_ms = 100;
    cfg.phases[0].arrivals = 1;
    cfg.phases.push(Phase {
        name: "burst".into(),
        duration_ms: 500,
        arrivals: 5,
        workload: Workload::HeadGet,
    });
    cfg.phases.push(Phase {
        name: "idle".into(),
        duration_ms: 700,
        arrivals: 0,
        workload: Workload::HeadGet,
    });
    let endpoint = Delayed {
        latency_ms: 80,
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    for p in &report.phases {
        check_counts(p);
    }
    assert_eq!(report.phases[0].operations[&Op::Put].succeeded, 1);
    assert_eq!(report.phases[1].operations[&Op::Head].succeeded, 2);
    assert_eq!(report.phases[1].missed_busy, 3);
    assert_eq!(report.phases[2].offset_ms, 600);
    assert_eq!(report.elapsed_us, 1_300_000);
}

#[tokio::test(start_paused = true)]
async fn payload_budget_reserves_both_bodies_without_banking_credit() {
    let m = dataset();
    let mut cfg = config();
    cfg.max_payload_bytes_per_second = Some(1000);
    let report = drive(&Delayed::default(), &m, &cfg, sleep_until)
        .await
        .unwrap();
    let p = &report.phases[0];
    check_counts(p);
    assert_eq!((p.completed, p.missed_bandwidth), (5, 5));
}

#[tokio::test(start_paused = true)]
async fn failed_write_retires_worker_and_suppresses_follow_up() {
    let m = dataset();
    let cfg = config();
    let endpoint = Delayed {
        fail: Some(Op::Put),
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    let p = &report.phases[0];
    check_counts(p);
    assert_eq!((report.retired_workers, p.failed, p.missed_busy), (1, 1, 9));
    assert_eq!(p.operations[&Op::Put].errors["SlowDown"], 1);
    assert!(!p.operations.contains_key(&Op::Get));
}

#[tokio::test(start_paused = true)]
async fn final_deadline_bounds_drain() {
    let m = dataset();
    let cfg = config();
    let endpoint = Delayed {
        latency_ms: 5000,
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    let p = &report.phases[0];
    check_counts(p);
    assert_eq!(report.elapsed_us, 2_000_000);
    assert_eq!(p.operations[&Op::Put].errors["Timeout"], 1);
}

#[tokio::test(start_paused = true)]
async fn deadline_between_requests_records_the_terminal_dispatch() {
    let m = dataset();
    for workload in [Workload::PutGet, Workload::HeadGet] {
        let mut cfg = config();
        cfg.mutation_run = Some("a".repeat(32));
        cfg.concurrency = 2;
        cfg.phases[0].workload = workload;
        cfg.phases[0].arrivals = 2;
        // Worker zero starts at 0 and sends its GET at 1.5s. Worker one
        // starts at 0.5s and completes its first request at the deadline.
        let endpoint = Delayed {
            latency_ms: 1500,
            ..Default::default()
        };
        let mut report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
        assert_eq!(report.phases[0].failed, 2);
        assert_eq!(report.phases[0].operations[&Op::Get].errors["Timeout"], 1);
        report.deadline_dispatches.sort_by_key(|d| d.sequence);
        let dispatches = report
            .deadline_dispatches
            .iter()
            .map(|d| (d.sequence, d.worker, d.skipped_get))
            .collect::<Vec<_>>();
        assert_eq!(dispatches, [(0, 0, false), (1, 1, true)]);
    }
}

#[test]
fn invalid_schedules_fail_before_execution() {
    let m = dataset();
    let mut cfg = config();
    cfg.phases[0].duration_ms = 0;
    assert!(cfg.validate(&m).is_err());
    cfg.phases[0].duration_ms = 2_001;
    assert!(cfg.validate(&m).is_err());
    cfg.phases[0].duration_ms = 1_000;
    cfg.phases[0].arrivals = 0;
    assert!(cfg.validate(&m).is_err());
    cfg.phases[0].arrivals = u64::MAX;
    assert!(cfg.validate(&m).is_err());
    cfg.phases[0].arrivals = 1;
    cfg.max_payload_bytes_per_second = Some(0);
    assert!(cfg.validate(&m).is_err());
}

#[tokio::test(start_paused = true)]
async fn multiple_workers_bound_in_flight_and_drain_back_to_steady_rate() {
    let m = dataset();
    let mut cfg = config();
    cfg.concurrency = 3;
    cfg.max_seconds = 5;
    cfg.phases[0].arrivals = 100;
    cfg.phases.push(Phase {
        name: "recover".into(),
        duration_ms: 2000,
        arrivals: 4,
        workload: Workload::HeadGet,
    });
    let endpoint = Delayed {
        latency_ms: 90,
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    assert_eq!(report.peak_in_flight, 3);
    for p in &report.phases {
        check_counts(p);
    }
    assert!(report.phases[0].missed_busy > 0);
    assert!(report.phases[1].completed >= 3);
    assert_eq!(report.phases[1].failed, 0);
}

#[tokio::test(start_paused = true)]
async fn mixed_phases_preserve_action_counts_and_individual_request_totals() {
    let m = dataset();
    let mut cfg = config();
    cfg.phases[0].workload = Workload::Mix(Profile::Churn);
    cfg.phases.push(Phase {
        name: "read".into(),
        duration_ms: 500,
        arrivals: 5,
        workload: Workload::PutGet,
    });
    let report = drive(&Delayed::default(), &m, &cfg, sleep_until)
        .await
        .unwrap();
    assert!(report.success());
    for (phase, total) in report.phases.iter().zip([10, 10]) {
        check_counts(phase);
        assert_eq!(
            phase
                .operations
                .values()
                .map(|stats| stats.completed)
                .sum::<u64>(),
            total
        );
    }
    assert_eq!(report.phases[1].operations[&Op::Get].verified, 5);
}

#[tokio::test(start_paused = true)]
async fn timeline_separates_due_dispatch_and_response_including_drain() {
    let m = dataset();
    let mut cfg = config();
    cfg.sample_ms = Some(100);
    let endpoint = Delayed {
        latency_ms: 120,
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    let value = serde_json::to_value(&report).unwrap();
    let bins = value["timeline"]["bins"].as_array().unwrap();
    assert_eq!(bins.len(), 12);
    assert_eq!(bins[0]["dispatched"], 1);
    assert_eq!(bins[0]["completed"], 0);
    assert_eq!(bins[1]["missed"], 1);
    assert_eq!(bins[1]["operations"]["PUT"]["completed"], 1);
    assert_eq!(bins[2]["operations"]["GET"]["completed"], 1);
    assert_eq!(bins[11]["scheduled"], 0);
    assert_eq!(bins[11]["completed"], 1);
    for (k, total) in [
        ("scheduled", 10),
        ("missed", 6),
        ("completed", 4),
        ("dispatched", 4),
    ] {
        assert_eq!(
            bins.iter().map(|b| b[k].as_u64().unwrap()).sum::<u64>(),
            total
        );
    }
}

#[tokio::test(start_paused = true)]
async fn timeline_fractional_intervals_and_phase_boundary_share_one_bin() {
    let m = dataset();
    let mut cfg = config();
    cfg.sample_ms = Some(600);
    cfg.phases[0].arrivals = 3;
    cfg.phases.push(Phase {
        name: "step".into(),
        duration_ms: 1000,
        arrivals: 4,
        workload: Workload::HeadGet,
    });
    let report = drive(&Delayed::default(), &m, &cfg, sleep_until)
        .await
        .unwrap();
    let value = serde_json::to_value(&report).unwrap();
    let bins = value["timeline"]["bins"].as_array().unwrap();
    assert_eq!(bins.len(), 4);
    for (b, n) in bins.iter().zip([2, 2, 3, 0]) {
        assert_eq!(b["scheduled"], n);
        assert_eq!(b["missed"], 0);
    }
    cfg.sample_ms = Some(0);
    assert!(cfg.validate(&m).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dense_arrivals_leave_cleanup_free_to_run() {
    let mut cfg = config();
    cfg.phases[0].arrivals = 1000;
    cfg.phases[0].workload = Workload::HeadGet;
    let endpoint = Delayed {
        latency_ms: 5,
        ..Default::default()
    };
    let m = dataset();
    let (report, cleanup) = scheduled_with_cleanup(
        &endpoint,
        &m,
        &cfg,
        Instant::now() + Duration::from_millis(100),
        async { tokio::time::sleep(Duration::from_millis(300)).await },
    )
    .await
    .unwrap();

    // A single worker is deliberately saturated. Only issued requests count.
    check_counts(&report.phases[0]);
    assert!(cleanup.overlapping_requests > 0);
    assert!(endpoint
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(at, _, _)| *at >= cleanup.finished));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cleanup_in_idle_phase_has_no_foreground_overlap() {
    let mut cfg = config();
    cfg.phases[0].arrivals = 1;
    cfg.phases[0].workload = Workload::HeadGet;
    cfg.phases.insert(
        0,
        Phase {
            name: "idle".into(),
            duration_ms: 500,
            arrivals: 0,
            workload: Workload::HeadGet,
        },
    );
    let m = dataset();
    let endpoint = Delayed::default();
    let (report, cleanup) = scheduled_with_cleanup(
        &endpoint,
        &m,
        &cfg,
        Instant::now() + Duration::from_millis(100),
        async { tokio::time::sleep(Duration::from_millis(10)).await },
    )
    .await
    .unwrap();

    assert!(report.success());
    assert!(endpoint.calls.lock().unwrap()[0].0 >= cleanup.finished);
    assert_eq!(cleanup.overlapping_requests, 0);
}

#[test]
fn cleanup_window_intersects_only_active_request_time() {
    let start = Instant::now();
    let before = start - Duration::from_millis(1);
    let end = start + Duration::from_millis(1);
    let after = end + Duration::from_millis(1);
    let window = Window {
        start: Some(start),
        end: Some(end),
    };
    assert!(!window.overlaps(before, start));
    assert!(!window.overlaps(end, after));
    assert!(window.overlaps(before, after));
    assert!(window.overlaps(start, end));
}

#[test]
fn partitions_cover_each_aggregate_slot_once_even_across_sparse_phases() {
    for clients in 1..=8 {
        let mut base = 0;
        for arrivals in [2, 0, 1, 17, 103, 4] {
            let mut slots = vec![];
            for index in 0..clients {
                let mut cfg = config();
                cfg.partition = Some(Partition {
                    index,
                    clients,
                    start_unix_us: 0,
                    mix_seed: 42,
                });
                let share = cfg.share(base);
                for local in 0..share.before(arrivals) {
                    let slot = share.global(local);
                    assert_eq!((base + slot) % clients, index);
                    assert_eq!(share.before(slot), local);
                    slots.push(slot);
                }
            }
            slots.sort_unstable();
            assert_eq!(slots, (0..arrivals).collect::<Vec<_>>());
            base += arrivals;
        }
    }
}

#[test]
fn partition_timeline_sums_to_original_fractional_bins() {
    let mut cfg = config();
    cfg.sample_ms = Some(600);
    cfg.phases[0].arrivals = 3;
    cfg.phases.push(Phase {
        name: "step".into(),
        duration_ms: 1000,
        arrivals: 4,
        workload: Workload::HeadGet,
    });
    let mut bins = [0; 4];
    for index in 0..3 {
        cfg.partition = Some(Partition {
            index,
            clients: 3,
            start_unix_us: 0,
            mix_seed: 42,
        });
        let start = Instant::now();
        let mut timeline = Timeline::new(start, 600).unwrap();
        timeline
            .finish(&cfg, start + Duration::from_secs(2))
            .unwrap();
        let value = serde_json::to_value(&timeline).unwrap();
        for (i, n) in bins.iter_mut().enumerate() {
            *n += value["bins"][i]["scheduled"].as_u64().unwrap();
        }
    }
    assert_eq!(bins, [2, 2, 3, 0]);
}

#[tokio::test]
async fn partition_requires_valid_identity_timeline_and_future_start() {
    let mut cfg = config();
    cfg.partition = Some(Partition {
        index: 1,
        clients: 1,
        start_unix_us: 1,
        mix_seed: 42,
    });
    let m = dataset();
    assert!(cfg.validate(&m).is_err());
    cfg.sample_ms = Some(100);
    assert!(cfg.validate(&m).is_err());
    cfg.partition.as_mut().unwrap().clients = 2;
    cfg.validate(&m).unwrap();
    assert!(cfg.start().await.is_err());
}

#[tokio::test(start_paused = true)]
async fn mutation_numbers_include_missed_slots_and_only_record_write_outcomes() {
    let m = dataset();
    let mut cfg = config();
    let run = "a".repeat(32);
    cfg.mutation_run = Some(run.clone());
    let endpoint = Delayed {
        latency_ms: 120,
        ..Default::default()
    };
    let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
    let attempts = report.mutations.unwrap();
    assert_eq!(attempts.len(), 4);
    for (attempt, seq) in attempts.iter().zip([0, 3, 6, 9]) {
        assert_eq!(attempt.sequence, seq);
        assert_eq!(attempt.id, format!("{run}-{seq}"));
        assert_eq!(attempt.error, None);
    }
    for fail in [Op::Put, Op::Get] {
        let endpoint = Delayed {
            fail: Some(fail),
            ..Default::default()
        };
        let report = drive(&endpoint, &m, &cfg, sleep_until).await.unwrap();
        let attempts = report.mutations.unwrap();
        assert_eq!(attempts.len(), if fail == Op::Put { 1 } else { 10 });
        assert_eq!(attempts[0].op, Op::Put);
        assert_eq!(
            attempts[0].error.as_deref(),
            (fail == Op::Put).then_some("SlowDown")
        );
    }
}

#[test]
fn mutation_recording_is_opt_in_and_bounded() {
    let m = dataset();
    let mut cfg = config();
    assert!(serde_json::to_value(&cfg)
        .unwrap()
        .get("mutation_run")
        .is_none());
    for invalid in ["a".repeat(31), "A".repeat(32), "g".repeat(32)] {
        cfg.mutation_run = Some(invalid);
        assert!(cfg.validate(&m).is_err());
    }
    cfg.mutation_run = Some("a".repeat(32));
    cfg.phases[0].arrivals = 100_000;
    cfg.validate(&m).unwrap();
    cfg.phases[0].arrivals += 1;
    assert!(cfg.validate(&m).is_err());
}

#[test]
fn identical_overwrites_have_distinguishable_generations() {
    s3_tests::RT.block_on(async {
        let (_server, m, c) = crate::tests::setup().await;
        let key = m.key(0);
        let run = "a".repeat(32);
        let mut previous = None;
        let mut requests = std::collections::HashSet::new();
        for seq in 0..2 {
            let mut attempt = Attempt::new(&run, seq, 0, Op::Put);
            request(
                &c,
                &m,
                Op::Put,
                &key,
                Some(m.payload(0)),
                Evidence::Write(&mut attempt),
            )
            .await
            .unwrap();
            assert!(requests.insert(attempt.request_id.unwrap()));
            for op in [Op::Get, Op::Head] {
                let payload = (op == Op::Get).then(|| m.payload(0));
                request(
                    &c,
                    &m,
                    op,
                    &key,
                    payload.clone(),
                    Evidence::Read(Some(&attempt.id)),
                )
                .await
                .unwrap();
                assert_eq!(
                    request(
                        &c,
                        &m,
                        op,
                        &key,
                        payload,
                        Evidence::Read(previous.as_deref())
                    )
                    .await
                    .err()
                    .as_deref(),
                    Some("MutationMismatch")
                );
            }
            previous = Some(attempt.id);
        }
        let mut delete = Attempt::new(&run, 2, 0, Op::Delete);
        request(&c, &m, Op::Delete, &key, None, Evidence::Write(&mut delete))
            .await
            .unwrap();
        assert!(requests.insert(delete.request_id.unwrap()));
    });
}
