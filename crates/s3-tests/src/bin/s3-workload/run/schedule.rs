// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use aws_sdk_s3::Client;
use serde::{Deserialize, Serialize};
use tokio::{
    task::JoinSet,
    time::{sleep_until, timeout_at, Instant},
};

mod timeline;
use super::{mutation::Attempt, request, Evidence, Metrics, Op, Profile, Slot, Success, Worker};
use crate::{
    dataset::{Manifest, Stream},
    stats::record_time,
    Result, TIMEOUT,
};
use timeline::Timeline;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    concurrency: usize,
    verify_every: u64,
    max_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    sample_ms: Option<u64>,
    max_payload_bytes_per_second: Option<u64>,
    phases: Vec<Phase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition: Option<Partition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mutation_run: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Partition {
    index: u64,
    clients: u64,
    start_unix_us: u64,
    mix_seed: u64,
}

// Keep the original aggregate grid, including the expiry of each slot. Rotate
// the first client across phases so small phases do not all favor client zero.
#[derive(Clone, Copy)]
struct Share {
    first: u64,
    stride: u64,
}

impl Share {
    fn global(self, local: u64) -> u64 {
        self.first + local * self.stride
    }

    // Number of assigned slots strictly before the aggregate index.
    fn before(self, index: u64) -> u64 {
        index.saturating_sub(self.first).div_ceil(self.stride)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Phase {
    name: String,
    duration_ms: u64,
    arrivals: u64,
    workload: Workload,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Workload {
    Mix(Profile),
    PutGet,
    HeadGet,
}

impl Schedule {
    fn share(&self, base: u64) -> Share {
        match &self.partition {
            Some(p) => Share {
                first: (p.index + p.clients - base % p.clients) % p.clients,
                stride: p.clients,
            },
            None => Share {
                first: 0,
                stride: 1,
            },
        }
    }

    async fn start(&self) -> Result<Instant> {
        let Some(p) = &self.partition else {
            return Ok(Instant::now());
        };
        let now = Instant::now();
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?;
        let delay = Duration::from_micros(p.start_unix_us)
            .checked_sub(wall)
            .ok_or("partition missed start during preflight")?;
        if delay > Duration::from_secs(300) {
            return Err("partition start more than five minutes away".into());
        }
        let target = now + delay;
        wait_for_arrival(target).await;
        Ok(target)
    }

    pub fn validate(&self, m: &Manifest) -> Result<()> {
        if let Some(p) = &self.partition {
            if !(1..=256).contains(&p.clients) || p.index >= p.clients || self.sample_ms.is_none() {
                return Err("invalid partition or missing sample_ms".into());
            }
        }
        if !(1..=256).contains(&self.concurrency)
            || self.concurrency > m.dataset.objects
            || self.concurrency * m.dataset.object_bytes > 256 * 1024 * 1024
            || self.verify_every == 0
            || !(1..=86400).contains(&self.max_seconds)
            || self.max_payload_bytes_per_second == Some(0)
        {
            return Err(
                "invalid schedule concurrency, payload budget, sample interval or deadline".into(),
            );
        }
        if !(1..=1024).contains(&self.phases.len()) {
            return Err("expected 1..1024 phases".into());
        }
        if let Some(ms) = self.sample_ms {
            if !(50..=60000).contains(&ms) || (self.max_seconds * 1000).div_ceil(ms) > 10000 {
                return Err(
                    "expected sample_ms from 50 to 60000 and at most 10000 intervals".into(),
                );
            }
        }
        let mut duration = 0;
        let mut count = 0;
        for phase in &self.phases {
            if phase.name.is_empty()
                || !(1..=86_400_000).contains(&phase.duration_ms)
                || phase.arrivals > 1_000_000_000
            {
                return Err("invalid phase name, duration or arrival count".into());
            }
            duration += phase.duration_ms;
            count += phase.arrivals;
        }
        if let Some(id) = &self.mutation_run {
            if id.len() != 32
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || count > 100_000
            {
                return Err("mutation recording requires a 32-digit lowercase hex run ID and at most 100000 arrivals".into());
            }
        }
        if duration > self.max_seconds * 1000 || !(1..=1_000_000_000).contains(&count) {
            return Err("invalid total arrivals or phases exceed max_seconds".into());
        }
        Ok(())
    }
}

// The ith arrival owns [ceil(i*duration/count), ceil((i+1)*duration/count)).
// Invert that expression to skip an arbitrary scheduler stall in constant time.
impl Phase {
    fn offset(&self, i: u64) -> Duration {
        let nanos = (u128::from(self.duration_ms) * 1_000_000 * u128::from(i))
            .div_ceil(u128::from(self.arrivals));
        Duration::from_nanos(nanos as u64)
    }

    fn due(&self, elapsed: Duration) -> u64 {
        (elapsed.as_nanos() * u128::from(self.arrivals)
            / (u128::from(self.duration_ms) * 1_000_000))
            .min(u128::from(self.arrivals)) as u64
    }
}

#[derive(Default, Serialize)]
struct PhaseReport {
    name: String,
    offset_ms: u64,
    scheduled: u64,
    missed_late: u64,
    missed_busy: u64,
    missed_bandwidth: u64,
    missed_no_live_key: u64,
    dispatched: u64,
    completed: u64,
    failed: u64,
    dispatch_delay_us: BTreeMap<u64, u64>,
    scheduled_to_completion_us: BTreeMap<u64, u64>,
    dispatch_to_completion_us: BTreeMap<u64, u64>,
    operations: Metrics,
}

#[derive(Serialize)]
struct Dispatch {
    sequence: u64,
    worker: usize,
    skipped_get: bool,
}

#[derive(Serialize)]
pub struct Report<'a> {
    manifest: &'a Manifest,
    config: &'a Schedule,
    elapsed_us: u128,
    peak_in_flight: usize,
    deleted_slots: usize,
    retired_workers: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeline: Option<Timeline>,
    phases: Vec<PhaseReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mutations: Option<Vec<Attempt>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    deadline_dispatches: Vec<Dispatch>,
}

impl Report<'_> {
    pub fn success(&self) -> bool {
        self.phases
            .iter()
            .all(|p| p.scheduled == p.completed && p.failed == 0)
    }
}

pub(crate) trait Endpoint: Clone + Send + Sync + 'static {
    fn send(
        &self,
        m: &Manifest,
        op: Op,
        key: &str,
        payload: Option<Vec<u8>>,
        evidence: Evidence<'_>,
    ) -> impl Future<Output = Result<Success>> + Send;
}

impl Endpoint for Client {
    async fn send(
        &self,
        m: &Manifest,
        op: Op,
        key: &str,
        payload: Option<Vec<u8>>,
        evidence: Evidence<'_>,
    ) -> Result<Success> {
        request(self, m, op, key, payload, evidence).await
    }
}

struct Arrival {
    mutation_run: Option<Arc<str>>,
    sequence: u64,
    phase: usize,
    due: Instant,
    expires: Instant,
    deadline: Instant,
    slot: Slot,
    follow_get: bool,
    verify_every: u64,
}

struct RequestSample {
    op: Op,
    started: Instant,
    finished: Instant,
    outcome: Result<Success>,
}

struct Completion {
    sequence: u64,
    index: usize,
    skipped_get: bool,
    mutation: Option<Attempt>,
    worker: Worker,
    phase: usize,
    due: Instant,
    dispatched: Option<Instant>,
    finished: Instant,
    requests: Vec<RequestSample>,
    failed: bool,
    retire: bool,
}

impl Arrival {
    async fn execute(
        self,
        worker: Worker,
        endpoint: impl Endpoint,
        m: Arc<Manifest>,
    ) -> Completion {
        let mut result = Completion {
            sequence: self.sequence,
            index: self.slot.index,
            skipped_get: false,
            mutation: None,
            worker,
            phase: self.phase,
            due: self.due,
            dispatched: None,
            finished: self.due,
            requests: Vec::with_capacity(if self.follow_get { 2 } else { 1 }),
            failed: false,
            retire: false,
        };
        let key = m.key(self.slot.index);
        let first = self.slot.op;
        for op in std::iter::once(first).chain(self.follow_get.then_some(Op::Get)) {
            let verify =
                op == Op::Get && (self.follow_get || result.worker.sample(op, self.verify_every));
            let payload = (op == Op::Put || verify).then(|| m.payload(self.slot.index));
            let evidence = match (&self.mutation_run, op) {
                (Some(run), Op::Put | Op::Delete) => Evidence::Write(
                    result
                        .mutation
                        .insert(Attempt::new(run, self.sequence, self.slot.index, op)),
                ),
                (Some(_), Op::Get | Op::Head) => Evidence::Read(
                    result
                        .worker
                        .generations
                        .get(&self.slot.index)
                        .map(String::as_str),
                ),
                _ => Evidence::Disabled,
            };
            let now = Instant::now();
            if result.dispatched.is_none() && now >= self.expires {
                break;
            }
            if now >= self.deadline {
                result.skipped_get = result.dispatched.is_some();
                result.failed = true;
                break;
            }
            result.dispatched.get_or_insert(now);
            let outcome = timeout_at(
                self.deadline.min(now + TIMEOUT),
                endpoint.send(&m, op, &key, payload, evidence),
            )
            .await
            .unwrap_or_else(|_| Err("Timeout".into()));
            result.finished = Instant::now();
            result.failed = outcome.is_err();
            if let Some(attempt) = result.mutation.as_mut().filter(|a| a.op == op) {
                attempt.error = outcome.as_ref().err().cloned();
                if !result.failed {
                    if op == Op::Put {
                        result
                            .worker
                            .generations
                            .insert(self.slot.index, attempt.id.clone());
                    } else {
                        result.worker.generations.remove(&self.slot.index);
                    }
                }
            }
            result.requests.push(RequestSample {
                op,
                started: now,
                finished: result.finished,
                outcome,
            });
            if result.failed {
                result.retire = matches!(op, Op::Put | Op::Delete);
                break;
            }
            if op == first {
                result.worker.commit(self.slot);
            }
        }
        result.finished = Instant::now();
        result
    }
}

struct Pool<F> {
    observe: F,
    idle: VecDeque<Worker>,
    tasks: JoinSet<Completion>,
}

impl<F: FnMut(Instant, Instant)> Pool<F> {
    fn finish(
        &mut self,
        report: &mut Report<'_>,
        done: std::result::Result<Completion, tokio::task::JoinError>,
    ) -> Result<()> {
        let done = done.map_err(|_| "workload task failed")?;
        let phase = &mut report.phases[done.phase];
        if let Some(sent) = done.dispatched {
            phase.dispatched += 1;
            phase.completed += 1;
            phase.failed += u64::from(done.failed);
            record_time(&mut phase.dispatch_delay_us, sent - done.due);
            record_time(
                &mut phase.scheduled_to_completion_us,
                done.finished - done.due,
            );
            record_time(&mut phase.dispatch_to_completion_us, done.finished - sent);
            if let Some(t) = report.timeline.as_mut() {
                t.observe(&done, sent);
            }
            if report.mutations.is_some() {
                report.deadline_dispatches.push(Dispatch {
                    sequence: done.sequence,
                    worker: done.index % report.config.concurrency,
                    skipped_get: done.skipped_get,
                });
            }
            if let Some(attempt) = done.mutation {
                report
                    .mutations
                    .as_mut()
                    .expect("recording enabled")
                    .push(attempt);
            }
            for req in done.requests {
                (self.observe)(req.started, req.finished);
                phase
                    .operations
                    .entry(req.op)
                    .or_default()
                    .record(req.finished - req.started, req.outcome);
            }
        } else {
            phase.missed_late += 1;
        }
        if done.retire {
            report.retired_workers += 1;
            report.deleted_slots += done.worker.vacant.len();
        } else {
            self.idle.push_back(done.worker);
        }
        Ok(())
    }
}

pub async fn scheduled<'a>(
    c: &Client,
    m: &'a Manifest,
    config: &'a Schedule,
) -> Result<Report<'a>> {
    drive(c, m, config, wait_for_arrival).await
}

// Request samples can reach the coordinator long after cleanup ends. Compare
// the original SDK intervals, including requests in flight at the trigger.
#[derive(Default)]
struct Window {
    start: Option<Instant>,
    end: Option<Instant>,
}

impl Window {
    fn overlaps(&self, started: Instant, finished: Instant) -> bool {
        self.start.is_some_and(|start| start < finished) && self.end.is_none_or(|end| started < end)
    }
}

pub struct Cleanup<T> {
    pub triggered: Instant,
    pub finished: Instant,
    pub overlapping_requests: u64,
    pub result: T,
}

pub async fn scheduled_with_cleanup<'a, T: Send + 'static>(
    endpoint: &impl Endpoint,
    m: &'a Manifest,
    config: &'a Schedule,
    trigger_at: Instant,
    cleanup: impl Future<Output = T> + Send + 'static,
) -> Result<(Report<'a>, Cleanup<T>)> {
    let window = Arc::new(Mutex::new(Window::default()));
    let task_window = Arc::clone(&window);
    // Dense arrival schedules can block the coordinator continuously. The
    // cleanup timer and the cleanup work must be polled independently.
    let task = tokio::spawn(async move {
        sleep_until(trigger_at).await;
        let triggered = *task_window.lock().unwrap().start.insert(Instant::now());
        let result = cleanup.await;
        let finished = *task_window.lock().unwrap().end.insert(Instant::now());
        (triggered, finished, result)
    });
    let mut overlapping_requests = 0;
    let report = drive_observed(
        endpoint,
        m,
        config,
        wait_for_arrival,
        |started, finished| {
            if window.lock().unwrap().overlaps(started, finished) {
                overlapping_requests += 1;
            }
        },
    )
    .await;
    let (triggered, finished, result) = task.await.map_err(|e| e.to_string())?;
    Ok((
        report?,
        Cleanup {
            triggered,
            finished,
            overlapping_requests,
            result,
        },
    ))
}

// Tokio timers have millisecond granularity. Use the blocking region only
// for the final short wait on the coordinator. S3 tasks run on the pool.
async fn wait_for_arrival(due: Instant) {
    const MARGIN: Duration = Duration::from_millis(2);
    if due.saturating_duration_since(Instant::now()) > MARGIN {
        sleep_until(due - MARGIN).await;
    }
    if Instant::now() < due {
        tokio::task::block_in_place(|| {
            std::thread::sleep(due.saturating_duration_since(Instant::now()))
        });
    }
}

async fn drive<'a, F: Future<Output = ()>>(
    endpoint: &impl Endpoint,
    m: &'a Manifest,
    config: &'a Schedule,
    wait: impl Fn(Instant) -> F,
) -> Result<Report<'a>> {
    drive_observed(endpoint, m, config, wait, |_, _| {}).await
}

async fn drive_observed<'a, F: Future<Output = ()>>(
    endpoint: &impl Endpoint,
    m: &'a Manifest,
    config: &'a Schedule,
    wait: impl Fn(Instant) -> F,
    observe: impl FnMut(Instant, Instant),
) -> Result<Report<'a>> {
    config.validate(m)?;
    let mut pool = Pool {
        observe,
        idle: (0..config.concurrency)
            .map(|i| Worker::new(m, config.concurrency, i))
            .collect(),
        tasks: JoinSet::new(),
    };
    let mut report = Report {
        manifest: m,
        config,
        elapsed_us: 0,
        peak_in_flight: 0,
        deleted_slots: 0,
        retired_workers: 0,
        timeline: None,
        phases: Vec::new(),
        deadline_dispatches: Vec::new(),
        mutations: config.mutation_run.as_ref().map(|_| Vec::new()),
    };
    let manifest = Arc::new(m.clone());
    let mutation_run = config.mutation_run.as_deref().map(Arc::<str>::from);
    let start = config.start().await?;
    if let Some(ms) = config.sample_ms {
        report.timeline = Some(Timeline::new(start, ms)?);
    }
    let deadline = start + Duration::from_secs(config.max_seconds);
    let mut phase_start = start;
    let mut payload_ready = start;
    let mix_seed = config
        .partition
        .as_ref()
        .map_or(m.dataset.seed, |p| p.mix_seed);
    let mut phase_base = 0;
    for (phase, spec) in config.phases.iter().enumerate() {
        let share = config.share(phase_base);
        let scheduled = share.before(spec.arrivals);
        report.phases.push(PhaseReport {
            name: spec.name.clone(),
            offset_ms: (phase_start - start).as_millis() as u64,
            scheduled,
            ..Default::default()
        });
        let mut next = 0;
        while next < scheduled {
            wait(phase_start + spec.offset(share.global(next))).await;
            while let Some(done) = pool.tasks.try_join_next() {
                pool.finish(&mut report, done)?;
            }
            let now = Instant::now();
            let index = spec.due(now - phase_start);
            let stats = &mut report.phases[phase];
            let expired = share.before(index);
            stats.missed_late += expired - next;
            next = expired;
            if next == scheduled || share.global(next) != index {
                // The current slot belongs to a different generator.
                continue;
            }
            next += 1;
            if pool.idle.is_empty() {
                stats.missed_busy += 1;
                continue;
            }
            // Bind the operation to the arrival number. Slow responses and
            // dropped arrivals must not shift the rest of the offered mix.
            let op = match spec.workload {
                Workload::Mix(profile) => {
                    profile.choose(Stream(mix_seed ^ (phase_base + index)).word() % 100)
                }
                Workload::PutGet => Op::Put,
                Workload::HeadGet => Op::Head,
            };
            let Some(position) = pool
                .idle
                .iter()
                .position(|w| !w.live.is_empty() || !matches!(spec.workload, Workload::HeadGet))
            else {
                stats.missed_no_live_key += 1;
                continue;
            };
            let mut worker = pool.idle.remove(position).expect("idle position");
            let slot = worker.select(op);
            let follow_get = !matches!(spec.workload, Workload::Mix(_));
            // Reserve application payload when admitting the whole workflow.
            // Idle time never accumulates credits for a later burst.
            let bodies = u64::from(matches!(slot.op, Op::Get | Op::Put)) + u64::from(follow_get);
            if let Some(rate) = config.max_payload_bytes_per_second.filter(|_| bodies > 0) {
                if now < payload_ready {
                    stats.missed_bandwidth += 1;
                    pool.idle.push_back(worker);
                    continue;
                }
                let nanos = (bodies * m.dataset.object_bytes as u64 * 1_000_000_000).div_ceil(rate);
                payload_ready = now + Duration::from_nanos(nanos);
            }
            let arrival = Arrival {
                mutation_run: mutation_run.clone(),
                sequence: phase_base + index,
                phase,
                due: phase_start + spec.offset(index),
                expires: phase_start + spec.offset(index + 1),
                deadline,
                slot,
                follow_get,
                verify_every: config.verify_every,
            };
            pool.tasks
                .spawn(arrival.execute(worker, endpoint.clone(), manifest.clone()));
            report.peak_in_flight = report.peak_in_flight.max(pool.tasks.len());
        }
        phase_base += spec.arrivals;
        phase_start += Duration::from_millis(spec.duration_ms);
    }
    wait(phase_start).await;
    while let Some(done) = pool.tasks.join_next().await {
        pool.finish(&mut report, done)?;
    }
    report.deleted_slots += pool.idle.iter().map(|w| w.vacant.len()).sum::<usize>();
    let end = Instant::now();
    report.elapsed_us = (end - start).as_micros();
    // Only a skipped follow-up needs the full dispatch history, including
    // read-only actions that would contradict a worker reaching its deadline.
    if !report.deadline_dispatches.iter().any(|d| d.skipped_get) {
        report.deadline_dispatches.clear();
    }
    if let Some(t) = report.timeline.as_mut() {
        t.finish(config, end)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests;
