// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, time::Duration};

use aws_sdk_s3::{operation::RequestId, Client};
use serde::{Deserialize, Serialize};
use tokio::{
    task::JoinSet,
    time::{timeout, Instant},
};

mod mutation;
use mutation::{Evidence, MARKER};
mod observe;
pub use observe::observe;
mod schedule;
pub use schedule::{scheduled, scheduled_with_cleanup, Schedule};

use crate::{
    dataset::{Manifest, Stream},
    failure,
    stats::{Stats, Success},
    Result, TIMEOUT,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    Mixed,
    ReadHeavy,
    WriteHeavy,
    Churn,
    MetadataHeavy,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub profile: Profile,
    pub concurrency: usize,
    pub operations: u64,
    pub max_seconds: u64,
    pub verify_every: u64,
}

impl Config {
    pub fn validate(&self, m: &Manifest) -> Result<()> {
        if !(1..=256).contains(&self.concurrency)
            || self.concurrency > m.dataset.objects
            || !(self.concurrency as u64..=1_000_000_000).contains(&self.operations)
            || !(1..=86400).contains(&self.max_seconds)
            || self.verify_every == 0
        {
            return Err("invalid concurrency, operation count, deadline or sample interval".into());
        }
        if self.concurrency * m.dataset.object_bytes > 256 * 1024 * 1024 {
            return Err("concurrent payloads exceed 256 MiB".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Op {
    Get,
    Head,
    Put,
    Delete,
    List,
}

impl Profile {
    fn choose(self, roll: u64) -> Op {
        let [get, head, put, delete] = match self {
            Self::Mixed => [50, 65, 85, 90],
            Self::ReadHeavy => [80, 90, 95, 97],
            Self::WriteHeavy => [10, 15, 85, 95],
            Self::Churn => [30, 40, 70, 95],
            Self::MetadataHeavy => [10, 50, 55, 60],
        };
        match roll {
            x if x < get => Op::Get,
            x if x < head => Op::Head,
            x if x < put => Op::Put,
            x if x < delete => Op::Delete,
            _ => Op::List,
        }
    }
}

type Metrics = BTreeMap<Op, Stats>;

#[derive(Serialize)]
pub struct Report<'a> {
    manifest: &'a Manifest,
    config: &'a Config,
    pub elapsed_us: u128,
    pub completed: u64,
    pub operations: Metrics,
    pub deleted_slots: usize,
}

impl Report<'_> {
    pub fn success(&self) -> bool {
        self.completed == self.config.operations
            && self.operations.values().all(|s| s.errors.is_empty())
    }
}

// Disjoint strides let each worker choose uniformly from its own live keys
// without synchronizing with other workers or racing their deletes.
struct Worker {
    live: Vec<usize>,
    generations: BTreeMap<usize, String>,
    vacant: Vec<usize>,
    rng: Stream,
    gets: u64,
}

#[derive(Clone, Copy)]
struct Slot {
    op: Op,
    index: usize,
    pos: usize,
    fill: bool,
}

impl Worker {
    fn select(&mut self, choice: Op) -> Slot {
        let op = if self.live.is_empty() {
            Op::Put
        } else {
            choice
        };
        let pos = self.rng.word() as usize % self.live.len().max(1);
        let fill = op == Op::Put && !self.vacant.is_empty();
        let index = if fill {
            *self.vacant.last().unwrap()
        } else {
            self.live[pos]
        };
        Slot {
            op,
            index,
            pos,
            fill,
        }
    }

    fn sample(&mut self, op: Op, every: u64) -> bool {
        let verify = op == Op::Get && self.gets.is_multiple_of(every);
        self.gets += u64::from(op == Op::Get);
        verify
    }

    fn commit(&mut self, slot: Slot) {
        if slot.op == Op::Delete {
            self.vacant.push(self.live.swap_remove(slot.pos));
        }
        if slot.fill {
            self.live.push(self.vacant.pop().unwrap());
        }
    }

    fn new(m: &Manifest, concurrency: usize, id: usize) -> Self {
        Self {
            live: (id..m.dataset.objects).step_by(concurrency).collect(),
            vacant: vec![],
            generations: BTreeMap::new(),
            rng: Stream(m.dataset.seed ^ (id as u64).wrapping_mul(0xd1342543de82ef95)),
            gets: 0,
        }
    }

    async fn run(
        mut self,
        c: Client,
        m: Manifest,
        config: Config,
        count: u64,
        deadline: Instant,
    ) -> (Metrics, usize) {
        let mut stats = Metrics::new();
        for _ in 0..count {
            if Instant::now() >= deadline {
                break;
            }
            let choice = config.profile.choose(self.rng.word() % 100);
            let slot = self.select(choice);
            let op = slot.op;
            let index = slot.index;
            let verify = self.sample(op, config.verify_every);
            let payload = (op == Op::Put || verify).then(|| m.payload(index));
            let key = m.key(index);
            // Preparing a large payload can consume the remaining run budget.
            // Never dispatch a mutation after that budget has expired.
            let start = Instant::now();
            if start >= deadline {
                break;
            }
            let outcome = timeout(
                (deadline - start).min(TIMEOUT),
                request(&c, &m, op, &key, payload, Evidence::Disabled),
            )
            .await
            .unwrap_or_else(|_| Err("Timeout".into()));
            let failed = outcome.is_err();
            stats
                .entry(op)
                .or_default()
                .record(start.elapsed(), outcome);
            if failed {
                // Do not guess whether the server applied a failed mutation.
                if matches!(op, Op::Put | Op::Delete) {
                    break;
                }
                continue;
            }
            self.commit(slot);
        }
        (stats, self.vacant.len())
    }
}

async fn read_body(
    mut response: aws_sdk_s3::operation::get_object::GetObjectOutput,
    object_bytes: usize,
    payload: Option<Vec<u8>>,
    start: Instant,
) -> Result<Success> {
    let mut first_byte = None;
    let mut offset = 0;
    while let Some(chunk) = response.body.next().await {
        let chunk = chunk.map_err(|_| "BodyRead")?;
        if !chunk.is_empty() && first_byte.is_none() {
            first_byte = Some(start.elapsed());
        }
        let end = offset + chunk.len();
        if end > object_bytes
            || payload
                .as_ref()
                .is_some_and(|p| p[offset..end] != chunk[..])
        {
            return Err("PayloadMismatch".into());
        }
        offset = end;
    }
    if offset != object_bytes {
        return Err("LengthMismatch".into());
    }
    Ok(Success {
        bytes: offset,
        verified: payload.is_some(),
        first_byte,
    })
}

async fn request(
    c: &Client,
    m: &Manifest,
    op: Op,
    key: &str,
    payload: Option<Vec<u8>>,
    evidence: Evidence<'_>,
) -> Result<Success> {
    let d = &m.dataset;
    let bucket = &d.bucket;
    match op {
        Op::Get => {
            let start = Instant::now();
            let response = c
                .get_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .map_err(failure)?;
            evidence.check(
                response
                    .metadata()
                    .and_then(|m| m.get(MARKER))
                    .map(String::as_str),
            )?;
            return read_body(response, d.object_bytes, payload, start).await;
        }
        Op::Head => {
            let result = c
                .head_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .map_err(failure)?;
            evidence.check(
                result
                    .metadata()
                    .and_then(|m| m.get(MARKER))
                    .map(String::as_str),
            )?;
            if result.content_length() != Some(d.object_bytes as i64) {
                return Err("LengthMismatch".into());
            }
        }
        Op::Put => {
            let mut put = c
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(payload.expect("PUT payload").into());
            if let Evidence::Write(attempt) = &evidence {
                put = put.metadata(MARKER, &attempt.id);
            }
            let result = put.send().await;
            if let Evidence::Write(attempt) = evidence {
                attempt.request_id = result.request_id().map(str::to_owned);
            }
            result.map_err(failure)?;
            return Ok(Success {
                bytes: d.object_bytes,
                ..Default::default()
            });
        }
        Op::Delete => {
            let result = c.delete_object().bucket(bucket).key(key).send().await;
            if let Evidence::Write(attempt) = evidence {
                attempt.request_id = result.request_id().map(str::to_owned);
            }
            result.map_err(failure)?;
        }
        Op::List => {
            c.list_objects_v2()
                .bucket(bucket)
                .prefix(m.prefix())
                .max_keys(100)
                .send()
                .await
                .map_err(failure)?;
        }
    }
    Ok(Success::default())
}

pub async fn measure<'a>(c: &Client, m: &'a Manifest, config: &'a Config) -> Result<Report<'a>> {
    config.validate(m)?;
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    let deadline = start + Duration::from_secs(config.max_seconds);
    let n = config.concurrency as u64;
    for id in 0..config.concurrency {
        let count = config.operations / n + u64::from((id as u64) < config.operations % n);
        tasks.spawn(Worker::new(m, config.concurrency, id).run(
            c.clone(),
            m.clone(),
            *config,
            count,
            deadline,
        ));
    }
    let mut operations = Metrics::new();
    let mut deleted_slots = 0;
    while let Some(result) = tasks.join_next().await {
        let (stats, deleted) = result.map_err(|_| "workload worker failed")?;
        for (op, values) in stats {
            operations.entry(op).or_default().merge(values);
        }
        deleted_slots += deleted;
    }
    Ok(Report {
        manifest: m,
        config,
        elapsed_us: start.elapsed().as_micros(),
        completed: operations.values().map(|s| s.completed).sum(),
        operations,
        deleted_slots,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_matches_declared_profile_weights() {
        for (profile, expected) in [
            (Profile::Mixed, [50, 15, 20, 5, 10]),
            (Profile::ReadHeavy, [80, 10, 5, 2, 3]),
            (Profile::WriteHeavy, [10, 5, 70, 10, 5]),
            (Profile::Churn, [30, 10, 30, 25, 5]),
            (Profile::MetadataHeavy, [10, 40, 5, 5, 40]),
        ] {
            let counts = [Op::Get, Op::Head, Op::Put, Op::Delete, Op::List]
                .map(|op| (0..100).filter(|&roll| profile.choose(roll) == op).count());
            assert_eq!(counts, expected);
        }
    }
}
