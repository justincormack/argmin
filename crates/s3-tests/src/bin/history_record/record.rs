// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use auth::canonical::sha256_hex;
use s3_history::{Event, Format, History, Outcome, Request};
use serde::Serialize;

use crate::wire::Frontend;

pub const KEYS: [&str; 3] = ["control", "hot-0", "hot-1"];

#[derive(Clone, Copy)]
pub(super) enum Step {
    Put(u64),
    Get,
    Head,
    Delete,
    GetAbsent,
    HeadAbsent,
}

impl Step {
    fn status(self) -> u16 {
        match self {
            Self::Delete => 204,
            Self::GetAbsent | Self::HeadAbsent => 404,
            _ => 200,
        }
    }
}

#[derive(Default)]
struct Log {
    events: Vec<Event>,
    attempts: Vec<Attempt>,
}

#[derive(Serialize)]
pub(super) struct Attempt {
    pub(super) id: u64,
    client: usize,
    finish_event: usize,
    pub(super) start_ns: u64,
    pub(super) end_ns: u64,
    expected_status: u16,
    status: Option<u16>,
    request_id: Option<String>,
    host_id: Option<String>,
    pub(super) issue: Option<&'static str>,
    write_sequence: Option<u64>,
    payload_bytes: Option<usize>,
    pub(super) payload_sha256: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct Coverage {
    pub expected_responses_by_frontend: BTreeMap<String, usize>,
    pub longest_gap_ns: u64,
    pub overlapping_pairs: usize,
    pub racing_keys: BTreeSet<String>,
    pub reads_after_other_frontend_put: usize,
    pub ambiguous_mutations: usize,
    pub failed_attempts: Vec<u64>,
    pub met: bool,
}

#[derive(Serialize)]
pub struct Observations {
    pub(super) attempts: Vec<Attempt>,
    pub coverage: Coverage,
}

// All attempts are polled by the same supervisor. No borrow spans network I/O.
pub struct Recorder<'a> {
    frontends: Vec<Frontend<'a>>,
    bucket: &'a str,
    seed: u64,
    size: usize,
    start: Instant,
    log: RefCell<Log>,
}

impl<'a> Recorder<'a> {
    pub fn new(frontends: Vec<Frontend<'a>>, bucket: &'a str, seed: u64, size: usize) -> Self {
        Self {
            frontends,
            bucket,
            seed,
            size,
            start: Instant::now(),
            log: RefCell::default(),
        }
    }

    fn value(&self, key: &str, sequence: u64) -> Vec<u8> {
        let identity = format!("{}:{}:{key}:{sequence}", self.bucket, self.seed);
        // Distinguish both mixed writes and misplaced blocks within a value.
        let mut block = checksum::sha256::digest(identity.as_bytes());
        let mut bytes = vec![0; self.size];
        for chunk in bytes.chunks_mut(block.len()) {
            chunk.copy_from_slice(&block[..chunk.len()]);
            block = checksum::sha256::digest(&block);
        }
        bytes
    }

    // Prepare both sides of a race before polling either request.
    pub(super) fn attempt<'r>(
        &'r self,
        actor: usize,
        key: &'r str,
        step: Step,
    ) -> impl std::future::Future<Output = u64> + 'r {
        let frontend = &self.frontends[actor % self.frontends.len()];
        let request = match step {
            Step::Put(sequence) => Request::Put {
                body: self.value(key, sequence),
            },
            Step::Get | Step::GetAbsent => Request::Get {},
            Step::Head | Step::HeadAbsent => Request::Head {},
            Step::Delete => Request::Delete {},
        };
        let prepared = frontend.prepare(self.bucket, key, &request);
        async move {
            let id = {
                let mut log = self.log.borrow_mut();
                let id = log.events.len() as u64 + 1;
                log.events.push(Event::Invoke {
                    id,
                    logical: id,
                    frontend: frontend.endpoint.to_owned(),
                    bucket: self.bucket.to_owned(),
                    key: key.into(),
                    request,
                });
                id
            };
            let start_ns = self.elapsed_ns();
            let response = frontend.send(prepared, key).await;
            let end_ns = self.elapsed_ns();
            let mut log = self.log.borrow_mut();
            log.events.push(Event::Finish {
                id,
                outcome: response.outcome,
            });
            let finish = log.events.len();
            log.attempts.push(Attempt {
                id,
                client: actor,
                finish_event: finish,
                start_ns,
                end_ns,
                expected_status: step.status(),
                status: response.status,
                request_id: response.request_id,
                host_id: response.host_id,
                issue: response.issue,
                write_sequence: if let Step::Put(n) = step {
                    Some(n)
                } else {
                    None
                },
                payload_bytes: None,
                payload_sha256: None,
            });
            id
        }
    }

    pub async fn workload(&self) {
        use Step::*;
        self.attempt(0, "control", Put(0)).await;
        for (a, key) in ["hot-0", "hot-1"].into_iter().enumerate() {
            let b = 1 - a;
            self.attempt(a, key, Put(0)).await;
            self.attempt(b, key, Get).await;
            tokio::join!(self.attempt(a, key, Put(1)), self.attempt(b, key, Put(2)));
            self.attempt(a, key, Get).await;
            tokio::join!(
                self.attempt(b, key, Delete),
                self.attempt(a, "control", Get)
            );
            self.attempt(a, key, GetAbsent).await;
            self.attempt(b, key, HeadAbsent).await;
            self.attempt(b, key, Put(3)).await;
        }
        for actor in 0..self.frontends.len() {
            for key in KEYS {
                self.attempt(actor, key, Get).await;
                self.attempt(actor, key, Head).await;
            }
        }
    }

    pub fn finish(self) -> (History, Observations) {
        let count = self.frontends.len();
        let (history, mut observations) = self.summarize();
        let coverage = &mut observations.coverage;
        // One control PUT, ten steps per hot key, then GET and HEAD on
        // every key at every frontend.
        let expected = 1 + 2 * 10 + 2 * KEYS.len() * count;
        coverage.met = observations.attempts.len() == expected
            && coverage.failed_attempts.is_empty()
            && coverage.racing_keys.len() == 2
            && (count == 1 || coverage.reads_after_other_frontend_put > 0);
        (history, observations)
    }

    pub fn elapsed_ns(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    // The exit trial has exactly one outstanding request. Bind the marker
    // to its actual invocation bytes before granting the child permission to exit.
    pub fn pending_put(&self, key: &str) -> Option<(u64, String)> {
        match self.log.borrow().events.last()? {
            Event::Invoke {
                id,
                key: target,
                request: Request::Put { body },
                ..
            } if target == key => Some((*id, sha256_hex(body))),
            _ => None,
        }
    }

    pub fn summarize(self) -> (History, Observations) {
        let Log {
            events,
            mut attempts,
        } = self.log.into_inner();
        // Include the leading and trailing gaps as well as gaps between
        // expected responses. Attempts are still in completion order here.
        let mut progress = Coverage::default();
        let mut last = attempts
            .iter()
            .map(|a| a.start_ns)
            .min()
            .unwrap_or_default();
        let mut intervals = Vec::new();
        for attempt in &mut attempts {
            let start = attempt.id as usize;
            let end = attempt.finish_event;
            let Event::Invoke {
                frontend,
                key,
                request,
                ..
            } = &events[start - 1]
            else {
                unreachable!()
            };
            let Event::Finish { outcome, .. } = &events[end - 1] else {
                unreachable!()
            };
            let success = attempt.issue.is_none()
                && attempt.status == Some(attempt.expected_status)
                && request.accepts_http_response(outcome);
            progress.longest_gap_ns = progress.longest_gap_ns.max(attempt.end_ns - last);
            if success {
                last = attempt.end_ns;
            }
            let bytes = match (request, outcome) {
                (Request::Put { body }, _) => Some(body),
                (
                    Request::Get {},
                    Outcome::Http {
                        status: 200, body, ..
                    },
                ) => Some(body),
                _ => None,
            };
            if let Some(bytes) = bytes {
                attempt.payload_bytes = Some(bytes.len());
                attempt.payload_sha256 = Some(sha256_hex(bytes));
            }
            intervals.push(Interval {
                key,
                frontend,
                start,
                end,
                request,
                outcome,
                success,
            });
        }
        intervals.sort_by_key(|op| op.start);
        progress.measure(&intervals, self.frontends.len() == 2);
        attempts.sort_by_key(|attempt| attempt.id);
        (
            History {
                format: Format::UnversionedEmptyV2,
                events,
            },
            Observations {
                attempts,
                coverage: progress,
            },
        )
    }
}

struct Interval<'a> {
    key: &'a str,
    frontend: &'a str,
    start: usize,
    end: usize,
    request: &'a Request,
    outcome: &'a Outcome,
    success: bool,
}

impl Interval<'_> {
    fn mutation(&self) -> bool {
        matches!(self.request, Request::Put { .. } | Request::Delete {})
    }

    fn put(&self) -> bool {
        matches!(self.request, Request::Put { .. })
    }
}

// These histories are short. Inspect actual intervals in invocation order
// independently of the intended join schedule or the checker's witness.
impl Coverage {
    fn measure(&mut self, intervals: &[Interval<'_>], pair: bool) {
        for (index, op) in intervals.iter().enumerate() {
            if op.success {
                *self
                    .expected_responses_by_frontend
                    .entry(op.frontend.into())
                    .or_default() += 1;
            } else {
                self.failed_attempts.push(op.start as u64);
            }
            if op.mutation() && matches!(op.outcome, Outcome::Lost {}) {
                self.ambiguous_mutations += 1;
            }
            for other in intervals[..index]
                .iter()
                .filter(|other| other.end > op.start)
            {
                self.overlapping_pairs += 1;
                if op.put()
                    && other.put()
                    && op.key == other.key
                    && (!pair || op.frontend != other.frontend)
                {
                    self.racing_keys.insert(op.key.to_owned());
                }
            }
            if !op.success
                || op.mutation()
                || !matches!(op.outcome, Outcome::Http { status: 200, .. })
            {
                continue;
            }
            // Only count reads after an uncontested PUT. A race's last
            // response does not necessarily identify the winning writer.
            let mut writes = intervals
                .iter()
                .rev()
                .filter(|w| w.key == op.key && w.mutation() && w.start < op.end);
            if let Some(last) = writes.next() {
                if last.put()
                    && last.success
                    && last.end < op.start
                    && last.frontend != op.frontend
                    && writes.all(|w| w.end < last.start)
                {
                    self.reads_after_other_frontend_put += 1;
                }
            }
        }
    }
}
