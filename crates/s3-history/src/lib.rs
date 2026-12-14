// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Offline linearizability checking for short histories of initially absent,
//! unversioned S3 objects. See README.md for the trace contract and bounds.

mod search;
mod trace;

use serde::Serialize;
pub use trace::{Event, Format, History, Outcome, Request};

pub const MAX_ATTEMPTS_PER_KEY: usize = u64::BITS as usize;
pub const DEFAULT_MAX_STATES: usize = 100_000;

#[derive(Debug, Serialize)]
pub struct Report {
    pub max_states: usize,
    pub states: usize,
    pub verdict: Verdict,
}

#[derive(Debug, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum Verdict {
    Legal {
        witnesses: Vec<Witness>,
    },
    Violation {
        bucket: String,
        key: String,
        /// Inclusive, one-based event number in the original history.
        /// Diagnosis is local to the first failing (bucket, key) in lexical
        /// order. Other keys may already contradict earlier observations.
        failing_prefix: usize,
        blocked: BlockedRead,
    },
    Inconclusive {
        reason: String,
    },
}

#[derive(Debug, Serialize)]
pub struct Witness {
    pub bucket: String,
    pub key: String,
    pub order: Vec<u64>,
    pub omitted: Vec<u64>,
}

/// One dead end in the exhaustive search. Other candidate orders can
/// disagree at different reads.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct BlockedRead {
    pub attempt: u64,
    pub last_put: Option<u64>,
    pub mismatch: &'static str,
}

/// The state budget covers the whole history, including prefix diagnosis.
pub fn check(history: &History, max_states: usize) -> Report {
    let mut states = 0;
    let verdict = trace::partition(history)
        .and_then(|groups| {
            let mut witnesses = Vec::new();
            for ((bucket, key), ops) in groups {
                match search::check_key(&ops, &mut states, max_states)? {
                    search::KeyVerdict::Legal { order, omitted } => witnesses.push(Witness {
                        bucket: bucket.into(),
                        key: key.into(),
                        order,
                        omitted,
                    }),
                    search::KeyVerdict::Violation {
                        failing_prefix,
                        blocked,
                    } => {
                        return Ok(Verdict::Violation {
                            bucket: bucket.into(),
                            key: key.into(),
                            failing_prefix,
                            blocked,
                        });
                    }
                }
            }
            Ok(Verdict::Legal { witnesses })
        })
        .unwrap_or_else(|reason| Verdict::Inconclusive { reason });
    Report {
        max_states,
        states,
        verdict,
    }
}
