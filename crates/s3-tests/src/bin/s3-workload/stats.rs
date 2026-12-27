// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use serde::Serialize;
use std::{collections::BTreeMap, time::Duration};

#[derive(Default, Clone)]
pub struct Success {
    pub bytes: usize,
    pub verified: bool,
    pub first_byte: Option<Duration>,
}

#[derive(Default, Serialize)]
pub struct Stats {
    pub completed: u64,
    pub succeeded: u64,
    pub payload_bytes: u64,
    pub verified: u64,
    pub errors: BTreeMap<String, u64>,
    pub first_byte_us: BTreeMap<u64, u64>,
    pub latency_us: BTreeMap<u64, u64>,
}

// Inclusive upper bounds, with eight subdivisions per power of two.
fn upper(us: u64) -> u64 {
    let step = 1 << us.max(1).ilog2().saturating_sub(3);
    us.div_ceil(step) * step
}

pub fn record_time(histogram: &mut BTreeMap<u64, u64>, elapsed: Duration) {
    let us = elapsed.as_nanos().div_ceil(1000) as u64;
    *histogram.entry(upper(us)).or_default() += 1;
}

impl Stats {
    pub fn record(&mut self, elapsed: Duration, outcome: crate::Result<Success>) {
        self.completed += 1;
        record_time(&mut self.latency_us, elapsed);
        match outcome {
            Ok(Success {
                bytes,
                verified,
                first_byte,
            }) => {
                if let Some(delay) = first_byte {
                    record_time(&mut self.first_byte_us, delay);
                }
                self.succeeded += 1;
                self.payload_bytes += bytes as u64;
                self.verified += u64::from(verified);
            }
            Err(code) => *self.errors.entry(code).or_default() += 1,
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.completed += other.completed;
        self.succeeded += other.succeeded;
        self.payload_bytes += other.payload_bytes;
        self.verified += other.verified;
        for (key, count) in other.errors {
            *self.errors.entry(key).or_default() += count;
        }
        for (key, count) in other.first_byte_us {
            *self.first_byte_us.entry(key).or_default() += count;
        }
        for (key, count) in other.latency_us {
            *self.latency_us.entry(key).or_default() += count;
        }
    }
}
