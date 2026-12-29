// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::Op;
use crate::Result;
use serde::Serialize;

pub(super) const MARKER: &str = "argmin-mutation";

// Only scheduled audit runs keep per-attempt evidence. The global arrival
// number includes missed slots, so dispatch order cannot renumber writes.
#[derive(Serialize)]
pub(crate) struct Attempt {
    pub id: String,
    pub sequence: u64,
    pub attempt: u32,
    pub index: usize,
    pub op: Op,
    pub request_id: Option<String>,
    pub error: Option<String>,
}

impl Attempt {
    pub fn new(run: &str, sequence: u64, index: usize, op: Op) -> Self {
        Self {
            id: format!("{run}-{sequence}"),
            sequence,
            attempt: 1, // SDK retries are disabled.
            index,
            op,
            request_id: None,
            error: None,
        }
    }
}

pub(crate) enum Evidence<'a> {
    Disabled,
    Read(Option<&'a str>),
    Write(&'a mut Attempt),
}

impl Evidence<'_> {
    pub fn check(&self, actual: Option<&str>) -> Result<()> {
        if let Self::Read(expected) = self {
            if *expected != actual {
                return Err("MutationMismatch".into());
            }
        }
        Ok(())
    }
}
