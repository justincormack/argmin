// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Client-side phases of a metadata command session. This is a breakdown
//! of completion-class traffic, not an additional source of permits.

use super::UnixStorageNodeRpcAdmission as Pool;
use crate::storage_rpc::StorageRpcErrorCode;
use crate::StoreError;
use std::fmt::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Stage {
    Permit,
    Connect,
    PgLock,
    Held,
}

#[derive(Default, Clone, Copy)]
struct Counts {
    entered: u64,
    active: usize,
    completed: u64,
    elapsed: Duration,
    capacity: u64,
    node_deadline: u64,
    transport_timeout: u64,
    other_error: u64,
    failed_time: Duration,
}

impl Counts {
    fn enter(&mut self) {
        self.active += 1;
        self.entered += 1;
    }

    fn finish(&mut self, elapsed: Duration) {
        self.active -= 1;
        self.completed += 1;
        self.elapsed += elapsed;
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct MetadataTiming([Counts; 4]);

impl MetadataTiming {
    pub(super) fn write(&self, body: &mut String, labels: &str) {
        for (name, stage) in [
            ("permit", Stage::Permit),
            ("connect", Stage::Connect),
            ("pg_lock", Stage::PgLock),
            ("held", Stage::Held),
        ] {
            let s = self.0[stage as usize];
            for (field, value) in [
                ("entered_total", s.entered.into()),
                ("active", s.active as u128),
                ("completed_total", s.completed.into()),
                ("elapsed_us_total", s.elapsed.as_micros()),
                ("capacity_total", s.capacity.into()),
                ("node_deadline_total", s.node_deadline.into()),
                ("transport_timeout_total", s.transport_timeout.into()),
                ("other_error_total", s.other_error.into()),
                ("failed_us_total", s.failed_time.as_micros()),
            ] {
                let _ = writeln!(
                    body,
                    "storage_rpc_pool_{field}{{{labels},class=\"metadata_{name}\"}} {value}"
                );
            }
        }
    }
}

pub(crate) struct MetadataSessionTimer {
    pool: Arc<Pool>,
    stage: Option<Stage>,
    started: Instant,
}

impl MetadataSessionTimer {
    pub(crate) fn start(pool: &Arc<Pool>) -> Self {
        let started = Instant::now();
        let mut state = pool.active.lock().unwrap_or_else(|e| e.into_inner());
        state.metadata.0[Stage::Permit as usize].enter();
        Self {
            pool: Arc::clone(pool),
            stage: Some(Stage::Permit),
            started,
        }
    }

    // A single lock updates both sides of a transition. Never hold it
    // across permit acquisition, transport IO or a session operation.
    pub(crate) fn observe<T>(&mut self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        let stage = self.stage.expect("metadata session already failed");
        let mut state = self.pool.active.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let elapsed = now - self.started;
        let counts = &mut state.metadata.0[stage as usize];
        match &result {
            Ok(_) => {
                let next = match stage {
                    Stage::Permit => Stage::Connect,
                    Stage::Connect => Stage::PgLock,
                    Stage::PgLock => Stage::Held,
                    Stage::Held => unreachable!("metadata session already open"),
                };
                counts.finish(elapsed);
                state.metadata.0[next as usize].enter();
                self.stage = Some(next);
                self.started = now;
            }
            Err(error) => {
                counts.active -= 1;
                counts.failed_time += elapsed;
                match error {
                    StoreError::StorageRpcResourceExhausted { .. } => counts.capacity += 1,
                    StoreError::StorageRpcDeadlineExceeded { .. } => counts.node_deadline += 1,
                    StoreError::OperationDeadlineExceeded { .. }
                    | StoreError::StorageRpc {
                        failure: StorageRpcErrorCode::TransportTimeout,
                        ..
                    } => counts.transport_timeout += 1,
                    _ => counts.other_error += 1,
                }
                self.stage = None;
            }
        }
        result
    }
}

impl Drop for MetadataSessionTimer {
    fn drop(&mut self) {
        let Some(stage) = self.stage else { return };
        let mut state = self.pool.active.lock().unwrap_or_else(|e| e.into_inner());
        let counts = &mut state.metadata.0[stage as usize];
        if matches!(stage, Stage::Held) {
            counts.finish(self.started.elapsed());
        } else {
            // Unwinding before the next result must not leak active work.
            counts.active -= 1;
            counts.other_error += 1;
            counts.failed_time += self.started.elapsed();
        }
    }
}
