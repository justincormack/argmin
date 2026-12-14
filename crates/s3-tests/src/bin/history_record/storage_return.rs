// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Client side of scripts/_history-storage-return.sh. Each barrier drains all
//! attempts and waits for the supervisor to finish observing the cluster.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

use serde::Serialize;
use serde_json::{json, Value};
use storage::test_support::PgTopologyPlacementTestSupport;
use storage::{BucketName, PgTopology};

use super::record::{Recorder, Step};
use super::{persist, Error, ReportKind, USAGE};

#[derive(Clone, Copy, Serialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Mode {
    Quiet,
    Traffic,
}

impl Mode {
    pub(super) fn parse(input: &str) -> Result<Self, Error> {
        match input {
            "quiet" => Ok(Self::Quiet),
            "traffic" => Ok(Self::Traffic),
            _ => Err(USAGE.into()),
        }
    }
}

#[derive(Serialize)]
pub(super) struct Trial {
    mode: Mode,
    pub(super) bucket: String,
    bucket_pg: u32,
    affected: String,
    control: String,
    independent_write: String,
    affected_after: String,
    control_after: String,
}

fn barrier(phase: &str, recorder: &Recorder<'_>, cuts: &mut Value) -> Result<(), Error> {
    cuts[phase] = json!({"drained_ns": recorder.elapsed_ns()});
    println!("{phase}");
    io::stdout().flush()?;
    let mut reply = String::new();
    io::stdin().read_line(&mut reply)?;
    if reply.trim() != phase {
        return Err(format!("missing storage supervisor acknowledgement for {phase}").into());
    }
    cuts[phase]["released_ns"] = json!(recorder.elapsed_ns());
    Ok(())
}

impl Trial {
    pub(super) fn new(mode: Mode) -> Result<Self, Error> {
        let topology = PgTopology::new(&(0..8).collect::<Vec<_>>())?;
        for _ in 0..100 {
            let bucket = s3_tests::unique_bucket();
            let name = BucketName::try_from(bucket.clone())?;
            let bucket_pg = topology.bucket_pg_for(&name);
            if bucket_pg < 4 {
                continue;
            }
            // Predictions only. The supervisor verifies the committed routes
            // and physical shards independently of the name selection.
            let key = |prefix, metadata, data| -> Result<String, Error> {
                let selection = topology
                    .test_find_object_key_on_metadata_pg_with_distinct_data_pg(
                        &name,
                        prefix,
                        metadata,
                        Some(data),
                    )
                    .ok_or("could not place storage trial key")?;
                Ok(selection.into_key_and_data_pg().0.as_str().to_owned())
            };
            return Ok(Self {
                mode,
                bucket,
                bucket_pg,
                affected: key("affected", 1, 0)?,
                control: key("control", 3, 2)?,
                independent_write: key("independent", 3, 2)?,
                affected_after: key("returned", 1, 0)?,
                control_after: key("other", 3, 2)?,
            });
        }
        Err("could not place storage trial bucket".into())
    }

    async fn workload(&self, recorder: &Recorder<'_>, cuts: &mut Value) -> Result<(), Error> {
        recorder.attempt(0, &self.affected, Step::Put(1)).await;
        recorder.attempt(0, &self.control, Step::Put(2)).await;
        barrier("prepared", recorder, cuts)?;
        if self.mode == Mode::Traffic {
            recorder.attempt(0, &self.affected, Step::Get).await;
            recorder.attempt(0, &self.control, Step::Get).await;
            recorder
                .attempt(0, &self.independent_write, Step::Put(3))
                .await;
            recorder
                .attempt(0, &self.independent_write, Step::Get)
                .await;
        }
        barrier("outage", recorder, cuts)?;
        for key in [&self.affected, &self.control] {
            recorder.attempt(0, key, Step::Get).await;
            recorder.attempt(0, key, Step::Head).await;
        }
        if self.mode == Mode::Traffic {
            recorder
                .attempt(0, &self.independent_write, Step::Get)
                .await;
        }
        barrier("validated", recorder, cuts)?;
        for (key, seq) in [(&self.affected_after, 4), (&self.control_after, 5)] {
            recorder.attempt(0, key, Step::Put(seq)).await;
            recorder.attempt(0, key, Step::Get).await;
        }
        barrier("written", recorder, cuts)
    }

    pub(super) async fn run(
        &self,
        dir: &Path,
        recorder: Recorder<'_>,
        mut run: Value,
    ) -> Result<(), Error> {
        let scenario = json!({
            "trial": self,
            "topology": "one local authority, one frontend, EC 1+1, PG 0 on 0,2 and PGs 1..7 on 0,1",
            "boundary": "terminate storage 2 between requests, observe exit before outage phase, start replacement with the same disk after outage",
            "availability": "every scheduled request succeeds, including the independent PUT during the outage and GETs of that write before and after restart",
            "recovery": "intact shards and monotonic replica logs throughout, matching replicas and no pending work before validation, no unexplained recovery during reads",
            "budget": {"outage_ms": 1000, "return_ms": 2000, "return_deadline_ms": 15000, "lease_ms": 10000},
        });
        serde_json::to_writer_pretty(File::create_new(dir.join("scenario.json"))?, &scenario)?;
        let mut cuts = json!({});
        let result = self.workload(&recorder, &mut cuts).await;
        let (history, mut observations) = recorder.summarize();
        let expected = if self.mode == Mode::Traffic { 15 } else { 10 };
        observations.coverage.met = result.is_ok()
            && observations.attempts.len() == expected
            && observations.coverage.failed_attempts.is_empty();
        run["topology"] = scenario["topology"].clone();
        run["phase_barriers"] = cuts;
        run["faults"] = json!(["storage-return"]);
        run["recovery"] = json!("see supervisor result.json");
        let passed = persist(ReportKind::StorageReturn, dir, history, &observations, run)?;
        result?;
        if !passed {
            return Err("storage return history gate failed, see run.json".into());
        }
        Ok(())
    }
}
