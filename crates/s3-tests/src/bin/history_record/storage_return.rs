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
pub(super) enum Fault {
    Return,
    Spare,
    Leadership,
}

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
    fault: Fault,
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

fn route_probe(dir: &Path) -> Result<Value, Error> {
    let log = File::open(dir.join("transitions.jsonl"))?;
    let mut samples =
        serde_json::Deserializer::from_reader(io::BufReader::new(log)).into_iter::<Value>();
    let old = samples
        .find(|s| s.as_ref().is_ok_and(|v| v["stage"] == "expiry_confirmed"))
        .ok_or("missing pre-transfer placement")??;
    let new: Value = serde_json::from_reader(File::open(dir.join("quiet_end.json"))?)?;
    let old = &old["routes"]["7"];
    let new = &new["routes"]["7"];
    if old["primary"] != new["primary"] {
        return Err("control PG changed primary".into());
    }
    let primary = new["primary"]
        .as_str()
        .ok_or("no control primary")?
        .parse()?;
    let previous = old["epoch"].as_str().ok_or("no previous epoch")?.parse()?;
    let current = new["epoch"].as_str().ok_or("no current epoch")?.parse()?;
    let socket = dir
        .parent()
        .ok_or("missing cluster directory")?
        .join(format!("sockets/node-{primary:04}.sock"));
    let count = storage::test_support::test_reject_previous_pg_route(
        &socket, primary, 7, previous, current,
    )?;
    Ok(json!({"pg":7, "primary":primary, "current_epoch":current,
              "previous_epoch":previous, "current_backfill_count":count,
              "previous_error":"StaleShardLocation"}))
}

impl Trial {
    pub(super) fn new((fault, mode): (Fault, Mode)) -> Result<Self, Error> {
        let topology = PgTopology::new(&(0..8).collect::<Vec<_>>())?;
        for _ in 0..100 {
            let bucket = s3_tests::unique_bucket();
            let name = BucketName::try_from(bucket.clone())?;
            let bucket_pg = topology.bucket_pg_for(&name);
            if bucket_pg < 4 || (fault != Fault::Return && bucket_pg != 6) {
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
            let (metadata, independent) = match fault {
                Fault::Return => (1, 2),
                // PGs 3, 6 and 7 exclude node 0 in the certified fixture.
                Fault::Spare | Fault::Leadership => (3, 7),
            };
            return Ok(Self {
                mode,
                fault,
                bucket,
                bucket_pg,
                affected: key("affected", metadata, 0)?,
                control: key("control", 3, independent)?,
                independent_write: key("independent", 3, independent)?,
                affected_after: key("returned", metadata, 0)?,
                control_after: key("other", 3, independent)?,
            });
        }
        Err("could not place storage trial bucket".into())
    }

    async fn workload(
        &self,
        recorder: &Recorder<'_>,
        cuts: &mut Value,
        dir: &Path,
        run: &mut Value,
    ) -> Result<(), Error> {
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
        if self.fault == Fault::Leadership {
            run["route_probe"] =
                route_probe(dir).unwrap_or_else(|error| json!({"error":error.to_string()}));
        }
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
        let mut scenario = match self.fault {
            Fault::Spare | Fault::Leadership => json!({
                "trial": self,
                "topology": "three local Raft voters, one frontend, four logical host domains, EC 2+1, eight PGs",
                "boundary": "terminate storage 0 between requests and hold it down, keep every other participant and the same serving authority term",
                "availability": "all scheduled reads and writes succeed, including degraded GET and independent PUT in traffic mode",
                "recovery": "automatic replacement on all affected PGs, historical shards on surviving nodes before validation, fresh writes on active placement",
                "budget": {"lease_ms":4000, "replacement_grace_ms":30000, "settle_ms":2000, "deadline_ms":120000},
            }),
            Fault::Return => json!({
                "trial": self,
                "topology": "one local authority, one frontend, EC 1+1, PG 0 on 0,2 and PGs 1..7 on 0,1",
                "boundary": "terminate storage 2 between requests, observe exit before outage phase, start replacement with the same disk after outage",
                "availability": "every scheduled request succeeds, including the independent PUT during the outage and GETs of that write before and after restart",
                "recovery": "intact shards and monotonic replica logs throughout, matching replicas and no pending work before validation, no unexplained recovery during reads",
                "budget": {"outage_ms": 1000, "return_ms": 2000, "return_deadline_ms": 15000, "lease_ms": 10000},
            }),
        };
        if self.fault == Fault::Leadership {
            scenario["boundary"] = json!("hold storage 0 down, transfer leadership after lease expiry before replacement, observe the new term clock fence with every other participant alive");
            scenario["recovery"] = json!("explicitly reestablish the clock once, then require automatic replacement, lease renewal, historical shards, stale route rejection and fresh writes");
            scenario["budget"]["trigger_ms"] = json!(30000);
            scenario["budget"]["election_ms"] = json!(15000);
            scenario["budget"]["confirmation_ms"] = json!(10000);
            scenario["budget"]["deadline_origin"] = json!("clock confirmation");
        }
        serde_json::to_writer_pretty(File::create_new(dir.join("scenario.json"))?, &scenario)?;
        let mut cuts = json!({});
        let result = self.workload(&recorder, &mut cuts, dir, &mut run).await;
        let (history, mut observations) = recorder.summarize();
        let expected = if self.mode == Mode::Traffic { 15 } else { 10 };
        observations.coverage.met = result.is_ok()
            && observations.attempts.len() == expected
            && observations.coverage.failed_attempts.is_empty();
        run["topology"] = scenario["topology"].clone();
        run["phase_barriers"] = cuts;
        let (kind, name) = match self.fault {
            Fault::Return => (ReportKind::StorageReturn, "storage-return"),
            Fault::Leadership => {
                run["interventions"] = std::fs::read(dir.join("interventions.json"))
                    .ok()
                    .and_then(|data| serde_json::from_slice(&data).ok())
                    .unwrap_or(Value::Null);
                (ReportKind::StorageLeadership, "storage-leadership")
            }
            Fault::Spare => (ReportKind::StorageSpare, "storage-spare"),
        };
        run["faults"] = json!([name]);
        run["recovery"] = json!("see supervisor result.json");
        let passed = persist(kind, dir, history, &observations, run)?;
        result?;
        if !passed {
            return Err("storage history gate failed, see run.json".into());
        }
        Ok(())
    }
}
