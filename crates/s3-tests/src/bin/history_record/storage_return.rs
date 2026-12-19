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
    retained: Vec<(String, u32)>,
}

fn barrier(
    phase: &str,
    prefix: &str,
    recorder: &Recorder<'_>,
    cuts: &mut Value,
) -> Result<(), Error> {
    let name = format!("{prefix}{phase}");
    cuts[&name] = json!({"drained_ns": recorder.elapsed_ns()});
    println!("{name}");
    io::stdout().flush()?;
    let mut reply = String::new();
    io::stdin().read_line(&mut reply)?;
    if reply.trim() != name {
        return Err(format!("missing storage supervisor acknowledgement for {name}").into());
    }
    cuts[&name]["released_ns"] = json!(recorder.elapsed_ns());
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
                retained: Vec::new(),
            });
        }
        Err("could not place storage trial bucket".into())
    }

    fn next_cycle(&self, cycle: usize, retained: Vec<(String, u32)>) -> Result<Self, Error> {
        let topology = PgTopology::new(&(0..8).collect::<Vec<_>>())?;
        let name = BucketName::try_from(self.bucket.clone())?;
        let key = |prefix: &str, metadata, data| -> Result<String, Error> {
            let prefix = format!("cycle-{cycle}-{prefix}");
            let selection = topology
                .test_find_object_key_on_metadata_pg_with_distinct_data_pg(
                    &name,
                    &prefix,
                    metadata,
                    Some(data),
                )
                .ok_or("could not place storage cycle key")?;
            Ok(selection.into_key_and_data_pg().0.as_str().to_owned())
        };
        let spare = self.fault == Fault::Spare;
        let (metadata, independent) = if spare { (3, 7) } else { (1, 2) };
        Ok(Self {
            fault: self.fault,
            mode: if !spare && cycle.is_multiple_of(2) {
                Mode::Traffic
            } else {
                Mode::Quiet
            },
            bucket: self.bucket.clone(),
            bucket_pg: self.bucket_pg,
            affected: key("affected", metadata, 0)?,
            control: key("control", 3, independent)?,
            independent_write: key("independent", 3, independent)?,
            affected_after: key("returned", metadata, 0)?,
            control_after: key("other", 3, independent)?,
            retained,
        })
    }

    fn written_keys(&self) -> Vec<(String, u32)> {
        let independent = if self.fault == Fault::Return { 2 } else { 7 };
        let mut keys = vec![
            (self.affected.clone(), 0),
            (self.control.clone(), independent),
            (self.affected_after.clone(), 0),
            (self.control_after.clone(), independent),
        ];
        if self.mode == Mode::Traffic {
            keys.push((self.independent_write.clone(), independent));
        }
        keys
    }

    async fn workload(
        &self,
        recorder: &Recorder<'_>,
        cuts: &mut Value,
        dir: &Path,
        run: &mut Value,
        prefix: &str,
    ) -> Result<(), Error> {
        recorder.attempt(0, &self.affected, Step::Put(1)).await;
        recorder.attempt(0, &self.control, Step::Put(2)).await;
        barrier("prepared", prefix, recorder, cuts)?;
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
        barrier("outage", prefix, recorder, cuts)?;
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
        for (key, _) in &self.retained {
            recorder.attempt(0, key, Step::Get).await;
            recorder.attempt(0, key, Step::Head).await;
        }
        barrier("validated", prefix, recorder, cuts)?;
        for (key, seq) in [(&self.affected_after, 4), (&self.control_after, 5)] {
            recorder.attempt(0, key, Step::Put(seq)).await;
            recorder.attempt(0, key, Step::Get).await;
        }
        barrier("written", prefix, recorder, cuts)
    }

    fn scenario(&self) -> Value {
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
        scenario
    }

    pub(super) async fn run(
        &self,
        dir: &Path,
        recorder: Recorder<'_>,
        mut run: Value,
    ) -> Result<(), Error> {
        let scenario = self.scenario();
        serde_json::to_writer_pretty(File::create_new(dir.join("scenario.json"))?, &scenario)?;
        let mut cuts = json!({});
        let result = self.workload(&recorder, &mut cuts, dir, &mut run, "").await;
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

    pub(super) async fn run_cycles(
        &self,
        dir: &Path,
        recorder: Recorder<'_>,
        mut run: Value,
        count: usize,
    ) -> Result<(), Error> {
        let mut cuts = json!({});
        let mut retained = Vec::new();
        let mut expected = 0;
        let mut failure = None;
        for cycle in 1..=count {
            let trial = self.next_cycle(cycle, retained.clone())?;
            let cycle_dir = dir
                .parent()
                .ok_or("missing storage cycle cluster directory")?
                .join(format!("cycle-{cycle}"));
            std::fs::create_dir(&cycle_dir)?;
            let mut scenario = trial.scenario();
            if self.fault == Fault::Spare {
                let victim = cycle - 1;
                scenario["cycle"] = json!(cycle);
                scenario["victim"] = json!(victim);
                scenario["boundary"] = json!(format!(
                    "terminate storage {victim} between requests and hold it down; retain earlier stopped storage only after separate readmission"
                ));
                scenario["recovery"] = json!(
                    "automatic replacement on all eight PGs, retained historical shards and no outstanding work before reads"
                );
            }
            serde_json::to_writer_pretty(
                File::create_new(cycle_dir.join("scenario.json"))?,
                &scenario,
            )?;
            let prefix = format!("cycle-{cycle}-");
            expected += (if trial.mode == Mode::Traffic { 15 } else { 10 }) + 2 * retained.len();
            if let Err(error) = trial
                .workload(&recorder, &mut cuts, &cycle_dir, &mut run, &prefix)
                .await
            {
                failure = Some(error);
                break;
            }
            retained.extend(trial.written_keys());
        }
        let (history, mut observations) = recorder.summarize();
        observations.coverage.met = failure.is_none()
            && observations.attempts.len() == expected
            && observations.coverage.failed_attempts.is_empty();
        run["topology"] = self.scenario()["topology"].clone();
        run["phase_barriers"] = cuts;
        run["cycles"] = json!(count);
        let name = if self.fault == Fault::Spare {
            "storage-spare"
        } else {
            "storage-return"
        };
        run["faults"] = json!((1..=count)
            .map(|cycle| format!("{name}-{cycle}"))
            .collect::<Vec<_>>());
        run["recovery"] = json!("see supervisor result.json and cycle-N/result.json");
        let report = if self.fault == Fault::Spare {
            ReportKind::StorageSpareCycles
        } else {
            ReportKind::StorageCycles
        };
        let passed = persist(report, dir, history, &observations, run)?;
        if let Some(error) = failure {
            return Err(error);
        }
        if !passed {
            return Err("storage cycle history gate failed, see run.json".into());
        }
        Ok(())
    }
}
