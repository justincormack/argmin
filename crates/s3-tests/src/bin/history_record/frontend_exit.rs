// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Local process UAT. The recorder owns only the frontend intended to exit.
//! Storage diagnostics go into run.json and never enter the checker.

use std::env;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use s3_history::{Event, Outcome};
use s3_tests::{uat_pg_backfill_support::parse_committed_object_placement, Agent};
use serde_json::{json, Value};

use crate::record::{Recorder, Step};
use crate::{persist, Config, Error, ReportKind};

const TARGET: &str = "history-exit";
const CONTROL: &str = "control";
const PROGRESS: &str = "after-exit";
pub const KEYS: [&str; 3] = [CONTROL, TARGET, PROGRESS];
const EXIT_CODE: i32 = 86;
const MARKER_WAIT: Duration = Duration::from_secs(20);
const EXIT_WAIT: Duration = Duration::from_secs(5);
const SURVIVOR_BUDGET: Duration = Duration::from_secs(30);

pub struct Trial {
    pub bucket: String,
    dir: PathBuf,
    child: Child,
    survivor: String,
    diagnostics: Agent,
    pub topology: Value,
}

impl Drop for Trial {
    fn drop(&mut self) {
        // Also reap a child that missed the boundary or failed its baseline.
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Trial {
    pub async fn start(binary: &Path, config: &Config, ca: Option<&[u8]>) -> Result<Self, Error> {
        let bucket = s3_tests::unique_bucket();
        let survivor = &config.endpoints[0];
        let victim = &config.endpoints[1];
        let survivor_pid: u32 = env::var("S3_HISTORY_SURVIVOR_PID")?.parse()?;
        let topology = json!({
            "survivor": survivor, "survivor_pid": survivor_pid, "victim": victim,
            "storage": "static", "nodes": [0,1], "pg_count": 16, "epoch": 1,
            "ec_k": 1, "ec_m": 1,
        });
        let plan = json!({
            "scenario": "frontend_exit_after_put_commit",
            "bucket": bucket, "key": TARGET, "control": CONTROL,
            "topology": topology,
            "boundary": "verify committed placement and request digest while PUT is pending, then release child to exit without replying",
            "marker_wait_seconds": MARKER_WAIT.as_secs(),
            "required_exit_code": EXIT_CODE, "exit_wait_seconds": EXIT_WAIT.as_secs(),
            "availability": "read published and control objects, write and read a new key through the survivor",
            "survivor_budget_seconds": SURVIVOR_BUDGET.as_secs(),
            "recovery": "stable placement with both storage processes running, no restart or transfer",
        });
        serde_json::to_writer_pretty(File::create_new(config.dir.join("scenario.json"))?, &plan)?;
        let log = File::create_new(config.dir.join("frontend.log"))?;
        let child = Command::new(binary)
            .env("ARGMIN_PROCESS_ROLE", "frontend")
            .env("ARGMIN_LOCAL_DEBUG_ENDPOINT", "1")
            .env("ARGMIN_TEST_HISTORY_EXIT_BUCKET", &bucket)
            .stdin(Stdio::piped())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()?;
        let mut trial = Self {
            bucket,
            dir: config.dir.clone(),
            child,
            survivor: survivor.clone(),
            diagnostics: Agent::new(survivor, ca, Duration::from_secs(5)),
            topology,
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        let agent = Agent::new(victim, ca, Duration::from_secs(1));
        let metrics = format!("{victim}/__argmin/debug/metrics");
        while Instant::now() < deadline {
            if trial.child.try_wait()?.is_some() {
                return Err("second frontend exited during startup, see frontend.log".into());
            }
            if agent
                .get(&metrics)
                .call()
                .is_ok_and(|r| r.status().is_success())
            {
                return Ok(trial);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err("second frontend readiness deadline exceeded".into())
    }

    fn placement(&self, key: &str) -> Option<String> {
        let uri = format!(
            "{}/__argmin/debug/object-payload-placement/{}/{key}",
            self.survivor, self.bucket
        );
        let mut response = self.diagnostics.get(&uri).call().ok()?;
        if !response.status().is_success() {
            return None;
        }
        response.body_mut().read_to_string().ok()
    }

    pub async fn run(&mut self, recorder: Recorder<'_>, mut run: Value) -> Result<bool, Error> {
        use Step::*;
        recorder.attempt(0, CONTROL, Put(0)).await;
        recorder.attempt(1, CONTROL, Get).await;
        let control_before = self.placement(CONTROL);
        let pid = self.child.id();
        let log_path = self.dir.join("frontend.log");
        let (id, release) = synchronized_put(
            &recorder,
            &log_path,
            pid,
            &self.bucket,
            self.child
                .stdin
                .take()
                .expect("child has a private release pipe"),
        )
        .await;
        let deadline = Instant::now() + EXIT_WAIT;
        let exit = loop {
            match self.child.try_wait() {
                Ok(Some(status)) => break status.code(),
                Ok(None) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                _ => break None,
            }
        };
        let observed_ns = recorder.elapsed_ns();
        // No retry of the uncertain PUT, even if the boundary was missed.
        let read = recorder.attempt(0, TARGET, Get).await;
        recorder.attempt(0, TARGET, Head).await;
        recorder.attempt(0, CONTROL, Get).await;
        recorder.attempt(0, PROGRESS, Put(0)).await;
        recorder.attempt(0, PROGRESS, Get).await;
        let end_ns = recorder.elapsed_ns();
        let (history, mut observations) = recorder.summarize();
        let put = observations.attempts.iter().find(|a| a.id == id).unwrap();
        let get = observations.attempts.iter().find(|a| a.id == read).unwrap();
        let log = fs::read_to_string(log_path).unwrap_or_default();
        let committed = put
            .payload_sha256
            .as_deref()
            .and_then(|digest| commit_marker(&log, pid, &self.bucket, digest));
        let coverage = &mut observations.coverage;
        let outcome = history.events.iter().find_map(|event| match event {
            Event::Finish {
                id: finished,
                outcome,
            } if *finished == id => Some(outcome),
            _ => None,
        });
        let released = release.as_ref().is_some_and(|grant| {
            grant.attempt == id
                && put.start_ns <= grant.verified_ns
                && grant.verified_ns <= grant.release_ns
                && grant.release_ns <= put.end_ns
                && log
                    .lines()
                    .filter(|line| *line == "history_exit_released")
                    .count()
                    == 1
        });
        let exercised = verified_exit(released, exit, put.issue, outcome, committed);
        let target_after = self.placement(TARGET);
        let control_after = self.placement(CONTROL);
        let stable = control_before.as_deref().is_some_and(complete_placement)
            && control_before == control_after
            && committed.is_some()
            && committed == target_after.as_deref();
        let published_read =
            put.payload_sha256.is_some() && get.payload_sha256 == put.payload_sha256;
        let elapsed_ns = end_ns - put.end_ns;
        let available = observations.attempts.len() == 8
            && coverage.failed_attempts.iter().all(|failed| *failed <= id)
            && elapsed_ns <= SURVIVOR_BUDGET.as_nanos() as u64;
        coverage.met =
            exercised && coverage.failed_attempts == [id] && stable && published_read && available;
        run["run_id"] = json!(self.bucket);
        run["faults"] = json!([{
            "boundary": if exercised { "exercised" } else { "unexercised" },
            "attempt": id, "pid": pid, "exit_code": exit, "exit_check_ns": observed_ns,
            "start_ns": put.start_ns, "end_ns": put.end_ns, "sha256": put.payload_sha256,
            "release": release, "release_confirmed": released,
            "committed_placement": committed,
        }]);
        run["recovery"] = json!({
            "survivor_elapsed_ns": elapsed_ns, "available": available, "published_read": published_read,
            "placement_stable": stable, "control_before": control_before,
            "control_after": control_after, "target_after": target_after,
        });
        println!("frontend exit attempt {id}, exercised {exercised}, survivor available {available}, placement stable {stable}, published read {published_read}");
        persist(
            ReportKind::FrontendExit,
            &self.dir,
            history,
            &observations,
            run,
        )
    }
}

#[derive(Debug, serde::Serialize)]
struct Release {
    attempt: u64,
    verified_ns: u64,
    release_ns: u64,
}

async fn synchronized_put(
    recorder: &Recorder<'_>,
    log_path: &Path,
    pid: u32,
    bucket: &str,
    mut pipe: impl Write,
) -> (u64, Option<Release>) {
    let put = recorder.attempt(1, TARGET, Step::Put(0));
    tokio::pin!(put);
    let marker = async {
        loop {
            let log = tokio::fs::read_to_string(log_path).await.ok()?;
            if log.contains("history_exit_end\n") {
                let (attempt, digest) = recorder.pending_put(TARGET)?;
                let placement = commit_marker(&log, pid, bucket, &digest)?;
                return complete_placement(placement).then_some(attempt);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    // Always give a completed client request priority over a ready marker.
    // A late marker must never retroactively authorize the exit.
    let verified = tokio::select! {
        biased;
        id = &mut put => return (id, None),
        result = tokio::time::timeout(MARKER_WAIT, marker) => result.ok().flatten(),
    };
    let release = if let Some(attempt) = verified {
        let verified_ns = recorder.elapsed_ns();
        // Check again after parsing and hashing, immediately before the write.
        tokio::select! {
            biased;
            id = &mut put => return (id, None),
            () = std::future::ready(()) => {}
        }
        pipe.write_all(b"exit\n").ok().map(|()| Release {
            attempt,
            verified_ns,
            release_ns: recorder.elapsed_ns(),
        })
    } else {
        None
    };
    // Invalid evidence or a deadline closes the pipe without a release.
    drop(pipe);
    (put.await, release)
}

fn commit_marker<'a>(log: &'a str, pid: u32, bucket: &str, digest: &str) -> Option<&'a str> {
    let expected = format!(
        "history_exit_after_commit pid={pid} bucket={bucket} key={TARGET} sha256={digest}\n"
    );
    let mut markers = log.match_indices("history_exit_after_commit ");
    let (offset, _) = markers.next()?;
    if markers.next().is_some() || !log[..offset].ends_with('\n') && offset != 0 {
        return None;
    }
    let rest = log[offset..].strip_prefix(&expected)?;
    let (placement, _) = rest.split_once("history_exit_end\n")?;
    Some(placement)
}

fn verified_exit(
    released: bool,
    exit: Option<i32>,
    issue: Option<&str>,
    outcome: Option<&Outcome>,
    placement: Option<&str>,
) -> bool {
    released
        && exit == Some(EXIT_CODE)
        && issue == Some("transport_error")
        && matches!(outcome, Some(Outcome::Lost {}))
        && placement.is_some_and(complete_placement)
}

// Validate the storage-rendered evidence against the static two-node UAT
// topology. Do not infer placement from the object name or the S3 verdict.
fn complete_placement(text: &str) -> bool {
    let Ok(object) = parse_committed_object_placement(text) else {
        return false;
    };
    if object.generation_id == 0 || object.data_pg_id >= 16 {
        return false;
    }
    let unique = |prefix: &str| {
        let mut lines = text.lines().filter_map(|line| line.strip_prefix(prefix));
        let line = lines.next()?;
        lines.next().is_none().then_some(line)
    };
    if unique("segment_index=0 ")
        != Some(format!("data_pg_id={} placement_cluster_epoch=1", object.data_pg_id).as_str())
    {
        return false;
    }
    for prefix in ["metadata_pg_route ", "data_pg_route "] {
        let Some((pg, route)) = unique(prefix).and_then(|line| line.split_once(' ')) else {
            return false;
        };
        let Some(pg) = pg
            .strip_prefix("pg_id=")
            .and_then(|s| s.parse::<u32>().ok())
        else {
            return false;
        };
        if pg >= 16
            || (prefix == "data_pg_route " && pg != object.data_pg_id)
            || !matches!(
                route,
                "cluster_epoch=1 primary_node_id=0 acting_set=0,1"
                    | "cluster_epoch=1 primary_node_id=1 acting_set=1,0"
            )
        {
            return false;
        }
    }
    let first = unique("segment_shard_location segment_index=0 shard_index=0 node_id=");
    let second = unique("segment_shard_location segment_index=0 shard_index=1 node_id=");
    matches!(
        (first, second),
        (Some("0"), Some("1")) | (Some("1"), Some("0"))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLACEMENT: &str = "generation_id=1
segment_count=1
segment_index=0 data_pg_id=7 placement_cluster_epoch=1
metadata_pg_route pg_id=3 cluster_epoch=1 primary_node_id=0 acting_set=0,1
data_pg_route pg_id=7 cluster_epoch=1 primary_node_id=0 acting_set=0,1
segment_shard_location segment_index=0 shard_index=0 node_id=0
segment_shard_location segment_index=0 shard_index=1 node_id=1
";

    #[test]
    fn disconnect_before_commit_cannot_be_rescued_by_a_late_marker() {
        use crate::tests::{local_frontend, receive};
        use tokio::net::TcpListener;

        s3_tests::RT.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let recorder = Recorder::new(vec![local_frontend(&endpoint)], "bucket", 7, 80);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frontend.log");
            File::create_new(&path).unwrap();
            let mut pipe = Vec::new();
            let peer = async {
                let (stream, body) = receive(&listener, "PUT", TARGET).await;
                drop(stream);
                auth::canonical::sha256_hex(&body)
            };
            let ((id, release), digest) = tokio::join!(
                synchronized_put(&recorder, &path, 42, "bucket", &mut pipe),
                peer
            );
            // Publish only after the client observed the disconnect. The
            // final log and exit code alone would satisfy the old gate.
            let log = format!("history_exit_after_commit pid=42 bucket=bucket key={TARGET} sha256={digest}\n{PLACEMENT}history_exit_end\n");
            fs::write(&path, &log).unwrap();
            let placement = commit_marker(&log, 42, "bucket", &digest);
            assert_eq!(placement, Some(PLACEMENT));
            assert!(pipe.is_empty());
            assert!(release.is_none());
            let (history, observations) = recorder.summarize();
            let Event::Finish { outcome, .. } = &history.events[1] else { panic!() };
            assert_eq!(observations.coverage.failed_attempts, [id]);
            assert!(matches!(outcome, Outcome::Lost {}));
            let issue = observations.attempts[0].issue;
            assert_eq!(issue, Some("transport_error"));
            assert!(!verified_exit(release.is_some(), Some(EXIT_CODE), issue, Some(outcome), placement));
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn final_result_requires_the_recorder_and_all_original_participants() {
        // Each child stays alive until wait() closes its private stdin.
        let mut participants =
            [0; 3].map(|_| Command::new("cat").stdin(Stdio::piped()).spawn().unwrap());
        let pids = participants.each_ref().map(|p| p.id().to_string());
        let finalize = |status: &str| {
            let dir = tempfile::tempdir().unwrap();
            let output = Command::new("bash")
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../scripts/_history-frontend-result.sh"
                ))
                .arg(dir.path())
                .arg(status)
                .args(&pids)
                .output()
                .unwrap();
            let result: Value =
                serde_json::from_reader(File::open(dir.path().join("result.json")).unwrap())
                    .unwrap();
            assert_eq!(result["passed"], output.status.success());
            assert_eq!(result["participants"].as_array().unwrap().len(), 3);
            result
        };
        assert_eq!(finalize("0")["passed"], true);
        assert_eq!(finalize("1")["passed"], false);
        participants[1].wait().unwrap();
        let result = finalize("0");
        assert_eq!(result["passed"], false);
        assert_eq!(result["participants"][0]["alive"], true);
        assert_eq!(result["participants"][1]["alive"], false);
        assert_eq!(result["participants"][2]["alive"], true);
        for mut child in participants {
            child.wait().unwrap();
        }
    }

    #[test]
    fn commit_marker_must_identify_one_specific_attempt() {
        let log = format!("history_exit_after_commit pid=42 bucket=test key=history-exit sha256=abc\n{PLACEMENT}history_exit_end\n");
        assert_eq!(commit_marker(&log, 42, "test", "abc"), Some(PLACEMENT));
        for invalid in [
            log.replace("pid=42", "pid=43"),
            log.replace("bucket=test", "bucket=other"),
            log.replace("key=history-exit", "key=other"),
            log.replace("sha256=abc", "sha256=abcd"),
            log.replace("history_exit_end", ""),
            log.repeat(2),
        ] {
            assert_eq!(commit_marker(&invalid, 42, "test", "abc"), None);
        }
    }

    #[test]
    fn exit_requires_verified_placement_and_a_lost_reply() {
        let lost = Some(&Outcome::Lost {});
        let transport = Some("transport_error");
        let placement = Some(PLACEMENT);
        let exit = Some(EXIT_CODE);
        assert!(verified_exit(true, exit, transport, lost, placement));
        assert!(!verified_exit(false, exit, transport, lost, placement));
        assert!(!verified_exit(true, None, transport, lost, placement));
        assert!(!verified_exit(true, Some(0), transport, lost, placement));
        assert!(!verified_exit(
            true,
            exit,
            Some("response_timeout"),
            lost,
            placement
        ));
        assert!(!verified_exit(
            true,
            exit,
            transport,
            Some(&Outcome::Unsent {}),
            placement
        ));
        assert!(!verified_exit(true, exit, transport, None, placement));
        assert!(!verified_exit(true, exit, transport, lost, None));
        for invalid in [
            PLACEMENT.replace("metadata_pg_route", "missing"),
            PLACEMENT.replace("acting_set=0,1", "acting_set=0"),
            PLACEMENT.replace("cluster_epoch=1", "cluster_epoch=2"),
            PLACEMENT.replace("data_pg_id=7", "data_pg_id=8"),
            PLACEMENT.replace("shard_index=1 node_id=1", "shard_index=1 node_id=0"),
        ] {
            assert!(!verified_exit(true, exit, transport, lost, Some(&invalid)));
        }
    }
}
