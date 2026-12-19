// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! S3 history recorder. See crates/s3-history/README.md.

mod frontend_exit;
mod record;
#[cfg(feature = "uat-pg-topology")]
mod storage_return;
#[cfg(test)]
mod tests;
mod wire;

use std::env;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use aws_lc_rs::digest::{Context, SHA256};
use record::{Recorder, KEYS};
use s3_history::{check, History, Verdict, DEFAULT_MAX_STATES};
use s3_tests::server::{TEST_ACCESS_KEY, TEST_REGION, TEST_SECRET_KEY};
use s3_tests::{SignedRequestCredentials, TestServer, RT};
use serde_json::{json, Value};
use wire::Frontend;

type Error = Box<dyn std::error::Error>;
const USAGE: &str = "usage: history_record NEW_DIR [--local 1|2 | --endpoint URL [--endpoint URL]] [--seed N] [--bytes N] [--frontend-exit UAT_BINARY | --storage-return quiet|traffic | --storage-cycles N | --storage-spare-cycles 2 | --storage-spare quiet|traffic | --storage-leadership quiet|traffic]";

struct Config {
    dir: PathBuf,
    endpoints: Vec<String>,
    pair: bool,
    seed: u64,
    bytes: usize,
    frontend_exit: Option<PathBuf>,
    #[cfg(feature = "uat-pg-topology")]
    storage_trial: Option<(storage_return::Fault, storage_return::Mode)>,
    #[cfg(feature = "uat-pg-topology")]
    storage_cycles: Option<(storage_return::Fault, usize)>,
}

fn origin(input: &str) -> Result<String, Error> {
    let url = url::Url::parse(input)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "expected an HTTP(S) origin without credentials, path, query or fragment".into(),
        );
    }
    Ok(url.origin().ascii_serialization())
}

impl Config {
    fn parse() -> Result<Self, Error> {
        let mut args = env::args().skip(1);
        let dir = PathBuf::from(args.next().filter(|s| !s.starts_with('-')).ok_or(USAGE)?);
        let mut endpoints = Vec::new();
        let mut local = None;
        let mut seed = 1;
        let mut bytes = 4096;
        let mut frontend_exit = None;
        #[cfg(feature = "uat-pg-topology")]
        let mut storage_trial = None;
        #[cfg(feature = "uat-pg-topology")]
        let mut storage_cycles = None;
        while let Some(flag) = args.next() {
            let value = args.next().ok_or(USAGE)?;
            match flag.as_str() {
                #[cfg(feature = "uat-pg-topology")]
                "--storage-return" | "--storage-spare" | "--storage-leadership"
                    if storage_trial.is_none() && storage_cycles.is_none() =>
                {
                    let fault = if flag == "--storage-leadership" {
                        storage_return::Fault::Leadership
                    } else if flag == "--storage-spare" {
                        storage_return::Fault::Spare
                    } else {
                        storage_return::Fault::Return
                    };
                    storage_trial = Some((fault, storage_return::Mode::parse(&value)?));
                }
                #[cfg(feature = "uat-pg-topology")]
                "--storage-cycles" | "--storage-spare-cycles"
                    if storage_trial.is_none() && storage_cycles.is_none() =>
                {
                    let count: usize = value.parse()?;
                    let fault = if flag == "--storage-spare-cycles" {
                        if count != 2 {
                            return Err("spare cycles require exactly two faults".into());
                        }
                        storage_return::Fault::Spare
                    } else {
                        if !(2..=16).contains(&count) {
                            return Err("storage cycles must be between 2 and 16".into());
                        }
                        storage_return::Fault::Return
                    };
                    storage_cycles = Some((fault, count));
                }
                "--frontend-exit" => frontend_exit = Some(PathBuf::from(value)),
                "--seed" => seed = value.parse()?,
                "--bytes" => bytes = value.parse()?,
                "--local" => {
                    local = Some(match value.as_str() {
                        "1" => false,
                        "2" => true,
                        _ => return Err(USAGE.into()),
                    })
                }
                "--endpoint" => {
                    let endpoint = origin(&value)?;
                    if endpoints.contains(&endpoint) {
                        return Err("frontends must have distinct origins".into());
                    }
                    endpoints.push(endpoint);
                }
                _ => return Err(USAGE.into()),
            }
        }
        if endpoints.len() > 2
            || (frontend_exit.is_some() && endpoints.len() != 2)
            || (!endpoints.is_empty() && local.is_some())
            || !(64..=4 * 1024 * 1024).contains(&bytes)
        {
            return Err(USAGE.into());
        }
        #[cfg(feature = "uat-pg-topology")]
        if (storage_trial.is_some() || storage_cycles.is_some()) && endpoints.len() != 1 {
            return Err(USAGE.into());
        }
        Ok(Self {
            dir,
            endpoints,
            pair: local.unwrap_or(true),
            seed,
            bytes,
            frontend_exit,
            #[cfg(feature = "uat-pg-topology")]
            storage_trial,
            #[cfg(feature = "uat-pg-topology")]
            storage_cycles,
        })
    }
}

fn binary_digest() -> Result<String, Error> {
    let mut file = File::open(env::current_exe()?)?;
    let mut hash = Context::new(&SHA256);
    let mut buffer = [0; 65536];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(hash
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

enum ReportKind {
    Healthy,
    FrontendExit,
    #[cfg(feature = "uat-pg-topology")]
    StorageReturn,
    #[cfg(feature = "uat-pg-topology")]
    StorageCycles,
    #[cfg(feature = "uat-pg-topology")]
    StorageSpareCycles,
    #[cfg(feature = "uat-pg-topology")]
    StorageSpare,
    #[cfg(feature = "uat-pg-topology")]
    StorageLeadership,
}

fn persist(
    kind: ReportKind,
    dir: &Path,
    history: History,
    observations: &record::Observations,
    mut run: Value,
) -> Result<bool, Error> {
    let path = dir.join("history.json");
    let mut output = BufWriter::new(File::create_new(&path)?);
    serde_json::to_writer(&mut output, &history)?;
    output.flush()?;
    drop(output);
    let report = check(&history, DEFAULT_MAX_STATES);
    drop(history);
    let replay: History = serde_json::from_reader(BufReader::new(File::open(&path)?))?;
    let replayed = check(&replay, DEFAULT_MAX_STATES);
    run["check"] = serde_json::to_value(&report)?;
    let replay_matches = run["check"] == serde_json::to_value(replayed)?;
    let coverage = &observations.coverage;
    let passed = matches!(report.verdict, Verdict::Legal { .. }) && coverage.met && replay_matches;
    run["observations"] = serde_json::to_value(observations)?;
    run["replay_matches"] = json!(replay_matches);
    // For a process trial the parent still has to check its own children.
    let (format, verdict) = match kind {
        ReportKind::Healthy => ("s3-healthy-run-v1", "passed"),
        #[cfg(feature = "uat-pg-topology")]
        ReportKind::StorageLeadership => ("s3-storage-leadership-run-v1", "recorder_passed"),
        #[cfg(feature = "uat-pg-topology")]
        ReportKind::StorageSpare => ("s3-storage-spare-run-v1", "recorder_passed"),
        #[cfg(feature = "uat-pg-topology")]
        ReportKind::StorageReturn => ("s3-storage-return-run-v1", "recorder_passed"),
        #[cfg(feature = "uat-pg-topology")]
        ReportKind::StorageCycles => ("s3-storage-cycles-run-v1", "recorder_passed"),
        #[cfg(feature = "uat-pg-topology")]
        ReportKind::StorageSpareCycles => ("s3-storage-spare-cycles-run-v1", "recorder_passed"),
        ReportKind::FrontendExit => ("s3-frontend-exit-run-v2", "recorder_passed"),
    };
    run["format"] = json!(format);
    run[verdict] = json!(passed);
    serde_json::to_writer_pretty(File::create_new(dir.join("run.json"))?, &run)?;
    println!(
        "{}: {} attempts, {} overlapping pairs, {} reads after another frontend's PUT, \
        {} ambiguous mutations, {} states, verdict {}, replay matches {}, {verdict} {}",
        dir.display(),
        replay.events.len() / 2,
        coverage.overlapping_pairs,
        coverage.reads_after_other_frontend_put,
        coverage.ambiguous_mutations,
        report.states,
        run["check"]["verdict"]["result"],
        replay_matches,
        passed,
    );
    Ok(passed)
}

async fn run(mut config: Config) -> Result<(), Error> {
    let build = binary_digest()?;
    let local = if config.endpoints.is_empty() {
        let server = TestServer::start_http_for_history(config.pair).await;
        config.endpoints.push(server.endpoint().to_owned());
        if let Some(second) = server.second_endpoint() {
            config.endpoints.push(second.into());
        }
        Some(server)
    } else {
        None
    };
    let (access, secret, region, ca, server_build) = if local.is_some() {
        (
            TEST_ACCESS_KEY.to_string(),
            TEST_SECRET_KEY.to_string(),
            TEST_REGION.to_string(),
            None,
            build.clone(),
        )
    } else {
        (
            env::var("AWS_TEST_ACCESS_KEY")?,
            env::var("AWS_TEST_SECRET_KEY")?,
            env::var("AWS_TEST_REGION").unwrap_or_else(|_| TEST_REGION.into()),
            env::var_os("S3_TEST_TLS_CA_CERT_PATH")
                .map(fs::read)
                .transpose()?,
            env::var("S3_HISTORY_SERVER_BUILD")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .ok_or("set S3_HISTORY_SERVER_BUILD for external runs")?,
        )
    };
    let credentials = SignedRequestCredentials {
        access_key: &access,
        secret_key: &secret,
        region: &region,
        tls_ca_pem: ca.as_deref(),
    };

    let client = s3_tests::build_client_with_ca(
        &config.endpoints[0],
        &access,
        &secret,
        &region,
        ca.as_deref(),
    );
    fs::create_dir(&config.dir)?;
    let mut trial = match &config.frontend_exit {
        Some(binary) => Some(frontend_exit::Trial::start(binary, &config, ca.as_deref()).await?),
        None => None,
    };
    let baseline = if trial.is_some() {
        let dir = config.dir.join("baseline");
        fs::create_dir(&dir)?;
        dir
    } else {
        config.dir.clone()
    };
    let make_recorder = |bucket| {
        let frontends = config
            .endpoints
            .iter()
            .map(|url| Frontend::new(url, credentials))
            .collect();
        Recorder::new(frontends, bucket, config.seed, config.bytes)
    };
    let create_bucket = async |bucket: &str| -> Result<(), Error> {
        s3_tests::create_bucket_request_in_region(&client, bucket, &region)
            .send()
            .await
            .map_err(|_| format!("could not create test bucket {bucket}"))?;
        Ok(())
    };
    #[cfg(feature = "uat-pg-topology")]
    let storage_trial = config
        .storage_trial
        .map(storage_return::Trial::new)
        .transpose()?;
    #[cfg(feature = "uat-pg-topology")]
    let cycle_trial = config
        .storage_cycles
        .map(|(fault, _)| storage_return::Trial::new((fault, storage_return::Mode::Quiet)))
        .transpose()?;
    #[cfg(feature = "uat-pg-topology")]
    let bucket = storage_trial
        .as_ref()
        .or(cycle_trial.as_ref())
        .map(|t| t.bucket.clone())
        .unwrap_or_else(s3_tests::unique_bucket);
    #[cfg(not(feature = "uat-pg-topology"))]
    let bucket = s3_tests::unique_bucket();
    create_bucket(&bucket).await?;
    let recorder = make_recorder(&bucket);
    let mut run = json!({
        "run_id": bucket,
        "initial_state": "fresh unversioned bucket",
        "recorder_sha256": build,
        "server_build": server_build,
        "region": region,
        "topology": if local.is_some() { "in-process shared local storage, dedicated listeners" } else { "external" },
        "frontends": config.endpoints,
        "seed": config.seed,
        "bytes": config.bytes,
        "faults": [],
        "interventions": [],
        "recovery": "unmeasured",
    });
    #[cfg(feature = "uat-pg-topology")]
    if let Some(storage_trial) = storage_trial {
        return storage_trial.run(&config.dir, recorder, run).await;
    }
    #[cfg(feature = "uat-pg-topology")]
    if let Some(cycle_trial) = cycle_trial {
        return cycle_trial
            .run_cycles(
                &config.dir,
                recorder,
                run,
                config.storage_cycles.expect("cycle count").1,
            )
            .await;
    }
    recorder.workload().await;
    let (history, observations) = recorder.finish();
    if let Some(trial) = &trial {
        run["topology"] = trial.topology.clone();
    }
    let result = persist(
        ReportKind::Healthy,
        &baseline,
        history,
        &observations,
        run.clone(),
    );
    let keys = KEYS.map(String::from);
    s3_tests::delete_all_and_bucket(&client, &bucket, &keys).await;
    if !result? {
        return Err(format!(
            "healthy history gate failed, see {}",
            baseline.join("run.json").display()
        )
        .into());
    }
    if let Some(trial) = trial.as_mut() {
        create_bucket(&trial.bucket).await?;
        let fault_bucket = trial.bucket.clone();
        let result = trial.run(make_recorder(&fault_bucket), run).await;
        let keys = frontend_exit::KEYS.map(String::from);
        s3_tests::delete_all_and_bucket(&client, &fault_bucket, &keys).await;
        if !result? {
            return Err("frontend exit gate failed, see run.json".into());
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    match Config::parse().and_then(|config| RT.block_on(run(config))) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
