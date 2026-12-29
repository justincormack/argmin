// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

mod dataset;
mod local;
mod run;
mod stats;

use std::{env, fs, path::Path, time::Duration};

use aws_sdk_s3::{
    config::retry::RetryConfig,
    error::{ProvideErrorMetadata, SdkError},
    Client,
};
use dataset::{Dataset, Manifest};
use serde::de::DeserializeOwned;

type Result<T> = std::result::Result<T, String>;
const TIMEOUT: Duration = Duration::from_secs(30);

fn failure<E: ProvideErrorMetadata>(err: SdkError<E>) -> String {
    if let Some(code) = err.as_service_error().and_then(|e| e.code()) {
        return code.to_owned();
    }
    // HEAD errors often have an empty body and no modeled S3 error code.
    if let Some(response) = err.raw_response() {
        return format!("HTTP{}", response.status().as_u16());
    }
    match err {
        SdkError::TimeoutError(_) => "Timeout",
        SdkError::DispatchFailure(_) => "Transport",
        SdkError::ConstructionFailure(_) => "Construction",
        _ => "Response",
    }
    .into()
}

fn client(dataset: &Dataset, access: &str, secret: &str, ca: Option<&[u8]>) -> Client {
    let base =
        s3_tests::build_client_with_ca(&dataset.endpoint, access, secret, &dataset.region, ca);
    Client::from_conf(
        base.config()
            .to_builder()
            .retry_config(RetryConfig::disabled())
            .build(),
    )
}

fn read<T: DeserializeOwned>(path: &str) -> Result<T> {
    let bytes = fs::read(path).map_err(|e| format!("{path}: {e}"))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{path}: {e}"))
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Run {
    Fixed(run::Config),
    Scheduled(run::Schedule),
}

fn print_report(report: &impl serde::Serialize) -> Result<()> {
    println!(
        "{}",
        serde_json::to_string(report).map_err(|e| e.to_string())?
    );
    Ok(())
}

const USAGE: &str = "s3-workload prepare DATASET.json MANIFEST.json
s3-workload run MANIFEST.json RUN.json
s3-workload observe MANIFEST.json RUN_ID (audit GETs, JSON array of indexes on stdin)
s3-workload claim MANIFEST.json (multihost coordinator only)
s3-workload reset MANIFEST.json
s3-workload cleanup MANIFEST.json
s3-workload local-scenario expire|abort|delete COUNT RUN.json (disposable local server)
Set ARGMIN_WORKLOAD_ACCESS_KEY, ARGMIN_WORKLOAD_SECRET_KEY and optionally ARGMIN_WORKLOAD_CA.
See guides/s3-workload.md. Use only a dedicated unversioned test bucket.";

async fn execute(args: &[String]) -> Result<()> {
    if let [cmd, kind, count, schedule] = args {
        if cmd == "local-scenario" {
            return local::execute(kind, count, read(schedule)?).await;
        }
    }
    let (manifest, path) = match args {
        [cmd, path] if cmd == "uat-prepare" => (
            Manifest::for_uat(
                env::var("S3_TEST_ENDPOINT").map_err(|_| "missing UAT endpoint")?,
                env::var("ARGMIN_REGION").map_err(|_| "missing UAT region")?,
                env::var("ARGMIN_PG_COUNT")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .ok_or("missing UAT PG count")?,
            )?,
            path,
        ),
        [cmd, config, path] if cmd == "prepare" => (Manifest::new(read(config)?)?, path),
        [cmd, path, _] if matches!(cmd.as_str(), "run" | "observe") => (read(path)?, path),
        [cmd, path] if matches!(cmd.as_str(), "cleanup" | "reset" | "claim") => (read(path)?, path),
        _ => return Err(USAGE.into()),
    };
    manifest.validate()?;
    let credential = |name| {
        env::var(name)
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("missing {name}"))
    };
    let ca = env::var_os("ARGMIN_WORKLOAD_CA")
        .map(fs::read)
        .transpose()
        .map_err(|e| e.to_string())?;
    let client = client(
        &manifest.dataset,
        &credential("ARGMIN_WORKLOAD_ACCESS_KEY")?,
        &credential("ARGMIN_WORKLOAD_SECRET_KEY")?,
        ca.as_deref(),
    );
    if args[0] == "uat-prepare" {
        client
            .create_bucket()
            .bucket(&manifest.dataset.bucket)
            .send()
            .await
            .map_err(failure)?;
    }
    manifest.check_bucket(&client).await?;
    if matches!(args[0].as_str(), "prepare" | "uat-prepare") {
        manifest.save(Path::new(path))?;
    }
    // The multihost coordinator persists every assigned manifest before
    // dispatch. Claim still uses the same conditional ownership marker.
    if matches!(args[0].as_str(), "prepare" | "uat-prepare" | "claim") {
        manifest.claim(&client).await?;
    }
    manifest.check_owner(&client).await?;
    match args[0].as_str() {
        "prepare" | "uat-prepare" | "claim" | "reset" => manifest.populate(&client).await,
        "cleanup" => manifest.cleanup(&client).await,
        "observe" => {
            let indexes = serde_json::from_reader(std::io::stdin()).map_err(|e| e.to_string())?;
            // Flush each complete record before dispatching the next GET.
            // A batch deadline can interrupt any subsequent request.
            use std::io::Write;
            print_report(&serde_json::json!({"run": args[2], "manifest": manifest}))?;
            run::observe(&client, &manifest, indexes, |read| {
                print_report(&read)?;
                std::io::stdout().flush().map_err(|e| e.to_string())
            })
            .await
        }
        "run" => {
            let config: Run = read(&args[2])?;
            match &config {
                Run::Fixed(c) => c.validate(&manifest)?,
                Run::Scheduled(c) => c.validate(&manifest)?,
            }
            manifest.check_ready(&client).await?;
            let success = match &config {
                Run::Fixed(c) => {
                    let report = run::measure(&client, &manifest, c).await?;
                    print_report(&report)?;
                    report.success()
                }
                Run::Scheduled(c) => {
                    let report = run::scheduled(&client, &manifest, c).await?;
                    print_report(&report)?;
                    report.success()
                }
            };
            if !success {
                return Err(
                    "incomplete or failed run, inspect report and reset before reuse".into(),
                );
            }
            Ok(())
        }
        _ => unreachable!(),
    }
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--help" | "-h")) {
        println!("{USAGE}");
        return std::process::ExitCode::SUCCESS;
    }
    match s3_tests::RT.block_on(execute(&args)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("s3-workload: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests;
