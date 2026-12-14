// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::fs::File;
use std::io::BufReader;
use std::process::ExitCode;

use s3_history::{check, History, Report, Verdict, DEFAULT_MAX_STATES};

fn replay() -> Result<Report, String> {
    let mut args = std::env::args().skip(1);
    let usage = "usage: s3-history HISTORY.json [--max-states N]";
    let path = args.next().ok_or(usage)?;
    let max = match args.next().as_deref() {
        None => DEFAULT_MAX_STATES,
        Some("--max-states") => args.next().ok_or(usage)?.parse().map_err(|_| usage)?,
        _ => return Err(usage.into()),
    };
    if args.next().is_some() {
        return Err(usage.into());
    }
    let file = File::open(&path).map_err(|e| format!("{path}: {e}"))?;
    let history: History =
        serde_json::from_reader(BufReader::new(file)).map_err(|e| format!("{path}: {e}"))?;
    Ok(check(&history, max))
}

fn main() -> ExitCode {
    match replay() {
        Ok(report) => {
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
            match report.verdict {
                Verdict::Legal { .. } => ExitCode::SUCCESS,
                Verdict::Violation { .. } => ExitCode::from(1),
                Verdict::Inconclusive { .. } => ExitCode::from(2),
            }
        }
        Err(reason) => {
            eprintln!("inconclusive: {reason}");
            ExitCode::from(2)
        }
    }
}
