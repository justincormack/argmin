// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Accelerated logical cleanup on a private TestServer. Never accept an
//! endpoint or change lifecycle rules on a user's bucket.
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_s3::{
    primitives::ByteStream,
    types::{
        AbortIncompleteMultipartUpload, BucketLifecycleConfiguration, ExpirationStatus,
        LifecycleExpiration, LifecycleRule, LifecycleRuleFilter,
    },
    Client,
};
use s3_tests::{
    put_bucket_lifecycle_with_md5,
    server::{TEST_ACCESS_KEY, TEST_REGION, TEST_SECRET_KEY},
    TestServer,
};
use tokio::time::{sleep, timeout, Instant};

use crate::{client, failure, print_report, run, Dataset, Manifest, Result, TIMEOUT};

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Expire,
    Abort,
    Delete,
}

const TARGET: &str = "workload-cleanup";

impl Scenario {
    async fn prepare(self, c: &Client, count: usize) -> Result<()> {
        if self != Self::Delete {
            c.create_bucket()
                .bucket(TARGET)
                .send()
                .await
                .map_err(failure)?;
            let rule = LifecycleRule::builder()
                .id("expire-workload")
                .filter(LifecycleRuleFilter::builder().prefix("due/").build())
                .status(ExpirationStatus::Enabled);
            let rule = if self == Self::Expire {
                rule.expiration(LifecycleExpiration::builder().days(1).build())
            } else {
                rule.abort_incomplete_multipart_upload(
                    AbortIncompleteMultipartUpload::builder()
                        .days_after_initiation(1)
                        .build(),
                )
            };
            let config = BucketLifecycleConfiguration::builder()
                .rules(rule.build().map_err(|e| e.to_string())?)
                .build()
                .map_err(|e| e.to_string())?;
            put_bucket_lifecycle_with_md5(c, TARGET, config)
                .send()
                .await
                .map_err(failure)?;
        }
        for i in 0..count {
            let key = format!("due/{i}");
            let body = ByteStream::from(vec![42; 8192]);
            if self == Self::Abort {
                let upload = c
                    .create_multipart_upload()
                    .bucket(TARGET)
                    .key(&key)
                    .send()
                    .await
                    .map_err(failure)?;
                c.upload_part()
                    .bucket(TARGET)
                    .key(key)
                    .upload_id(upload.upload_id().ok_or("missing upload id")?)
                    .part_number(1)
                    .body(body)
                    .send()
                    .await
                    .map_err(failure)?;
            } else {
                let bucket = if self == Self::Delete {
                    let name = format!("{TARGET}-{i}");
                    c.create_bucket()
                        .bucket(&name)
                        .send()
                        .await
                        .map_err(failure)?;
                    name
                } else {
                    TARGET.to_owned()
                };
                c.put_object()
                    .bucket(&bucket)
                    .key(&key)
                    .body(body)
                    .send()
                    .await
                    .map_err(failure)?;
                if self == Self::Delete {
                    c.delete_object()
                        .bucket(&bucket)
                        .key(key)
                        .send()
                        .await
                        .map_err(failure)?;
                    if !c
                        .list_objects_v2()
                        .bucket(bucket)
                        .send()
                        .await
                        .map_err(failure)?
                        .contents()
                        .is_empty()
                    {
                        return Err("cleanup left objects".into());
                    }
                }
            }
        }
        if self.remaining(c).await? != count {
            return Err("fixture inventory mismatch".into());
        }
        Ok(())
    }

    async fn remaining(self, c: &Client) -> Result<usize> {
        // Isolated server, at most 256 items, all within a single listing.
        Ok(match self {
            Self::Expire => c
                .list_objects_v2()
                .bucket(TARGET)
                .prefix("due/")
                .send()
                .await
                .map_err(failure)?
                .contents()
                .len(),
            Self::Abort => c
                .list_multipart_uploads()
                .bucket(TARGET)
                .prefix("due/")
                .send()
                .await
                .map_err(failure)?
                .uploads()
                .len(),
            Self::Delete => c
                .list_buckets()
                .send()
                .await
                .map_err(failure)?
                .buckets()
                .iter()
                .filter(|b| b.name().is_some_and(|n| n.starts_with("workload-cleanup-")))
                .count(),
        })
    }

    async fn drain(
        self,
        c: &Client,
        server: &Arc<TestServer>,
        count: usize,
        at: u64,
        start: Instant,
        observations: &mut Vec<(u128, usize)>,
    ) -> Result<()> {
        if self == Self::Delete {
            for i in 0..count {
                c.delete_bucket()
                    .bucket(format!("{TARGET}-{i}"))
                    .send()
                    .await
                    .map_err(failure)?;
            }
        }
        loop {
            if self != Self::Delete {
                let owned = Arc::clone(server);
                tokio::task::spawn_blocking(move || owned.run_lifecycle_sweep_at(at))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())?;
            }
            let n = self.remaining(c).await?;
            observations.push((start.elapsed().as_micros(), n));
            if n == 0 {
                return Ok(());
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
}

fn sweep_time() -> Result<u64> {
    // One-day rules round up to the next UTC midnight.
    Ok((SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        + Duration::from_secs(3 * 86400))
    .as_millis() as u64)
}

pub async fn execute(kind: &str, count: &str, schedule: run::Schedule) -> Result<()> {
    let scenario = match kind {
        "expire" => Scenario::Expire,
        "abort" => Scenario::Abort,
        "delete" => Scenario::Delete,
        _ => return Err("expected expire, abort or delete".into()),
    };
    let count = count
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=256).contains(n))
        .ok_or("expected count 1..256")?;
    let server = Arc::new(TestServer::start_http().await);
    let manifest = Manifest::new(Dataset {
        endpoint: server.endpoint().into(),
        region: TEST_REGION.into(),
        bucket: "workload-reads".into(),
        seed: 42,
        objects: 32,
        object_bytes: 8192,
    })?;
    schedule.validate(&manifest)?;
    let c = client(&manifest.dataset, TEST_ACCESS_KEY, TEST_SECRET_KEY, None);
    c.create_bucket()
        .bucket(&manifest.dataset.bucket)
        .send()
        .await
        .map_err(failure)?;
    manifest.claim(&c).await?;
    manifest.populate(&c).await?;
    scenario.prepare(&c, count).await?;
    let at = sweep_time()?;
    let start = Instant::now();
    let cleanup_client = c.clone();
    // Keep the server alive until both foreground traffic and cleanup finish.
    let cleanup_server = Arc::clone(&server);
    let (report, window) = run::scheduled_with_cleanup(
        &c,
        &manifest,
        &schedule,
        start + Duration::from_millis(100),
        async move {
            let mut observations = vec![(0, count)];
            let outcome = timeout(
                TIMEOUT,
                scenario.drain(
                    &cleanup_client,
                    &cleanup_server,
                    count,
                    at,
                    start,
                    &mut observations,
                ),
            )
            .await
            .unwrap_or_else(|_| Err("drain deadline exceeded".into()));
            (observations, outcome)
        },
    )
    .await?;
    let (observations, cleanup) = window.result;
    let overlap = window.overlapping_requests > 0;
    print_report(&serde_json::json!({
        "scenario": kind, "eligible": count, "trigger_us": (window.triggered - start).as_micros(),
        "cleanup_finished_us": (window.finished - start).as_micros(),
        "overlapping_requests": window.overlapping_requests,
        "sweep_unix_ms": (scenario != Scenario::Delete).then_some(at),
        "remaining_by_elapsed_us": observations, "deadline_seconds": TIMEOUT.as_secs(),
        "overlap": overlap, "error": cleanup.as_ref().err(), "foreground": report
    }))?;
    cleanup?;
    if !overlap || !report.success() {
        return Err("missing overlap or incomplete foreground".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_cleanup_checks_eligible_inventory_and_observes_drain() {
        s3_tests::RT.block_on(async {
            for scenario in [Scenario::Expire, Scenario::Abort, Scenario::Delete] {
                let server = Arc::new(TestServer::start_http().await);
                let c = s3_tests::build_client_with_ca(
                    server.endpoint(),
                    TEST_ACCESS_KEY,
                    TEST_SECRET_KEY,
                    TEST_REGION,
                    None,
                );
                scenario.prepare(&c, 2).await.unwrap();
                let at = sweep_time().unwrap();
                let mut observations = Vec::new();
                timeout(
                    TIMEOUT,
                    scenario.drain(&c, &server, 2, at, Instant::now(), &mut observations),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(observations.last().unwrap().1, 0);
            }
        });
    }
}
