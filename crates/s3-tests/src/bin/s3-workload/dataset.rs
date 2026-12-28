// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::{fs::OpenOptions, io::Write, path::Path};

use aws_sdk_s3::Client;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use crate::{failure, Result, TIMEOUT};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Dataset {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub seed: u64,
    pub objects: usize,
    pub object_bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub dataset: Dataset,
    namespace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_range: Option<PayloadRange>,
}

// Distributed workers have independent selection seeds, but payloads must
// reproduce the same aggregate dataset regardless of the client count.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PayloadRange {
    seed: u64,
    start: usize,
}

// SplitMix64. Separate streams for object contents and worker choices.
pub struct Stream(pub u64);

impl Stream {
    pub fn word(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let x = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
}

impl Manifest {
    pub fn new(dataset: Dataset) -> Result<Self> {
        let mut id = [0; 16];
        aws_lc_rs::rand::fill(&mut id).map_err(|_| "namespace generation failed")?;
        let namespace = format!("workload-v1-{:032x}", u128::from_le_bytes(id));
        Ok(Self {
            dataset,
            namespace,
            payload_range: None,
        })
    }

    // Single-iteration UAT moves PG 0. Writing unrelated namespace metadata
    // there changes the prerequisites for the acting-set transition.
    pub fn for_uat(endpoint: String, region: String, pg_count: u32) -> Result<Self> {
        if !(2..=65536).contains(&pg_count) || !endpoint.starts_with("https://localhost:") {
            return Err("expected a loopback UAT cluster with 2..65536 PGs".into());
        }
        let topology = storage::PgTopology::new(&(0..pg_count).collect::<Vec<_>>())
            .map_err(|e| e.to_string())?;
        for _ in 0..10000 {
            let bucket = s3_tests::unique_bucket();
            if topology.bucket_pg(&bucket) == 0 {
                continue;
            }
            let m = Self::new(Dataset {
                endpoint: endpoint.clone(),
                region: region.clone(),
                bucket,
                seed: 42,
                objects: 8,
                object_bytes: 8192,
            })?;
            let outside = |key: &str| topology.object_pg(&m.dataset.bucket, key) != 0;
            if outside(&m.marker()) && (0..m.dataset.objects).all(|i| outside(&m.key(i))) {
                return Ok(m);
            }
        }
        Err("could not place foreground metadata outside PG 0".into())
    }

    pub fn validate(&self) -> Result<()> {
        let d = &self.dataset;
        let url = url::Url::parse(&d.endpoint).map_err(|_| "invalid endpoint")?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || d.region.is_empty()
            || d.bucket.is_empty()
            || !d
                .bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
        {
            return Err("expected HTTP(S) origin, region and bucket name".into());
        }
        if !(1..=1_000_000).contains(&d.objects)
            || !(1..=16 * 1024 * 1024).contains(&d.object_bytes)
        {
            return Err("expected 1..1000000 objects of 1..16777216 bytes".into());
        }
        if self
            .payload_range
            .as_ref()
            .is_some_and(|range| range.start > 1_000_000 - d.objects)
        {
            return Err("payload range exceeds aggregate object limit".into());
        }
        if !self
            .namespace
            .strip_prefix("workload-v1-")
            .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err("invalid manifest namespace".into());
        }
        Ok(())
    }

    fn encoded(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("serializable dataset")
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        f.write_all(&self.encoded())
            .and_then(|_| f.sync_all())
            .map_err(|e| e.to_string())
    }

    pub fn prefix(&self) -> String {
        format!("{}/objects/", self.namespace)
    }

    pub fn key(&self, index: usize) -> String {
        format!("{}{:08}", self.prefix(), index)
    }

    fn marker(&self) -> String {
        format!("{}/owner", self.namespace)
    }

    pub fn payload(&self, index: usize) -> Vec<u8> {
        let (seed, global_index) = match &self.payload_range {
            Some(range) => (range.seed, range.start + index),
            None => (self.dataset.seed, index),
        };
        let mut rng = Stream(seed ^ global_index as u64);
        let mut bytes = vec![0; self.dataset.object_bytes];
        for chunk in bytes.chunks_mut(8) {
            chunk.copy_from_slice(&rng.word().to_le_bytes()[..chunk.len()]);
        }
        bytes
    }

    pub async fn check_bucket(&self, c: &Client) -> Result<()> {
        let version = c
            .get_bucket_versioning()
            .bucket(&self.dataset.bucket)
            .send()
            .await
            .map_err(failure)?;
        if version.status().is_some() {
            return Err("use a bucket that has never been versioned".into());
        }
        Ok(())
    }

    pub async fn claim(&self, c: &Client) -> Result<()> {
        c.put_object()
            .bucket(&self.dataset.bucket)
            .key(self.marker())
            .if_none_match("*")
            .body(self.encoded().into())
            .send()
            .await
            .map_err(failure)?;
        Ok(())
    }

    pub async fn check_owner(&self, c: &Client) -> Result<()> {
        let expected = self.encoded();
        let marker = c
            .get_object()
            .bucket(&self.dataset.bucket)
            .key(self.marker())
            .send()
            .await
            .map_err(failure)?;
        if marker.content_length() != Some(expected.len() as i64) {
            return Err("ownership marker length mismatch".into());
        }
        let body = timeout(TIMEOUT, marker.body.collect())
            .await
            .map_err(|_| "marker timeout")?
            .map_err(|_| "marker read failed")?;
        if body.into_bytes().as_ref() != expected {
            return Err("ownership marker mismatch".into());
        }
        Ok(())
    }

    pub async fn populate(&self, c: &Client) -> Result<()> {
        for i in 0..self.dataset.objects {
            c.put_object()
                .bucket(&self.dataset.bucket)
                .key(self.key(i))
                .body(self.payload(i).into())
                .send()
                .await
                .map_err(failure)?;
        }
        self.check_ready(c).await
    }

    // Require a complete starting set, including after a previous interrupted run.
    pub async fn check_ready(&self, c: &Client) -> Result<()> {
        let mut token = None;
        let mut index = 0;
        loop {
            let page = c
                .list_objects_v2()
                .bucket(&self.dataset.bucket)
                .prefix(self.prefix())
                .set_continuation_token(token)
                .send()
                .await
                .map_err(failure)?;
            for item in page.contents() {
                if item.key() != Some(self.key(index).as_str())
                    || item.size() != Some(self.dataset.object_bytes as i64)
                {
                    return Err("unexpected key or size, check dataset before reset".into());
                }
                index += 1;
            }
            if page.is_truncated() != Some(true) {
                break;
            }
            if page.contents().is_empty() || index >= self.dataset.objects {
                return Err("unexpected dataset pagination".into());
            }
            token = Some(
                page.next_continuation_token()
                    .ok_or("missing continuation token")?
                    .to_owned(),
            );
        }
        if index != self.dataset.objects {
            return Err("incomplete dataset, reset before use".into());
        }
        Ok(())
    }

    pub async fn cleanup(&self, c: &Client) -> Result<()> {
        self.check_owner(c).await?;
        for i in 0..self.dataset.objects {
            c.delete_object()
                .bucket(&self.dataset.bucket)
                .key(self.key(i))
                .send()
                .await
                .map_err(failure)?;
        }
        // Remove the ownership proof last so an interrupted cleanup is resumable.
        c.delete_object()
            .bucket(&self.dataset.bucket)
            .key(self.marker())
            .send()
            .await
            .map_err(failure)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uat_foreground_excludes_moving_pg_including_ownership_marker() {
        let topology = storage::PgTopology::new(&(0..17).collect::<Vec<_>>()).unwrap();
        let m = Manifest::for_uat("https://localhost:9000".into(), "us-east-1".into(), 17).unwrap();
        m.validate().unwrap();
        let bucket = &m.dataset.bucket;
        assert_ne!(topology.bucket_pg(bucket), 0);
        assert_ne!(topology.object_pg(bucket, &m.marker()), 0);
        for i in 0..m.dataset.objects {
            assert_ne!(topology.object_pg(bucket, &m.key(i)), 0);
        }
        assert!(Manifest::for_uat("https://localhost:9000".into(), "us-east-1".into(), 1).is_err());
        assert!(Manifest::for_uat("https://example.com".into(), "us-east-1".into(), 17).is_err());
    }
}
