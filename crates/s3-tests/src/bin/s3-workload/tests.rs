// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::run::{Config, Op, Profile};
use s3_tests::{
    server::{TEST_ACCESS_KEY, TEST_SECRET_KEY},
    TestServer, RT,
};

fn dataset(endpoint: &str) -> Dataset {
    Dataset {
        endpoint: endpoint.into(),
        bucket: "workload-test".into(),
        region: "us-east-1".into(),
        seed: 17,
        objects: 12,
        object_bytes: 259,
    }
}

fn config(profile: Profile) -> Config {
    Config {
        profile,
        concurrency: 3,
        operations: 101,
        max_seconds: 60,
        verify_every: 2,
    }
}

#[test]
fn manifest_persists_before_seeding_and_never_overwrites() {
    let mut m = Manifest::new(dataset("http://localhost:9000")).unwrap();
    m.validate().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manifest");
    m.save(&path).unwrap();
    let saved: Manifest = read(path.to_str().unwrap()).unwrap();
    assert!(m.save(&path).is_err());
    assert_eq!(saved.key(1), m.key(1));
    assert_eq!(saved.payload(1), m.payload(1));
    assert_ne!(saved.payload(0), m.payload(1));
    m.dataset.seed += 1;
    assert_ne!(saved.payload(1), m.payload(1));
    m.dataset.endpoint = "https://name:secret@localhost".into();
    assert!(m.validate().is_err());
}

#[test]
fn reject_unbounded_or_empty_work() {
    let m = Manifest::new(dataset("http://localhost")).unwrap();
    let cfg = config(Profile::Mixed);
    for invalid in [
        Config {
            concurrency: 0,
            ..cfg
        },
        Config {
            concurrency: 13,
            ..cfg
        },
        Config {
            operations: 2,
            ..cfg
        },
        Config {
            max_seconds: 0,
            ..cfg
        },
        Config {
            verify_every: 0,
            ..cfg
        },
    ] {
        assert!(invalid.validate(&m).is_err());
    }
}

#[test]
fn histogram_merges_success_and_error_samples() {
    let mut left = stats::Stats::default();
    let mut right = stats::Stats::default();
    left.record(
        Duration::from_nanos(1),
        Ok(stats::Success {
            bytes: 42,
            verified: true,
            ..Default::default()
        }),
    );
    right.record(Duration::from_micros(17), Err("Timeout".into()));
    left.merge(right);
    assert_eq!(
        (
            left.completed,
            left.succeeded,
            left.payload_bytes,
            left.verified
        ),
        (2, 1, 42, 1)
    );
    assert_eq!(left.latency_us[&1], 1);
    assert_eq!(left.latency_us[&18], 1);
    assert_eq!(left.errors["Timeout"], 1);
}

pub(crate) async fn setup() -> (TestServer, Manifest, Client) {
    let server = TestServer::start_http().await;
    let m = Manifest::new(dataset(server.endpoint())).unwrap();
    let c = client(&m.dataset, TEST_ACCESS_KEY, TEST_SECRET_KEY, None);
    c.create_bucket()
        .bucket(&m.dataset.bucket)
        .send()
        .await
        .unwrap();
    m.check_bucket(&c).await.unwrap();
    m.claim(&c).await.unwrap();
    m.check_owner(&c).await.unwrap();
    (server, m, c)
}

#[test]
fn interrupted_dataset_and_cleanup_stay_inside_owned_slots() {
    RT.block_on(async {
        let (_server, m, c) = setup().await;
        let b = &m.dataset.bucket;
        assert!(m.claim(&c).await.is_err());
        assert!(m.check_ready(&c).await.is_err());
        m.populate(&c).await.unwrap();
        let mut altered = m.clone();
        altered.dataset.objects += 1;
        assert!(altered.cleanup(&c).await.is_err());
        m.check_ready(&c).await.unwrap();
        let unrelated = m.key(m.dataset.objects);
        c.put_object()
            .bucket(b)
            .key(&unrelated)
            .body(vec![42].into())
            .send()
            .await
            .unwrap();
        c.delete_object()
            .bucket(b)
            .key(m.key(1))
            .send()
            .await
            .unwrap();
        assert!(m.check_ready(&c).await.is_err());
        m.cleanup(&c).await.unwrap();
        assert!(m.check_owner(&c).await.is_err());
        let remaining = c.list_objects_v2().bucket(b).send().await.unwrap();
        assert_eq!(remaining.contents().len(), 1);
        assert_eq!(remaining.contents()[0].key(), Some(unrelated.as_str()));
    });
}

#[test]
fn all_profiles_replay_and_account_for_every_operation() {
    RT.block_on(async {
        let (_server, m, c) = setup().await;
        for profile in [Profile::Mixed, Profile::ReadHeavy, Profile::WriteHeavy] {
            let cfg = config(profile);
            let mut previous = None;
            for _ in 0..2 {
                m.populate(&c).await.unwrap();
                let report = run::measure(&c, &m, &cfg).await.unwrap();
                assert!(
                    report.success(),
                    "{}",
                    serde_json::to_string(&report).unwrap()
                );
                assert_eq!(report.completed, cfg.operations);
                assert!(report.operations[&Op::Get].verified > 0);
                let counts: Vec<_> = report
                    .operations
                    .iter()
                    .map(|(op, s)| {
                        assert_eq!(s.latency_us.values().sum::<u64>(), s.completed);
                        if matches!(op, Op::Get | Op::Put) {
                            assert_eq!(
                                s.payload_bytes,
                                s.completed * m.dataset.object_bytes as u64
                            );
                        }
                        (*op, s.completed, s.verified)
                    })
                    .collect();
                if let Some(first) = previous {
                    assert_eq!(first, counts);
                }
                previous = Some(counts);
            }
        }
    });
}

#[test]
fn verified_get_detects_same_length_corruption() {
    RT.block_on(async {
        let (_server, m, c) = setup().await;
        for i in 0..m.dataset.objects {
            c.put_object()
                .bucket(&m.dataset.bucket)
                .key(m.key(i))
                .body(vec![0; m.dataset.object_bytes].into())
                .send()
                .await
                .unwrap();
        }
        let cfg = Config {
            verify_every: 1,
            ..config(Profile::ReadHeavy)
        };
        let report = run::measure(&c, &m, &cfg).await.unwrap();
        assert!(!report.success());
        assert!(report.operations[&Op::Get].errors["PayloadMismatch"] > 0);
    });
}

#[test]
fn versioning_prevents_dataset_mutation() {
    use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};

    RT.block_on(async {
        let (_server, m, c) = setup().await;
        for status in [
            BucketVersioningStatus::Enabled,
            BucketVersioningStatus::Suspended,
        ] {
            c.put_bucket_versioning()
                .bucket(&m.dataset.bucket)
                .versioning_configuration(VersioningConfiguration::builder().status(status).build())
                .send()
                .await
                .unwrap();
            assert!(m.check_bucket(&c).await.is_err());
        }
    });
}

#[test]
fn run_file_selects_exactly_one_mode() {
    let fixed = serde_json::to_value(config(Profile::Mixed)).unwrap();
    assert!(matches!(
        serde_json::from_value::<Run>(fixed).unwrap(),
        Run::Fixed(_)
    ));
    let mut schedule = serde_json::json!({
        "concurrency": 2, "verify_every": 2, "max_seconds": 10,
        "phases":[
            {"name":"read","arrivals":2,"duration_ms":1000,"workload":{"mix":"read-heavy"}},
            {"name":"write","arrivals":5,"duration_ms":1000,"workload":"put-get"}
        ]
    });
    assert!(matches!(
        serde_json::from_value::<Run>(schedule.clone()).unwrap(),
        Run::Scheduled(_)
    ));
    schedule["operations"] = 10.into();
    assert!(serde_json::from_value::<Run>(schedule).is_err());
}

#[test]
fn distributed_payloads_match_the_single_generator_in_global_order() {
    let mut data = dataset("http://localhost");
    data.seed = 42;
    data.objects = 96;
    data.object_bytes = 8192;
    let single = Manifest::new(data).unwrap();
    let mut distinct = std::collections::HashSet::new();
    for client in 0..3 {
        let mut member = serde_json::to_value(&single).unwrap();
        member["dataset"]["seed"] = (single.dataset.seed ^ client as u64).into();
        member["dataset"]["objects"] = 32.into();
        member["payload_range"] = serde_json::json!({"seed": 42, "start": client * 32});
        let manifest: Manifest = serde_json::from_value(member).unwrap();
        manifest.validate().unwrap();
        for local in 0..32 {
            let bytes = manifest.payload(local);
            assert_eq!(bytes, single.payload(client * 32 + local));
            assert!(distinct.insert(bytes));
        }
    }
    assert_eq!(distinct.len(), 96);
}
