// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Two suffix mismatch messages; no dispatch/precedence or existence masking proof.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str = include_str!(
    "../../../../tests/fixtures/s3-error-renderers/create-bucket-namespace-suffix.json"
);

fn cause(identity: &str, requested: &str, current: &str) -> (String, &'static str, &'static str) {
    // Independent of the coordinator's message construction and fixture literals.
    match identity {
        "CreateBucketMismatchedAccountSuffix" => (
            format!("The requested bucket is an account-regional namespace bucket, but the requested AWS Account ID '{requested}' does not match the caller's AWS Account ID '{current}'. Specify the caller's AWS Account ID in the bucket name."),
            "test_account_regional_bucket_rejects_mismatched_account_suffix",
            "CreateBucket mismatched account-regional account",
        ),
        "CreateBucketMismatchedRegionSuffix" => (
            format!("The requested bucket is an account-regional namespace bucket, but the requested region '{requested}' does not match the current region '{current}'. Specify the targeted region in the bucket name."),
            "test_account_regional_bucket_rejects_mismatched_region_suffix",
            "CreateBucket mismatched account-regional region",
        ),
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

async fn assert_snapshot(entry: &serde_json::Value, values: [&str; 3], escaped: [&str; 3]) {
    let identity = entry["identity"].as_str().unwrap();
    let (reason, _, _) = cause(identity, values[0], values[1]);
    assert_eq!(entry["effective_operation"], "CreateBucket");
    assert_eq!(entry["stage_inventory"], "validation");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "InvalidBucketNamespace");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::InvalidBucketNamespace)"
    );
    // Classification and constructor output are not proof of dispatch selection.
    let operation = route("PUT", "/bucket", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::CreateBucket)
    );
    let error = ServerError::InvalidBucketNamespace {
        reason,
        bucket_namespace: values[2].to_string(),
    };
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "InvalidBucketNamespace");
    assert_renderer_snapshot(
        entry,
        ("PUT", ""),
        &[
            ("{{requested_value}}", escaped[0]),
            ("{{current_value}}", escaped[1]),
            ("{{bucket_namespace}}", escaped[2]),
        ],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn create_bucket_namespace_suffix_pins_two_distinct_shapes() {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        // These are supplied local values, not the live oracle's generated name,
        // account IDs or endpoint region, nor proof of coordinator composition.
        let values = match identity {
            "CreateBucketMismatchedAccountSuffix" => [
                "444455556666",
                "111122223333",
                "claude-s3-snapshot-444455556666-us-east-1-an",
            ],
            "CreateBucketMismatchedRegionSuffix" => [
                "us-west-2",
                "us-east-1",
                "claude-s3-snapshot-111122223333-us-west-2-an",
            ],
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_snapshot(entry, values, values).await;
        assert!(bodies.insert(entry["body_template"].as_str().unwrap()));
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "CreateBucketMismatchedAccountSuffix",
            "CreateBucketMismatchedRegionSuffix",
        ])
    );
}

#[tokio::test]
async fn create_bucket_namespace_suffix_escapes_message_and_namespace_locally() {
    // Invalid account/region/name values are local constructor robustness only.
    // This specialized renderer uses field escaping for both Message and
    // BucketNamespace: double quotes escape, apostrophes remain literal.
    for entry in inventory(INVENTORY)["renderers"].as_array().unwrap() {
        for (raw, escaped) in [
            ("", ""),
            ("<&\"'>", "&lt;&amp;&quot;'&gt;"),
            ("</Message><Injected/>", "&lt;/Message&gt;&lt;Injected/&gt;"),
            ("&lt;é", "&amp;lt;é"),
            (
                "{{requested_value}}{{current_value}}{{bucket_namespace}}{{request_id}}{{host_id}}",
                "{{requested_value}}{{current_value}}{{bucket_namespace}}{{request_id}}{{host_id}}",
            ),
        ] {
            assert_snapshot(entry, [raw; 3], [escaped; 3]).await;
        }
    }
}

#[test]
fn create_bucket_namespace_suffix_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    for entry in inventory["renderers"].as_array().unwrap() {
        let (_, function, case) =
            cause(entry["identity"].as_str().unwrap(), "requested", "current");
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/bucket_crud.rs#fn {function}()")
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        assert_oracle_case_reference(&entry["provenance"]);
    }
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for error in smithy["operations"]["CreateBucket"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .chain(smithy["service_errors"].as_array().unwrap())
    {
        assert_ne!(error["shape"], "com.amazonaws.s3#InvalidBucketNamespace");
    }
    // The specific modeled absence is not an empty CreateBucket error set and
    // does not assign runtime allowed errors or other request profiles.
}
