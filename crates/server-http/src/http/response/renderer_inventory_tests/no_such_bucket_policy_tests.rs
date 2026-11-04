// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Missing-policy shape for GetBucketPolicyStatus only, not other policy APIs.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/no-such-bucket-policy.json");

async fn assert_snapshot(bucket: &str, escaped_bucket: &str) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "GetBucketPolicyStatusNoSuchBucketPolicy");
    assert_eq!(entry["effective_operation"], "GetBucketPolicyStatus");
    assert_eq!(entry["stage_inventory"], "service");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::NoSuchBucketPolicy)"
    );
    assert_eq!(entry["status"], 404);
    assert_eq!(entry["code"], "NoSuchBucketPolicy");
    let operation = route("GET", "/bucket", "policyStatus=").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::GetBucketPolicyStatus)
    );
    let error = ServerError::NoSuchBucketPolicy {
        bucket: bucket.to_string(),
    };
    assert_eq!(error.http_status(), 404);
    assert_eq!(error.s3_error_code(), "NoSuchBucketPolicy");
    assert_renderer_snapshot(
        entry,
        ("GET", "policyStatus="),
        &[("{{bucket_name}}", escaped_bucket)],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn get_bucket_policy_status_no_policy_pins_scoped_shape() {
    // The AWS oracle creates a real bucket with a generated name, not this literal.
    assert_snapshot("claude-s3-policy-snapshot", "claude-s3-policy-snapshot").await;
}

#[tokio::test]
async fn get_bucket_policy_status_no_policy_escapes_fields_locally() {
    // Constructor robustness only: these are not valid bucket names or AWS profiles.
    for (raw, escaped) in [
        ("", ""),
        ("<&\"'>", "&lt;&amp;&quot;'&gt;"),
        (
            "</BucketName><Injected/>",
            "&lt;/BucketName&gt;&lt;Injected/&gt;",
        ),
        ("&lt;é", "&amp;lt;é"),
        (
            "{{bucket_name}}{{request_id}}{{host_id}}",
            "{{bucket_name}}{{request_id}}{{host_id}}",
        ),
    ] {
        assert_snapshot(raw, escaped).await;
    }
}

#[test]
fn get_bucket_policy_status_no_policy_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/bucket_policy.rs#fn test_get_bucket_policy_status_no_policy_error_shape()"
    );
    assert_eq!(
        entry["provenance"]["case"],
        "GetBucketPolicyStatus without policy"
    );
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    assert!(smithy["operations"]["GetBucketPolicyStatus"]["errors"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
    // An empty modeled set does not prohibit this observed extension. Neither
    // it nor this constructor test enforces runtime selection or precedence.
}
