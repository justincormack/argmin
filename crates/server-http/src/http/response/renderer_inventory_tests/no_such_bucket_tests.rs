// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! ListObjectsV2 missing-bucket snapshots, not global NoSuchBucket permissions.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/no-such-bucket.json");

async fn assert_snapshot(bucket: &str, escaped_bucket: &str) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "ListObjectsV2NoSuchBucket");
    assert_eq!(entry["effective_operation"], "ListObjectsV2");
    assert_eq!(entry["stage_inventory"], "service");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::BucketNotFound)"
    );
    assert_eq!(entry["status"], 404);
    assert_eq!(entry["code"], "NoSuchBucket");
    let operation = route("GET", "/bucket", "list-type=2").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::ListObjectsV2)
    );
    let error = ServerError::BucketNotFound {
        name: bucket.to_string(),
    };
    assert_eq!(error.http_status(), 404);
    assert_eq!(error.s3_error_code(), "NoSuchBucket");
    assert_renderer_snapshot(
        entry,
        ("GET", "list-type=2"),
        &[("{{bucket_name}}", escaped_bucket)],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn list_objects_v2_no_such_bucket_pins_scoped_shape() {
    // The AWS oracle uses a generated unique bucket name, not this local literal.
    assert_snapshot("claude-s3-missing-snapshot", "claude-s3-missing-snapshot").await;
}

#[tokio::test]
async fn list_objects_v2_no_such_bucket_escapes_fields_locally() {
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
fn list_objects_v2_no_such_bucket_requires_exact_oracle_and_model_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/bucket_list.rs#fn test_list_objects_v2_no_such_bucket_error_shape()"
    );
    assert_eq!(entry["provenance"]["case"], "ListObjectsV2 missing bucket");
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    let errors = smithy["operations"]["ListObjectsV2"]["errors"]
        .as_array()
        .unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["shape"], "com.amazonaws.s3#NoSuchBucket");
    assert_eq!(errors[0]["http_error"], 404);
    assert_eq!(errors[0]["error_type"], "client");
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
    // Model membership does not establish this full wire shape, dispatch
    // selection, precedence or permission for other operations/profiles.
}
