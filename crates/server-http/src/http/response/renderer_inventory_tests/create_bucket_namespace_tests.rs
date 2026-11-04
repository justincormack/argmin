// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Three scoped namespace-header causes, not general namespace/precedence coverage.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str = include_str!(
    "../../../../tests/fixtures/s3-error-renderers/create-bucket-missing-namespace-header.json"
);

const INVALID_HEADERS: &str = include_str!(
    "../../../../tests/fixtures/s3-error-renderers/create-bucket-invalid-namespace-header.json"
);

fn invalid_header_cause(
    identity: &str,
    bucket: &str,
) -> (ServerError, &'static str, &'static str, &'static str) {
    match identity {
        "CreateBucketAccountRegionalHeaderRequiresSuffix" => (
            ServerError::AccountRegionalNamespaceHeaderRequiresSuffix { bucket: bucket.to_string() },
            "S3Response::error_with_ids(ServerError::AccountRegionalNamespaceHeaderRequiresSuffix)",
            "test_account_regional_header_rejects_ordinary_bucket_name",
            "CreateBucket account-regional header with ordinary name",
        ),
        "CreateBucketGlobalHeaderRejectedForAccountRegionalName" => (
            ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket { bucket: bucket.to_string() },
            "S3Response::error_with_ids(ServerError::GlobalNamespaceHeaderRejectedForAccountRegionalBucket)",
            "test_account_regional_name_rejects_global_namespace_header",
            "CreateBucket account-regional name with global namespace header",
        ),
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

async fn assert_invalid_header_snapshots(bucket: &str, escaped_bucket: &str) {
    let inventory = inventory(INVALID_HEADERS);
    let mut seen = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (error, entrypoint, _, _) = invalid_header_cause(identity, bucket);
        assert_eq!(entry["effective_operation"], "CreateBucket");
        assert_eq!(entry["stage_inventory"], "validation");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["renderer_entrypoint"], entrypoint);
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["code"], "InvalidNamespaceHeader");
        assert_eq!(error.http_status(), 400);
        assert_eq!(error.s3_error_code(), "InvalidNamespaceHeader");
        assert_renderer_snapshot(
            entry,
            ("PUT", ""),
            &[("{{bucket_name}}", escaped_bucket)],
            |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
        )
        .await;
        assert!(bodies.insert(entry["body_template"].as_str().unwrap()));
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "CreateBucketAccountRegionalHeaderRequiresSuffix",
            "CreateBucketGlobalHeaderRejectedForAccountRegionalName",
        ])
    );
}

#[tokio::test]
async fn create_bucket_invalid_namespace_headers_pin_distinct_shapes() {
    // Generated names belong to the AWS profiles; this literal is constructor
    // evidence only, not proof that either cause is dispatched for this name.
    assert_invalid_header_snapshots(
        "claude-s3-namespace-snapshot",
        "claude-s3-namespace-snapshot",
    )
    .await;
}

#[tokio::test]
async fn create_bucket_invalid_namespace_headers_escape_echoed_fields_locally() {
    // Invalid names and marker-shaped data are local robustness checks only.
    for (raw, escaped) in [
        ("", ""),
        ("<&\"'>", "&lt;&amp;&quot;'&gt;"),
        ("</Header><Injected/>", "&lt;/Header&gt;&lt;Injected/&gt;"),
        ("&lt;é", "&amp;lt;é"),
        (
            "{{bucket_name}}{{request_id}}{{host_id}}",
            "{{bucket_name}}{{request_id}}{{host_id}}",
        ),
    ] {
        assert_invalid_header_snapshots(raw, escaped).await;
    }
}

#[test]
fn create_bucket_invalid_namespace_headers_require_scoped_oracle_provenance() {
    let inventory = inventory(INVALID_HEADERS);
    for entry in inventory["renderers"].as_array().unwrap() {
        let (_, _, function, case) =
            invalid_header_cause(entry["identity"].as_str().unwrap(), "bucket");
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
        assert_ne!(error["shape"], "com.amazonaws.s3#InvalidNamespaceHeader");
    }
}

#[tokio::test]
async fn create_bucket_missing_namespace_header_pins_exact_shape() {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "reject duplicate or extra identities");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "CreateBucketMissingNamespaceHeader");
    assert_eq!(entry["effective_operation"], "CreateBucket");
    assert_eq!(entry["stage_inventory"], "validation");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "MissingNamespaceHeader");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::MissingNamespaceHeader)"
    );
    // Classification is a separate local fact, not proof of error selection.
    let operation = route("PUT", "/bucket", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::CreateBucket)
    );
    let error = ServerError::MissingNamespaceHeader;
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "MissingNamespaceHeader");
    // Neither the supplied Resource nor any bucket value belongs in this fixed
    // Header-only payload. The helper exercises two ID pairs through HTTP conversion.
    assert_renderer_snapshot(entry, ("PUT", ""), &[], |ids| {
        S3Response::error_with_ids(&error, "/must-not-appear", ids)
    })
    .await;
}

#[test]
fn create_bucket_missing_namespace_header_requires_scoped_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/bucket_crud.rs#fn test_account_regional_name_requires_namespace_header()"
    );
    assert_eq!(
        entry["provenance"]["case"],
        "CreateBucket account-regional name without namespace header"
    );
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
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
        assert_ne!(error["shape"], "com.amazonaws.s3#MissingNamespaceHeader");
    }
    // Specific modeled absence does not imply CreateBucket has no modeled errors,
    // nor does this oracle assign other request profiles or runtime allowed sets.
}
