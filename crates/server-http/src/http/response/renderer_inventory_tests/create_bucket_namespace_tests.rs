// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Missing namespace header only; no other namespace cause or precedence inferred.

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
