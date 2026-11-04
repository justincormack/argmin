// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Scoped GetObject range snapshots, not runtime permission or precedence checks.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/object-range-errors.json");

async fn assert_snapshot(raw_range: &str, escaped_range: &str, size: u64) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "GetObjectInvalidRange");
    assert_eq!(entry["effective_operation"], "GetObject");
    assert_eq!(entry["stage_inventory"], "service");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::InvalidRange)"
    );
    assert_eq!(entry["status"], 416);
    assert_eq!(entry["code"], "InvalidRange");
    let operation = route("GET", "/bucket/key", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::GetObject)
    );
    let error = ServerError::InvalidRange {
        range_requested: raw_range.to_string(),
        total_size: size,
    };
    assert_eq!(error.http_status(), 416);
    assert_eq!(error.s3_error_code(), "InvalidRange");
    let size = size.to_string();
    assert_renderer_snapshot(
        entry,
        ("GET", ""),
        &[
            ("{{range_requested}}", escaped_range),
            ("{{total_size}}", &size),
        ],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn get_object_invalid_range_pins_scoped_shape() {
    assert_snapshot("bytes=5000-6000", "bytes=5000-6000", 10).await;
}

#[tokio::test]
async fn get_object_invalid_range_escapes_fields_locally() {
    // These arbitrary strings and sizes are constructor robustness cases only,
    // not valid request profiles, parser expectations or AWS observations.
    for size in [0, u64::MAX] {
        for (raw, escaped) in [
            ("", ""),
            ("<&\"'>", "&lt;&amp;&quot;'&gt;"),
            (
                "</RangeRequested><Injected/>",
                "&lt;/RangeRequested&gt;&lt;Injected/&gt;",
            ),
            ("&lt;é", "&amp;lt;é"),
            (
                "{{total_size}}{{request_id}}{{host_id}}",
                "{{total_size}}{{request_id}}{{host_id}}",
            ),
        ] {
            assert_snapshot(raw, escaped, size).await;
        }
    }
}

#[test]
fn get_object_invalid_range_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/range.rs#fn test_get_object_invalid_range_error_shape()"
    );
    assert_eq!(entry["provenance"]["case"], "GetObject unsatisfiable range");
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    // GetObject has other modeled errors; only this identity is an extension.
    assert!(!smithy["operations"]["GetObject"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error["shape"] == "com.amazonaws.s3#InvalidRange"));
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
}
