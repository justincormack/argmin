// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PutObject relative redirect rejection, not all redirect validation profiles.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/invalid-redirect-location.json");

async fn assert_snapshot(reason: &str, escaped_reason: &str) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "PutObjectInvalidRedirectLocation");
    assert_eq!(entry["effective_operation"], "PutObject");
    assert_eq!(entry["stage_inventory"], "validation");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::InvalidRedirectLocation)"
    );
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "InvalidRedirectLocation");
    // Classification alone does not prove dispatch selection or precedence.
    assert_eq!(
        route("PUT", "/bucket/key", "")
            .unwrap()
            .effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
    );
    let error = ServerError::InvalidRedirectLocation {
        reason: reason.to_string(),
    };
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "InvalidRedirectLocation");
    assert_renderer_snapshot(
        entry,
        ("PUT", ""),
        &[("{{reason}}", escaped_reason)],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn put_object_invalid_redirect_location_pins_scoped_shape() {
    // Literal independent of production message constants and XML formatters.
    let reason =
        "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.";
    assert_snapshot(reason, reason).await;
}

#[tokio::test]
async fn put_object_invalid_redirect_location_message_is_text_escaped_locally() {
    // Supplied reasons are constructor robustness, not AWS request profiles.
    // This renderer text-escapes Message: both kinds of quote remain literal.
    for (raw, escaped) in [
        ("", ""),
        ("<&\"'>", "&lt;&amp;\"'&gt;"),
        ("</Message><Injected/>", "&lt;/Message&gt;&lt;Injected/&gt;"),
        ("&lt;é", "&amp;lt;é"),
        (
            "{{reason}}{{request_id}}{{host_id}}",
            "{{reason}}{{request_id}}{{host_id}}",
        ),
    ] {
        assert_snapshot(raw, escaped).await;
    }
}

#[test]
fn put_object_invalid_redirect_location_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(entry["provenance"]["test"], "crates/s3-tests/tests/website_redirect.rs#fn test_put_object_website_redirect_without_leading_slash_rejected()");
    assert_eq!(
        entry["provenance"]["case"],
        "PutObject invalid website redirect"
    );
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for error in smithy["operations"]["PutObject"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .chain(smithy["service_errors"].as_array().unwrap())
    {
        assert_ne!(error["shape"], "com.amazonaws.s3#InvalidRedirectLocation");
    }
    // Specific modeled absence is not an empty PutObject error set or a
    // runtime permission for this error on other operations/request profiles.
}
