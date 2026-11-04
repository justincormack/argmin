// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Ordinary S3 protocol-only OPTIONS errors; not S3 Control or dispatch proof.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::http::{
    operation::{EffectiveRequestKind, ProtocolOnlyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/cors-preflight-errors.json");

fn profile(identity: &str) -> (&'static str, &'static str, &'static str) {
    match identity {
        "CorsPreflightBucketNotFound" => (
            "cors_bucket_not_found",
            "test_cross_account_regional_bucket_cors_preflight_reveals_existence",
            "CORS preflight for missing foreign account-regional bucket",
        ),
        "CorsPreflightNotEnabled" => (
            "cors_not_enabled",
            "test_cross_account_regional_bucket_cors_preflight_reveals_existence",
            "CORS preflight for existing foreign account-regional bucket",
        ),
        "CorsPreflightRequestNotAllowed" => (
            "cors_request_not_allowed",
            "test_cors_preflight_no_match",
            "non-matching CORS preflight",
        ),
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

async fn assert_snapshot(entry: &serde_json::Value, method: &str, escaped: &str) {
    let identity = entry["identity"].as_str().unwrap();
    let (renderer, _, _) = profile(identity);
    assert_eq!(entry["effective_operation"], "CorsPreflight");
    assert_eq!(entry["stage_inventory"], "protocol_preflight");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(entry["status"], 403);
    assert_eq!(entry["code"], "AccessForbidden");
    assert_eq!(
        entry["renderer_entrypoint"],
        format!("S3Response::{renderer}")
    );
    // Classification does not prove dispatcher selection or validation precedence.
    assert_eq!(
        route("OPTIONS", "/bucket", "")
            .unwrap()
            .effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::ProtocolOnly(ProtocolOnlyOperationKind::CorsPreflight)
    );
    assert_renderer_snapshot(entry, ("OPTIONS", ""), &[("{{method}}", escaped)], |ids| {
        match identity {
            "CorsPreflightBucketNotFound" => S3Response::cors_bucket_not_found(method, ids),
            "CorsPreflightNotEnabled" => S3Response::cors_not_enabled(method, ids),
            "CorsPreflightRequestNotAllowed" => S3Response::cors_request_not_allowed(method, ids),
            _ => unreachable!(),
        }
    })
    .await;
}

#[tokio::test]
async fn cors_preflight_pins_three_distinct_protocol_error_shapes() {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        assert!(
            seen.insert(entry["identity"].as_str().unwrap()),
            "duplicate identity"
        );
        assert!(bodies.insert(entry["body_template"].as_str().unwrap()));
        assert_snapshot(entry, "GET", "GET").await;
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "CorsPreflightBucketNotFound",
            "CorsPreflightNotEnabled",
            "CorsPreflightRequestNotAllowed",
        ])
    );
}

#[tokio::test]
async fn cors_preflight_method_field_is_escaped_and_opaque_locally() {
    // Other methods and malformed/empty values are constructor evidence, not
    // additional AWS profiles. Field escaping preserves apostrophes, not quotes.
    for entry in inventory(INVENTORY)["renderers"].as_array().unwrap() {
        for (raw, escaped) in [
            ("PUT", "PUT"),
            ("", ""),
            ("<&\"'>", "&lt;&amp;&quot;'&gt;"),
            ("</Method><Injected/>", "&lt;/Method&gt;&lt;Injected/&gt;"),
            ("&lt;é", "&amp;lt;é"),
            (
                "{{method}}{{request_id}}{{host_id}}",
                "{{method}}{{request_id}}{{host_id}}",
            ),
        ] {
            assert_snapshot(entry, raw, escaped).await;
        }
    }
}

#[test]
fn cors_preflight_requires_exact_scoped_oracle_references() {
    for entry in inventory(INVENTORY)["renderers"].as_array().unwrap() {
        let (_, function, case) = profile(entry["identity"].as_str().unwrap());
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/cors.rs#fn {function}()")
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        assert_oracle_case_reference(&entry["provenance"]);
    }
    // Protocol-only is not an empty modeled-error set for a Smithy operation.
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    assert!(smithy["operations"].get("CorsPreflight").is_none());
}
