// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! XML precondition failure and headers-only not-modified are different channels.
//! Inventory snapshots do not yet enforce conditional request contracts.

use std::collections::BTreeSet;

use http_body_util::BodyExt;
use serde_json::Value;

use super::{
    assert_oracle_case_reference, assert_renderer_snapshot, expand_body_template, inventory,
    semantic_header_names, snapshot_http_response,
};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/object-conditional-errors.json");

fn assert_get_metadata(entry: &Value, identity: &str) {
    assert_eq!(entry["identity"], identity);
    assert_eq!(entry["effective_operation"], "GetObject");
    assert_eq!(entry["stage_inventory"], "service");
    // This classification does not establish whether a conditional header is
    // present; the oracle scopes and future runtime properties remain separate.
    assert_eq!(
        route("GET", "/bucket/key", "")
            .unwrap()
            .effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::GetObject)
    );
}

async fn assert_precondition_snapshot(condition: &'static str, condition_xml: &str) {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_get_metadata(entry, "PreconditionFailed");
    assert_eq!(entry["status"], 412);
    assert_eq!(entry["code"], "PreconditionFailed");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::precondition_failed_with_ids"
    );
    assert_eq!(
        entry["local_shape_aliases"],
        serde_json::json!(["S3Response::error_with_ids(ServerError::PreconditionFailed)"])
    );
    assert_eq!(entry["alias_scope"], "local_shape_equivalence_only");
    assert!(entry["body_template"]
        .as_str()
        .unwrap()
        .starts_with("<?xml"));
    let error = ServerError::PreconditionFailed { condition };
    assert_eq!(error.s3_error_code(), "PreconditionFailed");
    assert_eq!(error.http_status(), 412);
    let fields = [("{{condition}}", condition_xml)];
    assert_renderer_snapshot(entry, ("GET", ""), &fields, |ids| {
        S3Response::precondition_failed_with_ids(condition, ids)
    })
    .await;
    assert_renderer_snapshot(entry, ("GET", ""), &fields, |ids| {
        S3Response::error_with_ids(&error, "/must-not-appear", ids)
    })
    .await;
}

#[tokio::test]
async fn get_precondition_failed_pins_declaration_and_local_alias() {
    assert_precondition_snapshot("If-Match", "If-Match").await;
}

#[tokio::test]
async fn get_precondition_failed_escapes_condition_text_locally() {
    // Constructor robustness only, not additional legal conditions or profiles.
    for (condition, xml) in [
        ("", ""),
        ("<&\"'>", "&lt;&amp;\"'&gt;"),
        (
            "</Condition><Injected/>",
            "&lt;/Condition&gt;&lt;Injected/&gt;",
        ),
        ("{{condition}}{{request_id}}", "{{condition}}{{request_id}}"),
    ] {
        assert_precondition_snapshot(condition, xml).await;
    }
}

#[tokio::test]
async fn get_not_modified_is_headers_only_with_no_xml_error_code() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][1];
    assert_get_metadata(entry, "NotModified");
    assert_eq!(entry["status"], 304);
    assert!(entry.get("code").unwrap().is_null()); // No serialized S3 error code/body.
    assert_eq!(entry["body_template"], "");
    assert_eq!(entry["response_channel"], "headers_only");
    assert_eq!(entry["local_framing"], "empty");
    assert_eq!(entry["renderer_entrypoint"], "S3Response::not_modified");
    // Known literal HTTP dates, independently of production date formatting.
    // Timestamp edges and marker-shaped ETag are LOCAL formatting checks only.
    for (etag, timestamp, date) in [
        (
            "\"abcdef1234567890\"",
            1_705_321_845_000,
            "Mon, 15 Jan 2024 12:30:45 GMT",
        ),
        (
            "\"marker-{{request_id}}\"",
            1_705_321_845_999,
            "Mon, 15 Jan 2024 12:30:45 GMT",
        ),
        ("\"zero\"", 0, "Thu, 01 Jan 1970 00:00:00 GMT"),
    ] {
        for (request_id, host_id) in [("request-1", "host-1"), ("r2", "h2")] {
            let ids = WireResponseIds::new(request_id, host_id);
            let response = S3Response::not_modified(etag, timestamp);
            assert_eq!(response.status_code, 304);
            assert!(response.body.is_empty());
            assert!(response.stream.is_none());
            let response = snapshot_http_response(response, ("GET", ""), &ids);
            assert_eq!(response.status(), 304);
            let required = entry["required_headers"].as_object().unwrap();
            for (name, value) in required {
                let expected = expand_body_template(
                    value.as_str().unwrap(),
                    request_id,
                    host_id,
                    &[("{{etag}}", etag), ("{{last_modified}}", date)],
                );
                assert_eq!(
                    response.headers().get(name).unwrap().to_str().unwrap(),
                    expected
                );
            }
            let expected_names: BTreeSet<_> = required.keys().map(String::as_str).collect();
            assert_eq!(semantic_header_names(response.headers()), expected_names);
            for name in entry["absent_headers"]
                .as_array()
                .unwrap()
                .iter()
                .chain(entry["local_absent_headers"].as_array().unwrap())
            {
                assert!(!response.headers().contains_key(name.as_str().unwrap()));
            }
            assert!(response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty());
        }
    }
}

#[test]
fn get_conditional_inventory_requires_both_scoped_oracle_cases() {
    let inventory = inventory(INVENTORY);
    let smithy: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let case = match identity {
            "PreconditionFailed" => "GetObject If-Match 412",
            "NotModified" => "GetObject If-None-Match 304",
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        let shape = format!("com.amazonaws.s3#{identity}");
        for error in smithy["operations"]["GetObject"]["errors"]
            .as_array()
            .unwrap()
            .iter()
            .chain(smithy["service_errors"].as_array().unwrap())
        {
            assert_ne!(error["shape"], shape);
        }
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            "crates/s3-tests/tests/conditional.rs#fn test_conditional_response_shapes()"
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    }
    assert_eq!(seen, BTreeSet::from(["PreconditionFailed", "NotModified"]));
}
