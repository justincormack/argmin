// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Scoped default-blocked SSE-C rendering, not authorization/precedence enforcement.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/sse-c-blocked.json");

async fn assert_snapshot(raw: [&str; 3], escaped: [&str; 3]) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "PutObjectSseCBlocked");
    assert_eq!(entry["effective_operation"], "PutObject");
    assert_eq!(entry["stage_inventory"], "authorization");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::SseCBlockedAccessDenied)"
    );
    assert_eq!(entry["status"], 403);
    assert_eq!(entry["code"], "AccessDenied");
    let operation = route("PUT", "/bucket/key", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
    );
    let error = ServerError::SseCBlockedAccessDenied {
        requester_principal: raw[0].to_string(),
        action: raw[1].to_string(),
        resource: raw[2].to_string(),
    };
    assert_eq!(error.http_status(), 403);
    assert_eq!(error.s3_error_code(), "AccessDenied");
    assert_renderer_snapshot(
        entry,
        ("PUT", ""),
        &[
            ("{{principal}}", escaped[0]),
            ("{{action}}", escaped[1]),
            ("{{resource}}", escaped[2]),
        ],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn sse_c_blocked_pins_scoped_shape() {
    // Oracle leaves principal variable (local account ID vs AWS caller ARN).
    // This literal principal is supplied constructor evidence, not an AWS value.
    let fields = [
        "111122223333",
        "s3:PutObject",
        "arn:aws:s3:::bucket/shape-sse-c-blocked-by-default.txt",
    ];
    assert_snapshot(fields, fields).await;
}

#[tokio::test]
async fn sse_c_blocked_escapes_message_fields_locally() {
    // All fields are Message text: quotes and apostrophes remain literal.
    // Arbitrary action/resource values below are not AWS request profiles.
    for (raw, escaped) in [
        ("", ""),
        ("<&>\"'", "&lt;&amp;&gt;\"'"),
        ("</Message><Injected/>", "&lt;/Message&gt;&lt;Injected/&gt;"),
        ("&lt;é", "&amp;lt;é"),
        (
            "{{principal}}{{action}}{{resource}}{{request_id}}{{host_id}}",
            "{{principal}}{{action}}{{resource}}{{request_id}}{{host_id}}",
        ),
    ] {
        for index in 0..3 {
            let mut fields = ["principal", "s3:PutObject", "arn:aws:s3:::bucket/key"];
            let mut expected = fields;
            fields[index] = raw;
            expected[index] = escaped;
            assert_snapshot(fields, expected).await;
        }
    }
}

#[test]
fn sse_c_blocked_is_not_generic_access_denied_locally() {
    let ids = WireResponseIds::new("request", "host");
    let blocked = ServerError::SseCBlockedAccessDenied {
        requester_principal: "principal".to_string(),
        action: "s3:PutObject".to_string(),
        resource: "arn:aws:s3:::bucket/key".to_string(),
    };
    let generic = ServerError::AccessDenied;
    assert_eq!(blocked.s3_error_code(), generic.s3_error_code());
    assert_eq!(blocked.http_status(), generic.http_status());
    let render = |error| {
        S3Response::error_with_ids(&error, "/resource", &ids)
            .into_test_body_bytes()
            .unwrap()
    };
    assert_ne!(render(blocked), render(generic));
    // Constructor contrast does not establish runtime dispatch or allowed sets.
}

#[test]
fn sse_c_blocked_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/sse_c.rs#fn test_sse_c_blocked_by_default_error_shape()"
    );
    assert_eq!(
        entry["provenance"]["case"],
        "PutObject SSE-C blocked by default encryption"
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
        assert_ne!(error["shape"], "com.amazonaws.s3#AccessDenied");
    }
}
