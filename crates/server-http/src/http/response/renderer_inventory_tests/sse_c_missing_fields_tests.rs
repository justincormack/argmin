// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Two missing-field causes, not a general SSE-C error or precedence contract.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/sse-c-missing-fields.json");

fn error_for(identity: &str) -> ServerError {
    match identity {
        "PutObjectSseCMissingKey" => ServerError::MissingSseCustomerKey,
        "PutObjectSseCMissingKeyMd5" => ServerError::MissingSseCustomerKeyMd5,
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

#[tokio::test]
async fn sse_c_missing_fields_pin_distinct_scoped_shapes() {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let error = error_for(identity);
        let variant = match identity {
            "PutObjectSseCMissingKey" => "MissingSseCustomerKey",
            "PutObjectSseCMissingKeyMd5" => "MissingSseCustomerKeyMd5",
            _ => unreachable!(),
        };
        assert_eq!(entry["effective_operation"], "PutObject");
        assert_eq!(entry["stage_inventory"], "validation");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["code"], "InvalidArgument");
        assert_eq!(
            entry["renderer_entrypoint"],
            format!("S3Response::error_with_ids(ServerError::{variant})")
        );
        assert_eq!(error.http_status(), 400);
        assert_eq!(error.s3_error_code(), "InvalidArgument");
        let operation = route("PUT", "/bucket/key", "").unwrap();
        assert_eq!(
            operation.effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
        );
        assert_renderer_snapshot(entry, ("PUT", ""), &[], |ids| {
            S3Response::error_with_ids(&error, "/must-not-appear", ids)
        })
        .await;
    }
    assert_eq!(
        seen,
        BTreeSet::from(["PutObjectSseCMissingKey", "PutObjectSseCMissingKeyMd5"])
    );
}

#[test]
fn sse_c_missing_fields_preserve_cause_distinctions_locally() {
    // Field-completeness checks alone, not a secure-transport, bucket-setting,
    // authorization or multi-invalid-input precedence test.
    let missing_key_error = crate::http::encryption::form(
        crate::http::TransportSecurity::Tls,
        Some("AES256"),
        None,
        Some("md5-sentinel"),
    )
    .map_err(ServerError::from)
    .unwrap_err();
    assert!(matches!(
        missing_key_error,
        ServerError::MissingSseCustomerKey
    ));
    let missing_md5_error = crate::http::encryption::form(
        crate::http::TransportSecurity::Tls,
        Some("AES256"),
        Some("key-sentinel"),
        None,
    )
    .map_err(ServerError::from)
    .unwrap_err();
    assert!(matches!(
        missing_md5_error,
        ServerError::MissingSseCustomerKeyMd5
    ));
    let ids = WireResponseIds::new("request", "host");
    let render = |error| {
        S3Response::error_with_ids(&error, "/resource-sentinel", &ids)
            .into_test_body_bytes()
            .unwrap()
    };
    let missing_key = render(missing_key_error);
    let missing_md5 = render(missing_md5_error);
    assert_ne!(missing_key, missing_md5);
    for bytes in [missing_key, missing_md5] {
        let body = String::from_utf8(bytes).unwrap();
        assert!(!body.contains("<ArgumentValue>"));
        assert!(!body.contains("<Resource>"));
        assert!(!body.contains("key-sentinel"));
        assert!(!body.contains("md5-sentinel"));
        assert!(!body.contains("resource-sentinel"));
    }
    // Constructor differences do not establish runtime allowed-error sets.
}

#[test]
fn sse_c_missing_fields_require_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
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
        assert_ne!(error["shape"], "com.amazonaws.s3#InvalidArgument");
    }
    for entry in inventory["renderers"].as_array().unwrap() {
        let (function, case) = match entry["identity"].as_str().unwrap() {
            "PutObjectSseCMissingKey" => (
                "test_sse_c_missing_key_error_shape",
                "PutObject SSE-C missing key",
            ),
            "PutObjectSseCMissingKeyMd5" => (
                "test_sse_c_missing_key_md5_error_shape",
                "PutObject SSE-C missing key MD5",
            ),
            identity => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/sse_c.rs#fn {function}()")
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        assert_oracle_case_reference(&entry["provenance"]);
    }
}
