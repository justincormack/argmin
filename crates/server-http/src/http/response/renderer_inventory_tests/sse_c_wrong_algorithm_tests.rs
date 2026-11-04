// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One scoped SSE-C algorithm rejection, not a general encryption contract.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/sse-c-wrong-algorithm.json");

#[tokio::test]
async fn sse_c_wrong_algorithm_pins_scoped_shape_and_local_escaping() {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        assert_eq!(identity, "PutObjectSseCWrongAlgorithm");
        assert_eq!(entry["effective_operation"], "PutObject");
        assert_eq!(entry["stage_inventory"], "validation");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["code"], "InvalidEncryptionAlgorithmError");
        assert_eq!(
            entry["renderer_entrypoint"],
            "S3Response::error_with_ids(ServerError::InvalidEncryptionAlgorithmError)"
        );
        let operation = route("PUT", "/bucket/key", "").unwrap();
        assert_eq!(
            operation.effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
        );
        // Only aws:kms is AWS-backed. The other values pin local constructor
        // escaping and opaque-marker preservation, not accepted request profiles.
        for (value, escaped) in [
            ("aws:kms", "aws:kms"),
            ("<&>\"'", "&lt;&amp;&gt;&quot;'"),
            (
                "{{request_id}}/{{host_id}}/{{algorithm}}",
                "{{request_id}}/{{host_id}}/{{algorithm}}",
            ),
            ("", ""),
        ] {
            let error = ServerError::InvalidEncryptionAlgorithmError {
                value: value.to_string(),
            };
            assert_eq!(error.http_status(), 400);
            assert_eq!(error.s3_error_code(), "InvalidEncryptionAlgorithmError");
            assert_renderer_snapshot(entry, ("PUT", ""), &[("{{algorithm}}", escaped)], |ids| {
                S3Response::error_with_ids(&error, "/must-not-appear", ids)
            })
            .await;
        }
    }
    assert_eq!(seen, BTreeSet::from(["PutObjectSseCWrongAlgorithm"]));
}

#[test]
fn sse_c_wrong_algorithm_requires_exact_oracle_provenance() {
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
        assert_ne!(
            error["shape"],
            "com.amazonaws.s3#InvalidEncryptionAlgorithmError"
        );
    }
    for entry in inventory["renderers"].as_array().unwrap() {
        assert_eq!(entry["identity"], "PutObjectSseCWrongAlgorithm");
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            "crates/s3-tests/tests/sse_c.rs#fn test_sse_c_wrong_algorithm_error_shape()"
        );
        assert_eq!(
            entry["provenance"]["case"],
            "PutObject SSE-C wrong algorithm"
        );
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        assert_oracle_case_reference(&entry["provenance"]);
    }
}
