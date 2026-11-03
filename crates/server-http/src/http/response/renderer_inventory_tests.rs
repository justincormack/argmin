// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Literal renderer snapshots independent of production XML formatting helpers.
//! These describe selected shapes, not runtime stage or allowed-set enforcement.

use std::{collections::BTreeSet, sync::Arc};

use http_body_util::BodyExt;
use serde_json::Value;

use super::{S3Response, WireResponseIds};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    router::route,
    s3_response_to_hyper, ResponseFailureDiagnostics, ResponseTraceMeta,
};

const INVENTORY: &str =
    include_str!("../../../tests/fixtures/s3-error-renderers/missing-upload-id.json");

fn substitute(template: &str, request_id: &str, host_id: &str) -> String {
    template
        .replace("{{request_id}}", request_id)
        .replace("{{host_id}}", host_id)
}

#[tokio::test]
async fn missing_upload_id_renderer_snapshots_match_exact_response_shapes() {
    let inventory: Value = serde_json::from_str(INVENTORY).unwrap();
    assert_eq!(inventory["schema_version"], 1);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (error, kind, declaration) = match identity {
            "UploadPartMissingUploadId" => (
                ServerError::UploadPartMissingUploadId,
                SmithyOperationKind::UploadPart,
                true,
            ),
            "UploadPartCopyMissingUploadId" => (
                ServerError::UploadPartCopyMissingUploadId,
                SmithyOperationKind::UploadPartCopy,
                false,
            ),
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["effective_operation"], kind.smithy_name());
        assert_eq!(entry["stage_inventory"], "validation");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["local_framing"], "chunked_xml");
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["code"], "InvalidArgument");
        assert_eq!(error.http_status(), 400);
        assert_eq!(error.s3_error_code(), "InvalidArgument");
        let template = entry["body_template"].as_str().unwrap();
        assert_eq!(template.starts_with("<?xml"), declaration);

        let mut headers = http::HeaderMap::new();
        if kind == SmithyOperationKind::UploadPartCopy {
            headers.insert("x-amz-copy-source", "/source/key".parse().unwrap());
        }
        let operation = route("PUT", "/bucket/key", "partNumber=1").unwrap();
        assert_eq!(
            operation.effective_request_kind(&headers),
            EffectiveRequestKind::Smithy(kind)
        );

        // Exercise supplied identities rather than the production fallback IDs.
        for (request_id, host_id) in [("snapshot-request-1", "snapshot-host-1"), ("r2", "h2")] {
            let ids = WireResponseIds::new(request_id, host_id);
            let response = S3Response::error_with_ids(&error, "/must-not-appear", &ids);
            assert!(response.body.is_empty());
            assert!(
                response.stream.is_some(),
                "chunked renderer must retain streaming body"
            );
            let response = s3_response_to_hyper(
                response,
                None,
                8192,
                ResponseFailureDiagnostics::new(false, false),
                ResponseTraceMeta::new(
                    observability::TraceContext::from_ids(observability::TraceContextIds {
                        trace_id: "0123456789abcdef0123456789abcdef".to_string(),
                        request_id: request_id.to_string(),
                    }),
                    Arc::<str>::from(host_id),
                    "PUT",
                    "/bucket/key",
                    "partNumber=1",
                ),
            );
            assert_eq!(response.status(), 400);
            for (name, value) in entry["required_headers"].as_object().unwrap() {
                assert_eq!(
                    response.headers().get(name).unwrap().to_str().unwrap(),
                    substitute(value.as_str().unwrap(), request_id, host_id)
                );
            }
            let semantic_headers: BTreeSet<_> = response
                .headers()
                .keys()
                .map(http::HeaderName::as_str)
                .filter(|name| {
                    !matches!(
                        *name,
                        "server" | "date" | "connection" | "transfer-encoding"
                    )
                })
                .collect();
            let required_headers: BTreeSet<_> = entry["required_headers"]
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(semantic_headers, required_headers);
            for name in entry["absent_headers"]
                .as_array()
                .unwrap()
                .iter()
                .chain(entry["local_absent_headers"].as_array().unwrap())
            {
                assert!(!response.headers().contains_key(name.as_str().unwrap()));
            }
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(
                body.as_ref(),
                substitute(template, request_id, host_id).as_bytes()
            );
        }
    }
    assert_eq!(
        seen,
        BTreeSet::from(["UploadPartMissingUploadId", "UploadPartCopyMissingUploadId"])
    );
}

#[test]
fn missing_upload_id_renderer_provenance_identifies_oracle_cases() {
    let inventory: Value = serde_json::from_str(INVENTORY).unwrap();
    let smithy: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for entry in inventory["renderers"].as_array().unwrap() {
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        let operation = entry["effective_operation"].as_str().unwrap();
        assert!(smithy["operations"][operation]["errors"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        let reference = entry["provenance"]["test"].as_str().unwrap();
        let (path, anchor) = reference.split_once('#').unwrap();
        let source = std::fs::read_to_string(root.join(path)).unwrap();
        let (_, test_body) = source
            .split_once(anchor)
            .expect("stale oracle test reference");
        let test_body = test_body.split("\n#[test]").next().unwrap();
        assert!(test_body.contains(entry["provenance"]["case"].as_str().unwrap()));
    }
}
