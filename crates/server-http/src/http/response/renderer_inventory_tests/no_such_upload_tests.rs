// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Ordinary and specialized pre-commit NoSuchUpload shapes are distinct even
//! though both return 404. This is not successful-response embedded-error handling.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/no-such-upload.json");

fn scoped_requests(identity: &str) -> Vec<(SmithyOperationKind, &'static str, &'static str)> {
    match identity {
        "NoSuchUpload" => vec![
            (
                SmithyOperationKind::AbortMultipartUpload,
                "DELETE",
                "uploadId=opaque",
            ),
            (SmithyOperationKind::ListParts, "GET", "uploadId=opaque"),
            (
                SmithyOperationKind::UploadPart,
                "PUT",
                "partNumber=1&uploadId=opaque",
            ),
        ],
        "CompleteMultipartNoSuchUpload" => vec![(
            SmithyOperationKind::CompleteMultipartUpload,
            "POST",
            "uploadId=opaque",
        )],
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

async fn assert_no_such_upload_snapshots(values: &[(&str, &str)]) {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let specialized = identity == "CompleteMultipartNoSuchUpload";
        let requests = scoped_requests(identity);
        let operations: Vec<_> = requests
            .iter()
            .map(|(kind, _, _)| kind.smithy_name())
            .collect();
        assert_eq!(entry["effective_operations"], serde_json::json!(operations));
        assert_eq!(entry["status"], 404);
        assert_eq!(entry["code"], "NoSuchUpload");
        assert_eq!(entry["stage_inventory"], "service");
        assert_eq!(entry["upload_id_encoding"], "xml_escape");
        assert_eq!(
            entry["response_channel"],
            if specialized {
                "specialized_pre_commit_xml"
            } else {
                "ordinary_xml"
            }
        );
        assert_eq!(
            entry["renderer_entrypoint"],
            if specialized {
                "S3Response::complete_multipart_no_such_upload"
            } else {
                "S3Response::error_with_ids"
            }
        );
        assert_eq!(
            entry["body_template"]
                .as_str()
                .unwrap()
                .starts_with("<?xml"),
            !specialized
        );
        for (kind, method, query) in requests {
            // This checks identity selection only, not backend upload existence.
            assert_eq!(
                route(method, "/bucket/key", query)
                    .unwrap()
                    .effective_request_kind(&http::HeaderMap::new()),
                EffectiveRequestKind::Smithy(kind)
            );
            for (upload_id, escaped) in values {
                let error = ServerError::NoSuchUpload {
                    upload_id: (*upload_id).to_string(),
                };
                assert_eq!(error.http_status(), 404);
                assert_eq!(error.s3_error_code(), "NoSuchUpload");
                assert_renderer_snapshot(
                    entry,
                    (method, query),
                    Some(("{{upload_id}}", escaped)),
                    |ids| {
                        if specialized {
                            S3Response::complete_multipart_no_such_upload(upload_id, ids)
                        } else {
                            S3Response::error_with_ids(&error, "/must-not-appear", ids)
                        }
                    },
                )
                .await;
            }
        }
    }
    assert_eq!(
        seen,
        BTreeSet::from(["NoSuchUpload", "CompleteMultipartNoSuchUpload"])
    );
}

#[tokio::test]
async fn no_such_upload_snapshots_pin_distinct_404_channels() {
    // A synthetic representative for the dynamic opaque ID echoed in oracle
    // wrong-key cases, not a real active upload or a backend integration test.
    assert_no_such_upload_snapshots(&[("opaque-upload-1", "opaque-upload-1")]).await;
}

#[tokio::test]
async fn no_such_upload_renderers_escape_upload_ids_locally() {
    // Local formatting/security cases only; no AWS claims for these profiles.
    assert_no_such_upload_snapshots(&[
        ("", ""),
        ("<&\">", "&lt;&amp;&quot;&gt;"),
        (
            "</UploadId><Injected/>",
            "&lt;/UploadId&gt;&lt;Injected/&gt;",
        ),
        ("{{request_id}}{{host_id}}", "{{request_id}}{{host_id}}"),
    ])
    .await;
}

#[test]
fn no_such_upload_inventory_covers_scoped_model_membership_and_oracle_case() {
    let inventory = inventory(INVENTORY);
    let smithy: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for entry in inventory["renderers"].as_array().unwrap() {
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            "crates/s3-tests/tests/multipart.rs#fn test_multipart_upload_id_wire_matrix()"
        );
        assert_eq!(entry["provenance"]["case"], "wrong-key");
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        let mut modeled = BTreeMap::new();
        for (kind, _, _) in scoped_requests(entry["identity"].as_str().unwrap()) {
            let name = kind.smithy_name();
            for error in smithy["operations"][name]["errors"]
                .as_array()
                .unwrap()
                .iter()
                .chain(smithy["service_errors"].as_array().unwrap())
            {
                if error["shape"] == "com.amazonaws.s3#NoSuchUpload" {
                    assert_eq!(error["http_error"], 404);
                    modeled.insert(name, "com.amazonaws.s3#NoSuchUpload");
                }
            }
        }
        assert_eq!(
            entry["modeled_operation_errors"],
            serde_json::json!(modeled)
        );
    }
}
