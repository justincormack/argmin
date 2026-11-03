// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! MalformedXML declaration variants and local constructor equivalence. Alias
//! equality is not permission to use a renderer in another operation/channel.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/malformed-xml.json");

async fn assert_malformed_xml_snapshots(reasons: &[&str]) {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (method, path, query, kind, specialized) = match identity {
            "MalformedXML" => (
                "PUT",
                "/bucket",
                "tagging",
                SmithyOperationKind::PutBucketTagging,
                false,
            ),
            "CompleteMultipartMalformedXML" => (
                "POST",
                "/bucket/key",
                "uploadId=opaque",
                SmithyOperationKind::CompleteMultipartUpload,
                true,
            ),
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["effective_operation"], kind.smithy_name());
        assert_eq!(entry["code"], "MalformedXML");
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["stage_inventory"], "validation");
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
                "S3Response::complete_multipart_malformed_xml"
            } else {
                "S3Response::error_with_ids(ServerError::MalformedXML)"
            }
        );
        assert_eq!(
            entry["body_template"]
                .as_str()
                .unwrap()
                .starts_with("<?xml"),
            !specialized
        );
        assert_eq!(
            route(method, path, query)
                .unwrap()
                .effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(kind)
        );
        if specialized {
            assert_eq!(
                entry["local_shape_aliases"],
                serde_json::json!(["S3Response::error_with_ids(ServerError::MalformedXMLNoDecl)"])
            );
            assert_eq!(entry["alias_scope"], "local_shape_equivalence_only");
        } else {
            assert!(entry["local_shape_aliases"].as_array().unwrap().is_empty());
        }
        for reason in reasons {
            let error = if specialized {
                ServerError::MalformedXMLNoDecl {
                    reason: (*reason).to_string(),
                }
            } else {
                ServerError::MalformedXML {
                    reason: (*reason).to_string(),
                }
            };
            assert_eq!(error.http_status(), 400);
            assert_eq!(error.s3_error_code(), "MalformedXML");
            assert_renderer_snapshot(entry, (method, query), &[], |ids| {
                if specialized {
                    S3Response::complete_multipart_malformed_xml(ids)
                } else {
                    S3Response::error_with_ids(&error, "/must-not-appear", ids)
                }
            })
            .await;
            if specialized {
                // Test shape equivalence only. This does not assign the generic
                // NoDecl variant to this operation or the specialized channel.
                assert_renderer_snapshot(entry, (method, query), &[], |ids| {
                    S3Response::error_with_ids(&error, "/must-not-appear", ids)
                })
                .await;
            }
        }
    }
    assert_eq!(
        seen,
        BTreeSet::from(["MalformedXML", "CompleteMultipartMalformedXML"])
    );
}

#[tokio::test]
async fn malformed_xml_shapes_pin_declarations_and_constructor_alias() {
    // Synthetic constructor inputs; the external cases exercise actual parsers.
    assert_malformed_xml_snapshots(&["internal parser detail"]).await;
}

#[tokio::test]
async fn malformed_xml_renderers_never_echo_parser_reasons_locally() {
    assert_malformed_xml_snapshots(&[
        "",
        "</Message><Injected/>",
        "secret-parser-detail-<&é\"'",
        "{{request_id}}{{host_id}}",
    ])
    .await;
}

#[test]
fn malformed_xml_inventory_requires_scoped_oracle_extensions() {
    let inventory = inventory(INVENTORY);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
    for entry in inventory["renderers"].as_array().unwrap() {
        let (operation, reference, case) = match entry["identity"].as_str().unwrap() {
            "MalformedXML" => ("PutBucketTagging", "crates/s3-tests/tests/tagging.rs#fn test_put_bucket_tagging_missing_wrapper_error_shape()", "PutBucketTagging missing wrapper MalformedXML"),
            "CompleteMultipartMalformedXML" => ("CompleteMultipartUpload", "crates/s3-tests/tests/multipart.rs#fn test_multipart_upload_id_wire_matrix()", "encoded-valid"),
            identity => panic!("unreviewed renderer identity {identity}"),
        };
        assert!(smithy["operations"][operation]["errors"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(entry["provenance"]["test"], reference);
        assert_eq!(entry["provenance"]["case"], case);
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    }
}
