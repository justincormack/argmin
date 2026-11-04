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

const MISSING_UPLOAD_ID: &str =
    include_str!("../../../tests/fixtures/s3-error-renderers/missing-upload-id.json");
const INVALID_PART_NUMBER: &str =
    include_str!("../../../tests/fixtures/s3-error-renderers/invalid-part-number.json");
const MISSING_PART_NUMBER: &str =
    include_str!("../../../tests/fixtures/s3-error-renderers/missing-part-number.json");

mod checksum_errors_tests;
mod completion_part_errors_tests;
mod cors_preflight_errors_tests;
mod create_bucket_namespace_suffix_tests;
mod create_bucket_namespace_tests;
mod create_multipart_checksum_config_tests;
mod invalid_redirect_location_tests;
mod key_too_long_tests;
mod malformed_xml_tests;
mod metadata_too_large_tests;
mod no_such_bucket_policy_tests;
mod no_such_bucket_tests;
mod no_such_upload_tests;
mod object_conditional_errors_tests;
mod object_range_errors_tests;
mod sse_c_blocked_tests;
mod sse_c_missing_fields_tests;
mod sse_c_wrong_algorithm_tests;
mod upload_part_copy_errors_tests;

fn inventory(source: &str) -> Value {
    let inventory: Value = serde_json::from_str(source).unwrap();
    assert_eq!(inventory["schema_version"], 1);
    inventory
}

fn substitute(template: &str, request_id: &str, host_id: &str) -> String {
    template
        .replace("{{request_id}}", request_id)
        .replace("{{host_id}}", host_id)
}

async fn assert_multipart_argument_snapshot(
    entry: &Value,
    error: ServerError,
    kind: SmithyOperationKind,
    query: &str,
    argument_xml: Option<&str>,
) {
    assert_eq!(entry["effective_operation"], kind.smithy_name());
    assert_eq!(entry["stage_inventory"], "validation");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(entry["local_framing"], "chunked_xml");
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "InvalidArgument");
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "InvalidArgument");
    let template = entry["body_template"].as_str().unwrap();
    assert_eq!(
        template.starts_with("<?xml"),
        kind == SmithyOperationKind::UploadPart
    );
    assert_eq!(
        template.contains("{{argument_value}}"),
        argument_xml.is_some()
    );

    let mut headers = http::HeaderMap::new();
    if kind == SmithyOperationKind::UploadPartCopy {
        headers.insert("x-amz-copy-source", "/source/key".parse().unwrap());
    }
    let operation = route("PUT", "/bucket/key", query).unwrap();
    assert_eq!(
        operation.effective_request_kind(&headers),
        EffectiveRequestKind::Smithy(kind)
    );

    assert_response_snapshot(entry, error, query, argument_xml).await;
}

async fn assert_response_snapshot(
    entry: &Value,
    error: ServerError,
    query: &str,
    argument_xml: Option<&str>,
) {
    assert_eq!(entry["response_channel"], "ordinary_xml");
    let template = entry["body_template"].as_str().unwrap();
    assert_eq!(
        template.contains("{{argument_value}}"),
        argument_xml.is_some()
    );
    let fields: Vec<_> = argument_xml
        .map(|value| ("{{argument_value}}", value))
        .into_iter()
        .collect();
    assert_renderer_snapshot(entry, ("PUT", query), &fields, |ids| {
        S3Response::error_with_ids(&error, "/must-not-appear", ids)
    })
    .await;
}

async fn assert_renderer_snapshot(
    entry: &Value,
    request: (&str, &str),
    fields: &[(&str, &str)],
    render: impl Fn(&WireResponseIds) -> S3Response,
) {
    assert_eq!(entry["local_framing"], "chunked_xml");
    let template = entry["body_template"].as_str().unwrap();
    let mut markers = BTreeSet::new();
    for (marker, _) in fields {
        assert!(markers.insert(marker), "duplicate template field");
        assert!(!matches!(*marker, "{{request_id}}" | "{{host_id}}"));
        assert!(template.contains(marker));
    }
    // Exercise supplied identities rather than the production fallback IDs.
    for (request_id, host_id) in [("snapshot-request-1", "snapshot-host-1"), ("r2", "h2")] {
        let ids = WireResponseIds::new(request_id, host_id);
        let response = render(&ids);
        assert!(response.body.is_empty());
        assert!(
            response.stream.is_some(),
            "chunked renderer must retain streaming body"
        );
        let response = snapshot_http_response(response, request, &ids);
        assert_eq!(
            u64::from(response.status().as_u16()),
            entry["status"].as_u64().unwrap()
        );
        for (name, value) in entry["required_headers"].as_object().unwrap() {
            assert_eq!(
                response.headers().get(name).unwrap().to_str().unwrap(),
                substitute(value.as_str().unwrap(), request_id, host_id)
            );
        }
        let semantic_headers = semantic_header_names(response.headers());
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
        let expected = expand_body_template(template, request_id, host_id, fields);
        assert_eq!(body.as_ref(), expected.as_bytes());
    }
}

fn snapshot_http_response(
    response: S3Response,
    request: (&str, &str),
    ids: &WireResponseIds,
) -> http::Response<crate::http::S3HyperBody> {
    s3_response_to_hyper(
        response,
        None,
        8192,
        ResponseFailureDiagnostics::new(false, false),
        ResponseTraceMeta::new(
            observability::TraceContext::from_ids(observability::TraceContextIds {
                trace_id: "0123456789abcdef0123456789abcdef".to_string(),
                request_id: ids.request_id().to_string(),
            }),
            Arc::<str>::from(ids.host_id()),
            request.0,
            "/bucket/key",
            request.1,
        ),
    )
}

fn semantic_header_names(headers: &http::HeaderMap) -> BTreeSet<&str> {
    headers
        .keys()
        .map(http::HeaderName::as_str)
        .filter(|name| {
            !matches!(
                *name,
                "server" | "date" | "connection" | "transfer-encoding"
            )
        })
        .collect()
}

// Expand markers from the original template only: inserted field values are
// opaque text, even if they contain markers for IDs or other dynamic fields.
fn expand_body_template(
    mut template: &str,
    request_id: &str,
    host_id: &str,
    fields: &[(&str, &str)],
) -> String {
    let mut output = String::new();
    while let Some(start) = template.find("{{") {
        output.push_str(&template[..start]);
        let rest = &template[start..];
        let end = rest.find("}}").expect("unclosed template marker") + 2;
        let marker = &rest[..end];
        let value = match marker {
            "{{request_id}}" => request_id,
            "{{host_id}}" => host_id,
            _ => {
                fields
                    .iter()
                    .find(|(key, _)| *key == marker)
                    .expect("unknown template marker")
                    .1
            }
        };
        output.push_str(value);
        template = &rest[end..];
    }
    output.push_str(template);
    output
}

#[tokio::test]
async fn missing_upload_id_renderer_snapshots_match_exact_response_shapes() {
    let inventory = inventory(MISSING_UPLOAD_ID);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (error, kind) = match identity {
            "UploadPartMissingUploadId" => (
                ServerError::UploadPartMissingUploadId,
                SmithyOperationKind::UploadPart,
            ),
            "UploadPartCopyMissingUploadId" => (
                ServerError::UploadPartCopyMissingUploadId,
                SmithyOperationKind::UploadPartCopy,
            ),
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_multipart_argument_snapshot(entry, error, kind, "partNumber=1", None).await;
    }
    assert_eq!(
        seen,
        BTreeSet::from(["UploadPartMissingUploadId", "UploadPartCopyMissingUploadId"])
    );
}

async fn assert_invalid_part_snapshots(values: &[(&str, &str)]) {
    let inventory = inventory(INVALID_PART_NUMBER);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        assert_eq!(entry["argument_value_encoding"], "xml_escape");
        for (value, escaped) in values {
            let (error, kind) = match identity {
                "InvalidUploadPartNumber" => (
                    ServerError::InvalidUploadPartNumber {
                        value: (*value).to_string(),
                    },
                    SmithyOperationKind::UploadPart,
                ),
                "InvalidUploadPartCopyNumber" => (
                    ServerError::InvalidUploadPartCopyNumber {
                        value: (*value).to_string(),
                    },
                    SmithyOperationKind::UploadPartCopy,
                ),
                _ => panic!("unreviewed renderer identity {identity}"),
            };
            // Route classification depends on presence, not part-number validation.
            // This opaque upload ID is a route discriminator only, not a real upload.
            assert_multipart_argument_snapshot(
                entry,
                error,
                kind,
                "partNumber=10001&uploadId=opaque",
                Some(escaped),
            )
            .await;
        }
    }
    assert_eq!(
        seen,
        BTreeSet::from(["InvalidUploadPartNumber", "InvalidUploadPartCopyNumber"])
    );
}

#[tokio::test]
async fn invalid_part_number_renderer_snapshots_match_oracle_scoped_values() {
    assert_invalid_part_snapshots(&[("", ""), ("0", "0"), ("10001", "10001")]).await;
}

#[tokio::test]
async fn invalid_part_number_renderers_escape_argument_values_locally() {
    // Local formatting/security regressions only: these values are not AWS-oracle
    // observations and do not expand the inventory's oracle request scope.
    assert_invalid_part_snapshots(&[
        ("<&\">", "&lt;&amp;&quot;&gt;"),
        (
            "</ArgumentValue><Injected/>",
            "&lt;/ArgumentValue&gt;&lt;Injected/&gt;",
        ),
        ("&lt;é'", "&amp;lt;é'"),
        ("{{request_id}}{{host_id}}", "{{request_id}}{{host_id}}"),
    ])
    .await;
}

#[tokio::test]
async fn missing_part_number_route_error_matches_protocol_renderer_snapshot() {
    let inventory = inventory(MISSING_PART_NUMBER);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    let entry = &entries[0];
    assert_eq!(entry["identity"], "PutMultipartUploadMethodNotAllowed");
    assert_eq!(entry["request_surface"], "pre_operation");
    assert!(entry.get("effective_operation").is_none());
    assert_eq!(entry["stage_inventory"], "routing");
    assert_eq!(entry["status"], 405);
    assert_eq!(entry["code"], "MethodNotAllowed");
    assert!(entry["body_template"]
        .as_str()
        .unwrap()
        .starts_with("<?xml"));

    // Routing has no headers parameter: it rejects this request before copy
    // refinement. The opaque ID is a discriminator, not an existing upload.
    let query = "uploadId=opaque";
    let error = route("PUT", "/bucket/key", query).unwrap_err();
    assert!(matches!(
        error,
        ServerError::PutMultipartUploadMethodNotAllowed
    ));
    assert_eq!(error.http_status(), 405);
    assert_eq!(error.s3_error_code(), "MethodNotAllowed");
    assert_response_snapshot(entry, error, query, None).await;
}

fn assert_oracle_case_reference(case: &Value) {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let reference = case["test"].as_str().unwrap();
    let (path, anchor) = reference.split_once('#').unwrap();
    let source = std::fs::read_to_string(root.join(path)).unwrap();
    let (_, test_body) = source
        .split_once(anchor)
        .expect("stale oracle test reference");
    let test_body = test_body.split("\n#[test]").next().unwrap();
    let case_name = case["case"].as_str().unwrap();
    assert!(!case_name.is_empty());
    assert!(test_body.contains(case_name));
}

#[test]
fn missing_part_number_protocol_renderer_provenance_identifies_both_oracle_cases() {
    let inventory = inventory(MISSING_PART_NUMBER);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    let mut seen = BTreeSet::new();
    for case in entry["provenance"]["cases"].as_array().unwrap() {
        assert_oracle_case_reference(case);
        assert!(seen.insert((
            case["test"].as_str().unwrap(),
            case["case"].as_str().unwrap()
        )));
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            (
                "crates/s3-tests/tests/multipart.rs#fn test_upload_part_number_wire_matrix()",
                "UploadPart missing partNumber"
            ),
            (
                "crates/s3-tests/tests/multipart.rs#fn test_upload_part_copy_number_wire_matrix()",
                "UploadPartCopy missing partNumber"
            ),
        ])
    );
}

#[test]
fn multipart_argument_renderer_provenance_identifies_oracle_cases() {
    let smithy: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for source in [MISSING_UPLOAD_ID, INVALID_PART_NUMBER] {
        let inventory = inventory(source);
        for entry in inventory["renderers"].as_array().unwrap() {
            assert_eq!(entry["provenance"]["kind"], "aws_oracle");
            let operation = entry["effective_operation"].as_str().unwrap();
            assert!(smithy["operations"][operation]["errors"]
                .as_array()
                .unwrap()
                .is_empty());
            assert!(!entry["request_scope"].as_str().unwrap().is_empty());
            assert_oracle_case_reference(&entry["provenance"]);
        }
    }
}
