// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! UploadPartCopy source failures have distinct wire shapes; these constructor
//! snapshots do not enforce runtime profile, authorization or precedence rules.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/upload-part-copy-errors.json");

struct Inputs<'a> {
    range_header: (&'a str, &'a str), // Raw and literal XML-field-escaped value.
    condition: (&'a str, &'a str),    // Raw and literal XML-text-escaped value.
    source_size: u64,
}

async fn assert_snapshots(input: &Inputs<'_>) {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (error, code, status) = match identity {
            "UploadPartCopyInvalidRange" => (
                ServerError::UploadPartCopyInvalidRange {
                    range_header: input.range_header.0.to_string(),
                    source_size: input.source_size,
                },
                "InvalidArgument",
                400,
            ),
            "UploadPartCopyPreconditionFailed" => (
                ServerError::UploadPartCopyPreconditionFailed {
                    condition: input.condition.0.to_string(),
                },
                "PreconditionFailed",
                412,
            ),
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["effective_operation"], "UploadPartCopy");
        assert_eq!(entry["code"], code);
        assert_eq!(entry["status"], status);
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["stage_inventory"], "service");
        assert_eq!(
            entry["renderer_entrypoint"],
            format!("S3Response::error_with_ids(ServerError::{identity})")
        );
        assert!(!entry["body_template"]
            .as_str()
            .unwrap()
            .starts_with("<?xml"));
        assert_eq!(error.s3_error_code(), code);
        assert_eq!(u64::from(error.http_status()), status);
        let query = "partNumber=1&uploadId=opaque";
        let operation = route("PUT", "/bucket/key", query).unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("x-amz-copy-source", "/source/key".parse().unwrap());
        assert_eq!(
            operation.effective_request_kind(&headers),
            EffectiveRequestKind::Smithy(SmithyOperationKind::UploadPartCopy)
        );
        // Same route without copy source is not this effective operation. This
        // is classification evidence, not a runtime allowed-error-set check.
        assert_eq!(
            operation.effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(SmithyOperationKind::UploadPart)
        );
        let source_size = input.source_size.to_string();
        let fields: Vec<(&str, &str)> = match identity {
            "UploadPartCopyInvalidRange" => vec![
                ("{{source_size}}", &source_size),
                ("{{range_header}}", input.range_header.1),
            ],
            "UploadPartCopyPreconditionFailed" => vec![("{{condition}}", input.condition.1)],
            _ => unreachable!(),
        };
        assert_renderer_snapshot(entry, ("PUT", query), &fields, |ids| {
            S3Response::error_with_ids(&error, "/must-not-appear", ids)
        })
        .await;
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "UploadPartCopyInvalidRange",
            "UploadPartCopyPreconditionFailed"
        ])
    );
}

#[tokio::test]
async fn upload_part_copy_source_errors_pin_scoped_shapes() {
    // Synthetic constructor inputs; the external tests create real source and
    // upload fixtures. Condition casing is the public response's casing.
    assert_snapshots(&Inputs {
        range_header: ("bytes=0-9999", "bytes=0-9999"),
        condition: ("x-amz-copy-source-If-Match", "x-amz-copy-source-If-Match"),
        source_size: 1000,
    })
    .await;
}

#[tokio::test]
async fn upload_part_copy_source_errors_escape_fields_locally() {
    // Local-only robustness, not valid request profiles or AWS observations.
    for size in [0, u64::MAX] {
        for (raw, field_xml, text_xml) in [
            ("", "", ""),
            ("<&\"'>", "&lt;&amp;&quot;'&gt;", "&lt;&amp;\"'&gt;"),
            (
                "</Condition><Injected/>",
                "&lt;/Condition&gt;&lt;Injected/&gt;",
                "&lt;/Condition&gt;&lt;Injected/&gt;",
            ),
            ("&lt;é", "&amp;lt;é", "&amp;lt;é"),
            (
                "{{source_size}}{{request_id}}",
                "{{source_size}}{{request_id}}",
                "{{source_size}}{{request_id}}",
            ),
        ] {
            assert_snapshots(&Inputs {
                range_header: (raw, field_xml),
                condition: (raw, text_xml),
                source_size: size,
            })
            .await;
        }
    }
}

#[test]
fn upload_part_copy_source_errors_do_not_alias_generic_errors_locally() {
    let ids = WireResponseIds::new("request", "host");
    let generic_range = S3Response::error_with_ids(
        &ServerError::InvalidRange {
            range_requested: "bytes=0-9999".to_string(),
            total_size: 1000,
        },
        "/resource",
        &ids,
    );
    let copy_range = S3Response::error_with_ids(
        &ServerError::UploadPartCopyInvalidRange {
            range_header: "bytes=0-9999".to_string(),
            source_size: 1000,
        },
        "/resource",
        &ids,
    );
    assert_eq!(generic_range.status_code, 416);
    assert_eq!(copy_range.status_code, 400);
    assert!(generic_range
        .into_test_body_bytes()
        .unwrap()
        .starts_with(b"<?xml"));
    assert!(!copy_range
        .into_test_body_bytes()
        .unwrap()
        .starts_with(b"<?xml"));

    let generic = S3Response::error_with_ids(
        &ServerError::PreconditionFailed {
            condition: "x-amz-copy-source-If-Match",
        },
        "/resource",
        &ids,
    );
    let copy = S3Response::error_with_ids(
        &ServerError::UploadPartCopyPreconditionFailed {
            condition: "x-amz-copy-source-If-Match".to_string(),
        },
        "/resource",
        &ids,
    );
    assert_eq!(generic.status_code, 412);
    assert_eq!(copy.status_code, 412);
    let generic = generic.into_test_body_bytes().unwrap();
    let copy = copy.into_test_body_bytes().unwrap();
    assert!(generic.starts_with(b"<?xml"));
    assert!(!copy.starts_with(b"<?xml"));
    assert_ne!(generic, copy);
    // These differences must remain identities, not a claim that leaking a
    // generic error through an UploadPartCopy path is already prevented.
}

#[test]
fn upload_part_copy_source_errors_require_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    assert!(smithy["operations"]["UploadPartCopy"]["errors"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
    for entry in inventory["renderers"].as_array().unwrap() {
        let (function, case) = match entry["identity"].as_str().unwrap() {
            "UploadPartCopyInvalidRange" => (
                "test_upload_part_copy_invalid_range_error_shape",
                "UploadPartCopy invalid range",
            ),
            "UploadPartCopyPreconditionFailed" => (
                "test_upload_part_copy_source_if_match_failed_error_shape",
                "UploadPartCopy source if-match failed",
            ),
            identity => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/multipart.rs#fn {function}()")
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    }
}
