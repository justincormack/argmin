// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Literal snapshots of specialized completion failures, not embedded errors
//! after successful HTTP headers and not dispatch/precedence enforcement.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/completion-part-errors.json");

#[derive(Clone, Copy)]
enum Renderer {
    InvalidPart,
    InvalidPartOrder,
    EntityTooSmall,
}

impl Renderer {
    fn from_identity(identity: &str) -> Self {
        match identity {
            "CompleteMultipartInvalidPart" => Self::InvalidPart,
            "CompleteMultipartInvalidPartOrder" => Self::InvalidPartOrder,
            "CompleteMultipartEntityTooSmall" => Self::EntityTooSmall,
            _ => panic!("unreviewed renderer identity {identity}"),
        }
    }

    fn metadata(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::InvalidPart => (
                "InvalidPart",
                "S3Response::complete_multipart_invalid_part",
                "test_complete_multipart_invalid_part_error_shape",
            ),
            Self::InvalidPartOrder => (
                "InvalidPartOrder",
                "S3Response::complete_multipart_invalid_part_order",
                "test_complete_multipart_invalid_part_order_error_shape",
            ),
            Self::EntityTooSmall => (
                "EntityTooSmall",
                "S3Response::complete_multipart_entity_too_small",
                "test_complete_multipart_entity_too_small_error_shape",
            ),
        }
    }

    fn render(self, input: &Inputs<'_>, ids: &WireResponseIds) -> S3Response {
        match self {
            Self::InvalidPart => S3Response::complete_multipart_invalid_part(
                input.upload_id.0,
                input.part_number,
                input.etag.0,
                ids,
            ),
            Self::InvalidPartOrder => {
                S3Response::complete_multipart_invalid_part_order(input.upload_id.0, ids)
            }
            Self::EntityTooSmall => S3Response::complete_multipart_entity_too_small(
                input.proposed_size,
                input.min_size_allowed,
                input.part_number,
                input.etag.0,
                ids,
            ),
        }
    }
}

struct Inputs<'a> {
    // Raw and independently specified XML-escaped/quote-normalized values.
    upload_id: (&'a str, &'a str),
    etag: (&'a str, &'a str),
    part_number: u32,
    proposed_size: u64,
    min_size_allowed: u64,
}

async fn assert_snapshots(input: &Inputs<'_>) {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let renderer = Renderer::from_identity(identity);
        let (code, entrypoint, _) = renderer.metadata();
        assert_eq!(entry["code"], code);
        assert_eq!(entry["renderer_entrypoint"], entrypoint);
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["channel_scope"], "local_constructor");
        assert_eq!(
            entry["oracle_test_accepted_statuses"],
            serde_json::json!([200, 400])
        );
        assert_eq!(entry["stage_inventory"], "service");
        assert_eq!(entry["response_channel"], "specialized_pre_commit_xml");
        assert_eq!(entry["effective_operation"], "CompleteMultipartUpload");
        assert!(!entry["body_template"]
            .as_str()
            .unwrap()
            .starts_with("<?xml"));

        let query = "uploadId=opaque";
        assert_eq!(
            route("POST", "/bucket/key", query)
                .unwrap()
                .effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(SmithyOperationKind::CompleteMultipartUpload)
        );
        let part_number = input.part_number.to_string();
        let proposed_size = input.proposed_size.to_string();
        let min_size = input.min_size_allowed.to_string();
        let fields: Vec<(&str, &str)> = match renderer {
            Renderer::InvalidPart => vec![
                ("{{upload_id}}", input.upload_id.1),
                ("{{part_number}}", &part_number),
                ("{{etag}}", input.etag.1),
            ],
            Renderer::InvalidPartOrder => vec![("{{upload_id}}", input.upload_id.1)],
            Renderer::EntityTooSmall => vec![
                ("{{proposed_size}}", &proposed_size),
                ("{{min_size_allowed}}", &min_size),
                ("{{part_number}}", &part_number),
                ("{{etag}}", input.etag.1),
            ],
        };
        assert_renderer_snapshot(entry, ("POST", query), &fields, |ids| {
            renderer.render(input, ids)
        })
        .await;
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "CompleteMultipartInvalidPart",
            "CompleteMultipartInvalidPartOrder",
            "CompleteMultipartEntityTooSmall",
        ])
    );
}

#[tokio::test]
async fn completion_part_errors_pin_distinct_pre_commit_400_shapes() {
    // Synthetic upload IDs and representative echoed values: these constructor
    // snapshots do not create uploads or exercise dispatch/state validation.
    for etag in ["ffffffffffffffff", "6d0bb00954ceb7fbee436bb55a8397a9"] {
        for raw in [etag.to_string(), format!("\"{etag}\"")] {
            assert_snapshots(&Inputs {
                upload_id: ("opaque-upload", "opaque-upload"),
                etag: (&raw, etag),
                part_number: 1,
                proposed_size: 100,
                min_size_allowed: 5_242_880,
            })
            .await;
        }
    }
}

#[tokio::test]
async fn completion_part_errors_escape_and_normalize_fields_locally() {
    // Local-only robustness/formatting, not AWS observations or supported service
    // profiles. Include marker-shaped data in multiple fields to forbid recursive
    // template substitution, and numeric extremes to avoid truncation surprises.
    for (etag, expected) in [
        ("\"<&\">\"", "&lt;&amp;&quot;&gt;"),
        ("\"unterminated", "&quot;unterminated"),
        ("unterminated\"", "unterminated&quot;"),
        ("\"\"", ""),
        ("\"\"nested\"\"", "&quot;nested&quot;"),
        ("&lt;é'", "&amp;lt;é'"),
        (
            "\"{{upload_id}}{{request_id}}\"",
            "{{upload_id}}{{request_id}}",
        ),
        ("</ETag><Injected/>", "&lt;/ETag&gt;&lt;Injected/&gt;"),
    ] {
        assert_snapshots(&Inputs {
            upload_id: ("{{etag}}<&\">", "{{etag}}&lt;&amp;&quot;&gt;"),
            etag: (etag, expected),
            part_number: u32::MAX,
            proposed_size: u64::MAX,
            min_size_allowed: u64::MAX,
        })
        .await;
    }
}

#[test]
fn completion_part_error_provenance_resolves_and_requires_oracle_extensions() {
    let inventory = inventory(INVENTORY);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    assert!(smithy["operations"]["CompleteMultipartUpload"]["errors"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(smithy["service_errors"].as_array().unwrap().is_empty());
    for entry in inventory["renderers"].as_array().unwrap() {
        let renderer = Renderer::from_identity(entry["identity"].as_str().unwrap());
        let (code, _, function) = renderer.metadata();
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/multipart.rs#fn {function}()")
        );
        assert_eq!(
            entry["provenance"]["case"],
            format!("CompleteMultipartUpload {code}")
        );
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    }
}
