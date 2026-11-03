// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Cause-specific checksum snapshots. A malformed checksum header is not a
//! digest mismatch, and neither code/status pair alone identifies the renderer.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::S3Response,
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/checksum-errors.json");

struct Inputs<'a> {
    // Raw and independently specified XML-text-escaped values. Quotes in text
    // remain literal; this differs from the XML field helper used by ETags.
    digest_algorithm: (&'a str, &'a str),
    part_algorithm: (&'a str, &'a str),
    header_name: (&'a str, &'a str),
    part_number: u32,
}

async fn assert_checksum_snapshots(input: &Inputs<'_>) {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (error, kind, code, stage, declaration) = match identity {
            "ChecksumDigestMismatch" => (
                ServerError::ChecksumDigestMismatch {
                    algorithm: input.digest_algorithm.0.to_string(),
                },
                SmithyOperationKind::PutObject,
                "BadDigest",
                "request_body",
                true,
            ),
            "CompleteMultipartMissingPartChecksum" => (
                ServerError::CompleteMultipartMissingPartChecksum {
                    algorithm: input.part_algorithm.0.to_string(),
                    part_number: input.part_number,
                },
                SmithyOperationKind::CompleteMultipartUpload,
                "InvalidRequest",
                "service",
                false,
            ),
            "CompleteMultipartChecksumHeaderInvalid" => (
                ServerError::CompleteMultipartChecksumHeaderInvalid {
                    header_name: input.header_name.0.to_string(),
                },
                SmithyOperationKind::CompleteMultipartUpload,
                "InvalidRequest",
                "validation",
                false,
            ),
            _ => panic!("unreviewed renderer identity {identity}"),
        };
        assert_eq!(entry["effective_operation"], kind.smithy_name());
        assert_eq!(entry["code"], code);
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["stage_inventory"], stage);
        assert_eq!(entry["channel_scope"], "local_renderer");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(
            entry["renderer_entrypoint"],
            format!("S3Response::error_with_ids(ServerError::{identity})")
        );
        assert_eq!(
            entry["oracle_test_accepted_statuses"],
            if declaration {
                serde_json::json!([400])
            } else {
                serde_json::json!([200, 400])
            }
        );
        assert_eq!(
            entry["body_template"]
                .as_str()
                .unwrap()
                .starts_with("<?xml"),
            declaration
        );
        assert_eq!(error.http_status(), 400);
        assert_eq!(error.s3_error_code(), code);
        let query = if declaration { "" } else { "uploadId=opaque" };
        let method = if declaration { "PUT" } else { "POST" };
        assert_eq!(
            route(method, "/bucket/key", query)
                .unwrap()
                .effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(kind)
        );
        let part_number = input.part_number.to_string();
        let fields: Vec<(&str, &str)> = match identity {
            "ChecksumDigestMismatch" => vec![("{{algorithm}}", input.digest_algorithm.1)],
            "CompleteMultipartMissingPartChecksum" => vec![
                ("{{algorithm}}", input.part_algorithm.1),
                ("{{part_number}}", &part_number),
            ],
            "CompleteMultipartChecksumHeaderInvalid" => {
                vec![("{{header_name}}", input.header_name.1)]
            }
            _ => unreachable!(),
        };
        assert_renderer_snapshot(entry, (method, query), &fields, |ids| {
            S3Response::error_with_ids(&error, "/must-not-appear", ids)
        })
        .await;
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "ChecksumDigestMismatch",
            "CompleteMultipartMissingPartChecksum",
            "CompleteMultipartChecksumHeaderInvalid",
        ])
    );
}

#[tokio::test]
async fn checksum_renderer_snapshots_pin_cause_specific_messages() {
    // Constructor snapshots with oracle-scoped field values, not a stateful
    // upload or digest calculation. External oracle tests exercise those paths.
    assert_checksum_snapshots(&Inputs {
        digest_algorithm: ("CRC32", "CRC32"),
        part_algorithm: ("sha256", "sha256"),
        header_name: ("x-amz-checksum-sha256", "x-amz-checksum-sha256"),
        part_number: 1,
    })
    .await;
}

#[tokio::test]
async fn checksum_renderers_escape_message_text_locally() {
    // Local-only formatting/security cases. These names/algorithms and numeric
    // extremes are not claimed to be supported request profiles or AWS evidence.
    for (raw, escaped) in [
        ("", ""),
        ("<&\"'>", "&lt;&amp;\"'&gt;"),
        ("</Message><Injected/>", "&lt;/Message&gt;&lt;Injected/&gt;"),
        ("&lt;é", "&amp;lt;é"),
        (
            "{{request_id}}{{part_number}}",
            "{{request_id}}{{part_number}}",
        ),
    ] {
        assert_checksum_snapshots(&Inputs {
            digest_algorithm: (raw, escaped),
            part_algorithm: (raw, escaped),
            header_name: (raw, escaped),
            part_number: u32::MAX,
        })
        .await;
    }
}

#[test]
fn checksum_inventory_requires_exact_scoped_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for entry in inventory["renderers"].as_array().unwrap() {
        let (operation, code, reference, case) = match entry["identity"].as_str().unwrap() {
            "ChecksumDigestMismatch" => ("PutObject", "BadDigest", "crates/s3-tests/tests/checksums.rs#fn test_put_object_bad_inline_checksum_error_shape()", "PutObject bad inline checksum"),
            "CompleteMultipartMissingPartChecksum" => ("CompleteMultipartUpload", "InvalidRequest", "crates/s3-tests/tests/multipart.rs#fn test_complete_multipart_missing_part_checksum_error_shape()", "CompleteMultipartUpload missing part checksum"),
            "CompleteMultipartChecksumHeaderInvalid" => ("CompleteMultipartUpload", "InvalidRequest", "crates/s3-tests/tests/multipart.rs#fn test_complete_multipart_checksum_mismatch_error_shape()", "CompleteMultipartUpload checksum header invalid"),
            identity => panic!("unreviewed renderer identity {identity}"),
        };
        // PutObject has other modeled errors, but not this BadDigest shape.
        let shape = format!("com.amazonaws.s3#{code}");
        for error in smithy["operations"][operation]["errors"]
            .as_array()
            .unwrap()
            .iter()
            .chain(smithy["service_errors"].as_array().unwrap())
        {
            assert_ne!(
                error["shape"], shape,
                "update oracle/model membership explicitly"
            );
        }
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(entry["provenance"]["test"], reference);
        assert_eq!(entry["provenance"]["case"], case);
        assert_oracle_case_reference(&entry["provenance"]);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    }
}
