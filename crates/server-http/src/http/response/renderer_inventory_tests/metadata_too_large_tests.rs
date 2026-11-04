// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! System-metadata overflow for a specific PutObject website-redirect profile.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/metadata-too-large.json");

async fn assert_snapshot(size: usize, max_size_allowed: usize) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(
        entry["identity"],
        "PutObjectWebsiteRedirectMetadataTooLarge"
    );
    assert_eq!(entry["effective_operation"], "PutObject");
    assert_eq!(entry["stage_inventory"], "validation");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::MetadataTooLargeDetailed)"
    );
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "MetadataTooLarge");
    let operation = route("PUT", "/bucket/key", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
    );
    let error = ServerError::MetadataTooLargeDetailed {
        size,
        max_size_allowed,
    };
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "MetadataTooLarge");
    let size = size.to_string();
    let max_size_allowed = max_size_allowed.to_string();
    assert_renderer_snapshot(
        entry,
        ("PUT", ""),
        &[
            ("{{size}}", &size),
            ("{{max_size_allowed}}", &max_size_allowed),
        ],
        |ids| S3Response::error_with_ids(&error, "/must-not-appear", ids),
    )
    .await;
}

#[tokio::test]
async fn website_redirect_metadata_too_large_pins_scoped_shape() {
    // Independent literal sizes matching the external request's single system
    // metadata header; this parser check does not establish dispatcher precedence.
    let redirect = format!("/{}", "r".repeat(2017));
    assert!(matches!(
        crate::http::parse_request_metadata([(
            "x-amz-website-redirect-location",
            redirect.as_str()
        )]),
        Err(ServerError::MetadataTooLargeDetailed {
            size: 2049,
            max_size_allowed: 2048
        })
    ));
    assert_snapshot(2049, 2048).await;
}

#[tokio::test]
async fn website_redirect_metadata_too_large_formats_numeric_edges_locally() {
    // Constructor-only robustness, not valid limits or additional AWS profiles.
    for (size, max) in [
        (0, 0),
        (usize::MAX, 0),
        (0, usize::MAX),
        (usize::MAX, usize::MAX),
    ] {
        assert_snapshot(size, max).await;
    }
}

#[test]
fn detailed_metadata_too_large_does_not_alias_generic_error_locally() {
    let ids = WireResponseIds::new("request", "host");
    let generic = S3Response::error_with_ids(&ServerError::MetadataTooLarge, "/resource", &ids);
    let detailed = S3Response::error_with_ids(
        &ServerError::MetadataTooLargeDetailed {
            size: 2049,
            max_size_allowed: 2048,
        },
        "/resource",
        &ids,
    );
    assert_eq!(generic.status_code, 400);
    assert_eq!(detailed.status_code, 400);
    let generic = String::from_utf8(generic.into_test_body_bytes().unwrap()).unwrap();
    let detailed = String::from_utf8(detailed.into_test_body_bytes().unwrap()).unwrap();
    assert!(!generic.contains("<Size>"));
    assert!(!generic.contains("<MaxSizeAllowed>"));
    assert!(detailed.contains("<MaxSizeAllowed>2048</MaxSizeAllowed><Size>2049</Size>"));
    assert_ne!(generic, detailed);
    // Shared code/status does not make these the same identity. This contrast
    // does not grant the generic renderer a profile or prevent runtime leaks.
}

#[test]
fn website_redirect_metadata_too_large_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["accepted_size_field_orders"],
        serde_json::json!([["MaxSizeAllowed", "Size"], ["Size", "MaxSizeAllowed"]])
    );
    assert_eq!(
        entry["provenance"]["local_size_field_order"],
        serde_json::json!(["MaxSizeAllowed", "Size"])
    );
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/website_redirect.rs#fn test_website_redirect_metadata_too_large_error_shape()"
    );
    assert_eq!(
        entry["provenance"]["case"],
        "PutObject website redirect metadata too large"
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
        assert_ne!(error["shape"], "com.amazonaws.s3#MetadataTooLarge");
    }
}
