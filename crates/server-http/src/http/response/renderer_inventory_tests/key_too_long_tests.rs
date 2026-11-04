// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PutObject key-length snapshots, not runtime validation or precedence checks.

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str =
    include_str!("../../../../tests/fixtures/s3-error-renderers/key-too-long.json");

async fn assert_snapshot(size: usize, max_size_allowed: usize) {
    let inventory = inventory(INVENTORY);
    let entries = inventory["renderers"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "exact identity coverage");
    let entry = &entries[0];
    assert_eq!(entry["identity"], "PutObjectKeyTooLong");
    assert!(entry.get("effective_operation").is_none());
    assert_eq!(entry["request_surface"], "pre_operation");
    assert_eq!(entry["stage_inventory"], "routing");
    assert_eq!(entry["response_channel"], "ordinary_xml");
    assert_eq!(
        entry["renderer_entrypoint"],
        "S3Response::error_with_ids(ServerError::KeyTooLongError)"
    );
    assert_eq!(entry["status"], 400);
    assert_eq!(entry["code"], "KeyTooLongError");
    // A valid counterpart classifies as PutObject. Oversized keys fail before
    // route selection; constructor association is not a runtime context claim.
    let operation = route("PUT", "/bucket/key", "").unwrap();
    assert_eq!(
        operation.effective_request_kind(&http::HeaderMap::new()),
        EffectiveRequestKind::Smithy(SmithyOperationKind::PutObject)
    );
    let error = ServerError::KeyTooLongError {
        size,
        max_size_allowed,
    };
    assert_eq!(error.http_status(), 400);
    assert_eq!(error.s3_error_code(), "KeyTooLongError");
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
async fn put_object_key_too_long_pins_scoped_shape() {
    let path = format!("/bucket/{}", "k".repeat(1025));
    assert!(matches!(
        route("PUT", &path, ""),
        Err(ServerError::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024
        })
    ));
    assert_snapshot(1025, 1024).await;
}

#[tokio::test]
async fn put_object_key_too_long_formats_numeric_edges_locally() {
    // Constructor-only cases, not valid limits, parser tests or AWS profiles.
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
fn put_object_key_too_long_does_not_alias_delete_objects_locally() {
    let ids = WireResponseIds::new("request", "host");
    let direct = S3Response::error_with_ids(
        &ServerError::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024,
        },
        "/resource",
        &ids,
    );
    let delete = S3Response::error_with_ids(
        &ServerError::DeleteObjectsKeyTooLong {
            size: 1025,
            max_size_allowed: 1024,
        },
        "/resource",
        &ids,
    );
    assert_eq!(direct.status_code, 400);
    assert_eq!(delete.status_code, 400);
    let direct = direct.into_test_body_bytes().unwrap();
    let delete = delete.into_test_body_bytes().unwrap();
    let declaration = b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
    assert!(direct.starts_with(declaration));
    assert!(!delete.starts_with(b"<?xml"));
    assert_eq!(&direct[declaration.len()..], delete.as_slice());
    // Shape distinction only: this neither inventories the DeleteObjects
    // profile/channel nor proves that a wrong renderer cannot leak at runtime.
}

#[test]
fn put_object_key_too_long_requires_exact_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let entry = &inventory["renderers"][0];
    assert_eq!(entry["provenance"]["kind"], "aws_oracle");
    assert_eq!(
        entry["provenance"]["test"],
        "crates/s3-tests/tests/object_crud.rs#fn test_put_object_key_too_long_error_shape()"
    );
    assert_eq!(entry["provenance"]["case"], "PutObject key too long");
    assert!(!entry["request_scope"].as_str().unwrap().is_empty());
    assert_oracle_case_reference(&entry["provenance"]);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    // PutObject has other modeled errors; this identity is an extension.
    for error in smithy["operations"]["PutObject"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .chain(smithy["service_errors"].as_array().unwrap())
    {
        assert_ne!(error["shape"], "com.amazonaws.s3#KeyTooLongError");
    }
}
