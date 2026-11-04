// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Four initiation-time configuration causes, not completion/embedded errors.

use std::collections::BTreeSet;

use super::{assert_oracle_case_reference, assert_renderer_snapshot, inventory};
use crate::error::ServerError;
use crate::http::{
    operation::{EffectiveRequestKind, SmithyOperationKind},
    response::{S3Response, WireResponseIds},
    router::route,
};

const INVENTORY: &str = include_str!(
    "../../../../tests/fixtures/s3-error-renderers/create-multipart-checksum-config.json"
);

// Independent of production message construction and the fixture body literals.
fn cause(identity: &str) -> (&'static str, &'static str, &'static str) {
    match identity {
        "CreateMultipartInvalidChecksumType" => (
            "Value for x-amz-checksum-type header is invalid.",
            "test_create_multipart_invalid_checksum_type_error_shape",
            "CreateMultipartUpload invalid checksum type",
        ),
        "CreateMultipartChecksumTypeWithoutAlgorithm" => (
            "The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header.",
            "test_create_multipart_checksum_type_without_algorithm_error_shape",
            "CreateMultipartUpload checksum type without algorithm",
        ),
        "CreateMultipartCrc64NvmeComposite" => (
            "The COMPOSITE checksum type cannot be used with the crc64nvme checksum algorithm.",
            "test_create_multipart_crc64nvme_composite_error_shape",
            "CreateMultipartUpload CRC64NVME COMPOSITE",
        ),
        "CreateMultipartSha256FullObject" => (
            "The FULL_OBJECT checksum type cannot be used with the sha256 checksum algorithm.",
            "test_create_multipart_sha256_full_object_error_shape",
            "CreateMultipartUpload SHA256 FULL_OBJECT",
        ),
        _ => panic!("unreviewed renderer identity {identity}"),
    }
}

#[tokio::test]
async fn create_multipart_checksum_config_pins_four_distinct_shapes() {
    let inventory = inventory(INVENTORY);
    let mut seen = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for entry in inventory["renderers"].as_array().unwrap() {
        let identity = entry["identity"].as_str().unwrap();
        assert!(seen.insert(identity), "duplicate renderer identity");
        let (reason, _, _) = cause(identity);
        assert_eq!(entry["effective_operation"], "CreateMultipartUpload");
        assert_eq!(entry["stage_inventory"], "validation");
        assert_eq!(entry["response_channel"], "ordinary_xml");
        assert_eq!(entry["status"], 400);
        assert_eq!(entry["code"], "InvalidRequest");
        assert_eq!(
            entry["renderer_entrypoint"],
            "S3Response::error_with_ids(ServerError::InvalidRequestHostId)"
        );
        let operation = route("POST", "/bucket/key", "uploads").unwrap();
        assert_eq!(
            operation.effective_request_kind(&http::HeaderMap::new()),
            EffectiveRequestKind::Smithy(SmithyOperationKind::CreateMultipartUpload)
        );
        let error = ServerError::InvalidRequestHostId {
            reason: reason.to_string(),
        };
        assert_eq!(error.http_status(), 400);
        assert_eq!(error.s3_error_code(), "InvalidRequest");
        assert_renderer_snapshot(entry, ("POST", "uploads"), &[], |ids| {
            S3Response::error_with_ids(&error, "/must-not-appear", ids)
        })
        .await;
        assert!(bodies.insert(entry["body_template"].as_str().unwrap()));
    }
    assert_eq!(
        seen,
        BTreeSet::from([
            "CreateMultipartInvalidChecksumType",
            "CreateMultipartChecksumTypeWithoutAlgorithm",
            "CreateMultipartCrc64NvmeComposite",
            "CreateMultipartSha256FullObject",
        ])
    );
}

#[test]
fn create_multipart_checksum_config_does_not_alias_resource_error_locally() {
    // Same code/status does not license the Resource-bearing constructor for
    // these profiles. This contrast does not prove dispatch selection.
    let ids = WireResponseIds::new("request", "host");
    let inventory = inventory(INVENTORY);
    for entry in inventory["renderers"].as_array().unwrap() {
        let (reason, _, _) = cause(entry["identity"].as_str().unwrap());
        let host_id_error = ServerError::InvalidRequestHostId {
            reason: reason.to_string(),
        };
        let resource_error = ServerError::InvalidRequest {
            reason: reason.to_string(),
        };
        assert_eq!(host_id_error.http_status(), resource_error.http_status());
        assert_eq!(
            host_id_error.s3_error_code(),
            resource_error.s3_error_code()
        );
        let render = |error| {
            S3Response::error_with_ids(&error, "/resource", &ids)
                .into_test_body_bytes()
                .unwrap()
        };
        assert_ne!(render(host_id_error), render(resource_error));
    }
}

#[test]
fn create_multipart_checksum_config_requires_scoped_oracle_provenance() {
    let inventory = inventory(INVENTORY);
    let smithy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/s3-smithy/operation-errors.json"
    ))
    .unwrap();
    for error in smithy["operations"]["CreateMultipartUpload"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .chain(smithy["service_errors"].as_array().unwrap())
    {
        assert_ne!(error["shape"], "com.amazonaws.s3#InvalidRequest");
    }
    for entry in inventory["renderers"].as_array().unwrap() {
        let (_, function, case) = cause(entry["identity"].as_str().unwrap());
        assert_eq!(entry["provenance"]["kind"], "aws_oracle");
        assert_eq!(
            entry["provenance"]["test"],
            format!("crates/s3-tests/tests/checksums.rs#fn {function}()")
        );
        assert_eq!(entry["provenance"]["case"], case);
        assert!(!entry["request_scope"].as_str().unwrap().is_empty());
        assert_oracle_case_reference(&entry["provenance"]);
    }
}
