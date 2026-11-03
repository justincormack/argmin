// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Offline, independent comparison of the generated baseline to its pinned input.
//! These tests prove model membership, not applicability of errors or wire shapes.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use super::{ProtocolOnlyOperationKind, SmithyOperationKind};

const MODEL: &[u8] = include_bytes!("../../../tests/fixtures/s3-smithy/model.json");
const PIN: &str = include_str!("../../../tests/fixtures/s3-smithy/pin.json");
const MANIFEST: &str = include_str!("../../../tests/fixtures/s3-smithy/operation-errors.json");
const APPLICABILITY: &str = include_str!("../../../tests/fixtures/s3-smithy/applicability.json");

fn error_projection(shapes: &Value, references: Option<&Value>) -> Vec<Value> {
    let mut errors = BTreeMap::new();
    for reference in references
        .into_iter()
        .flat_map(|value| value.as_array().unwrap())
    {
        let target = reference["target"].as_str().unwrap();
        let shape = &shapes[target];
        assert_eq!(shape["type"], "structure");
        let traits = &shape["traits"];
        assert!(matches!(
            traits["smithy.api#error"].as_str(),
            Some("client" | "server")
        ));
        let previous = errors.insert(
            target,
            json!({
                "shape": target,
                "error_type": traits["smithy.api#error"],
                "http_error": traits["smithy.api#httpError"],
            }),
        );
        assert!(previous.is_none(), "duplicate modeled error {target}");
    }
    errors.into_values().collect()
}

#[test]
fn pinned_model_hash_and_operation_error_projection_match() {
    let pin: Value = serde_json::from_str(PIN).unwrap();
    let model: Value = serde_json::from_slice(MODEL).unwrap();
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let hash: String = argmin_crypto::sha256::digest(MODEL)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(hash, pin["sha256"]);
    assert_eq!(model["smithy"], "2.0");
    let service_id = pin["service"].as_str().unwrap();
    let shapes = &model["shapes"];
    let service = &shapes[service_id];
    assert_eq!(service["type"], "service");

    let mut operations = BTreeMap::new();
    for reference in service["operations"].as_array().unwrap() {
        let target = reference["target"].as_str().unwrap();
        let name = target.strip_prefix("com.amazonaws.s3#").unwrap();
        let operation = &shapes[target];
        assert_eq!(operation["type"], "operation");
        let previous = operations.insert(
            name,
            json!({
                "shape": target,
                "errors": error_projection(shapes, operation.get("errors")),
            }),
        );
        assert!(previous.is_none(), "duplicate modeled operation {name}");
    }
    assert_eq!(
        manifest,
        json!({
            "schema_version": 1,
            "source_sha256": hash,
            "service": service_id,
            "service_version": service["version"],
            "service_errors": error_projection(shapes, service.get("errors")),
            "operations": operations,
        })
    );
}

#[test]
fn every_effective_smithy_kind_maps_to_one_pinned_service_operation() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let operations = manifest["operations"].as_object().unwrap();
    let mut seen = BTreeSet::new();
    for kind in SmithyOperationKind::ALL {
        let name = kind.smithy_name();
        assert!(
            operations.contains_key(name),
            "missing Smithy operation {name}"
        );
        assert!(seen.insert(name), "multiple effective kinds map to {name}");
    }
    // These protocol surfaces must not acquire fabricated Smithy mappings.
    for (protocol, name) in [
        (ProtocolOnlyOperationKind::PostObject, "PostObject"),
        (ProtocolOnlyOperationKind::CorsPreflight, "OptionsRequest"),
    ] {
        assert!(!operations.contains_key(name));
        assert!(!protocol.protocol_reference().is_empty());
    }
}

#[test]
fn every_routed_modeled_error_has_exactly_one_applicability_annotation() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let inventory: Value = serde_json::from_str(APPLICABILITY).unwrap();
    assert_eq!(inventory["schema_version"], 1);
    let mut expected = BTreeSet::new();
    for kind in SmithyOperationKind::ALL {
        let name = kind.smithy_name();
        for error in manifest["operations"][name]["errors"]
            .as_array()
            .unwrap()
            .iter()
            .chain(manifest["service_errors"].as_array().unwrap())
        {
            expected.insert((name, error["shape"].as_str().unwrap()));
        }
    }

    let mut annotated = BTreeSet::new();
    for entry in inventory["annotations"].as_array().unwrap() {
        let operation = entry["operation"].as_str().unwrap();
        let error = entry["error"].as_str().unwrap();
        assert!(
            annotated.insert((operation, error)),
            "duplicate applicability annotation for {operation}/{error}"
        );
        assert!(matches!(
            entry["disposition"].as_str(),
            Some("applicable" | "unsupported" | "not_applicable")
        ));
        assert!(!entry["reason"].as_str().unwrap().trim().is_empty());
        assert!(!entry["evidence"].as_array().unwrap().is_empty());
    }
    assert_eq!(
        annotated, expected,
        "missing or stale applicability annotations"
    );
}

#[test]
fn applicability_evidence_references_resolve() {
    let inventory: Value = serde_json::from_str(APPLICABILITY).unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for entry in inventory["annotations"].as_array().unwrap() {
        for reference in entry["evidence"].as_array().unwrap() {
            let reference = reference.as_str().unwrap();
            let (path, anchor) = reference.split_once('#').unwrap();
            assert!(!anchor.trim().is_empty());
            let contents = std::fs::read_to_string(root.join(path)).unwrap();
            assert!(
                contents.contains(anchor),
                "stale evidence reference: {reference}"
            );
        }
    }
}

#[test]
fn baseline_preserves_empty_error_sets_and_missing_status_traits() {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    let operations = &manifest["operations"];
    // A modeled error set is not an exhaustive AWS wire-error contract.
    for name in ["DeleteObject", "CompleteMultipartUpload"] {
        assert!(operations[name]["errors"].as_array().unwrap().is_empty());
    }
    for name in ["HeadObject", "HeadBucket"] {
        assert_eq!(
            operations[name]["errors"],
            json!([{
                "shape": "com.amazonaws.s3#NotFound",
                "error_type": "client",
                "http_error": null,
            }])
        );
    }
    assert_eq!(
        operations["AbortMultipartUpload"]["errors"],
        json!([{
            "shape": "com.amazonaws.s3#NoSuchUpload",
            "error_type": "client",
            "http_error": 404,
        }])
    );
}
