// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[test]
fn scoped_runtime_source_boundaries_and_exit_baseline() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let output = std::process::Command::new("python3")
        .arg(root.join("scripts/check-scoped-error-contracts"))
        .current_dir(root)
        .output()
        .expect("run offline scoped error-contract source guard");
    assert!(
        output.status.success(),
        "scoped error-contract boundary/denominator guard failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn protocol_intake_authority_is_stage_bounded_and_never_operation_authority() {
    use super::{Contract, Stage};
    use crate::error::ServerError as E;
    let protocol = Contract::protocol();
    assert!(protocol.permits(
        Stage::Routing,
        &E::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024
        }
    ));
    assert!(!protocol.permits(
        Stage::RequestParsing,
        &E::KeyTooLongError {
            size: 1025,
            max_size_allowed: 1024
        }
    ));
    for stage in [
        Stage::Routing,
        Stage::RequestParsing,
        Stage::RequestBody,
        Stage::Execution,
        Stage::OutgoingPreflight,
    ] {
        assert!(!protocol.permits(stage, &E::OperationAborted));
        assert!(!protocol.permits(stage, &E::SlowDown));
    }
    assert!(!protocol.permits(
        Stage::Execution,
        &E::InvalidRequest {
            reason: "not a protocol-owned producer".to_string()
        }
    ));
    assert!(protocol.permits(Stage::Admission, &E::SlowDown));
}
