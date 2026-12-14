// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use server_core::error::{ExecutionFailure, LegacyExecutionDisposition};

/// Compatibility projection for operations outside the scoped mapper.
fn legacy_input(failure: &ExecutionFailure) -> ServerError {
    match failure.legacy_disposition() {
        LegacyExecutionDisposition::Busy => return ServerError::SlowDown,
        LegacyExecutionDisposition::ConditionalConflict => {
            if let Some((key, condition)) = failure.conditional_subject() {
                return ServerError::ConditionalRequestConflict {
                    key: key.to_owned(),
                    condition,
                };
            }
        }
        LegacyExecutionDisposition::InternalFailure => {}
    }
    ServerError::InternalError {
        reason: "execution failure (retained diagnostic source)".to_string(),
    }
}

pub(super) fn render_legacy(
    failure: &ExecutionFailure,
    resource: &str,
    wire_ids: &WireResponseIds,
) -> S3Response {
    S3Response::error_with_ids(&legacy_input(failure), resource, wire_ids)
}

pub(super) fn legacy_message(failure: &ExecutionFailure) -> String {
    super::super::response::client_error_message(&legacy_input(failure))
}
