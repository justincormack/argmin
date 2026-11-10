// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use server_core::error::{ExecutionFailure, LegacyExecutionDisposition};

/// Only this mapping/rendering boundary can construct cause-sensitive wire
/// identities. Request helpers retain semantic causes, never these values.
enum S3WireErrorKind<'a> {
    SlowDown,
    ConditionalRequestConflict {
        key: &'a str,
        condition: &'static str,
    },
    InternalError,
}

impl S3WireErrorKind<'_> {
    fn renderer_input(&self) -> ServerError {
        match self {
            Self::SlowDown => ServerError::SlowDown,
            Self::ConditionalRequestConflict { key, condition } => {
                ServerError::ConditionalRequestConflict {
                    key: (*key).to_string(),
                    condition,
                }
            }
            Self::InternalError => ServerError::InternalError {
                reason: "execution failure (retained diagnostic source)".to_string(),
            },
        }
    }
}

fn conflict_or_internal(failure: &ExecutionFailure) -> S3WireErrorKind<'_> {
    match failure.conditional_subject() {
        Some((key, condition)) => S3WireErrorKind::ConditionalRequestConflict { key, condition },
        None => S3WireErrorKind::InternalError,
    }
}

pub(super) fn render_scoped(
    failure: &ExecutionFailure,
    resource: &str,
    wire_ids: &WireResponseIds,
) -> S3Response {
    let wire = match failure.cause() {
        ExecutionCause::Pressure => S3WireErrorKind::SlowDown,
        ExecutionCause::ConditionalConflict => conflict_or_internal(failure),
        ExecutionCause::OutcomeUnconfirmed
        | ExecutionCause::RecoveryPending
        | ExecutionCause::InternalFailure => S3WireErrorKind::InternalError,
    };
    let input = wire.renderer_input();
    let mut response = S3Response::error_with_ids(&input, resource, wire_ids);
    response.error_diagnostic = Some(super::super::response::ErrorDiagnostic {
        status_code: input.http_status(),
        error_code: input.s3_error_code(),
        cause_label: failure.diagnostic_cause_label(),
        cause_chain: failure.diagnostic_cause_chain(),
    });
    response
}

/// Explicit compatibility boundary for operations outside this milestone.
/// This disposition preserves their previous projection; it is not semantic
/// evidence and is never consulted by `render_scoped`.
fn legacy_wire(failure: &ExecutionFailure) -> S3WireErrorKind<'_> {
    match failure.legacy_disposition() {
        LegacyExecutionDisposition::Busy => S3WireErrorKind::SlowDown,
        LegacyExecutionDisposition::ConditionalConflict => conflict_or_internal(failure),
        LegacyExecutionDisposition::InternalFailure => S3WireErrorKind::InternalError,
    }
}

pub(super) fn render_legacy(
    failure: &ExecutionFailure,
    resource: &str,
    wire_ids: &WireResponseIds,
) -> S3Response {
    S3Response::error_with_ids(&legacy_wire(failure).renderer_input(), resource, wire_ids)
}

pub(super) fn legacy_message(failure: &ExecutionFailure) -> String {
    super::super::response::client_error_message(&legacy_wire(failure).renderer_input())
}
