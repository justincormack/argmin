// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Disposable publication trials only. Preserve the complete random
//! reservation ID and capture the HTTP origin once, before any handoff.
//! The suffix is diagnostic and never grants authority.

const SEPARATOR: &str = "-audit-v1-";

fn valid(id: &str) -> bool {
    id.len() == 16
        && id
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

#[cfg(any(test, feature = "test-publication-audit"))]
pub(crate) fn bind(mut reservation: String, operation: &str) -> String {
    use crate::metadata_command::{
        DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND,
        PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
        PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
    };

    if matches!(
        operation,
        PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
            | PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            | DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND
    ) {
        if let Some(context) = observability::current_context() {
            if valid(context.request_id()) {
                reservation.push_str(SEPARATOR);
                reservation.push_str(context.request_id());
            }
        }
    }
    reservation
}

#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn extract(reservation: &str) -> Option<&str> {
    let (nonce, request) = reservation
        .strip_prefix("bucket-write-")?
        .split_once(SEPARATOR)?;
    (nonce.len() == 32 && nonce.bytes().all(|b| b.is_ascii_hexdigit()) && valid(request))
        .then_some(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use observability::{AttachedTrace, TraceContext, TraceContextIds};

    fn attach(request: &str) -> AttachedTrace {
        AttachedTrace::new(TraceContext::from_ids(TraceContextIds {
            request_id: request.into(),
            trace_id: "test".into(),
        }))
    }

    #[test]
    fn reservation_keeps_the_original_request_across_handoff() {
        let base = format!("bucket-write-{}", "a".repeat(32));
        let origin = "0123456789ABCDEF";
        let _request = attach(origin);
        for op in [
            "put-object-direct-commit",
            "put-object-stream-create",
            "delete-current-object",
        ] {
            let id = bind(base.clone(), op);
            let _helper = attach("0123456789ZZZZZZ");
            assert!(id.starts_with(&base));
            assert_eq!(extract(&id), Some(origin));
        }
        assert_eq!(bind(base.clone(), "other"), base);
        assert_eq!(extract(&base), None);
        let _invalid = attach("not a request ID");
        assert_eq!(bind(base.clone(), "delete-current-object"), base);
    }
}
