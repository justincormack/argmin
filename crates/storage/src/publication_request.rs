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

#[cfg(any(test, feature = "test-hooks", feature = "test-publication-handoff"))]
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

// Disposable server only. Arm one exact bucket/key after dataset preparation.
// Never use a request header to enable fault injection.
#[cfg(feature = "test-publication-handoff")]
pub(crate) mod handoff {
    use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
    use std::sync::OnceLock;

    static INJECTED: OnceLock<String> = OnceLock::new();

    fn origin(command: &MetadataCommandEnvelope) -> Option<&str> {
        let MetadataCommandPayload::CommitDirectPutObject(put) = command.payload() else {
            return None;
        };
        super::extract(&put.bucket_write_reservation.reservation_id)
    }

    pub(crate) fn inject(command: &MetadataCommandEnvelope) -> bool {
        let MetadataCommandPayload::CommitDirectPutObject(put) = command.payload() else {
            return false;
        };
        let Some(request) = origin(command) else {
            return false;
        };
        let Ok(target) = std::env::var("ARGMIN_TEST_PUBLICATION_HANDOFF") else {
            return false;
        };
        target.split_once('/') == Some((put.object.bucket.as_str(), put.object.key.as_str()))
            && INJECTED.set(request.to_owned()).is_ok()
    }

    // Keep the exact handed-off flight visible past the workload's tail.
    // Bound the delay even if the collector exits, including across retries.
    pub(crate) fn hold_before_apply(command: &MetadataCommandEnvelope) {
        static HELD: OnceLock<()> = OnceLock::new();
        if let Some(request) = INJECTED.get() {
            if origin(command) == Some(request.as_str())
                && std::env::var("ARGMIN_TEST_PUBLICATION_HOLD").as_deref() == Ok("1")
                && HELD.set(()).is_ok()
            {
                record(command, "held");
                std::thread::sleep(std::time::Duration::from_secs(6));
            }
        }
    }

    pub(crate) fn record(command: &MetadataCommandEnvelope, event: &str) {
        let Some(request) = INJECTED.get() else {
            return;
        };
        if origin(command) == Some(request.as_str()) {
            let id = command.id();
            eprintln!(
                "publication-handoff {event} request={request} epoch={} pg={} index={} checksum={}",
                id.cluster_epoch().get(),
                id.pg_id().get(),
                id.log_index().get(),
                command.checksum_crc64()
            );
        }
    }
}
