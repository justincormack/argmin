// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Storage-owned evidence retained across the coordinator's wire translation.
//!
//! Constructors are private to this module. In particular a request having a
//! condition is not evidence for a conflict: a positively observed same-subject
//! mutation and exclusion of this request's publication are both required.

use super::ServerError;
use crate::conditional::WriteCondition;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionCause {
    Pressure,
    ConditionalConflict,
    OutcomeUnconfirmed,
    RecoveryPending,
    InternalFailure,
}

/// Compatibility disposition for unmigrated consumers. This is not evidence of
/// semantic pressure or conditional conflict and must not select a scoped wire
/// identity. The HTTP legacy boundary is the only renderer that consumes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegacyExecutionDisposition {
    Busy,
    ConditionalConflict,
    InternalFailure,
}

#[derive(Debug)]
struct WriteExecutionBinding {
    execution: crate::conditional::ConditionalExecution,
    bucket: storage::BucketName,
    key: storage::ObjectKey,
    condition: WriteCondition,
}

/// An execution failure whose semantic cause cannot be supplied by HTTP callers.
#[derive(Debug, thiserror::Error)]
#[error("request execution failed: {source}")]
pub struct ExecutionFailure {
    cause: ExecutionCause,
    legacy: LegacyExecutionDisposition,
    publication: storage::PutPublicationKnowledge,
    key: String,
    condition: Option<&'static str>,
    write_binding: Option<Box<WriteExecutionBinding>>,
    #[source]
    source: Box<ServerError>,
}

impl ExecutionFailure {
    pub(crate) fn bind_write_execution(
        &mut self,
        execution: &crate::conditional::ConditionalExecution,
        bucket: &storage::BucketName,
        key: &storage::ObjectKey,
        condition: &WriteCondition,
    ) {
        if self.key == key.as_str() {
            self.write_binding = Some(Box::new(WriteExecutionBinding {
                execution: execution.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                condition: condition.clone(),
            }));
        }
    }

    /// A conditional header and a matching string key alone are not authority.
    #[must_use]
    pub fn matches_write_execution(
        &self,
        execution: &crate::conditional::ConditionalExecution,
        bucket: &str,
        key: &str,
        condition: &WriteCondition,
    ) -> bool {
        self.write_binding.as_ref().is_some_and(|binding| {
            binding.execution.same_execution(execution)
                && binding.bucket.as_str() == bucket
                && binding.key.as_str() == key
                && &binding.condition == condition
        })
    }
    #[must_use]
    pub const fn cause(&self) -> ExecutionCause {
        self.cause
    }

    #[must_use]
    pub const fn publication_knowledge(&self) -> storage::PutPublicationKnowledge {
        self.publication
    }

    /// Original storage evidence, independent of the selected request-level
    /// cause and the compatibility disposition for unmigrated consumers.
    #[must_use]
    pub fn storage_cause(&self) -> storage::StorageExecutionCause {
        match self.source.as_ref() {
            ServerError::Store(error) => error.execution_cause(),
            ServerError::ObjectRead(error) => error.execution_cause(),
            ServerError::BucketSnapshotLoad(error) => error.execution_cause(),
            ServerError::DirectPut(error) => error.execution_cause(),
            ServerError::StreamUpload(error) => error.execution_cause(),
            _ => storage::StorageExecutionCause::Unclassified,
        }
    }

    #[must_use]
    pub fn diagnostic_cause_label(&self) -> &'static str {
        self.source.diagnostic_cause_label()
    }

    #[must_use]
    pub fn diagnostic_cause_chain(&self) -> String {
        self.source.diagnostic_cause_chain()
    }

    #[must_use]
    pub const fn legacy_disposition(&self) -> LegacyExecutionDisposition {
        self.legacy
    }

    /// Request facts retained independently from semantic conflict evidence.
    #[must_use]
    pub fn conditional_subject(&self) -> Option<(&str, &'static str)> {
        self.condition
            .map(|condition| (self.key.as_str(), condition))
    }

    pub(super) const fn legacy_code(&self) -> &'static str {
        match self.legacy {
            LegacyExecutionDisposition::Busy => "SlowDown",
            LegacyExecutionDisposition::ConditionalConflict => "ConditionalRequestConflict",
            LegacyExecutionDisposition::InternalFailure => "InternalError",
        }
    }

    pub(super) const fn legacy_status(&self) -> u16 {
        match self.legacy {
            LegacyExecutionDisposition::Busy => 503,
            LegacyExecutionDisposition::ConditionalConflict => 409,
            LegacyExecutionDisposition::InternalFailure => 500,
        }
    }

    fn new(
        cause: ExecutionCause,
        legacy: LegacyExecutionDisposition,
        publication: storage::PutPublicationKnowledge,
        source: ServerError,
    ) -> Self {
        Self {
            cause,
            legacy,
            publication,
            key: String::new(),
            condition: None,
            write_binding: None,
            source: Box::new(source),
        }
    }

    fn put(
        key: &str,
        condition: &WriteCondition,
        reinspection_conflict: bool,
        publication: storage::PutPublicationKnowledge,
        semantic: storage::StorageExecutionCause,
        legacy_busy: bool,
        source: ServerError,
    ) -> Self {
        let conditional_header = match condition {
            WriteCondition::None => None,
            WriteCondition::IfMatch(_) => Some("If-Match"),
            WriteCondition::IfNoneMatchStar => Some("If-None-Match"),
        };
        let legacy = if reinspection_conflict && conditional_header.is_some() {
            LegacyExecutionDisposition::ConditionalConflict
        } else if legacy_busy || reinspection_conflict {
            LegacyExecutionDisposition::Busy
        } else {
            LegacyExecutionDisposition::InternalFailure
        };
        let cause = match publication {
            storage::PutPublicationKnowledge::OutcomeUnconfirmed => {
                ExecutionCause::OutcomeUnconfirmed
            }
            storage::PutPublicationKnowledge::RecoveryOwned => ExecutionCause::RecoveryPending,
            _ => match semantic {
                storage::StorageExecutionCause::ObservedObjectMutation { .. }
                    if publication == storage::PutPublicationKnowledge::PublicationExcluded
                        && conditional_header.is_some() =>
                {
                    ExecutionCause::ConditionalConflict
                }
                storage::StorageExecutionCause::ObservedObjectMutation {
                    work_exhausted: true,
                }
                | storage::StorageExecutionCause::Pressure(_) => ExecutionCause::Pressure,
                _ => ExecutionCause::InternalFailure,
            },
        };
        Self {
            cause,
            legacy,
            publication,
            key: key.to_string(),
            condition: conditional_header,
            write_binding: None,
            source: Box::new(source),
        }
    }

    pub(super) fn storage(source: ServerError) -> Self {
        let legacy_busy = match &source {
            ServerError::Store(error) => matches!(
                error.class(),
                storage::StoreOperationFailureClass::ResourceExhausted
                    | storage::StoreOperationFailureClass::MetadataCommandContention
                    | storage::StoreOperationFailureClass::RetryableConvergence
            ),
            ServerError::ObjectRead(error) => matches!(
                error.kind(),
                storage::ObjectReadFailureKind::ResourceExhausted
                    | storage::ObjectReadFailureKind::MetadataCommandContention
                    | storage::ObjectReadFailureKind::RetryableConvergence
            ),
            ServerError::BucketSnapshotLoad(error) => matches!(
                error.kind(),
                storage::BucketSnapshotLoadFailureKind::SlowDown
                    | storage::BucketSnapshotLoadFailureKind::MetadataCommandContention
            ),
            _ => false,
        };
        let (semantic, publication) = match &source {
            ServerError::Store(error) => (error.execution_cause(), error.publication_knowledge()),
            ServerError::ObjectRead(error) => {
                (error.execution_cause(), error.publication_knowledge())
            }
            ServerError::BucketSnapshotLoad(error) => {
                (error.execution_cause(), error.publication_knowledge())
            }
            _ => (
                storage::StorageExecutionCause::Unclassified,
                storage::PutPublicationKnowledge::Unspecified,
            ),
        };
        Self::new(
            match publication {
                storage::PutPublicationKnowledge::OutcomeUnconfirmed => {
                    ExecutionCause::OutcomeUnconfirmed
                }
                storage::PutPublicationKnowledge::RecoveryOwned => ExecutionCause::RecoveryPending,
                _ if matches!(semantic, storage::StorageExecutionCause::Pressure(_)) => {
                    ExecutionCause::Pressure
                }
                _ => ExecutionCause::InternalFailure,
            },
            if legacy_busy {
                LegacyExecutionDisposition::Busy
            } else {
                LegacyExecutionDisposition::InternalFailure
            },
            publication,
            source,
        )
    }

    pub(super) fn direct_put(
        key: &str,
        condition: &WriteCondition,
        error: storage::DirectPutFailure,
    ) -> Self {
        use storage::DirectPutFailureKind as K;
        let (reinspection, legacy_busy) = match error.kind() {
            K::SnapshotReinspectionConflict => (true, false),
            K::ResourceExhausted | K::MetadataCommandContention | K::RetryableConvergence => {
                (false, true)
            }
            K::InternalError => (false, false),
        };
        Self::put(
            key,
            condition,
            reinspection,
            error.publication_knowledge(),
            error.execution_cause(),
            legacy_busy,
            ServerError::DirectPut(error),
        )
    }

    pub(super) fn stream_put(
        key: &str,
        condition: &WriteCondition,
        error: storage::StreamUploadFailure,
    ) -> Self {
        use storage::StreamUploadFailureKind as K;
        let (reinspection, legacy_busy) = match error.kind() {
            K::SnapshotReinspectionConflict => (true, false),
            K::ResourceExhausted | K::MetadataCommandContention | K::RetryableConvergence => {
                (false, true)
            }
            K::NoSuchUpload
            | K::SessionNotFound
            | K::SessionNotInProgress
            | K::SegmentConflict
            | K::InvalidRequest
            | K::InternalError => (false, false),
        };
        Self::put(
            key,
            condition,
            reinspection,
            error.publication_knowledge(),
            error.execution_cause(),
            legacy_busy,
            ServerError::StreamUpload(error),
        )
    }
}
