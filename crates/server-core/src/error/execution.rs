// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Storage-owned evidence retained across the coordinator's wire translation.
//!
//! Constructors are private to this module. In particular a request having a
//! condition is not evidence for a conflict: a positively observed same-subject
//! mutation and exclusion of this request's publication are both required.

use super::ServerError;
use crate::conditional::{ConditionalExecution, WriteCondition};
use std::sync::Arc;
use storage::{BucketName, ObjectKey, PutPublicationKnowledge, StorageExecutionCause};

/// A write without a predicate has no conditional conflict outcome, even if
/// another writer changed the object between inspection and publication.
///
/// ```
/// use server_core::error::{ExecutionCause, UnconditionalCause};
/// let cause = ExecutionCause::Common(UnconditionalCause::Pressure);
/// ```
///
/// ```compile_fail,E0599
/// use server_core::error::{ConditionalConflict, UnconditionalCause};
/// fn substitute(proof: ConditionalConflict) -> UnconditionalCause {
///     UnconditionalCause::ConditionalConflict(proof)
/// }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnconditionalCause {
    Pressure,
    OutcomeUnconfirmed,
    RecoveryPending,
    InternalFailure,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionCause {
    Common(UnconditionalCause),
    ConditionalConflict(ConditionalConflict),
}

impl UnconditionalCause {
    fn classify_put(publication: PutPublicationKnowledge, semantic: StorageExecutionCause) -> Self {
        // Only PUT reinspection can turn observed mutation into retry pressure.
        let pressure = matches!(
            semantic,
            StorageExecutionCause::ObservedObjectMutation {
                work_exhausted: true
            } | StorageExecutionCause::Pressure(_)
        );
        Self::classify(publication, pressure)
    }

    fn classify(publication: PutPublicationKnowledge, pressure: bool) -> Self {
        match publication {
            PutPublicationKnowledge::OutcomeUnconfirmed => Self::OutcomeUnconfirmed,
            PutPublicationKnowledge::RecoveryOwned => Self::RecoveryPending,
            PutPublicationKnowledge::PublicationExcluded | PutPublicationKnowledge::Unspecified => {
                if pressure {
                    Self::Pressure
                } else {
                    Self::InternalFailure
                }
            }
        }
    }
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

// Only these two functions can pair a storage failure with a conditional
// execution. Both call the concrete storage operation themselves. In particular,
// a caller cannot supply the result of a different commit or a replacement route
// implementation. The inner Result carries only the snapshot callback's error.
pub(crate) fn commit_direct_put(
    scope: &storage::DirectPutWriteScope<'_, '_>,
    payload: storage::DirectPutPayloadWrite<'_>,
    prepared: &storage::PreparedDirectPutObjectCommit,
    execution: Option<&ConditionalExecution>,
    condition: &WriteCondition,
) -> Result<storage::FinalizeDirectPutObjectOutcome, ServerError> {
    let (bucket, key) = scope.target();
    let write = PutExecution::new(execution, bucket, key, condition);
    scope
        .commit(payload, prepared, |snapshot| {
            write.check(snapshot.existing_etag.as_deref())
        })
        .map_err(|error| ServerError::Execution(ExecutionFailure::direct_put(write, error)))?
}

pub(crate) fn finalize_stream_put<T>(
    route: &storage::ActivePutObjectRoute<'_>,
    authorization: &storage::AuthorizedStreamPutFinalization<'_, '_>,
    total_size: u64,
    execution: Option<&ConditionalExecution>,
    condition: &WriteCondition,
    validate: impl Fn(&storage::StreamPutFinalizeSnapshot) -> Result<(), ServerError>,
    prepare: impl Fn() -> Result<storage::PreparedStreamPutCommit<T>, ServerError>,
) -> Result<storage::FinalizeStreamPutOutcome<T>, ServerError> {
    use storage::StreamUploadFailureKind as K;

    let (bucket, key) = authorization.target();
    let write = PutExecution::new(execution, bucket, key, condition);
    route
        .finalize_stream(authorization, total_size, |snapshot| {
            validate(&snapshot)?;
            write.check(snapshot.existing_etag.as_deref())?;
            prepare()
        })
        .map_err(|error| match error.kind() {
            K::SnapshotReinspectionConflict
            | K::ResourceExhausted
            | K::MetadataCommandContention
            | K::RetryableConvergence
            | K::InternalError => {
                ServerError::Execution(ExecutionFailure::stream_put(write, error))
            }
            K::NoSuchUpload
            | K::SessionNotFound
            | K::SessionNotInProgress
            | K::SegmentConflict
            | K::InvalidRequest => {
                crate::coordinator::Coordinator::map_stream_upload_failure(error)
            }
        })?
}

impl ServerError {
    // A detached storage failure carries no authority to identify a conditional write.
    pub(crate) fn unconditional_direct_failure(error: storage::DirectPutFailure) -> Self {
        Self::Execution(ExecutionFailure::direct_put(
            PutExecution::UNCONDITIONAL,
            error,
        ))
    }

    pub(crate) fn unconditional_stream_failure(error: storage::StreamUploadFailure) -> Self {
        Self::Execution(ExecutionFailure::stream_put(
            PutExecution::UNCONDITIONAL,
            error,
        ))
    }
}

#[derive(Clone, Copy)]
struct PutExecution<'a>(Option<ConditionalWrite<'a>>);

#[derive(Clone, Copy)]
struct ConditionalWrite<'a> {
    execution: Option<&'a ConditionalExecution>,
    bucket: &'a BucketName,
    key: &'a ObjectKey,
    condition: &'a WriteCondition,
    header: &'static str,
}

impl<'a> PutExecution<'a> {
    const UNCONDITIONAL: Self = Self(None);

    fn new(
        execution: Option<&'a ConditionalExecution>,
        bucket: &'a BucketName,
        key: &'a ObjectKey,
        condition: &'a WriteCondition,
    ) -> Self {
        let header = match condition {
            WriteCondition::None => return Self::UNCONDITIONAL,
            WriteCondition::IfMatch(_) => "If-Match",
            WriteCondition::IfNoneMatchStar => "If-None-Match",
        };
        Self(Some(ConditionalWrite {
            execution,
            bucket,
            key,
            condition,
            header,
        }))
    }

    fn check(self, existing_etag: Option<&str>) -> Result<(), ServerError> {
        let Some(write) = self.0 else {
            return Ok(());
        };
        let subject = write
            .execution
            .map(|execution| crate::conditional::EvaluationSubject {
                execution,
                bucket: write.bucket,
                key: write.key,
                version: None,
            });
        // Legacy callers have no execution token to carry a missing subject.
        if subject.is_none()
            && existing_etag.is_none()
            && matches!(write.condition, WriteCondition::IfMatch(_))
        {
            return Err(ServerError::ObjectNotFound {
                bucket: write.bucket.to_string(),
                key: write.key.to_string(),
            });
        }
        crate::conditional::check_write_for_execution(write.condition, existing_etag, subject)
    }

    fn classify(
        self,
        publication: PutPublicationKnowledge,
        semantic: StorageExecutionCause,
    ) -> ExecutionCause {
        match self.0 {
            None => ExecutionCause::Common(UnconditionalCause::classify_put(publication, semantic)),
            Some(write) => write.classify(publication, semantic),
        }
    }
}

impl ConditionalWrite<'_> {
    fn classify(
        self,
        publication: PutPublicationKnowledge,
        semantic: StorageExecutionCause,
    ) -> ExecutionCause {
        // A legacy caller without an execution identity keeps its separate
        // compatibility disposition. It cannot issue a scoped conflict.
        if let (
            PutPublicationKnowledge::PublicationExcluded,
            StorageExecutionCause::ObservedObjectMutation { .. },
            Some(execution),
        ) = (publication, semantic, self.execution)
        {
            let subject = ConflictSubject {
                execution: execution.clone(),
                bucket: self.bucket.clone(),
                key: self.key.clone(),
                condition: self.condition.clone(),
                header: self.header,
            };
            return ExecutionCause::ConditionalConflict(ConditionalConflict(Arc::new(subject)));
        }
        ExecutionCause::Common(UnconditionalCause::classify_put(publication, semantic))
    }
}

#[derive(Debug)]
struct ConflictSubject {
    execution: ConditionalExecution,
    bucket: BucketName,
    key: ObjectKey,
    condition: WriteCondition,
    header: &'static str,
}

/// Only an observed mutation with publication excluded can produce this proof.
/// A caller holding the request token cannot attach it to an earlier failure.
///
/// ```compile_fail,E0599
/// use server_core::conditional::{ConditionalExecution, WriteCondition};
/// use server_core::error::ServerError;
/// use storage::{BucketName, ObjectKey};
/// fn rebind(failure: ServerError, token: &ConditionalExecution, bucket: &BucketName, key: &ObjectKey) -> ServerError {
///     failure.with_write_execution(Some(token), bucket, key, &WriteCondition::IfNoneMatchStar)
/// }
/// ```
#[derive(Clone, Debug)]
pub struct ConditionalConflict(Arc<ConflictSubject>);

impl PartialEq for ConditionalConflict {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for ConditionalConflict {}

impl ConditionalConflict {
    pub fn subject(&self) -> (&str, &'static str) {
        (self.0.key.as_str(), self.0.header)
    }

    pub fn matches_execution(
        &self,
        execution: &ConditionalExecution,
        bucket: &str,
        key: &str,
        condition: &WriteCondition,
    ) -> bool {
        self.0.execution.same_execution(execution)
            && self.0.bucket.as_str() == bucket
            && self.0.key.as_str() == key
            && &self.0.condition == condition
    }
}

/// Only the commit wrappers can classify a storage failure with the predicate
/// and identity of a writer. The raw classifiers are private to this module.
/// A coordinator holding a failure from another write cannot rebind it.
///
/// ```compile_fail,E0624
/// use server_core::error::ExecutionFailure;
/// fn substitute(other: storage::DirectPutFailure) {
///     let classify = ExecutionFailure::direct_put;
///     let _rebind = |write| classify(write, other);
/// }
/// ```
///
/// ```compile_fail,E0624
/// use server_core::error::ExecutionFailure;
/// fn substitute(other: storage::StreamUploadFailure) {
///     let classify = ExecutionFailure::stream_put;
///     let _rebind = |write| classify(write, other);
/// }
/// ```
#[derive(Debug, thiserror::Error)]
#[error("request execution failed: {source}")]
pub struct ExecutionFailure {
    cause: ExecutionCause,
    legacy: LegacyExecutionDisposition,
    publication: storage::PutPublicationKnowledge,
    legacy_subject: Option<(String, &'static str)>,
    #[source]
    source: Box<ServerError>,
}

impl ExecutionFailure {
    #[must_use]
    pub fn cause(&self) -> ExecutionCause {
        self.cause.clone()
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

    /// Compatibility fields for legacy responses. Scoped rendering takes the
    /// subject from the conflict proof itself.
    #[must_use]
    pub fn conditional_subject(&self) -> Option<(&str, &'static str)> {
        self.legacy_subject
            .as_ref()
            .map(|(key, name)| (key.as_str(), *name))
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
        cause: UnconditionalCause,
        legacy: LegacyExecutionDisposition,
        publication: storage::PutPublicationKnowledge,
        source: ServerError,
    ) -> Self {
        Self {
            cause: ExecutionCause::Common(cause),
            legacy,
            publication,
            legacy_subject: None,
            source: Box::new(source),
        }
    }

    fn put(
        write: PutExecution<'_>,
        reinspection_conflict: bool,
        publication: storage::PutPublicationKnowledge,
        semantic: storage::StorageExecutionCause,
        legacy_busy: bool,
        source: ServerError,
    ) -> Self {
        let legacy = if reinspection_conflict && write.0.is_some() {
            LegacyExecutionDisposition::ConditionalConflict
        } else if legacy_busy || reinspection_conflict {
            LegacyExecutionDisposition::Busy
        } else {
            LegacyExecutionDisposition::InternalFailure
        };
        Self {
            cause: write.classify(publication, semantic),
            legacy,
            publication,
            legacy_subject: write
                .0
                .map(|subject| (subject.key.to_string(), subject.header)),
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
            UnconditionalCause::classify(
                publication,
                matches!(semantic, StorageExecutionCause::Pressure(_)),
            ),
            if legacy_busy {
                LegacyExecutionDisposition::Busy
            } else {
                LegacyExecutionDisposition::InternalFailure
            },
            publication,
            source,
        )
    }

    fn direct_put(write: PutExecution<'_>, error: storage::DirectPutFailure) -> Self {
        use storage::DirectPutFailureKind as K;
        let (reinspection, legacy_busy) = match error.kind() {
            K::SnapshotReinspectionConflict => (true, false),
            K::ResourceExhausted | K::MetadataCommandContention | K::RetryableConvergence => {
                (false, true)
            }
            K::InternalError => (false, false),
        };
        Self::put(
            write,
            reinspection,
            error.publication_knowledge(),
            error.execution_cause(),
            legacy_busy,
            ServerError::DirectPut(error),
        )
    }

    fn stream_put(write: PutExecution<'_>, error: storage::StreamUploadFailure) -> Self {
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
            write,
            reinspection,
            error.publication_knowledge(),
            error.execution_cause(),
            legacy_busy,
            ServerError::StreamUpload(error),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conditional::SpecificEtag;
    use PutPublicationKnowledge::{
        OutcomeUnconfirmed, PublicationExcluded, RecoveryOwned, Unspecified,
    };

    #[test]
    fn put_conflict_requires_exclusion_and_the_original_conditional_execution() {
        let bucket = BucketName::try_from("bucket".to_owned()).unwrap();
        let key = ObjectKey::try_from("key".to_owned()).unwrap();
        let execution = ConditionalExecution::new();
        let etag = WriteCondition::IfMatch(SpecificEtag::new("etag".to_owned()).unwrap());
        let mutation = StorageExecutionCause::ObservedObjectMutation {
            work_exhausted: true,
        };
        let unconditional =
            PutExecution::new(Some(&execution), &bucket, &key, &WriteCondition::None);
        assert_eq!(
            unconditional.classify(PublicationExcluded, mutation),
            ExecutionCause::Common(UnconditionalCause::Pressure)
        );
        let unbound = PutExecution::new(None, &bucket, &key, &etag);
        assert_eq!(
            unbound.classify(PublicationExcluded, mutation),
            ExecutionCause::Common(UnconditionalCause::Pressure)
        );
        let write = PutExecution::new(Some(&execution), &bucket, &key, &etag);
        for (publication, expected) in [
            (Unspecified, UnconditionalCause::Pressure),
            (OutcomeUnconfirmed, UnconditionalCause::OutcomeUnconfirmed),
            (RecoveryOwned, UnconditionalCause::RecoveryPending),
        ] {
            assert_eq!(
                write.classify(publication, mutation),
                ExecutionCause::Common(expected)
            );
        }
        let ExecutionCause::ConditionalConflict(proof) =
            write.classify(PublicationExcluded, mutation)
        else {
            panic!("missing conflict evidence");
        };
        assert_eq!(proof.subject(), ("key", "If-Match"));
        assert!(proof.matches_execution(&execution, "bucket", "key", &etag));
        assert!(!proof.matches_execution(&ConditionalExecution::new(), "bucket", "key", &etag));
        assert!(!proof.matches_execution(&execution, "different", "key", &etag));
        assert!(!proof.matches_execution(&execution, "bucket", "different", &etag));
        let other = WriteCondition::IfMatch(SpecificEtag::new("other".to_owned()).unwrap());
        assert!(!proof.matches_execution(&execution, "bucket", "key", &other));
        assert!(!proof.matches_execution(&execution, "bucket", "key", &WriteCondition::None));
    }

    #[test]
    fn snapshot_reinspection_label_does_not_prove_conditional_mutation() {
        let key = "conditional-key";
        for condition in [
            WriteCondition::IfMatch(SpecificEtag::new("\"etag\"".to_string()).unwrap()),
            WriteCondition::IfNoneMatchStar,
        ] {
            let bucket = BucketName::try_from("conditional-bucket".to_string()).unwrap();
            let object = ObjectKey::try_from(key.to_owned()).unwrap();
            let execution = ConditionalExecution::new();
            let write = PutExecution::new(Some(&execution), &bucket, &object, &condition);
            let direct = ExecutionFailure::direct_put(
                write,
                storage::test_support::direct_put_failure_for_kind(
                    storage::DirectPutFailureKind::SnapshotReinspectionConflict,
                ),
            );
            let stream = ExecutionFailure::stream_put(
                write,
                storage::test_support::stream_upload_failure_for_kind(
                    storage::StreamUploadFailureKind::SnapshotReinspectionConflict,
                ),
            );
            let expected_condition = match condition {
                WriteCondition::IfMatch(_) => "If-Match",
                WriteCondition::IfNoneMatchStar => "If-None-Match",
                WriteCondition::None => unreachable!(),
            };
            for failure in [direct, stream] {
                assert_eq!(
                    failure.cause(),
                    ExecutionCause::Common(UnconditionalCause::InternalFailure)
                );
                assert_eq!(
                    failure.storage_cause(),
                    storage::StorageExecutionCause::OptimisticInvalidation
                );
                assert_eq!(
                    failure.publication_knowledge(),
                    storage::PutPublicationKnowledge::PublicationExcluded
                );
                assert_eq!(
                    failure.conditional_subject(),
                    Some((key, expected_condition))
                );
                assert_eq!(
                    failure.diagnostic_cause_label(),
                    "snapshot_reinspection_conflict"
                );
                assert_eq!(
                    failure.legacy_disposition(),
                    crate::error::LegacyExecutionDisposition::ConditionalConflict
                );
            }
        }
    }
}
