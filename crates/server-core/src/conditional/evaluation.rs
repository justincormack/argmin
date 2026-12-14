// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Evaluation evidence, not an HTTP status or an authorization grant. Only the
//! coordinator's checked object paths can attach a request execution and subject.

use super::{ReadCondition, ReadRejection, WriteCondition, WriteRejection};
use crate::error::ServerError;
use s3_types::VersionId;
use std::sync::Arc;
use storage::{BucketName, ObjectKey};

/// Identity of one condition-bearing execution. Equality is identity, never a
/// caller-supplied string. Creating a fresh identity cannot impersonate another.
#[derive(Clone, Debug)]
pub struct ConditionalExecution(Arc<()>);

impl ConditionalExecution {
    pub(crate) fn same_execution(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(()))
    }
}
impl Default for ConditionalExecution {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) struct EvaluationSubject<'a> {
    pub execution: &'a ConditionalExecution,
    pub bucket: &'a BucketName,
    pub key: &'a ObjectKey,
    pub version: Option<VersionId>,
}

#[derive(Debug)]
enum EvaluatedPredicate {
    Read {
        condition: ReadCondition,
        rejection: ReadRejection,
        etag: String,
        last_modified: u64,
    },
    Write {
        condition: WriteCondition,
        rejection: WriteRejection,
        existing_etag: Option<String>,
    },
}

/// A view of a checked evaluation. Only the evaluation itself carries the
/// subject and execution identity needed to authorize a response.
#[derive(Debug)]
pub enum ConditionalOutcome<'a> {
    PreconditionFailed(&'static str),
    MissingWriteSubject { bucket: &'a str, key: &'a str },
    NotModified { etag: &'a str, last_modified: u64 },
}

/// An immutable result of actually evaluating a condition against the captured
/// candidate for this execution and logical object/version. No public constructor
/// or execution-identity extractor exists.
#[derive(Debug)]
pub struct ConditionalEvaluation {
    predicate: EvaluatedPredicate,
    execution: ConditionalExecution,
    bucket: BucketName,
    key: ObjectKey,
    version: Option<VersionId>,
}

impl ConditionalEvaluation {
    fn failed(subject: EvaluationSubject<'_>, predicate: EvaluatedPredicate) -> ServerError {
        ServerError::EvaluatedCondition(Box::new(Self {
            predicate,
            execution: subject.execution.clone(),
            bucket: subject.bucket.clone(),
            key: subject.key.clone(),
            version: subject.version,
        }))
    }

    #[must_use]
    pub fn matches_execution(&self, execution: &ConditionalExecution) -> bool {
        self.execution.same_execution(execution)
    }
    #[must_use]
    pub fn matches_subject(&self, bucket: &str, key: &str, version: Option<VersionId>) -> bool {
        self.bucket.as_str() == bucket && self.key.as_str() == key && self.version == version
    }
    #[must_use]
    pub fn matches_read(&self, condition: &ReadCondition) -> bool {
        matches!(&self.predicate, EvaluatedPredicate::Read { condition: evaluated, .. } if evaluated == condition)
    }
    #[must_use]
    pub fn matches_write(&self, condition: &WriteCondition) -> bool {
        matches!(&self.predicate, EvaluatedPredicate::Write { condition: evaluated, .. } if evaluated == condition)
    }
    #[must_use]
    pub fn outcome(&self) -> ConditionalOutcome<'_> {
        match &self.predicate {
            EvaluatedPredicate::Read {
                rejection: ReadRejection::PreconditionFailed(name),
                ..
            }
            | EvaluatedPredicate::Write {
                rejection: WriteRejection::PreconditionFailed(name),
                ..
            } => ConditionalOutcome::PreconditionFailed(name),
            EvaluatedPredicate::Read {
                rejection: ReadRejection::NotModified,
                etag,
                last_modified,
                ..
            } => ConditionalOutcome::NotModified {
                etag,
                last_modified: *last_modified,
            },
            EvaluatedPredicate::Write {
                rejection: WriteRejection::MissingSubject,
                ..
            } => ConditionalOutcome::MissingWriteSubject {
                bucket: self.bucket.as_str(),
                key: self.key.as_str(),
            },
        }
    }
    #[must_use]
    pub fn observed_etag(&self) -> Option<&str> {
        match &self.predicate {
            EvaluatedPredicate::Read { etag, .. } => Some(etag),
            EvaluatedPredicate::Write { existing_etag, .. } => existing_etag.as_deref(),
        }
    }
    #[must_use]
    pub fn observed_last_modified(&self) -> Option<u64> {
        match self.predicate {
            EvaluatedPredicate::Read { last_modified, .. } => Some(last_modified),
            EvaluatedPredicate::Write { .. } => None,
        }
    }
}

impl std::fmt::Display for ConditionalEvaluation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.outcome() {
            ConditionalOutcome::PreconditionFailed(name) => write!(f, "evaluated {name} failed"),
            ConditionalOutcome::MissingWriteSubject { .. } => {
                f.write_str("evaluated If-Match subject was absent")
            }
            ConditionalOutcome::NotModified { .. } => {
                f.write_str("evaluated read validator was unchanged")
            }
        }
    }
}

pub(crate) fn check_read_for_execution(
    condition: &ReadCondition,
    etag: &str,
    last_modified: u64,
    subject: Option<EvaluationSubject<'_>>,
) -> Result<(), ServerError> {
    super::evaluate_read(condition, etag, last_modified).map_err(|rejection| match subject {
        Some(subject) => ConditionalEvaluation::failed(
            subject,
            EvaluatedPredicate::Read {
                condition: condition.clone(),
                rejection,
                etag: etag.to_string(),
                last_modified,
            },
        ),
        None => match rejection {
            ReadRejection::PreconditionFailed(condition) => {
                ServerError::PreconditionFailed { condition }
            }
            ReadRejection::NotModified => ServerError::NotModified {
                etag: etag.to_string(),
                last_modified,
            },
        },
    })
}

pub(crate) fn check_write_for_execution(
    condition: &WriteCondition,
    existing_etag: Option<&str>,
    subject: Option<EvaluationSubject<'_>>,
) -> Result<(), ServerError> {
    super::evaluate_write(condition, existing_etag).map_err(|rejection| match subject {
        Some(subject) => ConditionalEvaluation::failed(
            subject,
            EvaluatedPredicate::Write {
                condition: condition.clone(),
                rejection,
                existing_etag: existing_etag.map(str::to_string),
            },
        ),
        None => match rejection {
            WriteRejection::PreconditionFailed(condition) => {
                ServerError::PreconditionFailed { condition }
            }
            WriteRejection::MissingSubject => ServerError::PreconditionFailed {
                condition: "If-Match",
            },
        },
    })
}
