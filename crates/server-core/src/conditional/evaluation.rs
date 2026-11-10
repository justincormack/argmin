// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Evaluation evidence, not an HTTP status or an authorization grant. Only the
//! coordinator's checked object paths can attach a request execution and subject.

use super::{ReadCondition, WriteCondition};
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
enum Predicate {
    Read(ReadCondition),
    Write(WriteCondition),
}

#[derive(Debug)]
enum Outcome {
    PreconditionFailed(&'static str),
    MissingWriteSubject,
    NotModified { etag: String, last_modified: u64 },
}

/// An immutable result of actually evaluating a condition against the captured
/// candidate for this execution and logical object/version. No public constructor
/// or execution-identity extractor exists.
#[derive(Debug)]
pub struct ConditionalEvaluation {
    predicate: Predicate,
    outcome: Outcome,
    execution: ConditionalExecution,
    bucket: BucketName,
    key: ObjectKey,
    version: Option<VersionId>,
    observed_etag: Option<String>,
    observed_last_modified: Option<u64>,
}

impl ConditionalEvaluation {
    #[must_use]
    pub fn matches_execution(&self, execution: &ConditionalExecution) -> bool {
        Arc::ptr_eq(&self.execution.0, &execution.0)
    }
    #[must_use]
    pub fn matches_subject(&self, bucket: &str, key: &str, version: Option<VersionId>) -> bool {
        self.bucket.as_str() == bucket && self.key.as_str() == key && self.version == version
    }
    #[must_use]
    pub fn matches_read(&self, condition: &ReadCondition) -> bool {
        matches!(&self.predicate, Predicate::Read(evaluated) if evaluated == condition)
    }
    #[must_use]
    pub fn matches_write(&self, condition: &WriteCondition) -> bool {
        matches!(&self.predicate, Predicate::Write(evaluated) if evaluated == condition)
    }
    #[must_use]
    pub fn precondition_name(&self) -> Option<&'static str> {
        match self.outcome {
            Outcome::PreconditionFailed(name) => Some(name),
            Outcome::NotModified { .. } | Outcome::MissingWriteSubject => None,
        }
    }
    #[must_use]
    pub fn not_modified(&self) -> Option<(&str, u64)> {
        match &self.outcome {
            Outcome::NotModified {
                etag,
                last_modified,
            } => Some((etag, *last_modified)),
            Outcome::PreconditionFailed(_) | Outcome::MissingWriteSubject => None,
        }
    }
    #[must_use]
    pub fn missing_write_subject(&self) -> Option<(&str, &str)> {
        matches!(self.outcome, Outcome::MissingWriteSubject)
            .then_some((self.bucket.as_str(), self.key.as_str()))
    }
    #[must_use]
    pub fn observed_etag(&self) -> Option<&str> {
        self.observed_etag.as_deref()
    }
    #[must_use]
    pub fn observed_last_modified(&self) -> Option<u64> {
        self.observed_last_modified
    }
}

impl std::fmt::Display for ConditionalEvaluation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.outcome {
            Outcome::PreconditionFailed(name) => write!(f, "evaluated {name} failed"),
            Outcome::MissingWriteSubject => f.write_str("evaluated If-Match subject was absent"),
            Outcome::NotModified { .. } => f.write_str("evaluated read validator was unchanged"),
        }
    }
}

pub(crate) fn check_read_for_execution(
    condition: &ReadCondition,
    etag: &str,
    last_modified: u64,
    subject: Option<EvaluationSubject<'_>>,
) -> Result<(), ServerError> {
    super::check_read_conditions(condition, etag, last_modified).map_err(|error| {
        let Some(subject) = subject else {
            return error;
        };
        let outcome = match error {
            ServerError::PreconditionFailed { condition } => Outcome::PreconditionFailed(condition),
            ServerError::NotModified {
                etag,
                last_modified,
            } => Outcome::NotModified {
                etag,
                last_modified,
            },
            other => return other,
        };
        ServerError::EvaluatedCondition(Box::new(ConditionalEvaluation {
            predicate: Predicate::Read(condition.clone()),
            outcome,
            execution: subject.execution.clone(),
            bucket: subject.bucket.clone(),
            key: subject.key.clone(),
            version: subject.version,
            observed_etag: Some(etag.to_string()),
            observed_last_modified: Some(last_modified),
        }))
    })
}

pub(crate) fn check_write_for_execution(
    condition: &WriteCondition,
    existing_etag: Option<&str>,
    subject: Option<EvaluationSubject<'_>>,
) -> Result<(), ServerError> {
    super::check_write_conditions(condition, existing_etag).map_err(|error| {
        let Some(subject) = subject else {
            return error;
        };
        let outcome = match error {
            ServerError::PreconditionFailed {
                condition: failed_header,
            } => {
                if matches!(condition, WriteCondition::IfMatch(_)) && existing_etag.is_none() {
                    Outcome::MissingWriteSubject
                } else {
                    Outcome::PreconditionFailed(failed_header)
                }
            }
            other => return other,
        };
        ServerError::EvaluatedCondition(Box::new(ConditionalEvaluation {
            predicate: Predicate::Write(condition.clone()),
            outcome,
            execution: subject.execution.clone(),
            bucket: subject.bucket.clone(),
            key: subject.key.clone(),
            version: subject.version,
            observed_etag: existing_etag.map(str::to_string),
            observed_last_modified: None,
        }))
    })
}
