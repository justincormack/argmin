// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One foreground pass per phase. Only the returned owner can resume an
//! interrupted append, without restarting confirmed work or renewing authority.

use super::*;

pub(super) type AppendSubject = (crate::BucketName, crate::ObjectKey, crate::SessionId);

pub(super) fn append_subject(session: &crate::StreamUploadRecord) -> AppendSubject {
    (
        session.bucket.clone(),
        session.key.clone(),
        session.session_id.clone(),
    )
}

pub(super) enum StoppedAppendEvidence {
    Staging {
        anchor: MetadataCommandId,
        segment: StreamUploadSegmentRecord,
        ciphertext: Vec<u8>,
    },
    Acknowledged {
        anchor: MetadataCommandId,
        segment: StreamUploadSegmentRecord,
    },
    Command {
        id: MetadataCommandId,
        sha256: [u8; 32],
        progress: StoppedAppendCommandProgress,
    },
}

pub(in crate::node_runtime) enum StoppedAppendCommandProgress {
    Installation(StreamAppendInstallationObservation),
    Publication {
        marker: PublicationObservation,
        applications: std::collections::BTreeMap<NodeId, ApplicationObservation>,
    },
    Retirement(TerminalSlotRetirementObservation),
}

enum Resume<'route> {
    Prepare(Box<AcknowledgedStreamStagingSegment<'route>>),
    Install(Box<OwnedRemoteAppendSubmission<'route>>),
    Publish(Box<OwnedRemoteAppendPublication<'route>>),
    Retire(Box<OwnedRemoteAppendTerminal<'route>>),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum OwnedRemoteAppendFinishError {
    Preparation(Error),
    Installation(Error),
    Publication(FanoutError),
    Application(FanoutError),
    TerminalHandoff(FanoutError),
    Retirement(CompleteRetirementSendError),
    Successor(Error),
}

impl OwnedRemoteAppendFinishError {
    pub(super) fn retry_cause(&self) -> Option<&StoreError> {
        match self {
            Self::Preparation(Error::Store(error))
            | Self::Installation(Error::Store(error))
            | Self::Retirement(
                CompleteRetirementSendError::NotSent(error)
                | CompleteRetirementSendError::Unconfirmed(error),
            ) => Some(error),
            Self::Publication(error) | Self::Application(error) => error.remote_send_error(),
            Self::Successor(Error::Store(error)) => Some(error),
            _ => None,
        }
    }
}

#[must_use = "retains the exact append phase and attempt history"]
pub(in crate::node_runtime) struct OwnedRemoteAppendFinishFailure<'route> {
    resume: Resume<'route>,
    error: Box<OwnedRemoteAppendFinishError>,
}

type FinishResult<'route> =
    Result<OwnedRemoteAppendSuccessor<'route>, OwnedRemoteAppendFinishFailure<'route>>;

impl<'route> AcknowledgedStreamStagingSegment<'route> {
    pub(in crate::node_runtime) fn finish_owned_remote_append(self) -> FinishResult<'route> {
        let submission = self.prepare_owned_remote_append().map_err(|failure| {
            let StreamAppendPreparationFailure { custody, error } = failure;
            OwnedRemoteAppendFinishFailure {
                resume: Resume::Prepare(custody),
                error: Box::new(OwnedRemoteAppendFinishError::Preparation(error)),
            }
        })?;
        install(submission)
    }
}

impl<'route> OwnedRemoteAppendFinishFailure<'route> {
    // Observational only, including after the route or original cutoff has
    // expired. Do not send a probe or substitute a command at the same index.
    pub(super) fn recovery_evidence(
        &self,
    ) -> Result<(AppendSubject, StoppedAppendEvidence), Error> {
        use StoppedAppendCommandProgress as Progress;
        let (primary, id, sha256, progress) = match &self.resume {
            Resume::Prepare(owner) => {
                let writer = owner.writer();
                return Ok((
                    append_subject(writer.allocated.expected.session()),
                    StoppedAppendEvidence::Acknowledged {
                        anchor: writer.allocated.id(),
                        segment: writer.allocated.segment.clone(),
                    },
                ));
            }
            Resume::Install(owner) => (
                &owner.primary,
                owner.submission.id(),
                owner.submission.recovery_digest()?,
                Progress::Installation(owner.submission.installation()),
            ),
            Resume::Publish(owner) => {
                let (id, sha256) = owner.publication.recovery_command()?;
                (
                    &owner.primary,
                    id,
                    sha256,
                    Progress::Publication {
                        marker: owner.publication.publication(),
                        applications: owner.publication.recovery_applications(),
                    },
                )
            }
            Resume::Retire(owner) => {
                let (id, sha256) = owner.terminal.recovery_command()?;
                (
                    &owner.primary,
                    id,
                    sha256,
                    Progress::Retirement(owner.terminal.retirement()),
                )
            }
        };
        Ok((
            append_subject(primary.expected.session()),
            StoppedAppendEvidence::Command {
                id,
                sha256,
                progress,
            },
        ))
    }

    pub(super) fn into_error(self) -> Box<OwnedRemoteAppendFinishError> {
        self.error
    }

    pub(in crate::node_runtime) fn error(&self) -> &OwnedRemoteAppendFinishError {
        &self.error
    }

    /// Explicit retry of the retained phase, not a retry policy. The exact
    /// section and cutoff still apply after an installation attempt.
    pub(in crate::node_runtime) fn resume(self) -> FinishResult<'route> {
        match self.resume {
            Resume::Prepare(owner) => owner.finish_owned_remote_append(),
            Resume::Install(owner) => install(*owner),
            Resume::Publish(owner) => publish(*owner),
            Resume::Retire(owner) => retire(*owner),
        }
    }
}

fn install(mut owner: OwnedRemoteAppendSubmission<'_>) -> FinishResult<'_> {
    if let Err(error) = owner.install() {
        return Err(OwnedRemoteAppendFinishFailure {
            resume: Resume::Install(Box::new(owner)),
            error: Box::new(OwnedRemoteAppendFinishError::Installation(error)),
        });
    }
    let owner = owner
        .into_publication()
        .map_err(|failure| OwnedRemoteAppendFinishFailure {
            resume: Resume::Install(failure.submission),
            error: Box::new(OwnedRemoteAppendFinishError::Installation(failure.error)),
        })?;
    publish(owner)
}

fn publish(mut owner: OwnedRemoteAppendPublication<'_>) -> FinishResult<'_> {
    let marker = if owner.publication.publication() == PublicationObservation::MarkerConfirmed {
        Ok(())
    } else {
        owner.publish()
    };
    if let Err(error) = marker {
        return Err(OwnedRemoteAppendFinishFailure {
            resume: Resume::Publish(Box::new(owner)),
            error: Box::new(OwnedRemoteAppendFinishError::Publication(error)),
        });
    }
    if let Err(error) = owner.apply_remaining() {
        return Err(OwnedRemoteAppendFinishFailure {
            resume: Resume::Publish(Box::new(owner)),
            error: Box::new(OwnedRemoteAppendFinishError::Application(error)),
        });
    }
    let owner = owner
        .into_terminal()
        .map_err(|failure| OwnedRemoteAppendFinishFailure {
            resume: Resume::Publish(failure.owner),
            error: Box::new(OwnedRemoteAppendFinishError::TerminalHandoff(failure.error)),
        })?;
    retire(owner)
}

fn retire(mut owner: OwnedRemoteAppendTerminal<'_>) -> FinishResult<'_> {
    let retirement = if owner.terminal.retirement() == TerminalSlotRetirementObservation::Retired {
        Ok(())
    } else {
        owner.retire()
    };
    if let Err(error) = retirement {
        return Err(OwnedRemoteAppendFinishFailure {
            resume: Resume::Retire(Box::new(owner)),
            error: Box::new(OwnedRemoteAppendFinishError::Retirement(error)),
        });
    }
    owner
        .into_successor()
        .map_err(|failure| OwnedRemoteAppendFinishFailure {
            resume: Resume::Retire(failure.owner),
            error: Box::new(OwnedRemoteAppendFinishError::Successor(failure.error)),
        })
}
