// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Finish one prepared request command, never a contender or a new request
//! decision. Every failed step returns the same owning phase and work history.
use super::*;
use terminal_progress::DirectTerminalProgressError;

enum Request<'route> {
    Installation(Box<EncryptedDirectTerminalSubmission<'route>>),
    Publication(Box<BudgetedDirectOwner<DirectTerminalPublication<'route>>>),
    Terminal(Box<BudgetedDirectOwner<DirectPutTerminal<'route>>>),
    RemoteTerminal(Box<BudgetedDirectOwner<RemoteDirectPutTerminal<'route>>>),
}

#[derive(Clone, Copy)]
enum Primary<'call, 'admission> {
    Embedded(&'call EmbeddedPublicationSection<'admission>),
    Remote(
        &'call UnixStorageNodeClient,
        &'call UnixStorageNodeMetadataCommandSession,
    ),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum DirectRequestFinishError {
    Handoff(Error),
    Publication(FanoutError),
    Terminal(DirectTerminalProgressError),
}

impl std::fmt::Display for DirectRequestFinishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Handoff(error) => write!(f, "direct request handoff: {error}"),
            Self::Publication(error) => write!(f, "direct request publication: {error}"),
            Self::Terminal(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for DirectRequestFinishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Handoff(error) => error,
            Self::Publication(error) => error,
            Self::Terminal(error) => error,
        })
    }
}

/// No detachable command, payload or work budget. Reinspection is possible
/// only before any installation acceptance has been observed.
#[must_use]
pub(in crate::node_runtime) struct DirectRequestFinishFailure<'route> {
    request: Request<'route>,
    error: Box<DirectRequestFinishError>,
}

impl<'route> PreparedEncryptedDirectTerminal<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_attempts(&self) -> usize {
        self.work.test_attempts()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_attempt_limit(&mut self, limit: usize) {
        self.work.test_limit_attempts(limit);
    }
    pub(in crate::node_runtime) fn finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        self.finish_mixed(section, &[])
    }

    pub(in crate::node_runtime) fn finish_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        Request::Installation(Box::new(self.into_submission()))
            .finish(Primary::Embedded(section), replicas)
    }

    pub(in crate::node_runtime) fn finish_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        Request::Installation(Box::new(self.into_submission()))
            .finish(Primary::Remote(primary, session), replicas)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        Request::Installation(Box::new(self.into_submission())).finish_inner(
            Primary::Embedded(section),
            &[],
            hook,
        )
    }
}

impl<'route> DirectRequestFinishFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &DirectRequestFinishError {
        &self.error
    }

    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, Self> {
        self.retry_mixed(section, &[])
    }

    pub(in crate::node_runtime) fn retry_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, Self> {
        self.request.finish(Primary::Embedded(section), replicas)
    }

    pub(in crate::node_runtime) fn retry_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, Self> {
        self.request
            .finish(Primary::Remote(primary, session), replicas)
    }

    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, Self> {
        let Self { request, error } = self;
        match request {
            Request::Installation(owner) => match owner.into_reinspection() {
                Ok(payload) => Ok(payload),
                Err(failure) => Err(Self {
                    request: Request::Installation(Box::new(failure.into_submission())),
                    error,
                }),
            },
            request => Err(Self { request, error }),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_attempts(&self) -> usize {
        match &self.request {
            Request::Installation(owner) => owner.test_attempts(),
            Request::Publication(owner) => owner.test_attempts(),
            Request::Terminal(owner) => owner.test_attempts(),
            Request::RemoteTerminal(owner) => owner.test_attempts(),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_phase(&self) -> &'static str {
        match &self.request {
            Request::Installation(_) => "installation",
            Request::Publication(_) => "publication",
            Request::Terminal(_) => "terminal",
            Request::RemoteTerminal(_) => "terminal",
        }
    }
}

impl<'route> Request<'route> {
    fn failed(self, error: DirectRequestFinishError) -> DirectRequestFinishFailure<'route> {
        DirectRequestFinishFailure {
            request: self,
            error: Box::new(error),
        }
    }

    fn finish(
        self,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        self.finish_inner(
            primary,
            replicas,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    fn finish_inner(
        mut self,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>> {
        if let Err(error) = self.require_connections(primary, replicas) {
            return Err(self.failed(error));
        }
        loop {
            self = match self {
                Self::Installation(mut owner) => {
                    let result = match primary {
                        Primary::Embedded(section) => owner.install_embedded(section),
                        Primary::Remote(client, session) => owner.install_remote(client, session),
                    };
                    if let Err(error) = result {
                        return Err(Self::Installation(owner)
                            .failed(DirectRequestFinishError::Handoff(error)));
                    }
                    match owner.into_publication() {
                        Ok(owner) => Self::Publication(Box::new(owner)),
                        Err(failure) => {
                            let EncryptedDirectSubmissionFailure { owner, error } = failure;
                            return Err(Self::Installation(owner)
                                .failed(DirectRequestFinishError::Handoff(error)));
                        }
                    }
                }
                Self::Publication(mut owner) => {
                    let target = if owner.publication() == PublicationObservation::MarkerConfirmed {
                        owner.owner.next_application().and_then(|node| {
                            if let Primary::Remote(client, _) = primary {
                                if client.node_id() == node {
                                    return Some(client);
                                }
                            }
                            replicas
                                .iter()
                                .copied()
                                .find(|client| client.node_id() == node)
                        })
                    } else {
                        None
                    };
                    let progress = match primary {
                        Primary::Embedded(section) => match target {
                            Some(target) => owner.advance_mixed(section, target),
                            None => {
                                #[cfg(not(test))]
                                {
                                    owner.advance_embedded(section)
                                }
                                #[cfg(test)]
                                {
                                    owner.test_advance_embedded(section, &mut hook)
                                }
                            }
                        },
                        Primary::Remote(client, session) => {
                            owner.advance_remote(client, session, target)
                        }
                    };
                    match progress {
                        Err(error) => {
                            return Err(Self::Publication(owner)
                                .failed(DirectRequestFinishError::Publication(error)))
                        }
                        Ok(progress) if !progress.is_ready() => Self::Publication(owner),
                        Ok(_) => match match primary {
                            Primary::Embedded(_) => owner
                                .into_terminal()
                                .map(|owner| Self::Terminal(Box::new(owner))),
                            Primary::Remote(_, _) => owner
                                .into_remote_terminal()
                                .map(|owner| Self::RemoteTerminal(Box::new(owner))),
                        } {
                            Ok(owner) => owner,
                            Err(failure) => {
                                let (failure, budget) = *failure.failure;
                                let (publication, error) = failure.into_parts();
                                return Err(Self::Publication(Box::new(BudgetedDirectOwner::new(
                                    publication,
                                    budget,
                                )))
                                .failed(DirectRequestFinishError::Publication(error)));
                            }
                        },
                    }
                }
                Self::Terminal(mut owner) => {
                    let Primary::Embedded(section) = primary else {
                        unreachable!("entry validation rejects changed transport")
                    };
                    #[cfg(not(test))]
                    let progress = owner.advance_embedded(section);
                    #[cfg(test)]
                    let progress = owner.test_advance_embedded_with_hook(section, |point| {
                        hook("retirement", point)
                    });
                    match progress {
                        Err(error) => {
                            return Err(Self::Terminal(owner)
                                .failed(DirectRequestFinishError::Terminal(error)))
                        }
                        Ok(progress) if !progress.is_complete() => Self::Terminal(owner),
                        Ok(_) => {
                            return owner.into_outcome_embedded(section).map_err(|failure| {
                                let (owner, error) = failure.into_parts();
                                Self::Terminal(owner)
                                    .failed(DirectRequestFinishError::Handoff(error))
                            })
                        }
                    }
                }
                Self::RemoteTerminal(mut owner) => {
                    let Primary::Remote(client, session) = primary else {
                        unreachable!("entry validation rejects changed transport")
                    };
                    match owner.advance_remote(client, session) {
                        Err(error) => {
                            return Err(Self::RemoteTerminal(owner)
                                .failed(DirectRequestFinishError::Terminal(error)))
                        }
                        Ok(progress) if !progress.is_complete() => Self::RemoteTerminal(owner),
                        Ok(_) => {
                            return owner
                                .into_outcome_remote(client, session)
                                .map_err(|failure| {
                                    let (owner, error) = failure.into_parts();
                                    Self::RemoteTerminal(owner)
                                        .failed(DirectRequestFinishError::Handoff(error))
                                })
                        }
                    }
                }
            };
        }
    }

    fn require_connections(
        &self,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<(), DirectRequestFinishError> {
        match self {
            Self::Installation(owner) => {
                owner
                    .work
                    .require_deadline()
                    .map_err(|error| DirectRequestFinishError::Handoff(error.into()))?;
                match primary {
                    Primary::Embedded(section) => {
                        owner.submission.require_driver_embedded(section, replicas)
                    }
                    Primary::Remote(client, session) => owner
                        .submission
                        .require_driver_remote(client, session, replicas),
                }
                .map_err(DirectRequestFinishError::Handoff)
            }
            Self::Publication(owner) => {
                let result = (|| {
                    owner.budget.require_deadline()?;
                    match primary {
                        Primary::Embedded(section) => {
                            owner.owner.require_embedded_progress(section)?
                        }
                        Primary::Remote(client, session) => {
                            owner.owner.require_remote_progress(client, session)?
                        }
                    }
                    owner.owner.require_driver_replicas(replicas)?;
                    Ok::<_, FanoutError>(())
                })();
                result.map_err(DirectRequestFinishError::Publication)
            }
            Self::Terminal(owner) => {
                let Primary::Embedded(section) = primary else {
                    return Err(changed_primary());
                };
                let result = owner
                    .budget
                    .require_deadline()
                    .and_then(|()| owner.owner.require_embedded_progress(section))
                    .and_then(|()| owner.owner.require_driver_replicas(replicas));
                result.map_err(|error| DirectRequestFinishError::Terminal(error.into()))
            }
            Self::RemoteTerminal(owner) => {
                let Primary::Remote(client, session) = primary else {
                    return Err(changed_primary());
                };
                let result = owner
                    .budget
                    .require_deadline()
                    .and_then(|()| owner.owner.require_remote_progress(client, session))
                    .and_then(|()| owner.owner.require_driver_replicas(replicas));
                result.map_err(|error| DirectRequestFinishError::Terminal(error.into()))
            }
        }
    }
}

fn changed_primary() -> DirectRequestFinishError {
    DirectRequestFinishError::Handoff(Error::Window(
        "direct request driver cannot replace its primary transport".into(),
    ))
}
