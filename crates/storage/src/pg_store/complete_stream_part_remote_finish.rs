// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One finite pass over the original command and cohort. A failed step owns
//! its exact phase and logical value; no reconnect, retry loop or new cutoff.
use super::*;

enum Phase<'request, 'route> {
    Installation(Box<RequestStreamPartTerminal<'request, 'route>>),
    Publication(Box<StreamPartTerminalPublication<'request, 'route>>),
    Terminal(Box<RemoteStreamPartTerminal<'request, 'route>>),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum RemoteStreamPartFinishError {
    Installation(Error),
    Publication(FanoutError),
    Release(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
    Result(StoreError),
}

impl std::fmt::Display for RemoteStreamPartFinishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Installation(e) => write!(f, "remote UploadPart installation: {e}"),
            Self::Publication(e) => write!(f, "remote UploadPart publication: {e}"),
            Self::Release(e) => write!(f, "remote UploadPart release: {e}"),
            Self::Retirement(e) => write!(f, "remote UploadPart retirement: {e}"),
            Self::Result(e) => write!(f, "remote UploadPart result: {e}"),
        }
    }
}
impl std::error::Error for RemoteStreamPartFinishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Installation(e) => e,
            Self::Publication(e) => e,
            Self::Release(e) => e,
            Self::Retirement(e) => e,
            Self::Result(e) => e,
        })
    }
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartFinishFailure<'request, 'route, T> {
    phase: Phase<'request, 'route>,
    value: T,
    error: Box<RemoteStreamPartFinishError>,
}

impl<'request, 'route> RequestStreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime) fn finish_remote<T>(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
        value: T,
    ) -> Result<
        crate::FinalizeStreamPartOutcome<T>,
        RemoteStreamPartFinishFailure<'request, 'route, T>,
    > {
        Phase::Installation(Box::new(self)).finish(primary, session, replicas, value)
    }
}

#[cfg(test)]
impl<'request, 'route> RemoteStreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime::pg_store) fn test_finish_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<
        crate::FinalizeStreamPartOutcome<()>,
        RemoteStreamPartFinishFailure<'request, 'route, ()>,
    > {
        Phase::Terminal(Box::new(self)).finish(primary, session, replicas, ())
    }
}

impl<'request, 'route, T> RemoteStreamPartFinishFailure<'request, 'route, T> {
    /// Only definitive non-acceptance permits discarding this decision. A lost
    /// reply or later phase retains the exact command, value and finalizer.
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<StreamPartReinspection<'request, 'route>, Self> {
        match self.phase {
            Phase::Installation(owner) => match owner.into_reinspection() {
                Ok(owner) => Ok(owner),
                Err(owner) => Err(Self {
                    phase: Phase::Installation(owner),
                    value: self.value,
                    error: self.error,
                }),
            },
            phase => Err(Self {
                phase,
                value: self.value,
                error: self.error,
            }),
        }
    }
    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamPartFinishError {
        &self.error
    }
    pub(in crate::node_runtime) fn retry_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<crate::FinalizeStreamPartOutcome<T>, Self> {
        self.phase.finish(primary, session, replicas, self.value)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_phase(&self) -> &'static str {
        match self.phase {
            Phase::Installation(_) => "installation",
            Phase::Publication(_) => "publication",
            Phase::Terminal(_) => "terminal",
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_terminal_preflight_cause(
        &self,
    ) -> Option<&StoreError> {
        match self.error.as_ref() {
            RemoteStreamPartFinishError::Release(crate::BucketSnapshotLoadError::Store(error))
            | RemoteStreamPartFinishError::Retirement(CompleteRetirementSendError::NotSent(
                error,
            ))
            | RemoteStreamPartFinishError::Result(error) => Some(error),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_error_stage(&self) -> &'static str {
        match self.error.as_ref() {
            RemoteStreamPartFinishError::Installation(_) => "installation",
            RemoteStreamPartFinishError::Publication(_) => "publication",
            RemoteStreamPartFinishError::Release(_) => "release",
            RemoteStreamPartFinishError::Retirement(CompleteRetirementSendError::NotSent(_)) => {
                "retirement-not-sent"
            }
            RemoteStreamPartFinishError::Retirement(_) => "retirement",
            RemoteStreamPartFinishError::Result(_) => "result",
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_cutoff(&self) -> (Instant, u64) {
        match &self.phase {
            Phase::Installation(owner) => {
                let read = &owner.terminal.custody.custody.read;
                (
                    read.deadline(),
                    read.publication_cutoff().portable_wall_valid_until_ms,
                )
            }
            Phase::Publication(owner) => owner.test_cutoff(),
            Phase::Terminal(owner) => owner.test_cutoff(),
        }
    }
}

impl<'request, 'route> Phase<'request, 'route> {
    fn fail<T>(
        self,
        value: T,
        error: RemoteStreamPartFinishError,
    ) -> RemoteStreamPartFinishFailure<'request, 'route, T> {
        RemoteStreamPartFinishFailure {
            phase: self,
            value,
            error: Box::new(error),
        }
    }

    fn require_connections(
        &self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<(), RemoteStreamPartFinishError> {
        let snapshot = match self {
            Self::Installation(owner) => &owner.terminal.custody,
            Self::Publication(owner) => &owner.custody,
            Self::Terminal(owner) => {
                let result = (|| {
                    let _held = owner.borrow_primary(primary, session)?;
                    owner
                        .terminal
                        .owner
                        .route
                        .require_complete_replica_clients(replicas)
                })();
                return result.map_err(|error| {
                    if owner.reservation() != TerminalReservationObservation::Released {
                        RemoteStreamPartFinishError::Release(error.into())
                    } else if owner.retirement() != TerminalSlotRetirementObservation::Retired {
                        RemoteStreamPartFinishError::Retirement(
                            CompleteRetirementSendError::NotSent(error),
                        )
                    } else {
                        RemoteStreamPartFinishError::Result(error)
                    }
                });
            }
        };
        let result = (|| {
            match self {
                Self::Installation(owner) => owner.binding.require_valid()?,
                Self::Publication(owner) => owner.binding.require_valid()?,
                Self::Terminal(_) => unreachable!(),
            }
            let custody = &snapshot.custody;
            custody.require_valid()?;
            custody.terminal.owner.require_primary(primary, session)?;
            let id = custody.terminal.id();
            let held = session.borrow_complete_primary(
                primary,
                id.pg_id(),
                id.cluster_epoch(),
                custody.read.deadline(),
            )?;
            custody.read.require_remote_session(&held)?;
            match self {
                Self::Installation(owner) => owner.binding.require_valid()?,
                Self::Publication(owner) => owner.binding.require_valid()?,
                Self::Terminal(_) => unreachable!(),
            }
            custody
                .terminal
                .owner
                .route
                .require_complete_replica_clients(replicas)?;
            Ok::<_, Error>(())
        })();
        result.map_err(|error| match self {
            Self::Installation(_) => RemoteStreamPartFinishError::Installation(error),
            _ => RemoteStreamPartFinishError::Publication(error.into()),
        })
    }

    fn finish<T>(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
        value: T,
    ) -> Result<
        crate::FinalizeStreamPartOutcome<T>,
        RemoteStreamPartFinishFailure<'request, 'route, T>,
    > {
        if let Err(error) = self.require_connections(primary, session, replicas) {
            return Err(self.fail(value, error));
        }
        let phase = match self {
            Self::Installation(mut owner) => {
                if let Err(error) = owner.install_remote(primary, session) {
                    return Err(Self::Installation(owner)
                        .fail(value, RemoteStreamPartFinishError::Installation(error)));
                }
                match owner.into_publication() {
                    Ok(owner) => Self::Publication(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Installation(failure.terminal).fail(
                            value,
                            RemoteStreamPartFinishError::Installation(failure.error),
                        ))
                    }
                }
            }
            phase => phase,
        };
        let phase = match phase {
            Self::Publication(mut owner) => {
                let result = (|| {
                    let route = &owner.custody.custody.terminal.owner.route;
                    let primary_node = route.primary();
                    let mut nodes: Vec<_> = route.nodes().collect();
                    nodes.sort_unstable();
                    // Witness, primary, then the other original members. Input
                    // connection order cannot select the application order.
                    if let Some(witness) = nodes.iter().copied().find(|n| *n != primary_node) {
                        nodes.retain(|n| *n != witness && *n != primary_node);
                        nodes.insert(0, primary_node);
                        nodes.insert(0, witness);
                    }
                    if owner.publication() != PublicationObservation::MarkerConfirmed {
                        owner.publish_remote(primary, session)?;
                    }
                    for node in nodes {
                        if owner.application(node) == ApplicationObservation::Applied {
                            continue;
                        }
                        if node == primary_node {
                            owner.apply_remote(primary, session, primary)?;
                        } else if let Some(target) =
                            replicas.iter().find(|peer| peer.node_id() == node)
                        {
                            owner.apply_remote(primary, session, target)?;
                        } else {
                            // Preflight proved this is a real embedded member,
                            // not a missing remote connection's local shadow.
                            owner.apply_embedded_replica(primary, session, node)?;
                        }
                    }
                    Ok::<_, FanoutError>(())
                })();
                if let Err(error) = result {
                    return Err(Self::Publication(owner)
                        .fail(value, RemoteStreamPartFinishError::Publication(error)));
                }
                match owner.into_remote_terminal() {
                    Ok(owner) => Self::Terminal(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Publication(failure.publication).fail(
                            value,
                            RemoteStreamPartFinishError::Publication(failure.error),
                        ))
                    }
                }
            }
            phase => phase,
        };
        let Self::Terminal(mut owner) = phase else {
            unreachable!("linear remote terminal handoff")
        };
        if owner.reservation() != TerminalReservationObservation::Released {
            if let Err(error) = owner.release_reservation(primary, session) {
                return Err(
                    Self::Terminal(owner).fail(value, RemoteStreamPartFinishError::Release(error))
                );
            }
        }
        if owner.retirement() != TerminalSlotRetirementObservation::Retired {
            if let Err(error) = owner.retire(primary, session) {
                return Err(Self::Terminal(owner)
                    .fail(value, RemoteStreamPartFinishError::Retirement(error)));
            }
        }
        match owner.into_outcome_remote(primary, session) {
            Ok(outcome) => Ok(crate::FinalizeStreamPartOutcome {
                value,
                last_modified: outcome.last_modified,
            }),
            Err(failure) => {
                let (owner, error) = failure.into_parts();
                Err(Self::Terminal(Box::new(owner))
                    .fail(value, RemoteStreamPartFinishError::Result(error)))
            }
        }
    }
}
