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

impl RemoteStreamPartFinishError {
    pub(in crate::node_runtime::pg_store) fn permits_exact_retry(&self) -> bool {
        let cause = match self {
            Self::Installation(Error::Store(error))
            | Self::Release(crate::BucketSnapshotLoadError::Store(error))
            | Self::Retirement(
                CompleteRetirementSendError::NotSent(error)
                | CompleteRetirementSendError::Unconfirmed(error),
            ) => Some(error),
            Self::Publication(error) => error.remote_send_error(),
            // No terminal effect remains to retry while projecting a result.
            _ => None,
        };
        cause.is_some_and(StoreError::permits_exact_metadata_command_retry)
    }
}

#[cfg(test)]
#[test]
fn staging_remote_stream_part_terminal_retry_classifies_each_phase() {
    use crate::node_runtime::pg_store::{
        CompleteApplicationSendError, CompletePublicationSendError,
    };
    use crate::storage_rpc::StorageRpcErrorCode as Code;
    use RemoteStreamPartFinishError as FinishError;

    let cause = |failure| StoreError::StorageRpc {
        node_id: 4,
        operation: "test exact UploadPart retry",
        failure,
        detail: crate::StorageNodeFailureDetail::new("test"),
    };
    for (code, retryable) in [
        (Code::MetadataCommandMutationUncertain, true),
        (Code::MetadataCommandIntegrity, false),
    ] {
        let cases = [
            FinishError::Installation(cause(code).into()),
            FinishError::Publication(FanoutError::Publication(
                CompletePublicationSendError::Unconfirmed(cause(code)).into(),
            )),
            FinishError::Publication(FanoutError::Application(
                CompleteApplicationSendError::Unconfirmed(cause(code)).into(),
            )),
            FinishError::Release(crate::BucketSnapshotLoadError::Store(cause(code))),
            FinishError::Retirement(CompleteRetirementSendError::Unconfirmed(cause(code))),
        ];
        for error in cases {
            assert_eq!(error.permits_exact_retry(), retryable, "{error:?}");
        }
    }
    let transient = Code::MetadataCommandMutationUncertain;
    assert!(!FinishError::Result(cause(transient)).permits_exact_retry());
    assert!(!FinishError::Publication(FanoutError::Scope(cause(transient))).permits_exact_retry());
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
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime::pg_store) fn fixture_terminal_progress(
        &self,
    ) -> Option<(
        TerminalReservationObservation,
        TerminalSlotRetirementObservation,
    )> {
        match &self.phase {
            Phase::Terminal(owner) => Some((owner.reservation(), owner.retirement())),
            _ => None,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime::pg_store) fn fixture_publication(
        &self,
    ) -> Option<PublicationObservation> {
        match &self.phase {
            Phase::Publication(owner) => Some(owner.publication()),
            _ => None,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime::pg_store) fn fixture_application(
        &self,
        node: NodeId,
    ) -> ApplicationObservation {
        match &self.phase {
            Phase::Publication(owner) => owner.application(node),
            _ => ApplicationObservation::NoAttemptObserved,
        }
    }

    pub(in crate::node_runtime::pg_store) fn retry_bounds(
        &self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<(Instant, u64), RemoteStreamPartFinishError> {
        self.phase.require_connections(primary, session, replicas)?;
        Ok(self.cutoff())
    }

    /// Only definitive non-acceptance permits discarding this decision. A lost
    /// reply or later phase retains the exact command, value and finalizer.
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<StreamPartReinspection<'request, 'route>, Self> {
        self.into_reinspection_with_error().map(|(owner, _)| owner)
    }

    pub(in crate::node_runtime::pg_store) fn into_error(self) -> Box<RemoteStreamPartFinishError> {
        self.error
    }

    pub(in crate::node_runtime::pg_store) fn into_reinspection_with_error(
        self,
    ) -> Result<
        (
            StreamPartReinspection<'request, 'route>,
            Box<RemoteStreamPartFinishError>,
        ),
        Self,
    > {
        match self.phase {
            Phase::Installation(owner) => match owner.into_reinspection() {
                Ok(owner) => Ok((owner, self.error)),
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
        self.cutoff()
    }

    fn cutoff(&self) -> (Instant, u64) {
        let read = match &self.phase {
            Phase::Installation(owner) => &owner.terminal.custody.custody.read,
            Phase::Publication(owner) => &owner.custody.custody.read,
            Phase::Terminal(owner) => {
                let cutoff = owner.terminal.owner.captured_deadline();
                return (cutoff.local, cutoff.portable.portable_wall_valid_until_ms);
            }
        };
        (
            read.deadline(),
            read.publication_cutoff().portable_wall_valid_until_ms,
        )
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
