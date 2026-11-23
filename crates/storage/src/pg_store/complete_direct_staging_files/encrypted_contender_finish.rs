// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Finish only the captured contender. Successful steps advance monotonically
//! through its finite cohort; the first failed step returns owning custody, not
//! an internal retry. No pending-slot scan, new budget or authority is created.
use super::*;

enum Drain<'route> {
    Publication(Box<DirectContenderPublication<'route>>),
    Terminal(Box<DirectContenderTerminal<'route>>),
}

/// Borrow connectivity/admission only; command custody stays in `Drain`.
#[derive(Clone, Copy)]
enum Primary<'call, 'admission> {
    Embedded(&'call EmbeddedPublicationSection<'admission>),
    Remote(
        &'call UnixStorageNodeClient,
        &'call UnixStorageNodeMetadataCommandSession,
    ),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum DirectContenderDrainError {
    Publication(FanoutError),
    Release(DirectContenderReleaseError),
    Handoff(Error),
}

impl std::fmt::Display for DirectContenderDrainError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Publication(error) => write!(f, "contender publication: {error}"),
            Self::Release(error) => error.fmt(f),
            Self::Handoff(error) => write!(f, "contender terminal handoff: {error}"),
        }
    }
}

impl std::error::Error for DirectContenderDrainError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Publication(error) => error,
            Self::Release(error) => error,
            Self::Handoff(error) => error,
        })
    }
}

/// Failure retains the waiting payload, exact contender, confirmations and
/// original work accounting together. It exposes no detachable retry inputs.
#[must_use]
pub(in crate::node_runtime) struct DirectContenderDrainFailure<'route> {
    drain: Drain<'route>,
    error: DirectContenderDrainError,
}

impl<'route> DirectContenderPublication<'route> {
    pub(in crate::node_runtime) fn finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        Drain::Publication(Box::new(self)).finish_embedded(section, &[])
    }

    /// Connections describe transport only; the retained cohort selects the
    /// witness, primary and remaining replicas. Validate the full set first.
    pub(in crate::node_runtime) fn finish_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        Drain::Publication(Box::new(self)).finish_embedded(section, replicas)
    }

    pub(in crate::node_runtime) fn finish_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        Drain::Publication(Box::new(self)).finish_remote(primary, session, replicas)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_embedded_with_hook(
        self,
        section: &EmbeddedPublicationSection<'_>,
        lose_release_reply: bool,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        Drain::Publication(Box::new(self)).finish_inner(
            Primary::Embedded(section),
            &[],
            lose_release_reply,
            hook,
        )
    }
}

impl<'route> DirectContenderDrainFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &DirectContenderDrainError {
        &self.error
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        match &self.drain {
            Drain::Publication(owner) => owner.id(),
            Drain::Terminal(owner) => owner.terminal.id(),
        }
    }

    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, Self> {
        self.drain.finish_embedded(section, &[])
    }

    pub(in crate::node_runtime) fn retry_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, Self> {
        self.drain.finish_embedded(section, replicas)
    }

    pub(in crate::node_runtime) fn retry_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, Self> {
        self.drain.finish_remote(primary, session, replicas)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_attempts(&self) -> usize {
        self.drain.payload().work.test_attempts()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_terminal_bounds(&self) -> (Instant, u64) {
        self.drain.payload().test_terminal_bounds()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_confirmations(
        &self,
        node: NodeId,
    ) -> (
        PublicationObservation,
        ApplicationObservation,
        Option<TerminalReservationObservation>,
        Option<TerminalSlotRetirementObservation>,
    ) {
        match &self.drain {
            Drain::Publication(owner) => (owner.publication(), owner.application(node), None, None),
            Drain::Terminal(owner) => (
                PublicationObservation::MarkerConfirmed,
                owner.terminal.application_observation(node),
                Some(owner.reservation()),
                Some(owner.retirement()),
            ),
        }
    }
}

impl<'route> Drain<'route> {
    fn payload(&self) -> &AcknowledgedEncryptedDirectPayload<'route> {
        match self {
            Self::Publication(owner) => &owner.payload,
            Self::Terminal(owner) => &owner.payload,
        }
    }

    fn failed(self, error: DirectContenderDrainError) -> DirectContenderDrainFailure<'route> {
        DirectContenderDrainFailure { drain: self, error }
    }

    fn finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        self.finish_inner(
            Primary::Embedded(section),
            replicas,
            #[cfg(test)]
            false,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    fn finish_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        self.finish_inner(
            Primary::Remote(primary, session),
            replicas,
            #[cfg(test)]
            false,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    fn finish_inner(
        mut self,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
        #[cfg(test)] lose_release_reply: bool,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, DirectContenderDrainFailure<'route>>
    {
        let admitted = (|| {
            let payload = self.payload();
            match primary {
                Primary::Embedded(section) => payload.require_contender_section(section)?,
                Primary::Remote(client, session) => {
                    payload
                        .borrow_contender_primary(client, session)
                        .map(drop)?;
                }
            }
            payload
                .custody
                .writer()
                .window
                .terminal
                .owner
                .route
                .require_complete_replica_clients(replicas)?;
            Ok::<_, Error>(())
        })();
        if let Err(error) = admitted {
            return Err(self.failed(DirectContenderDrainError::Handoff(error)));
        }
        loop {
            self = match self {
                Self::Publication(mut owner) => {
                    #[cfg(test)]
                    let stage = if owner.publication() == PublicationObservation::MarkerConfirmed {
                        "application"
                    } else {
                        "marker"
                    };
                    let target = if owner.publication() == PublicationObservation::MarkerConfirmed {
                        owner.next_application().and_then(|node| {
                            if let Primary::Remote(client, _) = primary {
                                if node == client.node_id() {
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
                        Primary::Embedded(section) => owner.advance_embedded_inner(
                            section,
                            target,
                            #[cfg(test)]
                            |point| hook(stage, point),
                        ),
                        Primary::Remote(client, session) => {
                            owner.advance_remote(client, session, target)
                        }
                    };
                    match progress {
                        Err(error) => {
                            return Err(Self::Publication(owner)
                                .failed(DirectContenderDrainError::Publication(error)))
                        }
                        Ok(
                            ContenderProgress::MarkerConfirmed
                            | ContenderProgress::ReplicaApplied(_),
                        ) => Self::Publication(owner),
                        Ok(ContenderProgress::ReadyForTerminal) => {
                            let terminal = match primary {
                                Primary::Embedded(section) => owner.into_terminal(section),
                                Primary::Remote(client, session) => {
                                    owner.into_remote_terminal(client, session)
                                }
                            };
                            match terminal {
                                Ok(terminal) => Self::Terminal(Box::new(terminal)),
                                Err(failure) => {
                                    let (owner, error) = failure.into_parts();
                                    return Err(Self::Publication(owner)
                                        .failed(DirectContenderDrainError::Handoff(error)));
                                }
                            }
                        }
                    }
                }
                Self::Terminal(mut owner) => {
                    let release = match primary {
                        Primary::Embedded(section) => owner.release_reservation_inner(
                            section,
                            #[cfg(test)]
                            lose_release_reply.then_some(ContenderReleaseFault::LoseReply),
                        ),
                        Primary::Remote(client, session) => {
                            owner.release_reservation_remote(client, session)
                        }
                    };
                    if let Err(error) = release {
                        return Err(
                            Self::Terminal(owner).failed(DirectContenderDrainError::Release(error))
                        );
                    }
                    let retirement = match primary {
                        Primary::Embedded(section) => owner.retire_embedded_inner(
                            section,
                            #[cfg(test)]
                            |point| hook("retirement", point),
                        ),
                        Primary::Remote(client, session) => owner.retire_remote(client, session),
                    };
                    if let Err(error) = retirement {
                        return Err(
                            Self::Terminal(owner).failed(DirectContenderDrainError::Handoff(error))
                        );
                    }
                    // Test interleavings outside the PG mutex, while the exact
                    // contender still owns the return-to-reinspection handoff.
                    #[cfg(test)]
                    if let Err(error) = hook("retirement", "after-confirmation") {
                        return Err(Self::Terminal(owner)
                            .failed(DirectContenderDrainError::Handoff(error.into())));
                    }
                    return owner.into_payload().map_err(|failure| {
                        let (owner, error) = failure.into_parts();
                        Self::Terminal(owner).failed(DirectContenderDrainError::Handoff(error))
                    });
                }
            };
        }
    }
}
