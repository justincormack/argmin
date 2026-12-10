// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The confirmed abort retains its original primary section through all-member
//! apply, creation-reservation release, and exact pending-slot retirement.
use super::*;
use crate::cluster::CompleteFanoutRoute;

#[cfg(test)]
#[path = "owned_remote_part_abort.rs"]
mod part_abort;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use part_abort::{
    ConfirmedRemotePartAbort, RemotePartAbortRequestFailure,
};

type Unbound<'route> = (CompletePublicationSender, CompleteFanoutRoute<'route>);
type FinishResult<'route> =
    Result<CompletedRemoteStreamAbort<'route>, RemoteStreamAbortFinishFailure<'route>>;

enum Phase<'route> {
    Bind(Box<Unbound<'route>>),
    Fanout(Box<CompleteFanoutSender<'route>>),
    Terminal(Box<CompleteTerminalHandoff<'route>>),
}

struct AbortSection<'route> {
    primary: &'route UnixStorageNodeClient,
    session: UnixStorageNodeMetadataCommandSession,
    replicas: Vec<&'route UnixStorageNodeClient>,
    deadline: Instant,
    #[cfg(test)]
    cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
    id: MetadataCommandId,
}

#[derive(Debug)]
pub(in crate::node_runtime) enum RemoteStreamAbortFinishError {
    Bind(StoreError),
    Publication(FanoutError),
    Application(FanoutError),
    Handoff(FanoutError),
    Release(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
}

impl std::fmt::Display for RemoteStreamAbortFinishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bind(e) => write!(f, "parked stream abort publication binding: {e}"),
            Self::Publication(e) => write!(f, "parked stream abort publication marker: {e}"),
            Self::Application(e) => write!(f, "parked stream abort replica application: {e}"),
            Self::Handoff(e) => write!(f, "parked stream abort terminal handoff: {e}"),
            Self::Release(e) => write!(f, "parked stream abort creation reservation release: {e}"),
            Self::Retirement(e) => write!(f, "parked stream abort pending-slot retirement: {e}"),
        }
    }
}

#[must_use = "retry retains the exact abort, section and observations"]
pub(in crate::node_runtime) struct RemoteStreamAbortFinishFailure<'route> {
    phase: Phase<'route>,
    section: Box<AbortSection<'route>>,
    error: Box<RemoteStreamAbortFinishError>,
}

#[must_use = "abort is retired; only explicit primary-section release remains"]
pub(in crate::node_runtime) struct CompletedRemoteStreamAbort<'route>(AbortSection<'route>);

impl<'route> InstalledRemotePutAbort<'route> {
    pub(in crate::node_runtime) fn finish(self) -> FinishResult<'route> {
        let Self {
            abort: ReopenedRemotePutAbort(abort),
            pending,
            replicas,
        } = self;
        finish_confirmed_abort(abort, pending, replicas)
    }
}

fn finish_confirmed_abort<'route>(
    OwnedRemoteAppendSuccessor { window, primary }: OwnedRemoteAppendSuccessor<'route>,
    pending: CompletePendingEvidence,
    mut replicas: Vec<&'route UnixStorageNodeClient>,
) -> FinishResult<'route> {
    let id = pending.id().expect("validated exact pending abort");
    replicas.sort_unstable_by_key(|client| client.node_id());
    let deadline = window
        .read
        .deadline()
        .min(window.terminal.owner.work_deadline());
    let cutoff = window.read.publication_cutoff();
    let route = window.terminal.owner.route;
    let sender = pending.into_publication_sender_with_cutoff(route.primary(), deadline, cutoff);
    let (deadline, _cutoff) = sender.operation_bounds();
    Phase::Bind(Box::new((sender, route))).finish(AbortSection {
        primary: primary.client,
        session: primary.session,
        replicas,
        deadline,
        #[cfg(test)]
        cutoff: _cutoff,
        id,
    })
}

#[cfg(test)]
impl RemoteStreamAbortFinishFailure<'_> {
    fn retry_cause(&self) -> Option<&StoreError> {
        match self.error() {
            RemoteStreamAbortFinishError::Publication(error)
            | RemoteStreamAbortFinishError::Application(error) => error.remote_send_error(),
            RemoteStreamAbortFinishError::Retirement(
                CompleteRetirementSendError::NotSent(error)
                | CompleteRetirementSendError::Unconfirmed(error),
            ) => Some(error),
            _ => None,
        }
    }

    fn require_retry_authority(&self) -> Result<(), StoreError> {
        match &self.phase {
            Phase::Bind(binding) => binding.1.require_valid()?,
            Phase::Fanout(fanout) => fanout.route.require_valid()?,
            Phase::Terminal(terminal) => terminal.require_valid()?,
        }
        self.section.borrow().map(drop)
    }
}

impl<'route> RemoteStreamAbortFinishFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamAbortFinishError {
        &self.error
    }

    pub(in crate::node_runtime) fn retry(self) -> FinishResult<'route> {
        self.phase.finish(*self.section)
    }
}

impl CompletedRemoteStreamAbort<'_> {
    /// A section-release error does not undo the confirmed abort. This is not
    /// a publication retry handle and cannot reopen a section.
    pub(in crate::node_runtime) fn release_section(self) -> Result<(), StoreError> {
        self.0.borrow()?.release_until()
    }
}

impl AbortSection<'_> {
    fn borrow(&self) -> Result<crate::node_client::CompletePrimarySessionBorrow<'_>, StoreError> {
        self.session.borrow_complete_primary(
            self.primary,
            self.id.pg_id(),
            self.id.cluster_epoch(),
            self.deadline,
        )
    }
}

impl<'route> Phase<'route> {
    fn fail(
        self,
        section: AbortSection<'route>,
        error: RemoteStreamAbortFinishError,
    ) -> FinishResult<'route> {
        Err(RemoteStreamAbortFinishFailure {
            phase: self,
            section: Box::new(section),
            error: Box::new(error),
        })
    }

    fn finish(self, section: AbortSection<'route>) -> FinishResult<'route> {
        use RemoteStreamAbortFinishError as Failed;
        let phase = match self {
            Self::Bind(unbound) => {
                let (sender, route) = *unbound;
                match sender.try_bind_fanout(route) {
                    Ok(fanout) => Self::Fanout(Box::new(fanout)),
                    Err(failure) => {
                        let (sender, route, error) = *failure;
                        return Self::Bind(Box::new((sender, route)))
                            .fail(section, Failed::Bind(error));
                    }
                }
            }
            phase => phase,
        };
        let mut terminal = match phase {
            Self::Fanout(mut fanout) => {
                let published =
                    fanout.publication_observation() == PublicationObservation::MarkerConfirmed;
                // The exact section is never replaced. If it is gone, even
                // trailing replica operations must stop.
                if let Err(error) = section.borrow().map(drop) {
                    let error = if published {
                        Failed::Application(error.into())
                    } else {
                        Failed::Publication(error.into())
                    };
                    return Self::Fanout(fanout).fail(section, error);
                }
                if !published {
                    if let Err(error) =
                        fanout.publish(section.primary, &section.session, section.deadline)
                    {
                        return Self::Fanout(fanout).fail(section, Failed::Publication(error));
                    }
                }
                let apply = apply_cohort(&mut fanout, &section);
                if let Err(error) = apply {
                    return Self::Fanout(fanout).fail(section, Failed::Application(error));
                }
                match fanout.into_terminal() {
                    Ok(terminal) => Box::new(terminal),
                    Err(failure) => {
                        let (fanout, error) = failure.into_parts();
                        return Self::Fanout(fanout).fail(section, Failed::Handoff(error));
                    }
                }
            }
            Self::Terminal(terminal) => terminal,
            Self::Bind(..) => unreachable!("binding returned or selected fanout"),
        };
        if !matches!(
            terminal.reservation_observation(),
            TerminalReservationObservation::Released | TerminalReservationObservation::NotRequired
        ) {
            let release = section
                .borrow()
                .map(drop)
                .map_err(crate::BucketSnapshotLoadError::from)
                .and_then(|()| terminal.release_reservation());
            if let Err(error) = release {
                return Self::Terminal(terminal).fail(section, Failed::Release(error));
            }
        }
        if terminal.slot_retirement_observation() != TerminalSlotRetirementObservation::Retired {
            let retire = section
                .borrow()
                .map_err(CompleteRetirementSendError::NotSent)
                .and_then(|mut held| terminal.retire_remote_held(&mut held, section.deadline));
            if let Err(error) = retire {
                return Self::Terminal(terminal).fail(section, Failed::Retirement(error));
            }
        }
        Ok(CompletedRemoteStreamAbort(section))
    }
}

fn apply_cohort(
    fanout: &mut CompleteFanoutSender<'_>,
    section: &AbortSection<'_>,
) -> Result<(), FanoutError> {
    // Replica clients are captured in canonical order. Witness, primary,
    // then the remaining replicas, with no reconsideration on retry.
    let apply_replica = |fanout: &mut CompleteFanoutSender<'_>, target: &UnixStorageNodeClient| {
        if fanout.application_observation(target.node_id()) != ApplicationObservation::Applied {
            fanout.apply_replica(target, section.deadline)?;
        }
        Ok::<_, FanoutError>(())
    };
    if let Some(witness) = section.replicas.first() {
        apply_replica(fanout, witness)?;
    }
    if fanout.application_observation(section.primary.node_id()) != ApplicationObservation::Applied
    {
        fanout.apply_primary(section.primary, &section.session, section.deadline)?;
    }
    for target in section.replicas.iter().skip(1) {
        apply_replica(fanout, target)?;
    }
    Ok(())
}
