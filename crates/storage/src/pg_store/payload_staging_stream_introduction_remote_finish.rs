// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One pass on the original held primary section. Failure owns the exact phase
//! and replica connections; retry cannot reconnect or choose a fresh cutoff.
use super::super::super::remote::{
    RemoteIntroductionRecoveryIdentity, RemoteStreamIntroductionTerminal,
    RemoteStreamIntroductionWindow,
};
use super::contender::{admit_exact_retry, RemoteIntroductionRetryStop};
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompleteRetirementSendError, FanoutError, PublicationObservation,
    TerminalReservationObservation, TerminalSlotRetirementObservation,
};
use std::time::Duration;

enum Phase<'request, 'route> {
    Installation(Box<RemoteRequestStreamIntroduction<'request, 'route>>),
    Publication(Box<RemoteStreamIntroductionPublication<'route>>),
    Terminal(Box<RemoteStreamIntroductionTerminal<'route>>),
}

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum RemoteStreamIntroductionFinishError {
    #[error("remote stream introduction installation: {0}")]
    Installation(Error),
    #[error("remote stream introduction publication: {0}")]
    Publication(FanoutError),
    #[error("remote stream introduction creation release: {0}")]
    Release(crate::BucketSnapshotLoadError),
    #[error("remote stream introduction retirement: {0}")]
    Retirement(CompleteRetirementSendError),
    #[error("remote stream introduction confirmation: {0}")]
    Confirmation(Error),
}

impl RemoteStreamIntroductionFinishError {
    fn retry_cause(&self) -> Option<&StoreError> {
        match self {
            Self::Installation(Error::Store(error))
            | Self::Release(crate::BucketSnapshotLoadError::Store(error))
            | Self::Retirement(
                CompleteRetirementSendError::NotSent(error)
                | CompleteRetirementSendError::Unconfirmed(error),
            ) => Some(error),
            Self::Publication(error) => error.remote_send_error(),
            // Confirmation has no exact mutation to resend. An observed
            // inconsistency must remain a failure, never a new introduction.
            _ => None,
        }
    }
}

#[must_use = "failed introduction retains its phase, connections and request custody"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionFinishFailure<'request, 'route> {
    phase: Phase<'request, 'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
    error: Box<RemoteStreamIntroductionFinishError>,
}

/// The request iteration binds its decision value and exact cohort before
/// installation. No continuation can supply a new decision or client list.
#[must_use]
pub(in crate::node_runtime) struct PreparedRemoteIntroductionIteration<'request, 'route, T> {
    owner: RemoteRequestStreamIntroduction<'request, 'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
    value: T,
}

#[must_use = "retry retains the accepted command and its decision value"]
pub(in crate::node_runtime) struct RemoteIntroductionIterationFinishRetry<'request, 'route, T> {
    failure: RemoteStreamIntroductionFinishFailure<'request, 'route>,
    value: T,
    retries: usize,
    stopped: Option<RemoteIntroductionRetryStop>,
}

#[must_use = "retain exact recovery evidence; this is not a confirmed session"]
pub(in crate::node_runtime) struct StoppedRemoteIntroduction {
    identity: RemoteIntroductionRecoveryIdentity,
    progress: RecoveryProgress,
    error: Box<RemoteStreamIntroductionFinishError>,
    stop: RemoteIntroductionRetryStop,
}

// Observations of the original sender, not predictions about current state.
// In particular a lost reply never marks its effect confirmed.
enum RecoveryProgress {
    Installation(StreamIntroductionInstallation),
    Publication {
        marker: PublicationObservation,
        applications: Vec<(crate::NodeId, ApplicationObservation)>,
    },
    Terminal {
        release: TerminalReservationObservation,
        retirement: TerminalSlotRetirementObservation,
    },
}

impl StoppedRemoteIntroduction {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn retries_exhausted(&self) -> bool {
        matches!(self.stop, RemoteIntroductionRetryStop::Exhausted)
    }

    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        match &self.progress {
            RecoveryProgress::Installation(observation) => *observation,
            RecoveryProgress::Publication { .. } | RecoveryProgress::Terminal { .. } => {
                StreamIntroductionInstallation::Installed
            }
        }
    }

    pub(in crate::node_runtime) fn publication(&self) -> Option<PublicationObservation> {
        match &self.progress {
            RecoveryProgress::Installation(_) => None,
            RecoveryProgress::Publication { marker, .. } => Some(*marker),
            RecoveryProgress::Terminal { .. } => Some(PublicationObservation::MarkerConfirmed),
        }
    }

    /// Partial application evidence exists only before terminal handoff. A
    /// terminal observation implies that the exact cohort was fully applied.
    pub(in crate::node_runtime) fn application(
        &self,
        node: crate::NodeId,
    ) -> Option<ApplicationObservation> {
        let RecoveryProgress::Publication { applications, .. } = &self.progress else {
            return None;
        };
        applications
            .iter()
            .find_map(|(member, observation)| (*member == node).then_some(*observation))
    }

    pub(in crate::node_runtime) fn terminal_progress(
        &self,
    ) -> Option<(
        TerminalReservationObservation,
        TerminalSlotRetirementObservation,
    )> {
        match &self.progress {
            RecoveryProgress::Terminal {
                release,
                retirement,
            } => Some((*release, *retirement)),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        self.identity.matches_command(id, sha256)
    }

    pub(in crate::node_runtime) fn matches_reservation(
        &self,
        record: &crate::BucketWriteReservationRecord,
    ) -> bool {
        self.identity.matches_reservation(record)
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &RemoteStreamIntroductionFinishError {
        &self.error
    }

    pub(in crate::node_runtime::pg_store) fn retry_stop(&self) -> &RemoteIntroductionRetryStop {
        &self.stop
    }
}

type IterationFinishResult<'request, 'route, T> = Result<
    (RemoteStreamIntroductionWindow<'route>, T),
    Box<RemoteIntroductionIterationFinishRetry<'request, 'route, T>>,
>;

impl<'request, 'route, T> PreparedRemoteIntroductionIteration<'request, 'route, T> {
    pub(super) fn new(
        (owner, value): (RemoteRequestStreamIntroduction<'request, 'route>, T),
        replicas: Vec<&'route UnixStorageNodeClient>,
    ) -> Self {
        Self {
            owner,
            replicas,
            value,
        }
    }

    pub(in crate::node_runtime) fn finish(self) -> IterationFinishResult<'request, 'route, T> {
        let Self {
            owner,
            replicas,
            value,
        } = self;
        RemoteIntroductionIterationFinishRetry::bind_result(
            Phase::Installation(Box::new(owner)).finish(
                replicas,
                #[cfg(test)]
                |_, _| Ok(()),
            ),
            value,
            0,
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn id(&self) -> MetadataCommandId {
        self.owner.id()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        self.owner.test_bounds()
    }
}

impl<'request, 'route, T> RemoteIntroductionIterationFinishRetry<'request, 'route, T> {
    pub(super) fn into_unaccepted(
        self: Box<Self>,
    ) -> Result<
        (
            Box<RemoteStreamIntroductionFinishError>,
            RemoteIntroductionRetryStop,
        ),
        Box<Self>,
    > {
        if self.stopped.is_none()
            || !matches!(&self.failure.phase, Phase::Installation(owner)
                if owner.binding.custody.can_detach_unaccepted())
        {
            return Err(self);
        }
        Ok((
            self.failure.error,
            self.stopped.expect("validated retry stop"),
        ))
    }

    /// The original section closes on scope exit. A policy-stopped command
    /// that may have accepted custody can detach only as recovery evidence.
    /// An unattempted or definitively rejected command still belongs to scope
    /// cleanup. This cannot be turned back into a session or effect owner.
    pub(in crate::node_runtime::pg_store) fn into_recovery(
        self: Box<Self>,
    ) -> Result<StoppedRemoteIntroduction, Box<Self>> {
        if self.stopped.is_none()
            || matches!(&self.failure.phase, Phase::Installation(owner)
                if owner.binding.custody.may_release())
        {
            return Err(self);
        }
        let RemoteStreamIntroductionFinishFailure { phase, error, .. } = self.failure;
        let (identity, progress) = match phase {
            Phase::Installation(owner) => (
                owner.submission.into_recovery_identity(),
                RecoveryProgress::Installation(owner.binding.custody.installation()),
            ),
            Phase::Publication(owner) => {
                let progress = RecoveryProgress::Publication {
                    marker: owner.publication(),
                    applications: owner.recovery_applications(),
                };
                (owner.into_recovery_identity(), progress)
            }
            Phase::Terminal(owner) => {
                let progress = RecoveryProgress::Terminal {
                    release: owner.release(),
                    retirement: owner.retirement(),
                };
                (owner.into_recovery_identity(), progress)
            }
        };
        Ok(StoppedRemoteIntroduction {
            identity,
            progress,
            error,
            stop: self.stopped.expect("validated retry stop"),
        })
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.failure.id()
    }

    fn bind_result(
        result: Result<
            RemoteStreamIntroductionWindow<'route>,
            RemoteStreamIntroductionFinishFailure<'request, 'route>,
        >,
        value: T,
        retries: usize,
    ) -> IterationFinishResult<'request, 'route, T> {
        match result {
            Ok(window) => Ok((window, value)),
            Err(failure) => Err(Box::new(Self {
                failure,
                value,
                retries,
                stopped: None,
            })),
        }
    }

    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamIntroductionFinishError {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(self) -> IterationFinishResult<'request, 'route, T> {
        self.retry_with_wait(std::thread::sleep)
    }

    pub(in crate::node_runtime) fn retry_stop(&self) -> Option<&RemoteIntroductionRetryStop> {
        self.stopped.as_ref()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_cause(&self) -> Option<&StoreError> {
        self.failure.error().retry_cause()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_with_wait(
        self,
        wait: impl FnOnce(Duration),
    ) -> IterationFinishResult<'request, 'route, T> {
        self.retry_with_wait(wait)
    }

    fn retry_with_wait(
        mut self,
        wait: impl FnOnce(Duration),
    ) -> IterationFinishResult<'request, 'route, T> {
        if self.stopped.is_some() {
            return Err(Box::new(self));
        }
        if let Err(stop) = admit_exact_retry(
            self.failure.error().retry_cause(),
            self.retries,
            || self.failure.phase.retry_bounds(),
            wait,
        ) {
            self.stopped = Some(stop);
            return Err(Box::new(self));
        }
        Self::bind_result(self.failure.retry_remote(), self.value, self.retries + 1)
    }
}

impl<'request, 'route> RemoteRequestStreamIntroduction<'request, 'route> {
    pub(in crate::node_runtime) fn finish_remote(
        self,
        replicas: &[&'route UnixStorageNodeClient],
    ) -> Result<
        RemoteStreamIntroductionWindow<'route>,
        RemoteStreamIntroductionFinishFailure<'request, 'route>,
    > {
        Phase::Installation(Box::new(self)).finish(
            replicas.to_vec(),
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_remote(
        self,
        replicas: &[&'route UnixStorageNodeClient],
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        RemoteStreamIntroductionWindow<'route>,
        RemoteStreamIntroductionFinishFailure<'request, 'route>,
    > {
        Phase::Installation(Box::new(self)).finish(replicas.to_vec(), hook)
    }
}

impl<'request, 'route> RemoteStreamIntroductionFinishFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamIntroductionFinishError {
        &self.error
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        match &self.phase {
            Phase::Installation(owner) => owner.id(),
            Phase::Publication(owner) => owner.id(),
            Phase::Terminal(owner) => owner.id(),
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        match &self.phase {
            Phase::Installation(owner) => owner.test_bounds(),
            Phase::Publication(owner) => {
                let (deadline, cutoff, _) = owner.test_bounds();
                (deadline, cutoff.portable_wall_valid_until_ms)
            }
            Phase::Terminal(owner) => owner.test_bounds(),
        }
    }
    pub(in crate::node_runtime) fn retry_remote(
        self,
    ) -> Result<RemoteStreamIntroductionWindow<'route>, Self> {
        self.phase.finish(
            self.replicas,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<RemoteStreamIntroductionWindow<'route>, Self> {
        self.phase.finish(self.replicas, hook)
    }
}

impl<'request, 'route> Phase<'request, 'route> {
    fn retry_bounds(&self) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        match self {
            Self::Installation(owner) => owner.submission.retry_bounds(),
            Self::Publication(owner) => owner.retry_bounds(),
            Self::Terminal(owner) => owner.retry_bounds(),
        }
    }

    fn fail(
        self,
        replicas: Vec<&'route UnixStorageNodeClient>,
        error: RemoteStreamIntroductionFinishError,
    ) -> RemoteStreamIntroductionFinishFailure<'request, 'route> {
        RemoteStreamIntroductionFinishFailure {
            phase: self,
            replicas,
            error: Box::new(error),
        }
    }
    fn finish(
        self,
        replicas: Vec<&'route UnixStorageNodeClient>,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        RemoteStreamIntroductionWindow<'route>,
        RemoteStreamIntroductionFinishFailure<'request, 'route>,
    > {
        let phase = match self {
            Self::Installation(mut owner) => {
                let result = (|| {
                    // Missing remote replicas may not select local shadow stores.
                    // Check the whole cohort before accepting command custody.
                    owner.submission.require_finish_clients(&replicas)?;
                    if owner.installation() != StreamIntroductionInstallation::Installed {
                        #[cfg(test)]
                        hook("installation", "before")?;
                        owner.install()?;
                        #[cfg(test)]
                        hook("installation", "after")?;
                    }
                    Ok::<_, Error>(())
                })();
                if let Err(error) = result {
                    return Err(Self::Installation(owner).fail(
                        replicas,
                        RemoteStreamIntroductionFinishError::Installation(error),
                    ));
                }
                match owner.into_publication() {
                    Ok(owner) => Self::Publication(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Installation(failure.owner).fail(
                            replicas,
                            RemoteStreamIntroductionFinishError::Installation(failure.error),
                        ))
                    }
                }
            }
            phase => phase,
        };
        let phase = match phase {
            Self::Publication(mut owner) => {
                if let Err(error) = owner.finish_application(
                    &replicas,
                    #[cfg(test)]
                    &mut hook,
                ) {
                    return Err(Self::Publication(owner).fail(
                        replicas,
                        RemoteStreamIntroductionFinishError::Publication(error),
                    ));
                }
                match owner.into_terminal() {
                    Ok(owner) => Self::Terminal(Box::new(owner)),
                    Err(failure) => {
                        let (owner, error) = failure.into_parts();
                        return Err(Self::Publication(Box::new(owner)).fail(
                            replicas,
                            RemoteStreamIntroductionFinishError::Publication(error.into()),
                        ));
                    }
                }
            }
            phase => phase,
        };
        let Self::Terminal(mut owner) = phase else {
            unreachable!("linear remote introduction finish")
        };
        if !matches!(
            owner.release(),
            TerminalReservationObservation::Released | TerminalReservationObservation::NotRequired
        ) {
            #[cfg(test)]
            if let Err(error) = hook("release", "before") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Release(error.into()),
                ));
            }
            if let Err(error) = owner.release_creation_proof() {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Release(error),
                ));
            }
            #[cfg(test)]
            if let Err(error) = hook("release", "after") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Release(error.into()),
                ));
            }
        }
        if owner.retirement() != TerminalSlotRetirementObservation::Retired {
            #[cfg(test)]
            if let Err(error) = hook("retirement", "before") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Retirement(
                        CompleteRetirementSendError::NotSent(error),
                    ),
                ));
            }
            if let Err(error) = owner.retire_exact() {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Retirement(error),
                ));
            }
            #[cfg(test)]
            if let Err(error) = hook("retirement", "after") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Retirement(
                        CompleteRetirementSendError::Unconfirmed(error),
                    ),
                ));
            }
        }
        #[cfg(test)]
        if let Err(error) = hook("confirmation", "before") {
            return Err(Self::Terminal(owner).fail(
                replicas,
                RemoteStreamIntroductionFinishError::Confirmation(error.into()),
            ));
        }
        match owner.into_confirmed_window() {
            Ok(window) => Ok(window),
            Err(failure) => {
                let (owner, error) = failure.into_parts();
                Err(Self::Terminal(Box::new(owner)).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Confirmation(error),
                ))
            }
        }
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_finish_is_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionFinishFailure<'_, '_> as NotClone<_>>::check;
    }
}
