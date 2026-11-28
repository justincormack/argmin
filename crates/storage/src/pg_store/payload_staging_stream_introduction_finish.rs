// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One finite pass from request custody to the first confirmed window. Failures
//! retain the exact phase; retry cannot replace the section, cohort or cutoff.
use super::*;
use crate::node_client::UnixStorageNodeClient;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation, TerminalSlotRetirementObservation,
};
use publication::{StreamIntroductionTerminal, StreamIntroductionWindow};

enum Phase<'request, 'section, 'route> {
    Installation(Box<RequestStreamIntroduction<'request, 'section, 'route>>),
    Publication(Box<StreamIntroductionPublication<'section, 'route>>),
    Terminal(Box<StreamIntroductionTerminal<'section, 'route>>),
}

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum StreamIntroductionFinishError {
    #[error("stream introduction installation: {0}")]
    Installation(StreamIntroductionError),
    #[error("stream introduction publication: {0}")]
    Publication(StagingWindowConfirmationError),
    #[error("stream introduction creation release: {0}")]
    Release(crate::BucketSnapshotLoadError),
    #[error("stream introduction retirement: {0}")]
    Retirement(StagingWindowConfirmationError),
    #[error("stream introduction confirmation: {0}")]
    Confirmation(StagingWindowConfirmationError),
}

#[must_use = "failed introduction retains its original command and request custody"]
pub(in crate::node_runtime) struct StreamIntroductionFinishFailure<'request, 'section, 'route> {
    phase: Phase<'request, 'section, 'route>,
    replicas: Vec<&'section UnixStorageNodeClient>,
    error: Box<StreamIntroductionFinishError>,
}

impl<'request, 'section, 'route> RequestStreamIntroduction<'request, 'section, 'route> {
    pub(in crate::node_runtime) fn finish_embedded(
        self,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionFinishFailure<'request, 'section, 'route>,
    > {
        self.finish_mixed(&[])
    }

    /// Capture the complete remote replica set once. Failure/resume cannot
    /// substitute connections or the original embedded primary section.
    pub(in crate::node_runtime) fn finish_mixed(
        self,
        replicas: &[&'section UnixStorageNodeClient],
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionFinishFailure<'request, 'section, 'route>,
    > {
        Phase::Installation(Box::new(self)).finish(
            replicas.to_vec(),
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionFinishFailure<'request, 'section, 'route>,
    > {
        self.test_finish_mixed(&[], hook)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_mixed(
        self,
        replicas: &[&'section UnixStorageNodeClient],
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionFinishFailure<'request, 'section, 'route>,
    > {
        Phase::Installation(Box::new(self)).finish(replicas.to_vec(), hook)
    }
}

impl<'request, 'section, 'route> StreamIntroductionFinishFailure<'request, 'section, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StreamIntroductionFinishError {
        &self.error
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        match &self.phase {
            Phase::Installation(owner) => owner.id(),
            Phase::Publication(owner) => owner.id(),
            Phase::Terminal(owner) => owner.id(),
        }
    }
    pub(in crate::node_runtime) fn retry(
        self,
    ) -> Result<StreamIntroductionWindow<'section, 'route>, Self> {
        self.phase.finish(
            self.replicas,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        match &self.phase {
            Phase::Installation(owner) => (
                owner.captured.deadline,
                owner.captured.cutoff.portable_wall_valid_until_ms,
            ),
            Phase::Publication(owner) => {
                let (deadline, cutoff, _) = owner.test_retained_bounds();
                (deadline, cutoff.portable_wall_valid_until_ms)
            }
            Phase::Terminal(owner) => owner.test_bounds(),
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_release_store_error(
        &self,
    ) -> Option<&StoreError> {
        match self.error.as_ref() {
            StreamIntroductionFinishError::Release(crate::BucketSnapshotLoadError::Store(
                error,
            )) => Some(error),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<StreamIntroductionWindow<'section, 'route>, Self> {
        self.phase.finish(self.replicas, hook)
    }
}

impl<'request, 'section, 'route> Phase<'request, 'section, 'route> {
    fn fail(
        self,
        replicas: Vec<&'section UnixStorageNodeClient>,
        error: StreamIntroductionFinishError,
    ) -> StreamIntroductionFinishFailure<'request, 'section, 'route> {
        StreamIntroductionFinishFailure {
            phase: self,
            replicas,
            error: Box::new(error),
        }
    }

    fn finish(
        self,
        replicas: Vec<&'section UnixStorageNodeClient>,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionFinishFailure<'request, 'section, 'route>,
    > {
        let phase = match self {
            Self::Installation(mut owner) => {
                let result = (|| {
                    owner.captured.require_valid()?;
                    // Prove connectivity before accepting custody. Missing
                    // remote clients cannot select a member's local shadow.
                    owner
                        .captured
                        .cohort
                        .require_complete_replica_clients(&replicas)?;
                    if owner.installation() != StreamIntroductionInstallation::Installed {
                        #[cfg(test)]
                        hook("installation", "before")?;
                        owner.install()?;
                    }
                    Ok::<_, StreamIntroductionError>(())
                })();
                if let Err(error) = result {
                    return Err(Self::Installation(owner)
                        .fail(replicas, StreamIntroductionFinishError::Installation(error)));
                }
                match owner.into_publication() {
                    Ok(owner) => Self::Publication(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Installation(failure.owner).fail(
                            replicas,
                            StreamIntroductionFinishError::Installation(failure.error),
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
                    return Err(Self::Publication(owner)
                        .fail(replicas, StreamIntroductionFinishError::Publication(error)));
                }
                match owner.into_terminal() {
                    Ok(owner) => Self::Terminal(Box::new(owner)),
                    Err(failure) => {
                        let (owner, error) = failure.into_parts();
                        return Err(Self::Publication(Box::new(owner))
                            .fail(replicas, StreamIntroductionFinishError::Publication(error)));
                    }
                }
            }
            phase => phase,
        };
        let Self::Terminal(mut owner) = phase else {
            unreachable!("linear introduction finish")
        };
        if !matches!(
            owner.release(),
            TerminalReservationObservation::Released | TerminalReservationObservation::NotRequired
        ) {
            #[cfg(test)]
            if let Err(error) = hook("release", "before") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    StreamIntroductionFinishError::Release(error.into()),
                ));
            }
            if let Err(error) = owner.release_creation_proof() {
                return Err(Self::Terminal(owner)
                    .fail(replicas, StreamIntroductionFinishError::Release(error)));
            }
        }
        if owner.retirement() != TerminalSlotRetirementObservation::Retired {
            #[cfg(not(test))]
            let result = owner.retire();
            #[cfg(test)]
            let result = owner.test_retire(|point| hook("retirement", point));
            if let Err(error) = result {
                return Err(Self::Terminal(owner)
                    .fail(replicas, StreamIntroductionFinishError::Retirement(error)));
            }
        }
        #[cfg(test)]
        if let Err(error) = hook("confirmation", "before") {
            return Err(Self::Terminal(owner).fail(
                replicas,
                StreamIntroductionFinishError::Confirmation(error.into()),
            ));
        }
        match owner.into_reinspected_window() {
            Ok(window) => Ok(window),
            Err(failure) => {
                let (owner, error) = failure.into_parts();
                Err(Self::Terminal(Box::new(owner))
                    .fail(replicas, StreamIntroductionFinishError::Confirmation(error)))
            }
        }
    }
}
