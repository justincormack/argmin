// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One pass on the original held primary section. Failure owns the exact phase
//! and replica connections; retry cannot reconnect or choose a fresh cutoff.
use super::super::super::remote::{
    RemoteStreamIntroductionTerminal, RemoteStreamIntroductionWindow,
};
use super::*;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation, TerminalSlotRetirementObservation,
};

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
    Publication(Error),
    #[error("remote stream introduction creation release: {0}")]
    Release(crate::BucketSnapshotLoadError),
    #[error("remote stream introduction retirement: {0}")]
    Retirement(Error),
    #[error("remote stream introduction confirmation: {0}")]
    Confirmation(Error),
}

#[must_use = "failed introduction retains its phase, connections and request custody"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionFinishFailure<'request, 'route> {
    phase: Phase<'request, 'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
    error: Box<RemoteStreamIntroductionFinishError>,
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
                            RemoteStreamIntroductionFinishError::Publication(error),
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
                    RemoteStreamIntroductionFinishError::Retirement(error.into()),
                ));
            }
            if let Err(error) = owner.retire() {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Retirement(error),
                ));
            }
            #[cfg(test)]
            if let Err(error) = hook("retirement", "after") {
                return Err(Self::Terminal(owner).fail(
                    replicas,
                    RemoteStreamIntroductionFinishError::Retirement(error.into()),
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
