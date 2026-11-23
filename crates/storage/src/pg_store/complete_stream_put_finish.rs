// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One bounded pass over the retained command, not a retry/drain loop. Every
//! effect retains the original authority; failure owns both phase and value.
use super::super::super::super::require_section as require_installation_section;
use super::*;

enum Phase<'route> {
    Installation(Box<StreamPutTerminalSubmission<'route>>),
    Publication(Box<StreamPutTerminalPublication<'route>>),
    Terminal(Box<StreamPutTerminal<'route>>),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum StreamPutFinishError {
    Preparation(Error),
    Publication(FanoutError),
    Release(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
    Result(StoreError),
}

impl std::fmt::Display for StreamPutFinishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preparation(e) => write!(f, "stream PUT installation: {e}"),
            Self::Publication(e) => write!(f, "stream PUT publication: {e}"),
            Self::Release(e) => write!(f, "stream PUT release: {e}"),
            Self::Retirement(e) => write!(f, "stream PUT retirement: {e}"),
            Self::Result(e) => write!(f, "stream PUT result: {e}"),
        }
    }
}
impl std::error::Error for StreamPutFinishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Preparation(e) => e,
            Self::Publication(e) => e,
            Self::Release(e) => e,
            Self::Retirement(e) => e,
            Self::Result(e) => e,
        })
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutFinishFailure<'route, T> {
    phase: Phase<'route>,
    value: T,
    error: Box<StreamPutFinishError>,
}

impl<'route> PreparedStreamPutTerminal<'route> {
    pub(in crate::node_runtime) fn finish_embedded<T>(
        self,
        section: &EmbeddedPublicationSection<'_>,
        value: T,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, StreamPutFinishFailure<'route, T>> {
        Phase::Installation(Box::new(self.into_submission())).finish(
            section,
            value,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_embedded<T>(
        self,
        section: &EmbeddedPublicationSection<'_>,
        value: T,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, StreamPutFinishFailure<'route, T>> {
        Phase::Installation(Box::new(self.into_submission())).finish(section, value, hook)
    }
}

impl<'route, T> StreamPutFinishFailure<'route, T> {
    /// Discard the old logical preparation value only when no acceptance was
    /// observed. The returned owner must obtain fresh facts and a fresh request
    /// decision; it cannot prepare from the old snapshot or detach the window.
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<StreamPutReinspection<'route>, Self> {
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
    pub(in crate::node_runtime) fn error(&self) -> &StreamPutFinishError {
        &self.error
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, Self> {
        self.phase.finish(
            section,
            self.value,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, Self> {
        self.phase.finish(section, self.value, hook)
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
    pub(in crate::node_runtime::pg_store) fn test_publication_cutoff(&self) -> (Instant, u64) {
        let Phase::Publication(owner) = &self.phase else {
            panic!("publication phase required")
        };
        owner.test_cutoff()
    }
}

impl<'route> Phase<'route> {
    fn fail<T>(self, value: T, error: StreamPutFinishError) -> StreamPutFinishFailure<'route, T> {
        StreamPutFinishFailure {
            phase: self,
            value,
            error: Box::new(error),
        }
    }

    fn finish<T>(
        self,
        section: &EmbeddedPublicationSection<'_>,
        value: T,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, StreamPutFinishFailure<'route, T>> {
        // Linear phase transitions; no path returns to an earlier phase, adopts
        // a contender or constructs a fresh deadline. Each lower effect checks
        // authority again, including at the mutation boundary.
        let phase = match self {
            Self::Installation(mut owner) => {
                let result = (|| {
                    let custody = &owner.prepared.custody;
                    require_installation_section(custody, section)?;
                    // Fail before installation if this embedded-only driver
                    // cannot reach the entire original cohort locally.
                    for node in custody.custody.terminal.owner.route.nodes() {
                        section
                            .application_target(node)
                            .map_err(|e| Error::Window(e.to_string()))?;
                    }
                    #[cfg(test)]
                    hook("installation", "before").map_err(Error::from)?;
                    owner.install_embedded(section)
                })();
                if let Err(error) = result {
                    return Err(Self::Installation(owner)
                        .fail(value, StreamPutFinishError::Preparation(error)));
                }
                match owner.into_publication() {
                    Ok(owner) => Self::Publication(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Installation(failure.submission)
                            .fail(value, StreamPutFinishError::Preparation(failure.error)));
                    }
                }
            }
            phase => phase,
        };
        let phase = match phase {
            Self::Publication(mut owner) => {
                let result = (|| {
                    owner.require_section(section)?;
                    let route = &owner.custody.custody.terminal.owner.route;
                    let primary = route.primary();
                    let mut nodes: Vec<_> = route.nodes().collect();
                    nodes.sort_unstable();
                    for &node in &nodes {
                        section.application_target(node)?;
                    }
                    // Witness, primary, remaining members. The finite vector is
                    // captured from original route authority, never caller input.
                    if let Some(witness) = nodes.iter().copied().find(|n| *n != primary) {
                        nodes.retain(|n| *n != witness && *n != primary);
                        nodes.insert(0, primary);
                        nodes.insert(0, witness);
                    }
                    if owner.publication() != PublicationObservation::MarkerConfirmed {
                        #[cfg(not(test))]
                        owner.publish_embedded(section)?;
                        #[cfg(test)]
                        owner.test_publish(section, |point| hook("marker", point))?;
                    }
                    for node in nodes {
                        if owner.application(node) != ApplicationObservation::Applied {
                            #[cfg(not(test))]
                            owner.apply_embedded(section, node)?;
                            #[cfg(test)]
                            owner.test_apply(section, node, |point| hook("application", point))?;
                        }
                    }
                    Ok::<_, FanoutError>(())
                })();
                if let Err(error) = result {
                    return Err(Self::Publication(owner)
                        .fail(value, StreamPutFinishError::Publication(error)));
                }
                match owner.into_terminal() {
                    Ok(owner) => Self::Terminal(Box::new(owner)),
                    Err(failure) => {
                        return Err(Self::Publication(failure.publication)
                            .fail(value, StreamPutFinishError::Publication(failure.error)));
                    }
                }
            }
            phase => phase,
        };
        let Self::Terminal(mut owner) = phase else {
            unreachable!("linear terminal handoff")
        };
        if owner.reservation() != TerminalReservationObservation::Released {
            #[cfg(test)]
            if let Err(error) = hook("release", "before") {
                return Err(
                    Self::Terminal(owner).fail(value, StreamPutFinishError::Release(error.into()))
                );
            }
            if let Err(error) = owner.release_reservation_embedded(section) {
                return Err(Self::Terminal(owner).fail(value, StreamPutFinishError::Release(error)));
            }
        }
        if owner.retirement() != TerminalSlotRetirementObservation::Retired {
            #[cfg(not(test))]
            let result = owner.retire_embedded(section);
            #[cfg(test)]
            let result = owner.test_retire(section, |point| hook("retirement", point));
            if let Err(error) = result {
                return Err(
                    Self::Terminal(owner).fail(value, StreamPutFinishError::Retirement(error))
                );
            }
        }
        match owner.into_outcome_embedded(section) {
            Ok(outcome) => Ok(crate::FinalizeStreamPutOutcome {
                value,
                version_id: outcome.version_id,
                encryption: outcome.encryption,
                live_tags: outcome.live_tags,
                live_size: outcome.live_size,
                live_last_modified: outcome.live_last_modified,
                stale_generation_id: outcome.stale_generation_id,
            }),
            Err(failure) => Err(Self::Terminal(failure.terminal)
                .fail(value, StreamPutFinishError::Result(failure.error))),
        }
    }
}
