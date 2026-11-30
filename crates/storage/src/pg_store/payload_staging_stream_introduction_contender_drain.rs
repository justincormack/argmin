// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One integrated contender, original authority, monotonic progress. Success can
//! only enter fresh request decision; it never captures the next pending slot.
use super::*;
use crate::node_client::UnixStorageNodeClient;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompleteFanoutSender, CompletePublicationSender,
    CompleteTerminalHandoff, FanoutError, PublicationObservation, TerminalReservationObservation,
    TerminalSlotRetirementObservation,
};

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum IntroductionContenderDrainError {
    #[error(transparent)]
    Authority(#[from] StoreError),
    #[error(transparent)]
    Publication(#[from] FanoutError),
    #[error(transparent)]
    Release(#[from] crate::BucketSnapshotLoadError),
    #[error(transparent)]
    Retirement(#[from] crate::node_runtime::pg_store::CompleteRetirementSendError),
    #[error("stream introduction contender terminal handoff: {0}")]
    Terminal(String),
    #[error("stream introduction contender reinspection: {0}")]
    Reinspection(#[from] StreamIntroductionError),
}

#[cfg(test)]
impl IntroductionContenderDrainError {
    pub(in crate::node_runtime::pg_store) fn test_is_lost_release_reply(&self) -> bool {
        matches!(
            self,
            Self::Release(crate::BucketSnapshotLoadError::Store(
                StoreError::OperationDeadlineExceeded {
                    context: "terminal reservation release reply lost"
                }
            ))
        )
    }
}

enum Phase<'route> {
    Binding(Box<CompletePublicationSender>),
    Publishing(Box<CompleteFanoutSender<'route>>),
    Terminal(Box<CompleteTerminalHandoff<'route>>),
}

#[must_use]
pub(in crate::node_runtime) struct IntroductionContenderDrain<
    'request,
    'admission,
    'section,
    'route,
> {
    scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    section: &'section EmbeddedPublicationSection<'route>,
    phase: Phase<'route>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

#[must_use]
pub(in crate::node_runtime) struct IntroductionContenderDrainFailure<
    'request,
    'admission,
    'section,
    'route,
> {
    owner: Box<IntroductionContenderDrain<'request, 'admission, 'section, 'route>>,
    error: IntroductionContenderDrainError,
}

impl<'request, 'admission, 'section, 'route>
    StreamIntroductionContender<'request, 'admission, 'section, 'route>
{
    pub(in crate::node_runtime) fn into_drain(
        self,
    ) -> Result<
        IntroductionContenderDrain<'request, 'admission, 'section, 'route>,
        StreamIntroductionContenderFailure<'request, 'admission, 'section, 'route>,
    > {
        self.into_mixed_drain(&[])
    }

    pub(in crate::node_runtime) fn into_mixed_drain(
        self,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<
        IntroductionContenderDrain<'request, 'admission, 'section, 'route>,
        StreamIntroductionContenderFailure<'request, 'admission, 'section, 'route>,
    > {
        let checked = (|| {
            self.scope.require_contender_capture()?;
            let (_, proof, _) = self.scope.introduction_subject(self.captured.section)?;
            self.captured
                .pending
                .require_stream_introduction_contender(proof)?;
            self.captured.section.require_effect()?;
            // Validate the entire transport set before any marker/apply effect.
            let cohort = self.captured.section.introduction_cohort()?;
            cohort.require_complete_replica_clients(replicas)?;
            // Exact-set validation above prevents omitting remote peers to
            // bypass this gate. All-embedded cohorts retain broader coverage.
            if !replicas.is_empty() {
                self.captured
                    .pending
                    .require_mixed_stream_introduction_contender(proof)?;
            }
            for node in cohort.nodes() {
                if !replicas.iter().any(|client| client.node_id() == node) {
                    self.captured.section.application_target(node)?;
                }
            }
            let (deadline, cutoff) = self.scope.contender_bounds();
            let deadline = deadline.min(self.captured.section.deadline());
            let cutoff = StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: cutoff.portable_wall_valid_until_ms.min(
                    StorageRpcOperationDeadline::from_instant(deadline)
                        .portable_wall_valid_until_ms,
                ),
            };
            Ok::<_, StreamIntroductionError>((deadline, cutoff))
        })();
        let (deadline, cutoff) = match checked {
            Ok(bounds) => bounds,
            Err(error) => {
                return Err(StreamIntroductionContenderFailure {
                    owner: Box::new(self),
                    error,
                })
            }
        };
        // Persist on the scope, not just this disposable holder: dropping a failed
        // drain cannot permit recapturing a successor under the waiting request.
        self.scope.require_winner_reinspection();
        let sender = self.captured.pending.into_publication_sender_with_cutoff(
            self.captured.section.node_id(),
            deadline,
            cutoff,
        );
        Ok(IntroductionContenderDrain {
            scope: self.scope,
            section: self.captured.section,
            phase: Phase::Binding(Box::new(sender)),
            deadline,
            cutoff,
        })
    }
}

impl<'request, 'admission, 'section, 'route>
    IntroductionContenderDrain<'request, 'admission, 'section, 'route>
{
    fn require_valid(&mut self) -> Result<(), IntroductionContenderDrainError> {
        self.scope.introduction_subject(self.section)?;
        self.section.require_effect()?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction contender original cutoff",
            }
            .into());
        }
        Ok(())
    }
    fn fail(
        self,
        error: impl Into<IntroductionContenderDrainError>,
    ) -> IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route> {
        IntroductionContenderDrainFailure {
            owner: Box::new(self),
            error: error.into(),
        }
    }
    pub(in crate::node_runtime) fn finish_embedded(
        self,
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>,
    > {
        self.finish_mixed(&[])
    }
    pub(in crate::node_runtime) fn finish_mixed(
        self,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>,
    > {
        self.finish(
            replicas,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }
    fn finish(
        mut self,
        replicas: &[&UnixStorageNodeClient],
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>,
    > {
        if let Err(error) = self.require_valid() {
            return Err(self.fail(error));
        }
        // Recheck on every retry, including terminal-only retries. Connectivity
        // cannot select execution or replace a remote peer with a local shadow.
        if let Err(error) = self
            .section
            .introduction_cohort()
            .and_then(|cohort| cohort.require_complete_replica_clients(replicas))
        {
            return Err(self.fail(error));
        }
        if matches!(self.phase, Phase::Binding(_)) {
            let route = match self.section.introduction_cohort() {
                Ok(route) => route,
                Err(error) => return Err(self.fail(error)),
            };
            let Phase::Binding(sender) = self.phase else {
                unreachable!()
            };
            match sender.into_fanout(route) {
                Ok(owner) => self.phase = Phase::Publishing(Box::new(owner)),
                Err((sender, error)) => {
                    self.phase = Phase::Binding(sender);
                    return Err(self.fail(error));
                }
            }
        }
        if let Phase::Publishing(owner) = &mut self.phase {
            let result = (|| {
                let cohort = self.section.introduction_cohort()?;
                let primary = cohort.primary();
                let mut nodes: Vec<_> = cohort.nodes().collect();
                nodes.sort_unstable();
                if let Some(witness) = nodes.iter().copied().find(|n| *n != primary) {
                    nodes.retain(|n| *n != witness && *n != primary);
                    nodes.insert(0, primary);
                    nodes.insert(0, witness);
                }
                if owner.publication_observation() != PublicationObservation::MarkerConfirmed {
                    self.scope.begin_contender_attempt()?;
                    #[cfg(not(test))]
                    owner.publish_embedded(self.section, self.deadline)?;
                    #[cfg(test)]
                    owner.test_publish_embedded_with_hook(self.section, self.deadline, |at| {
                        hook("marker", at)
                    })?;
                }
                for node in nodes {
                    if owner.application_observation(node) != ApplicationObservation::Applied {
                        self.scope.begin_contender_attempt()?;
                        if let Some(client) =
                            replicas.iter().find(|client| client.node_id() == node)
                        {
                            #[cfg(test)]
                            hook("remote application", "before")?;
                            owner.apply_replica(client, self.deadline)?;
                            #[cfg(test)]
                            hook("remote application", "after")?;
                            continue;
                        }
                        #[cfg(not(test))]
                        owner.apply_embedded(self.section, node, self.deadline)?;
                        #[cfg(test)]
                        owner.test_apply_embedded_with_hook(
                            self.section,
                            node,
                            self.deadline,
                            |at| hook("application", at),
                        )?;
                    }
                }
                Ok::<_, IntroductionContenderDrainError>(())
            })();
            if let Err(error) = result {
                return Err(self.fail(error));
            }
            let Phase::Publishing(owner) = self.phase else {
                unreachable!()
            };
            match owner.into_terminal() {
                Ok(owner) => self.phase = Phase::Terminal(Box::new(owner)),
                Err(failure) => {
                    let error =
                        IntroductionContenderDrainError::Terminal(failure.error().to_string());
                    self.phase = Phase::Publishing(Box::new(failure.into_fanout()));
                    return Err(self.fail(error));
                }
            }
        }
        if let Err(error) = self.require_valid() {
            return Err(self.fail(error));
        }
        let Phase::Terminal(owner) = &mut self.phase else {
            unreachable!()
        };
        let result = (|| {
            let retained_finalizer = owner.work().retained_finalization_proof;
            let reservation = if retained_finalizer {
                owner.retained_finalizer_reservation_observation()
            } else {
                owner.reservation_observation()
            };
            if !matches!(
                reservation,
                TerminalReservationObservation::NotRequired
                    | TerminalReservationObservation::Released
            ) {
                self.scope.begin_contender_attempt()?;
                #[cfg(test)]
                hook("release", "before")?;
                if retained_finalizer {
                    owner.release_retained_finalizer_reservation()?;
                } else {
                    owner.release_reservation()?;
                }
                #[cfg(test)]
                hook("release", "after")?;
            }
            if owner.slot_retirement_observation() != TerminalSlotRetirementObservation::Retired {
                self.scope.begin_contender_attempt()?;
                #[cfg(not(test))]
                owner.retire_embedded(self.section, self.deadline)?;
                #[cfg(test)]
                owner.test_retire_embedded_with_hook(self.section, self.deadline, |at| {
                    hook("retirement", at)
                })?;
            }
            Ok::<_, IntroductionContenderDrainError>(())
        })();
        if let Err(error) = result {
            return Err(self.fail(error));
        }
        // Retirement invalidates prefix evidence. Revalidate read-only under
        // the same section and original work bounds; retain terminal progress
        // on failure rather than returning an unusable ready owner.
        if let Err(error) = self.scope.begin_contender_attempt() {
            return Err(self.fail(error));
        }
        #[cfg(test)]
        if let Err(error) = hook("reinspection", "before") {
            return Err(self.fail(error));
        }
        if let Err(error) = self
            .section
            .reinspect_stream_introduction_prefix(self.deadline, self.cutoff)
        {
            return Err(self.fail(error));
        }
        Ok(StreamIntroductionReady {
            scope: self.scope,
            section: self.section,
        })
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>,
    > {
        self.finish(&[], hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_mixed(
        self,
        replicas: &[&UnixStorageNodeClient],
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>,
    > {
        self.finish(replicas, hook)
    }
}

impl<'request, 'admission, 'section, 'route>
    IntroductionContenderDrainFailure<'request, 'admission, 'section, 'route>
{
    pub(in crate::node_runtime) fn error(&self) -> &IntroductionContenderDrainError {
        &self.error
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_has_lost_release_reply(&self) -> bool {
        self.error.test_is_lost_release_reply()
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
    ) -> Result<StreamIntroductionReady<'request, 'admission, 'section, 'route>, Self> {
        self.owner.finish_embedded()
    }
    pub(in crate::node_runtime) fn retry_mixed(
        self,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<StreamIntroductionReady<'request, 'admission, 'section, 'route>, Self> {
        self.owner.finish_mixed(replicas)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<StreamIntroductionReady<'request, 'admission, 'section, 'route>, Self> {
        self.owner.test_finish(hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_mixed(
        self,
        replicas: &[&UnixStorageNodeClient],
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<StreamIntroductionReady<'request, 'admission, 'section, 'route>, Self> {
        self.owner.test_finish_mixed(replicas, hook)
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_contender_drain_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <IntroductionContenderDrain<'_, '_, '_, '_> as NotClone<_>>::check;
        let _ = <IntroductionContenderDrainFailure<'_, '_, '_, '_> as NotClone<_>>::check;
    }
}
