// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One remote-primary contender, without reconnect or a new deadline.
use super::super::contender::IntroductionContenderDrainError as DrainError;
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompleteFanoutSender, CompletePublicationSender,
    CompleteTerminalHandoff, PublicationObservation, TerminalReservationObservation,
    TerminalSlotRetirementObservation,
};

#[must_use]
pub(in crate::node_runtime) struct RemoteIntroductionDrain<'request, 'admission, 'route> {
    waiting: RemoteIntroductionReady<'request, 'admission, 'route>,
    phase: Phase<'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
}

enum Phase<'route> {
    Binding(Box<CompletePublicationSender>),
    Publishing(Box<CompleteFanoutSender<'route>>),
    Terminal(Box<CompleteTerminalHandoff<'route>>),
}

#[must_use]
pub(in crate::node_runtime) struct RemoteIntroductionDrainFailure<'request, 'admission, 'route> {
    owner: Box<RemoteIntroductionDrain<'request, 'admission, 'route>>,
    error: DrainError,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteIntroductionReady<'request, 'admission, 'route> {
    scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    route: &'route CompleteFanoutRoute<'route>,
    client: &'route UnixStorageNodeClient,
    session: &'route UnixStorageNodeMetadataCommandSession,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

impl<'request, 'admission, 'route> RemoteStreamIntroductionContender<'request, 'admission, 'route> {
    pub(in crate::node_runtime) fn into_remote_drain(
        mut self,
        replicas: &[&'route UnixStorageNodeClient],
    ) -> Result<RemoteIntroductionDrain<'request, 'admission, 'route>, (Box<Self>, StoreError)>
    {
        let result = (|| {
            self.require_valid()?;
            let (_, proof, _) = self.scope.introduction_subject_remote(self.route)?;
            self.pending
                .require_remote_stream_introduction_contender(proof)?;
            self.route.require_complete_replica_clients(replicas)
        })();
        if let Err(error) = result {
            return Err((Box::new(self), error));
        }
        self.scope.require_winner_reinspection();
        let sender = self.pending.into_publication_sender_with_cutoff(
            self.route.primary(),
            self.deadline,
            self.cutoff,
        );
        Ok(RemoteIntroductionDrain {
            waiting: RemoteIntroductionReady {
                scope: self.scope,
                route: self.route,
                client: self.client,
                session: self.session,
                deadline: self.deadline,
                cutoff: self.cutoff,
            },
            phase: Phase::Binding(Box::new(sender)),
            replicas: replicas.to_vec(),
        })
    }
}

impl<'request, 'admission, 'route> RemoteIntroductionDrain<'request, 'admission, 'route> {
    pub(in crate::node_runtime) fn finish_remote(
        self,
    ) -> Result<
        RemoteIntroductionReady<'request, 'admission, 'route>,
        RemoteIntroductionDrainFailure<'request, 'admission, 'route>,
    > {
        self.finish_inner(
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_remote(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        RemoteIntroductionReady<'request, 'admission, 'route>,
        RemoteIntroductionDrainFailure<'request, 'admission, 'route>,
    > {
        self.finish_inner(hook)
    }

    fn fail(
        self,
        error: impl Into<DrainError>,
    ) -> RemoteIntroductionDrainFailure<'request, 'admission, 'route> {
        RemoteIntroductionDrainFailure {
            owner: Box::new(self),
            error: error.into(),
        }
    }

    fn finish_inner(
        mut self,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        RemoteIntroductionReady<'request, 'admission, 'route>,
        RemoteIntroductionDrainFailure<'request, 'admission, 'route>,
    > {
        if let Err(error) = self.waiting.require_valid().and_then(|()| {
            self.waiting
                .route
                .require_complete_replica_clients(&self.replicas)
        }) {
            return Err(self.fail(error));
        }
        let deadline = self.waiting.deadline;
        let route = self.waiting.route;
        let primary = route.primary();
        if let Phase::Binding(sender) = self.phase {
            let cohort = match route.current_contender_cohort() {
                Ok(cohort) => cohort,
                Err(error) => {
                    self.phase = Phase::Binding(sender);
                    return Err(self.fail(error));
                }
            };
            match (*sender).into_fanout(cohort) {
                Ok(owner) => self.phase = Phase::Publishing(Box::new(owner)),
                Err((sender, error)) => {
                    self.phase = Phase::Binding(sender);
                    return Err(self.fail(error));
                }
            }
        }
        if let Phase::Publishing(owner) = &mut self.phase {
            let result = (|| {
                if owner.publication_observation() != PublicationObservation::MarkerConfirmed {
                    self.waiting.begin_attempt()?;
                    #[cfg(test)]
                    hook("marker", "before")?;
                    owner.publish(self.waiting.client, self.waiting.session, deadline)?;
                    #[cfg(test)]
                    hook("marker", "after")?;
                }
                let mut others: Vec<_> = route.nodes().filter(|node| *node != primary).collect();
                others.sort_unstable();
                others.insert(usize::from(!others.is_empty()), primary);
                for node in others {
                    if owner.application_observation(node) == ApplicationObservation::Applied {
                        continue;
                    }
                    self.waiting.begin_attempt()?;
                    #[cfg(test)]
                    hook("application", "before")?;
                    if node == primary {
                        owner.apply_primary(self.waiting.client, self.waiting.session, deadline)?;
                    } else if let Some(client) = self
                        .replicas
                        .iter()
                        .copied()
                        .find(|client| client.node_id() == node)
                    {
                        let _held = self.waiting.borrow_primary()?;
                        owner.apply_replica(client, deadline)?;
                    } else {
                        owner.apply_embedded_replica(
                            self.waiting.client,
                            self.waiting.session,
                            node,
                            deadline,
                        )?;
                    }
                    #[cfg(test)]
                    hook("application", "after")?;
                }
                Ok::<_, DrainError>(())
            })();
            if let Err(error) = result {
                return Err(self.fail(error));
            }
            let Phase::Publishing(owner) = self.phase else {
                unreachable!()
            };
            match owner.into_terminal() {
                Ok(terminal) => self.phase = Phase::Terminal(Box::new(terminal)),
                Err(failure) => {
                    let error = DrainError::Terminal(failure.error().to_string());
                    self.phase = Phase::Publishing(Box::new(failure.into_fanout()));
                    return Err(self.fail(error));
                }
            }
        }
        let Phase::Terminal(owner) = &mut self.phase else {
            unreachable!()
        };
        let result = (|| {
            let retained_finalizer = owner.work().retained_finalization_proof;
            let release = if retained_finalizer {
                owner.retained_finalizer_reservation_observation()
            } else {
                owner.reservation_observation()
            };
            if !matches!(
                release,
                TerminalReservationObservation::NotRequired
                    | TerminalReservationObservation::Released
            ) {
                self.waiting.begin_attempt()?;
                let _held = self.waiting.borrow_primary()?;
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
                self.waiting.begin_attempt()?;
                let mut held = self.waiting.borrow_primary()?;
                #[cfg(test)]
                hook("retirement", "before")?;
                owner.retire_remote_held(&mut held, deadline)?;
                #[cfg(test)]
                hook("retirement", "after")?;
            }
            self.waiting.require_valid()?;
            Ok::<_, DrainError>(())
        })();
        if let Err(error) = result {
            return Err(self.fail(error));
        }
        Ok(self.waiting)
    }
}

impl<'request, 'admission, 'route> RemoteIntroductionDrainFailure<'request, 'admission, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &DrainError {
        &self.error
    }

    pub(in crate::node_runtime) fn retry_remote(
        self,
    ) -> Result<RemoteIntroductionReady<'request, 'admission, 'route>, Self> {
        self.owner.finish_remote()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_remote(
        self,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<RemoteIntroductionReady<'request, 'admission, 'route>, Self> {
        self.owner.test_finish_remote(hook)
    }
}

impl<'request, 'route> RemoteIntroductionReady<'request, '_, 'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (self.deadline, self.cutoff.portable_wall_valid_until_ms)
    }

    fn borrow_primary(&self) -> Result<CompletePrimarySessionBorrow<'_>, StoreError> {
        let held = self.session.borrow_complete_primary(
            self.client,
            self.route.pg_id(),
            self.route.epoch(),
            self.deadline,
        )?;
        require_contender_cutoff(self.route, self.deadline, self.cutoff)?;
        Ok(held)
    }

    fn require_valid(&mut self) -> Result<(), StoreError> {
        self.scope.introduction_subject_remote(self.route)?;
        require_contender_cutoff(self.route, self.deadline, self.cutoff)?;
        self.borrow_primary().map(drop)
    }

    fn begin_attempt(&mut self) -> Result<(), StoreError> {
        self.require_valid()?;
        self.scope.begin_contender_attempt()
    }

    pub(in crate::node_runtime) fn prepare_if<T, E>(
        mut self,
        cleanup_after: Option<u64>,
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<
        Result<(RemoteRequestStreamIntroduction<'request, 'route>, T), E>,
        StreamIntroductionError,
    > {
        self.begin_attempt()?;
        let (request, proof, custody) = self.scope.introduction_subject_remote(self.route)?;
        let prepared = self.route.prepare_stream_introduction_decision_bounded(
            self.client,
            self.session,
            (request, cleanup_after),
            proof,
            (self.deadline, self.cutoff),
            decide,
        )?;
        match prepared {
            Ok((prepared, value)) => Ok(Ok((
                RemoteRequestStreamIntroduction {
                    submission: prepared.into_submission(),
                    binding: custody.claim()?,
                },
                value,
            ))),
            Err(error) => Ok(Err(error)),
        }
    }
}
