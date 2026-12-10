// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One remote-primary contender, without reconnect or a new deadline.
use super::super::super::remote::RemoteStreamIntroductionWindow;
use super::super::contender::IntroductionContenderDrainError as DrainError;
use super::finish::{
    PreparedRemoteIntroductionIteration, RemoteIntroductionIterationFinishRetry,
    RemoteStreamIntroductionFinishError, StoppedRemoteIntroduction,
};
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompleteFanoutSender, CompletePublicationSender,
    CompleteRetirementSendError, CompleteTerminalHandoff, PublicationObservation,
    TerminalReservationObservation, TerminalSlotRetirementObservation,
};
use std::time::Duration;

const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(2), Duration::from_millis(4)];

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum RemoteIntroductionRetryStop {
    #[error("introduction failure is not an exact transient failure")]
    NonTransient,
    #[error("introduction retry budget exhausted")]
    Exhausted,
    #[error("introduction retry backoff does not fit the original cutoff")]
    Cutoff,
    #[error("introduction retry lost its original authority: {0}")]
    Authority(StoreError),
}

fn contender_retry_cause(error: &DrainError) -> Option<&StoreError> {
    match error {
        DrainError::Publication(error) => error.remote_send_error(),
        DrainError::Release(crate::BucketSnapshotLoadError::Store(error))
        | DrainError::Retirement(
            CompleteRetirementSendError::NotSent(error)
            | CompleteRetirementSendError::Unconfirmed(error),
        ) => Some(error),
        _ => None,
    }
}

pub(super) fn admit_exact_retry(
    cause: Option<&StoreError>,
    retries: usize,
    mut authority: impl FnMut() -> Result<(Instant, StorageRpcOperationDeadline), StoreError>,
    wait: impl FnOnce(Duration),
) -> Result<(), RemoteIntroductionRetryStop> {
    use RemoteIntroductionRetryStop as Stop;
    if !cause.is_some_and(StoreError::permits_exact_metadata_command_retry) {
        return Err(Stop::NonTransient);
    }
    let delay = *RETRY_DELAYS.get(retries).ok_or(Stop::Exhausted)?;
    let (deadline, cutoff) = authority().map_err(Stop::Authority)?;
    if deadline.saturating_duration_since(Instant::now()) <= delay
        || cutoff
            .portable_wall_valid_until_ms
            .saturating_sub(crate::clock::current_time_millis())
            <= delay.as_millis() as u64
    {
        return Err(Stop::Cutoff);
    }
    // A check releases any session mutex borrow, but not the primary section.
    wait(delay);
    authority().map(|_| ()).map_err(Stop::Authority)
}

#[must_use]
pub(in crate::node_runtime) struct RemoteIntroductionDrain<'request, 'admission, 'route> {
    waiting: RemoteIntroductionReady<'request, 'admission, 'route>,
    phase: Phase<'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
    identity: ContenderIdentity,
}

struct ContenderIdentity {
    id: MetadataCommandId,
    sha256: [u8; 32],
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

#[must_use = "an interrupted contender retains its exact retry owner"]
pub(in crate::node_runtime) enum RemoteIntroductionIterationError<'request, 'admission, 'route, F> {
    Inspect(StreamIntroductionError),
    Admit(StoreError),
    Drain(Box<RemoteIntroductionIterationRetry<'request, 'admission, 'route, F>>),
    Decision(StreamIntroductionError),
}

impl<'request, 'admission, 'route, F>
    RemoteIntroductionIterationError<'request, 'admission, 'route, F>
{
    pub(in crate::node_runtime) fn into_retry(
        self,
    ) -> Result<
        Box<RemoteIntroductionIterationRetry<'request, 'admission, 'route, F>>,
        StreamIntroductionError,
    > {
        match self {
            Self::Drain(retry) => Ok(retry),
            Self::Inspect(error) | Self::Decision(error) => Err(error),
            Self::Admit(error) => Err(error.into()),
        }
    }
}

#[must_use = "resume the exact drain and its original decision input"]
pub(in crate::node_runtime) struct RemoteIntroductionIterationRetry<'request, 'admission, 'route, F>
{
    failure: RemoteIntroductionDrainFailure<'request, 'admission, 'route>,
    replicas: Vec<&'route UnixStorageNodeClient>,
    cleanup_after: Option<u64>,
    decide: F,
    retries: usize,
    stopped: Option<RemoteIntroductionRetryStop>,
}

/// Comparison evidence for the existing contender only. It carries neither
/// the waiting request's creation proof nor the prepared decision or section.
#[must_use = "retain the exact stopped contender for independent recovery"]
pub(in crate::node_runtime::pg_store) struct StoppedRemoteIntroductionContender {
    identity: ContenderIdentity,
    error: DrainError,
    stop: RemoteIntroductionRetryStop,
}

impl StoppedRemoteIntroductionContender {
    pub(in crate::node_runtime::pg_store) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        self.identity.id == id && self.identity.sha256 == sha256
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &DrainError {
        &self.error
    }

    pub(in crate::node_runtime::pg_store) fn retry_stop(&self) -> &RemoteIntroductionRetryStop {
        &self.stop
    }
}

impl<'request, 'admission, 'route, F>
    RemoteIntroductionIterationRetry<'request, 'admission, 'route, F>
{
    /// Never detach an owner that can still retry, or through a scope that
    /// cannot return the exact waiting proof if release is unconfirmed.
    pub(in crate::node_runtime::pg_store) fn into_recovery(
        self: Box<Self>,
    ) -> Result<StoppedRemoteIntroductionContender, Box<Self>> {
        if !self
            .failure
            .owner
            .waiting
            .scope
            .can_detach_stopped_contender()
        {
            return Err(self);
        }
        let Some(stop) = self.stopped else {
            return Err(self);
        };
        let RemoteIntroductionDrainFailure { owner, error } = self.failure;
        Ok(StoppedRemoteIntroductionContender {
            identity: owner.identity,
            error,
            stop,
        })
    }

    pub(in crate::node_runtime) fn error(&self) -> &DrainError {
        self.failure.error()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_release_error(
        &self,
    ) -> Option<&crate::BucketSnapshotLoadError> {
        match self.failure.error() {
            DrainError::Release(error) => Some(error),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn retry_stop(&self) -> Option<&RemoteIntroductionRetryStop> {
        self.stopped.as_ref()
    }

    pub(in crate::node_runtime) fn retry<T, E>(
        self,
    ) -> IterationResult<'request, 'admission, 'route, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        self.retry_with_wait(std::thread::sleep)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_with_wait<T, E>(
        self,
        wait: impl FnOnce(Duration),
    ) -> IterationResult<'request, 'admission, 'route, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        self.retry_with_wait(wait)
    }

    fn retry_with_wait<T, E>(
        mut self,
        wait: impl FnOnce(Duration),
    ) -> IterationResult<'request, 'admission, 'route, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        use RemoteIntroductionIterationError::Drain;
        if self.stopped.is_some() {
            return Err(Drain(Box::new(self)));
        }
        if let Err(stop) = self.admit_retry(wait) {
            self.stopped = Some(stop);
            return Err(Drain(Box::new(self)));
        }
        self.retries += 1;
        let Self {
            failure,
            replicas,
            cleanup_after,
            decide,
            retries,
            stopped,
        } = self;
        match failure.retry_remote() {
            Ok(ready) => ready
                .prepare_iteration(replicas, cleanup_after, decide)
                .map_err(RemoteIntroductionIterationError::Decision),
            Err(failure) => Err(RemoteIntroductionIterationError::Drain(Box::new(Self {
                failure,
                replicas,
                cleanup_after,
                decide,
                retries,
                stopped,
            }))),
        }
    }

    fn admit_retry(
        &mut self,
        wait: impl FnOnce(Duration),
    ) -> Result<(), RemoteIntroductionRetryStop> {
        let RemoteIntroductionDrainFailure { owner, error } = &mut self.failure;
        let waiting = &mut owner.waiting;
        admit_exact_retry(
            contender_retry_cause(error),
            self.retries,
            || {
                waiting.require_valid()?;
                Ok((waiting.deadline, waiting.cutoff))
            },
            wait,
        )
    }
}

type IterationResult<'request, 'admission, 'route, F, T, E> = Result<
    Result<PreparedRemoteIntroductionIteration<'request, 'route, T>, E>,
    RemoteIntroductionIterationError<'request, 'admission, 'route, F>,
>;

#[must_use = "a stopped introduction retains its exact phase and request custody"]
pub(in crate::node_runtime) enum RemoteIntroductionRunError<'request, 'admission, 'route, F, T> {
    Preparation(RemoteIntroductionIterationError<'request, 'admission, 'route, F>),
    Finish(Box<RemoteIntroductionIterationFinishRetry<'request, 'route, T>>),
}

/// Failure evidence that can outlive the original object section. For failures
/// that never installed the waiting request, its proof release is still a
/// separate outcome of leaving the creation scope.
#[must_use = "retain the exact introduction or contender failure"]
pub(in crate::node_runtime::pg_store) enum RemoteIntroductionRequestFailure {
    Preparation(StreamIntroductionError),
    UnacceptedInstall {
        error: Box<RemoteStreamIntroductionFinishError>,
        stop: RemoteIntroductionRetryStop,
    },
    Contender(StoppedRemoteIntroductionContender),
    Introduction(StoppedRemoteIntroduction),
}

impl<F, T> RemoteIntroductionRunError<'_, '_, '_, F, T> {
    /// Never take a still-retryable owner apart. This projection cannot
    /// authorize a new introduction, release, append, or session abort.
    pub(in crate::node_runtime::pg_store) fn into_request_failure(
        self,
    ) -> Result<RemoteIntroductionRequestFailure, Box<Self>> {
        use RemoteIntroductionRequestFailure as Failure;
        match self {
            Self::Preparation(preparation) => match preparation.into_retry() {
                Err(error) => Ok(Failure::Preparation(error)),
                Ok(retry) => retry
                    .into_recovery()
                    .map(Failure::Contender)
                    .map_err(|retry| {
                        Box::new(Self::Preparation(RemoteIntroductionIterationError::Drain(
                            retry,
                        )))
                    }),
            },
            Self::Finish(finish) => match finish.into_recovery() {
                Ok(recovery) => Ok(Failure::Introduction(recovery)),
                Err(finish) => finish
                    .into_unaccepted()
                    .map(|(error, stop)| Failure::UnacceptedInstall { error, stop })
                    .map_err(|finish| Box::new(Self::Finish(finish))),
            },
        }
    }
}

type RunResult<'request, 'admission, 'route, F, T, E> = Result<
    Result<(RemoteStreamIntroductionWindow<'route>, T), E>,
    RemoteIntroductionRunError<'request, 'admission, 'route, F, T>,
>;

/// Request-owned connections for one authorized introduction. This scope
/// cannot return a phase or window independent of the original held section.
#[must_use]
pub(in crate::node_runtime) struct AuthorizedRemoteUploadPartIngress<'request, 'admission, 'route> {
    scope: Option<&'request mut crate::cluster::StreamIntroductionScope<'admission>>,
    route: &'route CompleteFanoutRoute<'route>,
    client: &'route UnixStorageNodeClient,
    replicas: Vec<&'route UnixStorageNodeClient>,
    session: UnixStorageNodeMetadataCommandSession,
    cleanup_after: Option<u64>,
}

impl crate::ActiveMultipartObjectRoute<'_> {
    /// Run the remote ingress under the creation-proof owner from this exact
    /// authorized route. The callback cannot return the borrowed ingress or
    /// its primary section. It can return parked body custody or detached
    /// recovery evidence; proof-release uncertainty remains in the scope exit.
    pub(in crate::node_runtime) fn with_remote_upload_part_ingress<T: Send + 'static>(
        &self,
        authorized: crate::AuthorizedMultipartUploadPart,
        session: &crate::SessionId,
        action: impl FnOnce(&mut AuthorizedRemoteUploadPartIngress<'_, '_, '_>) -> T,
    ) -> Result<
        crate::cluster::StreamIntroductionScopeExit<Result<T, StoreError>>,
        crate::BucketSnapshotLoadError,
    > {
        self.with_authorized_upload_part_introduction_scope(authorized, session, |scope| {
            let route = scope.authorized_upload_part_fanout_route()?;
            let mut ingress = route.open_authorized_upload_part_ingress(scope)?;
            Ok(action(&mut ingress))
        })
    }
}

impl<'admission> AuthorizedRemoteUploadPartIngress<'_, 'admission, '_> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_expire_install_before_dispatch(&self) {
        self.session
            .test_stream_introduction_install_before_dispatch(false);
    }

    pub(in crate::node_runtime) fn run<'run, F, T, E>(
        &'run mut self,
        decide: F,
    ) -> RunResult<'run, 'admission, 'run, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        let Some(scope) = self.scope.take() else {
            return Err(RemoteIntroductionRunError::Preparation(
                RemoteIntroductionIterationError::Admit(
                    StoreError::RouteCapabilitySubjectMismatch {
                        operation: "remote UploadPart ingress already used",
                    },
                ),
            ));
        };
        self.route.run_remote_stream_introduction_iteration(
            scope,
            (self.client, &self.session),
            &self.replicas,
            self.cleanup_after,
            decide,
        )
    }
}

impl<'route> CompleteFanoutRoute<'route> {
    pub(in crate::node_runtime) fn open_authorized_upload_part_ingress<'request, 'admission>(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    ) -> Result<AuthorizedRemoteUploadPartIngress<'request, 'admission, 'route>, StoreError> {
        scope.require_authorized_part_ingress()?;
        scope.require_contender_capture()?;
        scope.introduction_subject_remote(self)?;
        let (deadline, cutoff) = scope.contender_bounds();
        let (deadline, cutoff) = self.intersect_deadline(deadline, cutoff);
        let deadline = deadline.min(cutoff.local_deadline());
        require_contender_cutoff(self, deadline, cutoff)?;
        let client = self.remote_append_primary_client()?;
        let replicas = self
            .nodes()
            .filter(|node| *node != self.primary())
            .map(|node| self.remote_append_member_client(node))
            .collect::<Result<Vec<_>, _>>()?;
        self.require_complete_replica_clients(&replicas)?;
        let session = client.open_complete_fanout_primary(self, deadline)?;
        let cleanup_after = scope.introduction_cleanup_after();
        Ok(AuthorizedRemoteUploadPartIngress {
            scope: Some(scope),
            route: self,
            client,
            replicas,
            session,
            cleanup_after,
        })
    }

    /// Drive a single request iteration through confirmation. Only the
    /// interrupted owner can retry; a stop returns that owner rather than
    /// starting a new inspection, opening a session, or repeating the decision.
    pub(in crate::node_runtime) fn run_remote_stream_introduction_iteration<
        'request,
        'admission,
        F,
        T,
        E,
    >(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
        primary: (
            &'route UnixStorageNodeClient,
            &'route UnixStorageNodeMetadataCommandSession,
        ),
        replicas: &[&'route UnixStorageNodeClient],
        cleanup_after: Option<u64>,
        decide: F,
    ) -> RunResult<'request, 'admission, 'route, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        let mut preparation = self.prepare_remote_stream_introduction_iteration(
            scope,
            primary,
            replicas,
            cleanup_after,
            decide,
        );
        let prepared = loop {
            match preparation {
                Ok(Ok(prepared)) => break prepared,
                Ok(Err(declined)) => return Ok(Err(declined)),
                Err(RemoteIntroductionIterationError::Drain(retry))
                    if retry.retry_stop().is_none() =>
                {
                    preparation = retry.retry();
                }
                Err(failure) => return Err(RemoteIntroductionRunError::Preparation(failure)),
            }
        };
        let mut finished = prepared.finish();
        loop {
            match finished {
                Ok(confirmed) => return Ok(Ok(confirmed)),
                Err(retry) if retry.retry_stop().is_none() => finished = retry.retry(),
                Err(stopped) => return Err(RemoteIntroductionRunError::Finish(stopped)),
            }
        }
    }

    /// One bounded introduction iteration on the original held primary. An
    /// occupied slot must drain before decision; an interrupted drain is
    /// returned intact and cannot be replaced by another inspection.
    pub(in crate::node_runtime) fn prepare_remote_stream_introduction_iteration<
        'request,
        'admission,
        F,
        T,
        E,
    >(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
        primary: (
            &'route UnixStorageNodeClient,
            &'route UnixStorageNodeMetadataCommandSession,
        ),
        replicas: &[&'route UnixStorageNodeClient],
        cleanup_after: Option<u64>,
        decide: F,
    ) -> IterationResult<'request, 'admission, 'route, F, T, E>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    {
        use RemoteIntroductionIterationError as Failure;
        let (client, session) = primary;
        self.require_complete_replica_clients(replicas)
            .map_err(Failure::Admit)?;
        let (pending, deadline, cutoff) = self
            .read_request_stream_introduction_pending(scope, client, session)
            .map_err(Failure::Inspect)?;
        if let Some(id) = pending.id() {
            let drain = RemoteStreamIntroductionContender {
                scope,
                route: self,
                client,
                session,
                pending,
                id,
                deadline,
                cutoff,
            }
            .into_remote_drain(replicas)
            .map_err(|(_, error)| Failure::Admit(error))?;
            match drain.finish_remote() {
                Err(failure) => Err(Failure::Drain(Box::new(RemoteIntroductionIterationRetry {
                    failure,
                    replicas: replicas.to_vec(),
                    cleanup_after,
                    decide,
                    retries: 0,
                    stopped: None,
                }))),
                Ok(ready) => ready
                    .prepare_iteration(replicas.to_vec(), cleanup_after, decide)
                    .map_err(Failure::Decision),
            }
        } else {
            RemoteIntroductionReady {
                scope,
                route: self,
                client,
                session,
                deadline,
                cutoff,
            }
            .prepare_iteration(replicas.to_vec(), cleanup_after, decide)
            .map_err(Failure::Decision)
        }
    }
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
            self.route.require_complete_replica_clients(replicas)?;
            let sha256 = self
                .pending
                .remote_introduction_digest()
                .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "remote stream introduction contender requires authenticated pending identity",
            })?;
            Ok(ContenderIdentity {
                id: self.id,
                sha256,
            })
        })();
        let identity = match result {
            Ok(identity) => identity,
            Err(error) => return Err((Box::new(self), error)),
        };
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
            identity,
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
    fn prepare_iteration<T, E>(
        self,
        replicas: Vec<&'route UnixStorageNodeClient>,
        cleanup_after: Option<u64>,
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<
        Result<PreparedRemoteIntroductionIteration<'request, 'route, T>, E>,
        StreamIntroductionError,
    > {
        self.prepare_if(cleanup_after, decide).map(|result| {
            result.map(|prepared| PreparedRemoteIntroductionIteration::new(prepared, replicas))
        })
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
            (proof, self.scope.authorized_upload()),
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
