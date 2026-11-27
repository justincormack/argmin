// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One remote request iteration, using the original held primary session and
//! finite cohort. No internal retry, reconnect, timeout renewal or Drop effects.
use super::*;

type Decision<T> = (
    crate::StreamPutCommitInput,
    crate::types::CommittedObjectEncryption,
    T,
);

enum State<'route, T> {
    Inspect(Box<StreamPutReinspection<'route>>),
    Reinspect(Box<StreamPutReinspection<'route>>),
    Draining(Box<StreamPutContenderFailure<'route>>),
    Finishing(Box<RemoteStreamPutFinishFailure<'route, T>>),
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutRequest<'route, F, T> {
    decide: F,
    state: State<'route, T>,
    deadline: Instant,
    cutoff_ms: u64,
}

#[must_use]
pub(in crate::node_runtime) enum RemoteStreamPutRequestStep<'route, F, T> {
    Complete(Box<crate::FinalizeStreamPutOutcome<T>>),
    Reinspect(RemoteStreamPutRequest<'route, F, T>),
}

impl<'route, F, T> RemoteStreamPutRequestStep<'route, F, T> {
    pub(in crate::node_runtime) fn into_outcome_or_reinspection(
        self,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, RemoteStreamPutRequest<'route, F, T>> {
        match self {
            Self::Complete(value) => Ok(*value),
            Self::Reinspect(request) => Err(request),
        }
    }
}

enum Failure<E> {
    Request(E),
    Storage(Error),
    Phase,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutRequestFailure<'route, F, T, E> {
    request: RemoteStreamPutRequest<'route, F, T>,
    error: Box<Failure<E>>,
}

type StepResult<'route, F, T, E> = Result<
    RemoteStreamPutRequestStep<'route, F, T>,
    RemoteStreamPutRequestFailure<'route, F, T, E>,
>;

impl<'route> PreparedStreamPutSnapshot<'route> {
    pub(in crate::node_runtime) fn into_remote_request<F, T, E>(
        self,
        decide: F,
    ) -> RemoteStreamPutRequest<'route, F, T>
    where
        F: FnMut(
            &crate::StreamPutFinalizeStorageSnapshot,
            &crate::ObjectEncryptionSubject,
        ) -> Result<Decision<T>, E>,
    {
        let deadline = self.custody.read.deadline();
        let cutoff_ms = self
            .custody
            .read
            .publication_cutoff()
            .portable_wall_valid_until_ms;
        RemoteStreamPutRequest {
            decide,
            state: State::Inspect(Box::new(self.into_reinspection())),
            deadline,
            cutoff_ms,
        }
    }
}

impl<'route, F, T, E> RemoteStreamPutRequest<'route, F, T>
where
    F: FnMut(
        &crate::StreamPutFinalizeStorageSnapshot,
        &crate::ObjectEncryptionSubject,
    ) -> Result<Decision<T>, E>,
{
    fn fail(self, error: Failure<E>) -> RemoteStreamPutRequestFailure<'route, F, T, E> {
        RemoteStreamPutRequestFailure {
            request: self,
            error: Box::new(error),
        }
    }

    pub(in crate::node_runtime) fn advance_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, T, E> {
        // Bound every outer iteration by the original interval; all lower
        // effects independently validate the original session/admission/fence.
        if Instant::now() >= self.deadline || crate::clock::current_time_millis() >= self.cutoff_ms
        {
            return Err(self.fail(Failure::Storage(
                StoreError::OperationDeadlineExceeded {
                    context: "remote stream PUT request original work cutoff",
                }
                .into(),
            )));
        }
        let Self {
            mut decide,
            state,
            deadline,
            cutoff_ms,
        } = self;
        let pack = |state, decide| Self {
            decide,
            state,
            deadline,
            cutoff_ms,
        };
        let snapshot = match state {
            State::Inspect(waiting) => {
                let captured = match waiting.inspect_contender_remote(primary, session) {
                    Ok(captured) => captured,
                    Err(failure) => {
                        return Err(pack(State::Inspect(failure.owner), decide)
                            .fail(Failure::Storage(failure.error)))
                    }
                };
                let Phase::Captured(pending) = &captured.phase else {
                    unreachable!("new contender")
                };
                if pending.id().is_some() {
                    return match captured.finish_remote(primary, session, replicas) {
                        Ok(after) => Ok(RemoteStreamPutRequestStep::Reinspect(pack(
                            State::Reinspect(Box::new(after.waiting)),
                            decide,
                        ))),
                        Err(failure) => {
                            Err(pack(State::Draining(Box::new(failure)), decide)
                                .fail(Failure::Phase))
                        }
                    };
                }
                captured.waiting.reinspect_remote(primary, session)
            }
            State::Reinspect(waiting) => waiting.reinspect_remote(primary, session),
            State::Draining(failure) => {
                return match failure.retry_remote(primary, session, replicas) {
                    Ok(after) => Ok(RemoteStreamPutRequestStep::Reinspect(pack(
                        State::Reinspect(Box::new(after.waiting)),
                        decide,
                    ))),
                    Err(failure) => {
                        Err(pack(State::Draining(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
            State::Finishing(failure) => {
                return match failure.retry_remote(primary, session, replicas) {
                    Ok(outcome) => Ok(RemoteStreamPutRequestStep::Complete(Box::new(outcome))),
                    Err(failure) => {
                        Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
        };
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            // A successor cannot erase the mandatory winner-reinspection barrier.
            Err(failure) => {
                return Err(pack(State::Reinspect(failure.owner), decide)
                    .fail(Failure::Storage(failure.error)))
            }
        };
        let (input, committed, value) =
            match decide(&snapshot.captured.snapshot, snapshot.encryption_subject()) {
                Ok(value) => value,
                Err(error) => {
                    return Err(pack(
                        State::Inspect(Box::new(snapshot.into_reinspection())),
                        decide,
                    )
                    .fail(Failure::Request(error)))
                }
            };
        let terminal = match snapshot.prepare_terminal_remote(primary, session, &input, &committed)
        {
            Ok(terminal) => terminal,
            Err(failure) => {
                return Err(pack(
                    State::Inspect(Box::new(failure.custody.into_reinspection())),
                    decide,
                )
                .fail(Failure::Storage(failure.error)))
            }
        };
        match terminal.finish_remote(primary, session, replicas, value) {
            Ok(outcome) => Ok(RemoteStreamPutRequestStep::Complete(Box::new(outcome))),
            Err(failure) => {
                Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
            }
        }
    }
}

impl<'route, F, T, E> RemoteStreamPutRequestFailure<'route, F, T, E> {
    pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
        match &*self.error {
            Failure::Request(error) => Some(error),
            _ => None,
        }
    }
    pub(in crate::node_runtime) fn storage_error(
        &self,
    ) -> Option<&(dyn std::error::Error + 'static)> {
        match &*self.error {
            Failure::Storage(error) => Some(error),
            Failure::Request(_) => None,
            Failure::Phase => match &self.request.state {
                State::Draining(failure) => Some(failure.error()),
                State::Finishing(failure) => Some(failure.error()),
                _ => unreachable!("phase failure owns its diagnostic"),
            },
        }
    }
    pub(in crate::node_runtime) fn retry_remote(
        mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, T, E>
    where
        F: FnMut(
            &crate::StreamPutFinalizeStorageSnapshot,
            &crate::ObjectEncryptionSubject,
        ) -> Result<Decision<T>, E>,
    {
        if let State::Finishing(failure) = self.request.state {
            self.request.state = match failure.into_reinspection() {
                Ok(waiting) => State::Inspect(Box::new(waiting)),
                Err(failure) => State::Finishing(Box::new(failure)),
            };
        }
        self.request.advance_remote(primary, session, replicas)
    }
}
