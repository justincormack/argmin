// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One outer request iteration. No internal retry loop, deadline renewal or
//! detachable custody. A drained contender always yields a reinspection barrier.
use super::*;

type Decision<T> = (
    crate::StreamPutCommitInput,
    crate::types::CommittedObjectEncryption,
    T,
);

enum State<'route, T> {
    Inspect(Box<StreamPutReinspection<'route>>),
    Reinspect(Box<StreamPutAfterContender<'route>>),
    Draining(Box<StreamPutContenderFailure<'route>>),
    Finishing(Box<StreamPutFinishFailure<'route, T>>),
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutRequest<'route, F, T> {
    decide: F,
    state: State<'route, T>,
    deadline: Instant,
    cutoff_ms: u64,
}

#[must_use]
pub(in crate::node_runtime) enum StreamPutRequestStep<'route, F, T> {
    Complete(Box<crate::FinalizeStreamPutOutcome<T>>),
    Reinspect(StreamPutRequest<'route, F, T>),
}

impl<'route, F, T> StreamPutRequestStep<'route, F, T> {
    pub(in crate::node_runtime) fn into_outcome_or_reinspection(
        self,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, StreamPutRequest<'route, F, T>> {
        match self {
            Self::Complete(outcome) => Ok(*outcome),
            Self::Reinspect(request) => Err(request),
        }
    }
}

enum Failure<E> {
    Request(E),
    Storage(Error),
    // The precise typed error remains inside the owning phase.
    Phase,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutRequestFailure<'route, F, T, E> {
    request: StreamPutRequest<'route, F, T>,
    error: Box<Failure<E>>,
}

type StepResult<'route, F, T, E> =
    Result<StreamPutRequestStep<'route, F, T>, StreamPutRequestFailure<'route, F, T, E>>;

impl<'route> PreparedStreamPutSnapshot<'route> {
    /// The callback sees fresh storage facts and the original encryption subject.
    /// Its logical result stays with an uncertain/accepted terminal command.
    pub(in crate::node_runtime) fn into_request<F, T, E>(
        self,
        decide: F,
    ) -> StreamPutRequest<'route, F, T>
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
        StreamPutRequest {
            decide,
            state: State::Inspect(Box::new(self.into_reinspection())),
            deadline,
            cutoff_ms,
        }
    }
}

impl<'route, F, T, E> StreamPutRequest<'route, F, T>
where
    F: FnMut(
        &crate::StreamPutFinalizeStorageSnapshot,
        &crate::ObjectEncryptionSubject,
    ) -> Result<Decision<T>, E>,
{
    fn fail(self, error: Failure<E>) -> StreamPutRequestFailure<'route, F, T, E> {
        StreamPutRequestFailure {
            request: self,
            error: Box::new(error),
        }
    }

    pub(in crate::node_runtime) fn advance_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> StepResult<'route, F, T, E> {
        self.advance(
            section,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }

    fn advance(
        self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> StepResult<'route, F, T, E> {
        // Every retry spends the same already-captured work interval. These
        // copies only bound the outer iteration; each lower effect still checks
        // its original admission and transactional fence.
        if Instant::now() >= self.deadline || crate::clock::current_time_millis() >= self.cutoff_ms
        {
            return Err(self.fail(Failure::Storage(
                StoreError::OperationDeadlineExceeded {
                    context: "stream PUT request original work cutoff",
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
                let captured = match waiting.inspect_contender_embedded(section) {
                    Ok(captured) => captured,
                    Err(failure) => {
                        return Err(pack(State::Inspect(failure.owner), decide)
                            .fail(Failure::Storage(failure.error)));
                    }
                };
                let Phase::Captured(pending) = &captured.phase else {
                    unreachable!("newly captured contender")
                };
                if pending.id().is_some() {
                    #[cfg(not(test))]
                    let result = captured.finish_embedded(section);
                    #[cfg(test)]
                    let result = captured.test_finish(section, &mut hook);
                    return match result {
                        Ok(after) => Ok(StreamPutRequestStep::Reinspect(pack(
                            State::Reinspect(Box::new(after)),
                            decide,
                        ))),
                        Err(failure) => {
                            Err(pack(State::Draining(Box::new(failure)), decide)
                                .fail(Failure::Phase))
                        }
                    };
                }
                captured.waiting.reinspect_embedded(section)
            }
            State::Reinspect(after) => after.reinspect_embedded(section),
            State::Draining(failure) => {
                #[cfg(not(test))]
                let result = failure.retry_embedded(section);
                #[cfg(test)]
                let result = failure.owner.test_finish(section, &mut hook);
                return match result {
                    Ok(after) => Ok(StreamPutRequestStep::Reinspect(pack(
                        State::Reinspect(Box::new(after)),
                        decide,
                    ))),
                    Err(failure) => {
                        Err(pack(State::Draining(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
            State::Finishing(failure) => {
                #[cfg(not(test))]
                let result = failure.retry_embedded(section);
                #[cfg(test)]
                let result = failure.test_retry(section, &mut hook);
                return match result {
                    Ok(outcome) => Ok(StreamPutRequestStep::Complete(Box::new(outcome))),
                    Err(failure) => {
                        Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
        };
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(failure) => {
                // In particular, a successor slot cannot erase the barrier and
                // authorize another drain before winner reinspection.
                return Err(pack(
                    State::Reinspect(Box::new(StreamPutAfterContender {
                        waiting: *failure.owner,
                    })),
                    decide,
                )
                .fail(Failure::Storage(failure.error)));
            }
        };
        let (input, committed, value) =
            match decide(&snapshot.captured.snapshot, snapshot.encryption_subject()) {
                Ok(prepared) => prepared,
                Err(error) => {
                    return Err(pack(
                        State::Inspect(Box::new(snapshot.into_reinspection())),
                        decide,
                    )
                    .fail(Failure::Request(error)));
                }
            };
        let terminal = match snapshot.prepare_terminal_embedded(section, &input, &committed) {
            Ok(terminal) => terminal,
            Err(failure) => {
                return Err(pack(
                    State::Inspect(Box::new(failure.custody.into_reinspection())),
                    decide,
                )
                .fail(Failure::Storage(failure.error)));
            }
        };
        #[cfg(not(test))]
        let result = terminal.finish_embedded(section, value);
        #[cfg(test)]
        let result = terminal.test_finish_embedded(section, value, hook);
        match result {
            Ok(outcome) => Ok(StreamPutRequestStep::Complete(Box::new(outcome))),
            Err(failure) => {
                Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
            }
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_advance(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> StepResult<'route, F, T, E> {
        self.advance(section, hook)
    }
}

impl<'route, F, T, E> StreamPutRequestFailure<'route, F, T, E> {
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
            Failure::Phase => match &self.request.state {
                State::Draining(failure) => Some(failure.error()),
                State::Finishing(failure) => Some(failure.error()),
                _ => unreachable!("phase failure owns its diagnostic"),
            },
            Failure::Request(_) => None,
        }
    }
    pub(in crate::node_runtime) fn retry_embedded(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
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
        self.request.advance_embedded(section)
    }
}
