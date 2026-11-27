// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One outer UploadPart iteration. The exclusive finalizer borrow, original
//! cutoff and uncertain command/value never detach from the request owner.
use super::drain::{
    StreamPartAfterContender, StreamPartAfterContenderFailure, StreamPartContenderFailure,
};
use super::*;

type Decision<T> = (Option<crate::ChecksumBytes>, T);

enum State<'request, 'route, T> {
    Inspect(Box<StreamPartReinspection<'request, 'route>>),
    Refresh(Box<StreamPartReinspection<'request, 'route>>),
    Reinspect(Box<StreamPartAfterContender<'request, 'route>>),
    ReinspectFailed(Box<StreamPartAfterContenderFailure<'request, 'route>>),
    Draining(Box<StreamPartContenderFailure<'request, 'route>>),
    Finishing(Box<StreamPartFinishFailure<'request, 'route, T>>),
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartRequest<'request, 'route, F, T> {
    decide: F,
    state: State<'request, 'route, T>,
    deadline: Instant,
    cutoff_ms: u64,
}

#[must_use]
pub(in crate::node_runtime) enum StreamPartRequestStep<'request, 'route, F, T> {
    Complete(Box<crate::FinalizeStreamPartOutcome<T>>),
    Reinspect(StreamPartRequest<'request, 'route, F, T>),
}

impl<'request, 'route, F, T> StreamPartRequestStep<'request, 'route, F, T> {
    pub(in crate::node_runtime) fn into_outcome_or_reinspection(
        self,
    ) -> Result<crate::FinalizeStreamPartOutcome<T>, StreamPartRequest<'request, 'route, F, T>>
    {
        match self {
            Self::Complete(outcome) => Ok(*outcome),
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
pub(in crate::node_runtime) struct StreamPartRequestFailure<'request, 'route, F, T, E> {
    request: StreamPartRequest<'request, 'route, F, T>,
    error: Box<Failure<E>>,
}

type StepResult<'request, 'route, F, T, E> = Result<
    StreamPartRequestStep<'request, 'route, F, T>,
    StreamPartRequestFailure<'request, 'route, F, T, E>,
>;

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime) fn into_request<F, T, E>(
        self,
        decide: F,
    ) -> StreamPartRequest<'request, 'route, F, T>
    where
        F: FnMut(&crate::StreamUploadPartStorageSnapshot) -> Result<Decision<T>, E>,
    {
        let deadline = self.snapshot.custody.read.deadline();
        let cutoff_ms = self
            .snapshot
            .custody
            .read
            .publication_cutoff()
            .portable_wall_valid_until_ms;
        StreamPartRequest {
            decide,
            state: State::Inspect(Box::new(self)),
            deadline,
            cutoff_ms,
        }
    }
}

impl<'request, 'route, F, T, E> StreamPartRequest<'request, 'route, F, T>
where
    F: FnMut(&crate::StreamUploadPartStorageSnapshot) -> Result<Decision<T>, E>,
{
    fn fail(self, error: Failure<E>) -> StreamPartRequestFailure<'request, 'route, F, T, E> {
        StreamPartRequestFailure {
            request: self,
            error: Box::new(error),
        }
    }

    pub(in crate::node_runtime) fn advance_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> StepResult<'request, 'route, F, T, E> {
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
    ) -> StepResult<'request, 'route, F, T, E> {
        if Instant::now() >= self.deadline || crate::clock::current_time_millis() >= self.cutoff_ms
        {
            return Err(self.fail(Failure::Storage(
                StoreError::OperationDeadlineExceeded {
                    context: "stream UploadPart request original work cutoff",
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
        let ready = match state {
            State::Inspect(waiting) => {
                let captured = match waiting.inspect_contender_embedded(section) {
                    Ok(captured) => captured,
                    Err(failure) => {
                        return Err(pack(State::Inspect(failure.owner), decide)
                            .fail(Failure::Storage(failure.error)))
                    }
                };
                let Phase::Captured(pending) = &captured.pending else {
                    unreachable!("new contender")
                };
                if pending.id().is_some() {
                    #[cfg(not(test))]
                    let result = captured.finish_embedded(section);
                    #[cfg(test)]
                    let result = captured.test_finish(section, &mut hook);
                    return match result {
                        Ok(after) => Ok(StreamPartRequestStep::Reinspect(pack(
                            State::Reinspect(Box::new(after)),
                            decide,
                        ))),
                        Err(failure) => {
                            Err(pack(State::Draining(Box::new(failure)), decide)
                                .fail(Failure::Phase))
                        }
                    };
                }
                match captured.waiting.reinspect_embedded(section) {
                    Ok(ready) => ready,
                    Err(failure) => {
                        return Err(pack(State::Refresh(failure.owner), decide)
                            .fail(Failure::Storage(failure.error)))
                    }
                }
            }
            State::Refresh(waiting) => match waiting.reinspect_embedded(section) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::Refresh(failure.owner), decide)
                        .fail(Failure::Storage(failure.error)))
                }
            },
            State::Reinspect(after) => match after.reinspect_embedded(section) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::ReinspectFailed(Box::new(failure)), decide)
                        .fail(Failure::Phase))
                }
            },
            State::ReinspectFailed(failure) => match failure.retry_embedded(section) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::ReinspectFailed(Box::new(failure)), decide)
                        .fail(Failure::Phase))
                }
            },
            State::Draining(failure) => {
                #[cfg(not(test))]
                let result = failure.retry_embedded(section);
                #[cfg(test)]
                let result = failure.test_retry(section, &mut hook);
                return match result {
                    Ok(after) => Ok(StreamPartRequestStep::Reinspect(pack(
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
                    Ok(outcome) => Ok(StreamPartRequestStep::Complete(Box::new(outcome))),
                    Err(failure) => {
                        Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
        };
        let (checksum, value) = match decide(&ready.owner.snapshot.captured.snapshot) {
            Ok(value) => value,
            Err(error) => {
                return Err(pack(State::Refresh(Box::new(ready.owner)), decide)
                    .fail(Failure::Request(error)))
            }
        };
        // Identity/geometry comes from this storage-owned snapshot, not a new
        // caller-selected upload/session/part or allocator read.
        let session = &ready.owner.snapshot.captured.snapshot.auth_snapshot.session;
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session.target
        else {
            unreachable!("part snapshot")
        };
        let upload_id = upload_id.clone();
        let session_id = session.session_id.clone();
        let input = crate::StreamPartFinalizeInput {
            upload_id: &upload_id,
            session_id: &session_id,
            part_number: *part_number,
            total_size: ready.logical().staged_size,
            payload_crc64: ready.logical().staged_payload_crc64,
        };
        let terminal = match ready.prepare_terminal_embedded(section, &input, checksum.as_ref()) {
            Ok(terminal) => terminal,
            Err(failure) => {
                let error = failure.error;
                return Err(pack(State::Inspect(Box::new(failure.owner.owner)), decide)
                    .fail(Failure::Storage(error)));
            }
        };
        #[cfg(not(test))]
        let result = terminal.finish_embedded(section, value);
        #[cfg(test)]
        let result = terminal.test_finish_embedded(section, value, hook);
        match result {
            Ok(outcome) => Ok(StreamPartRequestStep::Complete(Box::new(outcome))),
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
    ) -> StepResult<'request, 'route, F, T, E> {
        self.advance(section, hook)
    }
}

impl<'request, 'route, F, T, E> StreamPartRequestFailure<'request, 'route, F, T, E> {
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
                State::ReinspectFailed(failure) => Some(failure.error()),
                _ => unreachable!("phase retains its diagnostic"),
            },
        }
    }
    pub(in crate::node_runtime) fn retry_embedded(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> StepResult<'request, 'route, F, T, E>
    where
        F: FnMut(&crate::StreamUploadPartStorageSnapshot) -> Result<Decision<T>, E>,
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
