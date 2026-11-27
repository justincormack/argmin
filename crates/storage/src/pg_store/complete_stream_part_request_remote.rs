// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One outer remote UploadPart iteration on the original held session. Neither
//! uncertain preparation nor accepted command/value custody can be detached.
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
    Preparing(Box<RemoteStreamPartPreparationFailure<'request, 'route>>, T),
    Finishing(Box<RemoteStreamPartFinishFailure<'request, 'route, T>>),
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartRequest<'request, 'route, F, T> {
    decide: F,
    state: State<'request, 'route, T>,
    deadline: Instant,
    cutoff_ms: u64,
}

#[must_use]
pub(in crate::node_runtime) enum RemoteStreamPartRequestStep<'request, 'route, F, T> {
    Complete(Box<crate::FinalizeStreamPartOutcome<T>>),
    Reinspect(RemoteStreamPartRequest<'request, 'route, F, T>),
}
impl<'request, 'route, F, T> RemoteStreamPartRequestStep<'request, 'route, F, T> {
    pub(in crate::node_runtime) fn into_outcome_or_reinspection(
        self,
    ) -> Result<crate::FinalizeStreamPartOutcome<T>, RemoteStreamPartRequest<'request, 'route, F, T>>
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
pub(in crate::node_runtime) struct RemoteStreamPartRequestFailure<'request, 'route, F, T, E> {
    request: RemoteStreamPartRequest<'request, 'route, F, T>,
    error: Box<Failure<E>>,
}
type StepResult<'request, 'route, F, T, E> = Result<
    RemoteStreamPartRequestStep<'request, 'route, F, T>,
    RemoteStreamPartRequestFailure<'request, 'route, F, T, E>,
>;

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime) fn into_remote_request<F, T, E>(
        self,
        decide: F,
    ) -> RemoteStreamPartRequest<'request, 'route, F, T>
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
        RemoteStreamPartRequest {
            decide,
            state: State::Inspect(Box::new(self)),
            deadline,
            cutoff_ms,
        }
    }
}

impl<'request, 'route, F, T, E> RemoteStreamPartRequest<'request, 'route, F, T>
where
    F: FnMut(&crate::StreamUploadPartStorageSnapshot) -> Result<Decision<T>, E>,
{
    fn fail(self, error: Failure<E>) -> RemoteStreamPartRequestFailure<'request, 'route, F, T, E> {
        RemoteStreamPartRequestFailure {
            request: self,
            error: Box::new(error),
        }
    }

    pub(in crate::node_runtime) fn advance_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'request, 'route, F, T, E> {
        if Instant::now() >= self.deadline || crate::clock::current_time_millis() >= self.cutoff_ms
        {
            return Err(self.fail(Failure::Storage(
                StoreError::OperationDeadlineExceeded {
                    context: "remote UploadPart request original work cutoff",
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
        let finish =
            |preparation: RemoteStreamPartPreparation<'request, 'route>, value: T, decide: F| {
                let terminal = match preparation.prepare(primary, session) {
                    Ok(terminal) => terminal,
                    Err(failure) => {
                        return Err(pack(State::Preparing(Box::new(failure), value), decide)
                            .fail(Failure::Phase))
                    }
                };
                match terminal.finish_remote(primary, session, replicas, value) {
                    Ok(outcome) => Ok(RemoteStreamPartRequestStep::Complete(Box::new(outcome))),
                    Err(failure) => {
                        Err(pack(State::Finishing(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                }
            };
        let ready = match state {
            State::Inspect(waiting) => {
                let captured = match waiting.inspect_contender_remote(primary, session) {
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
                    return match captured.finish_remote(primary, session, replicas) {
                        Ok(after) => Ok(RemoteStreamPartRequestStep::Reinspect(pack(
                            State::Reinspect(Box::new(after)),
                            decide,
                        ))),
                        Err(failure) => {
                            Err(pack(State::Draining(Box::new(failure)), decide)
                                .fail(Failure::Phase))
                        }
                    };
                }
                match captured.waiting.reinspect_remote(primary, session) {
                    Ok(ready) => ready,
                    Err(failure) => {
                        return Err(pack(State::Refresh(failure.owner), decide)
                            .fail(Failure::Storage(failure.error)))
                    }
                }
            }
            State::Refresh(waiting) => match waiting.reinspect_remote(primary, session) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::Refresh(failure.owner), decide)
                        .fail(Failure::Storage(failure.error)))
                }
            },
            State::Reinspect(after) => match after.reinspect_remote(primary, session) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::ReinspectFailed(Box::new(failure)), decide)
                        .fail(Failure::Phase))
                }
            },
            State::ReinspectFailed(failure) => match failure.retry_remote(primary, session) {
                Ok(ready) => ready,
                Err(failure) => {
                    return Err(pack(State::ReinspectFailed(Box::new(failure)), decide)
                        .fail(Failure::Phase))
                }
            },
            State::Draining(failure) => {
                return match failure.retry_remote(primary, session, replicas) {
                    Ok(after) => Ok(RemoteStreamPartRequestStep::Reinspect(pack(
                        State::Reinspect(Box::new(after)),
                        decide,
                    ))),
                    Err(failure) => {
                        Err(pack(State::Draining(Box::new(failure)), decide).fail(Failure::Phase))
                    }
                };
            }
            State::Preparing(failure, value) => {
                return finish(failure.into_preparation(), value, decide)
            }
            State::Finishing(failure) => {
                return match failure.retry_remote(primary, session, replicas) {
                    Ok(outcome) => Ok(RemoteStreamPartRequestStep::Complete(Box::new(outcome))),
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
        let session_record = &ready.owner.snapshot.captured.snapshot.auth_snapshot.session;
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session_record.target
        else {
            unreachable!("part snapshot")
        };
        let upload_id = upload_id.clone();
        let session_id = session_record.session_id.clone();
        let input = crate::StreamPartFinalizeInput {
            upload_id: &upload_id,
            session_id: &session_id,
            part_number: *part_number,
            total_size: ready.logical().staged_size,
            payload_crc64: ready.logical().staged_payload_crc64,
        };
        let preparation = match ready.bind_remote_terminal(&input, checksum.as_ref()) {
            Ok(preparation) => preparation,
            Err(failure) => {
                return Err(pack(State::Inspect(Box::new(failure.owner.owner)), decide)
                    .fail(Failure::Storage(failure.error)))
            }
        };
        finish(preparation, value, decide)
    }
}

impl<'request, 'route, F, T, E> RemoteStreamPartRequestFailure<'request, 'route, F, T, E> {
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
                State::Preparing(failure, _) => Some(failure.error()),
                State::ReinspectFailed(failure) => Some(failure.error()),
                _ => unreachable!("phase retains its diagnostic"),
            },
        }
    }
    pub(in crate::node_runtime) fn retry_remote(
        mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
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
        self.request.advance_remote(primary, session, replicas)
    }
}
