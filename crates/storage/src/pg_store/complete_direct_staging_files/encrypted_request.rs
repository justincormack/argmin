// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bounded request-loop iteration. Logical inputs/callback and physical/command
//! custody remain together. A successful contender drain yields before inspecting
//! its winner; errors never trigger an internal retry or request-error remapping.
use super::*;
use contender::{DirectContenderDrainFailure, DirectContenderInspection};
use decision::EncryptedDirectDecisionError;
use installation::DirectRequestFinishFailure;

struct LogicalRequest<F> {
    input: crate::StreamPutCommitInput,
    decide: F,
}

enum State<'route> {
    Ready(Box<AcknowledgedEncryptedDirectPayload<'route>>),
    Captured(Box<DirectContenderInspection<'route>>),
    Draining(Box<DirectContenderDrainFailure<'route>>),
    Finishing(Box<DirectRequestFinishFailure<'route>>),
}

#[must_use]
pub(in crate::node_runtime) struct EncryptedDirectRequest<'route, F> {
    logical: Box<LogicalRequest<F>>,
    state: State<'route>,
}

#[must_use]
pub(in crate::node_runtime) enum EncryptedDirectRequestStep<'route, F> {
    Complete(Box<crate::FinalizeDirectPutObjectOutcome>),
    /// Only the captured contender completed. The same request must reinspect
    /// its winner and revalidate authority before another decision/effect.
    Reinspect(EncryptedDirectRequest<'route, F>),
}

impl<'route, F> EncryptedDirectRequestStep<'route, F> {
    /// A completed contender is not this request's success. Return its original
    /// owner separately so the caller must revalidate before continuing.
    pub(in crate::node_runtime) fn into_outcome_or_reinspection(
        self,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, EncryptedDirectRequest<'route, F>> {
        match self {
            Self::Complete(outcome) => Ok(*outcome),
            Self::Reinspect(request) => Err(request),
        }
    }
}

enum FailureState<'route, E> {
    Inspection(Box<AcknowledgedEncryptedDirectPayload<'route>>, Error),
    Capture(Box<DirectContenderInspection<'route>>, Error),
    Decision(
        Box<AcknowledgedEncryptedDirectPayload<'route>>,
        EncryptedDirectDecisionError<E>,
    ),
    Draining(Box<DirectContenderDrainFailure<'route>>),
    Finishing(Box<DirectRequestFinishFailure<'route>>),
}

#[must_use]
pub(in crate::node_runtime) struct EncryptedDirectRequestFailure<'route, F, E> {
    logical: Box<LogicalRequest<F>>,
    failure: Box<FailureState<'route, E>>,
}

type StepResult<'route, F, E> =
    Result<EncryptedDirectRequestStep<'route, F>, EncryptedDirectRequestFailure<'route, F, E>>;

#[derive(Clone, Copy)]
enum Primary<'call, 'admission> {
    Embedded(&'call EmbeddedPublicationSection<'admission>),
    Remote(
        &'call UnixStorageNodeClient,
        &'call UnixStorageNodeMetadataCommandSession,
    ),
}

impl<'route> AcknowledgedEncryptedDirectPayload<'route> {
    pub(in crate::node_runtime) fn into_request<F, E>(
        self,
        input: crate::StreamPutCommitInput,
        decide: F,
    ) -> EncryptedDirectRequest<'route, F>
    where
        F: FnMut(&crate::DirectPutCommitSnapshot) -> Result<(), E>,
    {
        EncryptedDirectRequest {
            logical: Box::new(LogicalRequest { input, decide }),
            state: State::Ready(Box::new(self)),
        }
    }
}

impl<'route, F, E> EncryptedDirectRequest<'route, F>
where
    F: FnMut(&crate::DirectPutCommitSnapshot) -> Result<(), E>,
{
    pub(in crate::node_runtime) fn advance_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> StepResult<'route, F, E> {
        self.advance_mixed(section, &[])
    }

    pub(in crate::node_runtime) fn advance_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        self.advance(Primary::Embedded(section), replicas)
    }

    pub(in crate::node_runtime) fn advance_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        self.advance(Primary::Remote(client, session), replicas)
    }

    fn advance(
        self,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        let Self { logical, state } = self;
        match state {
            State::Ready(payload) => {
                if payload.reinspect_prefix {
                    return logical.inspect(*payload, primary, replicas);
                }
                let captured = match primary {
                    Primary::Embedded(section) => payload.inspect_contender_embedded(section),
                    Primary::Remote(client, session) => {
                        payload.inspect_contender_remote(client, session)
                    }
                };
                match captured {
                    Ok(captured) => logical.select(captured, primary, replicas),
                    Err(failure) => {
                        let (payload, error) = failure.into_parts();
                        Err(logical.failed(FailureState::Inspection(payload, error)))
                    }
                }
            }
            State::Captured(captured) => logical.select(*captured, primary, replicas),
            State::Draining(failure) => {
                let result = match primary {
                    Primary::Embedded(section) => failure.retry_mixed(section, replicas),
                    Primary::Remote(client, session) => {
                        failure.retry_remote(client, session, replicas)
                    }
                };
                logical.drained(result)
            }
            State::Finishing(failure) => {
                let result = match primary {
                    Primary::Embedded(section) => failure.retry_mixed(section, replicas),
                    Primary::Remote(client, session) => {
                        failure.retry_remote(client, session, replicas)
                    }
                };
                logical.finished(result)
            }
        }
    }
}

impl<'route, F, E> EncryptedDirectRequestFailure<'route, F, E>
where
    F: FnMut(&crate::DirectPutCommitSnapshot) -> Result<(), E>,
{
    pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
        match self.failure.as_ref() {
            FailureState::Decision(_, EncryptedDirectDecisionError::Request(error)) => Some(error),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn storage_error(
        &self,
    ) -> Option<&(dyn std::error::Error + 'static)> {
        match self.failure.as_ref() {
            FailureState::Inspection(_, error)
            | FailureState::Capture(_, error)
            | FailureState::Decision(_, EncryptedDirectDecisionError::Storage(error)) => {
                Some(error)
            }
            FailureState::Draining(failure) => Some(failure.error()),
            FailureState::Finishing(failure) => Some(failure.error()),
            FailureState::Decision(_, EncryptedDirectDecisionError::Request(_)) => None,
        }
    }

    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> StepResult<'route, F, E> {
        self.retry_mixed(section, &[])
    }

    pub(in crate::node_runtime) fn retry_mixed(
        self,
        section: &EmbeddedPublicationSection<'_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        self.into_request().advance_mixed(section, replicas)
    }

    pub(in crate::node_runtime) fn retry_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        self.into_request()
            .advance_remote(client, session, replicas)
    }

    fn into_request(self) -> EncryptedDirectRequest<'route, F> {
        let state = match *self.failure {
            FailureState::Inspection(payload, _) | FailureState::Decision(payload, _) => {
                State::Ready(payload)
            }
            FailureState::Capture(captured, _) => State::Captured(captured),
            FailureState::Draining(failure) => State::Draining(failure),
            FailureState::Finishing(failure) => match failure.into_reinspection() {
                Ok(payload) => State::Ready(Box::new(payload)),
                Err(failure) => State::Finishing(Box::new(failure)),
            },
        };
        EncryptedDirectRequest {
            logical: self.logical,
            state,
        }
    }
}

impl<F> LogicalRequest<F> {
    fn failed<'route, E>(
        self: Box<Self>,
        failure: FailureState<'route, E>,
    ) -> EncryptedDirectRequestFailure<'route, F, E> {
        EncryptedDirectRequestFailure {
            logical: self,
            failure: Box::new(failure),
        }
    }

    fn drained<'route, E>(
        self: Box<Self>,
        result: Result<
            AcknowledgedEncryptedDirectPayload<'route>,
            DirectContenderDrainFailure<'route>,
        >,
    ) -> StepResult<'route, F, E> {
        match result {
            Ok(payload) => Ok(EncryptedDirectRequestStep::Reinspect(
                EncryptedDirectRequest {
                    logical: self,
                    state: State::Ready(Box::new(payload)),
                },
            )),
            Err(failure) => Err(self.failed(FailureState::Draining(Box::new(failure)))),
        }
    }

    fn finished<'route, E>(
        self: Box<Self>,
        result: Result<crate::FinalizeDirectPutObjectOutcome, DirectRequestFinishFailure<'route>>,
    ) -> StepResult<'route, F, E> {
        match result {
            Ok(outcome) => Ok(EncryptedDirectRequestStep::Complete(Box::new(outcome))),
            Err(failure) => Err(self.failed(FailureState::Finishing(Box::new(failure)))),
        }
    }
}

impl<F, E> LogicalRequest<F>
where
    F: FnMut(&crate::DirectPutCommitSnapshot) -> Result<(), E>,
{
    fn select<'route>(
        self: Box<Self>,
        captured: DirectContenderInspection<'route>,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        if captured.contender_id().is_none() {
            return match captured.into_clear_payload() {
                Ok(payload) => self.inspect(payload, primary, replicas),
                Err(failure) => {
                    let (captured, error) = failure.into_parts();
                    Err(self.failed(FailureState::Capture(captured, error)))
                }
            };
        }
        let drain = match primary {
            Primary::Embedded(section) => captured.into_embedded_drain(section),
            Primary::Remote(client, session) => captured.into_remote_drain(client, session),
        };
        let drain = match drain {
            Ok(drain) => drain,
            Err(failure) => {
                let (captured, error) = failure.into_parts();
                return Err(self.failed(FailureState::Capture(captured, error)));
            }
        };
        let result = match primary {
            Primary::Embedded(section) => drain.finish_mixed(section, replicas),
            Primary::Remote(client, session) => drain.finish_remote(client, session, replicas),
        };
        self.drained(result)
    }

    fn inspect<'route>(
        mut self: Box<Self>,
        payload: AcknowledgedEncryptedDirectPayload<'route>,
        primary: Primary<'_, '_>,
        replicas: &[&UnixStorageNodeClient],
    ) -> StepResult<'route, F, E> {
        let inspected = match primary {
            Primary::Embedded(section) => payload.inspect_embedded(section),
            Primary::Remote(client, session) => payload.inspect_remote(client, session),
        };
        let inspected = match inspected {
            Ok(inspected) => inspected,
            Err(failure) => {
                let (payload, error) = failure.into_parts();
                return Err(self.failed(FailureState::Inspection(payload, error)));
            }
        };
        let prepared = match primary {
            Primary::Embedded(section) => {
                inspected.prepare_terminal_embedded_if(section, &self.input, &mut self.decide)
            }
            Primary::Remote(client, session) => {
                inspected.prepare_terminal_remote_if(client, session, &self.input, &mut self.decide)
            }
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(failure) => {
                let (inspected, error) = failure.into_parts();
                return Err(self.failed(FailureState::Decision(
                    Box::new(inspected.discard_snapshot()),
                    error,
                )));
            }
        };
        let result = match primary {
            Primary::Embedded(section) => prepared.finish_mixed(section, replicas),
            Primary::Remote(client, session) => prepared.finish_remote(client, session, replicas),
        };
        self.finished(result)
    }
}
