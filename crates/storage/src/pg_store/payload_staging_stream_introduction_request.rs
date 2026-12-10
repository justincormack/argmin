// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request release responsibility advances with the owning installation, even
//! through unwind. Neither a raw proof nor a caller-selected decision escapes.
use super::*;
use publication::StreamIntroductionPublication;
use std::cell::Cell;

#[path = "payload_staging_stream_introduction_contender.rs"]
mod contender;
#[path = "payload_staging_stream_introduction_decision.rs"]
mod decision;
pub(in crate::node_runtime) use contender::StreamIntroductionPendingCapture;
#[path = "payload_staging_stream_introduction_finish.rs"]
mod finish;
#[path = "payload_staging_stream_introduction_request_remote.rs"]
mod remote_request;
pub(in crate::node_runtime) use decision::StreamIntroductionRequestFacts;
pub(in crate::node_runtime) use decision::StreamIntroductionRequestSnapshot;
pub(in crate::node_runtime::pg_store) use remote_request::AuthorizedRemoteUploadPartIngress;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime::pg_store) use remote_request::RemoteIntroductionRequestFailure;
pub(in crate::node_runtime) use remote_request::RemoteIntroductionRunError;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use remote_request::StoppedRemoteIntroduction;

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum State {
    #[default]
    Unbound,
    NoAcceptance,
    Unconfirmed,
    Installed,
}

#[derive(Default)]
pub(crate) struct StreamIntroductionRequestCustody {
    state: Cell<State>,
    preserves_release_failure: bool,
}
impl StreamIntroductionRequestCustody {
    pub(crate) fn new(preserves_release_failure: bool) -> Self {
        Self {
            preserves_release_failure,
            ..Self::default()
        }
    }

    pub(crate) fn can_detach_unaccepted(&self) -> bool {
        self.preserves_release_failure && self.may_release()
    }

    pub(in crate::node_runtime::pg_store) fn installation(&self) -> StreamIntroductionInstallation {
        match self.state.get() {
            State::Unbound | State::NoAcceptance => {
                StreamIntroductionInstallation::NoAcceptanceObserved
            }
            State::Unconfirmed => StreamIntroductionInstallation::Unconfirmed,
            State::Installed => StreamIntroductionInstallation::Installed,
        }
    }

    pub(crate) fn engaged(&self) -> bool {
        self.state.get() != State::Unbound
    }
    pub(crate) fn may_release(&self) -> bool {
        matches!(self.state.get(), State::Unbound | State::NoAcceptance)
    }
    fn claim(&self) -> Result<Binding<'_>, StoreError> {
        if self.engaged() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream creation request already owns an introduction",
            });
        }
        self.state.set(State::NoAcceptance);
        Ok(Binding { custody: self })
    }
}

struct Binding<'a> {
    custody: &'a StreamIntroductionRequestCustody,
}
struct Attempt<'a> {
    custody: &'a StreamIntroductionRequestCustody,
    previous: State,
}
impl Binding<'_> {
    fn begin(&self) -> Attempt<'_> {
        let previous = self.custody.state.get();
        if previous != State::Installed {
            self.custody.state.set(State::Unconfirmed);
        }
        Attempt {
            custody: self.custody,
            previous,
        }
    }
}
impl Attempt<'_> {
    fn finish(self, observed: StreamIntroductionInstallation) {
        self.custody.state.set(match (self.previous, observed) {
            (State::Installed, _) | (_, StreamIntroductionInstallation::Installed) => {
                State::Installed
            }
            (State::Unconfirmed, _) | (_, StreamIntroductionInstallation::Unconfirmed) => {
                State::Unconfirmed
            }
            _ => State::NoAcceptance,
        });
    }
}

#[must_use]
pub(in crate::node_runtime) struct RequestStreamIntroduction<'request, 'section, 'route> {
    captured: CapturedStreamIntroduction<'section, 'route>,
    binding: Binding<'request>,
}
#[must_use]
pub(in crate::node_runtime) struct RequestStreamIntroductionFailure<'request, 'section, 'route> {
    owner: Box<RequestStreamIntroduction<'request, 'section, 'route>>,
    error: StreamIntroductionError,
}

impl<'route> EmbeddedPublicationSection<'route> {
    pub(in crate::node_runtime) fn prepare_request_stream_introduction<'request, 'section>(
        &'section self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'_>,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
    ) -> Result<RequestStreamIntroduction<'request, 'section, 'route>, StreamIntroductionError>
    {
        crate::cluster::StreamIntroductionScope::require_authorized_upload(
            scope.authorized_upload(),
            match precondition {
                CreateStreamUploadPrecondition::UploadPart { expected_upload } => {
                    Some(expected_upload)
                }
                _ => None,
            },
        )?;
        let (request, proof, custody) = scope.introduction_subject(self)?;
        let captured =
            self.prepare_stream_introduction(request, precondition, cleanup_after, proof)?;
        let binding = custody.claim()?;
        Ok(RequestStreamIntroduction { captured, binding })
    }
}

impl<'request, 'section, 'route> RequestStreamIntroduction<'request, 'section, 'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.captured.id()
    }
    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        self.captured.installation()
    }
    pub(in crate::node_runtime) fn install(&mut self) -> Result<(), StreamIntroductionError> {
        let attempt = self.binding.begin();
        let result = self.captured.install();
        attempt.finish(self.captured.installation());
        result
    }
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<
        StreamIntroductionPublication<'section, 'route>,
        RequestStreamIntroductionFailure<'request, 'section, 'route>,
    > {
        if self.binding.custody.state.get() != State::Installed {
            return Err(RequestStreamIntroductionFailure {
                owner: Box::new(self),
                error: StreamIntroductionError::Installation(
                    "request introduction requires confirmed installation".into(),
                ),
            });
        }
        match self.captured.into_publication() {
            Ok(publication) => Ok(publication),
            Err(failure) => {
                let error = StreamIntroductionError::Installation(failure.error().to_string());
                Err(RequestStreamIntroductionFailure {
                    owner: Box::new(Self {
                        captured: failure.into_introduction(),
                        binding: self.binding,
                    }),
                    error,
                })
            }
        }
    }
}
impl<'request, 'section, 'route> RequestStreamIntroductionFailure<'request, 'section, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StreamIntroductionError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_introduction(
        self,
    ) -> RequestStreamIntroduction<'request, 'section, 'route> {
        *self.owner
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staging_stream_introduction_request_unwind_history_never_resets() {
        let custody = StreamIntroductionRequestCustody::default();
        let binding = custody.claim().unwrap();
        assert!(custody.may_release());
        assert!(custody.claim().is_err());
        let _unfinished = binding.begin();
        assert!(!custody.may_release());
        binding
            .begin()
            .finish(StreamIntroductionInstallation::NoAcceptanceObserved);
        assert!(!custody.may_release());
        binding
            .begin()
            .finish(StreamIntroductionInstallation::Installed);
        binding
            .begin()
            .finish(StreamIntroductionInstallation::Unconfirmed);
        assert!(custody.state.get() == State::Installed);
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <StreamIntroductionRequestCustody as NotClone<_>>::check;
        let _ = <RequestStreamIntroduction<'_, '_, '_> as NotClone<_>>::check;
        let _ = <finish::StreamIntroductionFinishFailure<'_, '_, '_> as NotClone<_>>::check;
    }
}
