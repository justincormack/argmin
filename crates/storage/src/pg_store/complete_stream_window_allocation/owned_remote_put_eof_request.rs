// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming EOF request adapter. Callers cannot replace the held section or
//! cohort between terminal attempts, nor turn them back into append custody.
use super::*;

type Decision<T> = (
    crate::StreamPutCommitInput,
    crate::CommittedObjectEncryption,
    T,
);
type Step<'route, F, T, E> =
    Result<RemotePutEofStep<'route, F, T>, Box<RemotePutEofFailure<'route, F, T, E>>>;

#[must_use]
pub(in crate::node_runtime) struct RemotePutEofRequest<'route, F, T> {
    request: RemoteStreamPutRequest<'route, F, T>,
    binding: RemoteEofSection<'route>,
}

#[must_use]
pub(in crate::node_runtime) enum RemotePutEofStep<'route, F, T> {
    Complete(Box<CompletedRemotePutEof<'route, T>>),
    Reinspect(Box<RemotePutEofRequest<'route, F, T>>),
}

#[must_use]
pub(in crate::node_runtime) struct RemotePutEofFailure<'route, F, T, E> {
    failure: RemoteStreamPutRequestFailure<'route, F, T, E>,
    binding: RemoteEofSection<'route>,
}

#[must_use = "publication has completed; only release of the original section remains"]
pub(in crate::node_runtime) struct CompletedRemotePutEof<'route, T> {
    outcome: crate::FinalizeStreamPutOutcome<T>,
    binding: RemoteEofSection<'route>,
}

#[must_use = "a failed section release does not undo the confirmed publication"]
pub(in crate::node_runtime) struct RemotePutEofReleaseFailure<T> {
    outcome: crate::FinalizeStreamPutOutcome<T>,
    error: StoreError,
}

impl<'route> PreparedRemotePutEof<'route> {
    pub(in crate::node_runtime) fn into_request<F, T, E>(
        self,
        decide: F,
    ) -> RemotePutEofRequest<'route, F, T>
    where
        F: FnMut(
            &crate::StreamPutFinalizeStorageSnapshot,
            &crate::ObjectEncryptionSubject,
        ) -> Result<Decision<T>, E>,
    {
        RemotePutEofRequest {
            request: self.snapshot.into_remote_request(decide),
            binding: self.binding,
        }
    }
}

impl<'route, F, T> RemotePutEofRequest<'route, F, T> {
    pub(in crate::node_runtime) fn advance<E>(self) -> Step<'route, F, T, E>
    where
        F: FnMut(
            &crate::StreamPutFinalizeStorageSnapshot,
            &crate::ObjectEncryptionSubject,
        ) -> Result<Decision<T>, E>,
    {
        let Self { request, binding } = self;
        let step = request.advance_remote(binding.client, &binding.session, &binding.replicas);
        binding.bind_step(step)
    }
}

impl<'route, F, T, E> RemotePutEofFailure<'route, F, T, E> {
    pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
        self.failure.request_error()
    }
    pub(in crate::node_runtime) fn storage_error(
        &self,
    ) -> Option<&(dyn std::error::Error + 'static)> {
        self.failure.storage_error()
    }
    pub(in crate::node_runtime) fn retry(self) -> Step<'route, F, T, E>
    where
        F: FnMut(
            &crate::StreamPutFinalizeStorageSnapshot,
            &crate::ObjectEncryptionSubject,
        ) -> Result<Decision<T>, E>,
    {
        let Self { failure, binding } = self;
        let step = failure.retry_remote(binding.client, &binding.session, &binding.replicas);
        binding.bind_step(step)
    }
}

impl<'route> RemoteEofSection<'route> {
    fn bind_step<F, T, E>(
        self,
        step: Result<
            RemoteStreamPutRequestStep<'route, F, T>,
            RemoteStreamPutRequestFailure<'route, F, T, E>,
        >,
    ) -> Step<'route, F, T, E> {
        match step {
            Ok(RemoteStreamPutRequestStep::Complete(outcome)) => Ok(RemotePutEofStep::Complete(
                Box::new(CompletedRemotePutEof {
                    outcome: *outcome,
                    binding: self,
                }),
            )),
            Ok(RemoteStreamPutRequestStep::Reinspect(request)) => {
                Ok(RemotePutEofStep::Reinspect(Box::new(RemotePutEofRequest {
                    request,
                    binding: self,
                })))
            }
            Err(failure) => Err(Box::new(RemotePutEofFailure {
                failure,
                binding: self,
            })),
        }
    }
}

impl<'route, F, T> RemotePutEofStep<'route, F, T> {
    pub(in crate::node_runtime) fn into_completed(
        self,
    ) -> Result<Box<CompletedRemotePutEof<'route, T>>, Box<RemotePutEofRequest<'route, F, T>>> {
        match self {
            Self::Complete(complete) => Ok(complete),
            Self::Reinspect(request) => Err(request),
        }
    }
}

impl<T> CompletedRemotePutEof<'_, T> {
    pub(in crate::node_runtime) fn release(
        self,
    ) -> Result<crate::FinalizeStreamPutOutcome<T>, Box<RemotePutEofReleaseFailure<T>>> {
        let Self { outcome, binding } = self;
        match binding.release() {
            Ok(()) => Ok(outcome),
            Err(error) => Err(Box::new(RemotePutEofReleaseFailure { outcome, error })),
        }
    }
}

impl<T> RemotePutEofReleaseFailure<T> {
    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_confirmed_outcome(
        self,
    ) -> crate::FinalizeStreamPutOutcome<T> {
        self.outcome
    }
}
