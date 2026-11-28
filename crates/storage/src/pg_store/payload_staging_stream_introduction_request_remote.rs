// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Tie the remote owning submission to the frontend's one creation reservation.
//! Only classified installation can change its release responsibility.
use super::*;
use crate::cluster::CompleteFanoutRoute;
use crate::node_client::{UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession};
use crate::node_runtime::pg_store::{
    RemoteStreamIntroductionPublication, RemoteStreamIntroductionSubmission,
    StagingWindowConfirmationError as Error,
};
use crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition;

#[path = "payload_staging_stream_introduction_remote_finish.rs"]
mod finish;

#[must_use]
pub(in crate::node_runtime) struct RemoteRequestStreamIntroduction<'request, 'route> {
    submission: RemoteStreamIntroductionSubmission<'route>,
    binding: Binding<'request>,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteRequestStreamIntroductionFailure<'request, 'route> {
    owner: Box<RemoteRequestStreamIntroduction<'request, 'route>>,
    error: Error,
}

impl<'route> CompleteFanoutRoute<'route> {
    pub(in crate::node_runtime) fn prepare_request_stream_introduction_remote_if<'request, T, E>(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'_>,
        client: &'route UnixStorageNodeClient,
        session: &'route UnixStorageNodeMetadataCommandSession,
        cleanup_after: Option<u64>,
        deadline: Instant,
        decide: impl FnOnce(super::decision::StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<Result<(RemoteRequestStreamIntroduction<'request, 'route>, T), E>, Error> {
        let (request, proof, custody) = scope.introduction_subject_remote(self)?;
        let prepared = self.prepare_stream_introduction_decision_if(
            client,
            session,
            (request, cleanup_after),
            proof,
            deadline,
            decide,
        )?;
        let (prepared, value) = match prepared {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        };
        let binding = custody.claim()?;
        Ok(Ok((
            RemoteRequestStreamIntroduction {
                submission: prepared.into_submission(),
                binding,
            },
            value,
        )))
    }
    pub(in crate::node_runtime) fn prepare_request_stream_introduction_remote<'request>(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'_>,
        client: &'route UnixStorageNodeClient,
        session: &'route UnixStorageNodeMetadataCommandSession,
        precondition: StorageRpcCreateStreamUploadPrecondition,
        cleanup_after: Option<u64>,
        deadline: Instant,
    ) -> Result<RemoteRequestStreamIntroduction<'request, 'route>, Error> {
        let (request, proof, custody) = scope.introduction_subject_remote(self)?;
        // Preparation is read-only. A lost/invalid reply closes its parked
        // session, but cannot install a command or take creation-proof custody.
        let prepared = self.prepare_stream_introduction_remote(
            client,
            session,
            (request, precondition, cleanup_after),
            proof,
            deadline,
        )?;
        let binding = custody.claim()?;
        Ok(RemoteRequestStreamIntroduction {
            submission: prepared.into_submission(),
            binding,
        })
    }
}

impl<'request, 'route> RemoteRequestStreamIntroduction<'request, 'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.submission.id()
    }
    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        self.submission.installation()
    }
    pub(in crate::node_runtime) fn install(&mut self) -> Result<(), Error> {
        // Arm before entering the transport owner, including all unwind paths.
        // Only a definitive NotSent/no-acceptance result can undo this attempt.
        let attempt = self.binding.begin();
        let result = self.submission.install();
        attempt.finish(self.submission.installation());
        result
    }
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<
        RemoteStreamIntroductionPublication<'route>,
        RemoteRequestStreamIntroductionFailure<'request, 'route>,
    > {
        if self.binding.custody.state.get() != State::Installed {
            return Err(RemoteRequestStreamIntroductionFailure {
                owner: Box::new(self),
                error: Error::Window(
                    "remote request introduction requires confirmed installation".into(),
                ),
            });
        }
        match self.submission.into_publication() {
            Ok(publication) => Ok(publication),
            Err(failure) => {
                let error = Error::Window(failure.error().to_string());
                Err(RemoteRequestStreamIntroductionFailure {
                    owner: Box::new(Self {
                        submission: failure.into_submission(),
                        binding: self.binding,
                    }),
                    error,
                })
            }
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        self.submission.test_bounds()
    }
}

impl<'request, 'route> RemoteRequestStreamIntroductionFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_introduction(
        self,
    ) -> RemoteRequestStreamIntroduction<'request, 'route> {
        *self.owner
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_request_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteRequestStreamIntroduction<'_, '_> as NotClone<_>>::check;
        let _ = <RemoteRequestStreamIntroductionFailure<'_, '_> as NotClone<_>>::check;
    }
}
