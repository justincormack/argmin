// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Tie the remote owning submission to the frontend's one creation reservation.
//! Only classified installation can change its release responsibility.
use super::*;
use crate::cluster::CompleteFanoutRoute;
use crate::node_client::{UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession};
use crate::node_runtime::pg_store::{
    CompletePendingEvidence, CompletePendingRequest, RemoteStreamIntroductionPublication,
    RemoteStreamIntroductionSubmission, StagingWindowConfirmationError as Error,
    StreamIntroductionError,
};
use crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition;

#[path = "payload_staging_stream_introduction_remote_contender.rs"]
mod contender;
pub(in crate::node_runtime::pg_store) use contender::AuthorizedRemoteUploadPartIngress;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime::pg_store) use contender::RemoteIntroductionRequestFailure;
pub(in crate::node_runtime) use contender::RemoteIntroductionRunError;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use finish::StoppedRemoteIntroduction;
#[path = "payload_staging_stream_introduction_remote_finish.rs"]
mod finish;

/// Read-only ownership of one occupied current slot, tied to the original
/// waiting request, admitted route and held primary connection.
#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionContender<'request, 'admission, 'route> {
    scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    route: &'route CompleteFanoutRoute<'route>,
    client: &'route UnixStorageNodeClient,
    session: &'route UnixStorageNodeMetadataCommandSession,
    pending: CompletePendingEvidence,
    id: MetadataCommandId,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

impl RemoteStreamIntroductionContender<'_, '_, '_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.id
    }

    pub(in crate::node_runtime) fn publication_started(&self) -> bool {
        self.pending.publication_started()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bytes(&self) -> Vec<u8> {
        self.pending
            .context()
            .unwrap()
            .encode_command()
            .unwrap()
            .bytes()
            .to_vec()
    }

    pub(in crate::node_runtime) fn require_valid(&mut self) -> Result<(), StoreError> {
        self.scope.require_contender_capture()?;
        self.scope.introduction_subject_remote(self.route)?;
        require_contender_cutoff(self.route, self.deadline, self.cutoff)?;
        let _held = self.session.borrow_complete_primary(
            self.client,
            self.route.pg_id(),
            self.route.epoch(),
            self.deadline,
        )?;
        require_contender_cutoff(self.route, self.deadline, self.cutoff)
    }
}

fn require_contender_cutoff(
    route: &CompleteFanoutRoute<'_>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
) -> Result<(), StoreError> {
    route.require_valid()?;
    if Instant::now() >= deadline
        || crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms
    {
        return Err(StoreError::OperationDeadlineExceeded {
            context: "remote stream introduction contender cutoff",
        });
    }
    Ok(())
}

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
    pub(in crate::node_runtime) fn inspect_request_stream_introduction_contender_remote<
        'request,
        'admission,
    >(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
        client: &'route UnixStorageNodeClient,
        session: &'route UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        RemoteStreamIntroductionContender<'request, 'admission, 'route>,
        StreamIntroductionError,
    > {
        let (pending, deadline, cutoff) =
            self.read_request_stream_introduction_pending(scope, client, session)?;
        let id = pending.id().ok_or_else(|| {
            StreamIntroductionError::Installation(
                "remote stream introduction contender requires an occupied current slot".into(),
            )
        })?;
        Ok(RemoteStreamIntroductionContender {
            scope,
            route: self,
            client,
            session,
            pending,
            id,
            deadline,
            cutoff,
        })
    }

    fn read_request_stream_introduction_pending(
        &self,
        scope: &mut crate::cluster::StreamIntroductionScope<'_>,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        (
            CompletePendingEvidence,
            Instant,
            StorageRpcOperationDeadline,
        ),
        StreamIntroductionError,
    > {
        scope.require_contender_capture()?;
        scope.introduction_subject_remote(self)?;
        let (deadline, cutoff) = scope.contender_bounds();
        let deadline = self.window_confirmation_deadline(client, deadline)?;
        let (deadline, cutoff) = self.intersect_deadline(deadline, cutoff);
        let deadline = deadline.min(cutoff.local_deadline());
        require_contender_cutoff(self, deadline, cutoff)?;
        scope.begin_contender_attempt()?;
        let request = CompletePendingRequest::new(self.pg_id(), self.epoch(), self.topology())
            .map_err(|error| Error::Window(error.to_string()))?;
        let mut held =
            session.borrow_complete_primary(client, self.pg_id(), self.epoch(), deadline)?;
        require_contender_cutoff(self, deadline, cutoff)?;
        let pending = held.inspect_stream_introduction_pending(client, &request, cutoff)?;
        scope.introduction_subject_remote(self)?;
        require_contender_cutoff(self, deadline, cutoff)?;
        // The receiver rejects a historical slot rather than projecting it as
        // empty. Even an empty observation must go through a fresh decision.
        Ok((pending, deadline, cutoff))
    }

    pub(in crate::node_runtime) fn prepare_request_stream_introduction_remote_if<'request, T, E>(
        &'route self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'_>,
        client: &'route UnixStorageNodeClient,
        session: &'route UnixStorageNodeMetadataCommandSession,
        cleanup_after: Option<u64>,
        deadline: Instant,
        decide: impl FnOnce(super::decision::StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<
        Result<(RemoteRequestStreamIntroduction<'request, 'route>, T), E>,
        StreamIntroductionError,
    > {
        scope.require_contender_capture()?;
        let (request, proof, custody) = scope.introduction_subject_remote(self)?;
        let prepared = self.prepare_stream_introduction_decision_bounded(
            client,
            session,
            (request, cleanup_after),
            (proof, scope.authorized_upload()),
            (
                deadline,
                StorageRpcOperationDeadline::from_instant(deadline),
            ),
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
        scope.require_contender_capture()?;
        crate::cluster::StreamIntroductionScope::require_authorized_upload(
            scope.authorized_upload(),
            match &precondition {
                StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } => {
                    Some(expected_upload)
                }
                _ => None,
            },
        )?;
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
    fn staging_stream_introduction_remote_contender_holder_is_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionContender<'_, '_, '_> as NotClone<_>>::check;
    }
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
