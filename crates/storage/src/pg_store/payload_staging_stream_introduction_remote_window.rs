// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming handoff on the original remote section. No replacement session,
//! independent window or refreshed deadline can be supplied by the caller.
use super::*;
use crate::node_runtime::pg_store::command_log::ParkedEmptyUploadPart;
use crate::node_runtime::pg_store::{
    AllocatedStreamWindow, ConfirmedStagingWindow, RemoteBoundStreamFileDispatch,
    RemoteStreamStagingFileWriter, StagingWindowConfirmationObservation, StreamStagingFileFailure,
    StreamWindowAllocationFailure,
};

#[must_use = "retains introduction custody, not physical-write permission"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionWindow<'route> {
    binding: RemoteStreamIntroductionBinding<'route>,
    window: ConfirmedStagingWindow<'route>,
}

pub(in crate::node_runtime::pg_store) struct ReleasedEmptyUploadPart<'route> {
    window: ConfirmedStagingWindow<'route>,
    expected: crate::types::ExpectedStreamAppendState,
    receipt: crate::node_client::CompletePrimaryReleaseReceipt,
}

impl<'route> ReleasedEmptyUploadPart<'route> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (
        ConfirmedStagingWindow<'route>,
        crate::types::ExpectedStreamAppendState,
        crate::node_client::CompletePrimaryReleaseReceipt,
    ) {
        (self.window, self.expected, self.receipt)
    }
}

#[must_use = "retains the introduced session when empty EOF cannot be parked"]
pub(in crate::node_runtime::pg_store) enum EmptyUploadPartParkFailure<'route> {
    WrongTarget(Box<WrongEmptyUploadPartTarget<'route>>),
    ReleaseUnconfirmed(Box<UnconfirmedStreamIntroductionRelease>),
}

type UnconfirmedIntroductionReleaseParts = (
    MetadataCommandId,
    (crate::BucketName, crate::ObjectKey, crate::SessionId),
    Error,
);

impl<'route> EmptyUploadPartParkFailure<'route> {
    pub(in crate::node_runtime::pg_store) fn into_unconfirmed_release_parts(
        self,
    ) -> Result<UnconfirmedIntroductionReleaseParts, Self> {
        let Self::ReleaseUnconfirmed(failure) = self else {
            return Err(self);
        };
        let UnconfirmedStreamIntroductionRelease { identity, error } = *failure;
        Ok((
            identity.id,
            (identity.bucket, identity.key, identity.session),
            error,
        ))
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &Error {
        match self {
            Self::WrongTarget(rejected) => &rejected.error,
            Self::ReleaseUnconfirmed(failure) => failure.error(),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_wrong_target(
        self,
    ) -> Result<Box<WrongEmptyUploadPartTarget<'route>>, Box<UnconfirmedStreamIntroductionRelease>>
    {
        match self {
            Self::WrongTarget(rejected) => Ok(rejected),
            Self::ReleaseUnconfirmed(failure) => Err(failure),
        }
    }
}

#[must_use = "the original primary section still needs confirmed release"]
pub(in crate::node_runtime::pg_store) struct WrongEmptyUploadPartTarget<'route> {
    window: RemoteStreamIntroductionWindow<'route>,
    error: Error,
}

impl WrongEmptyUploadPartTarget<'_> {
    pub(in crate::node_runtime::pg_store) fn into_cleanup(
        self,
    ) -> Result<ReleasedStreamIntroductionCleanup, Box<UnconfirmedStreamIntroductionRelease>> {
        self.window.close_for_cleanup()
    }
}

#[must_use = "release was confirmed; the exact introduction is available for cleanup"]
pub(in crate::node_runtime::pg_store) struct ReleasedStreamIntroductionCleanup(
    StreamIntroductionCleanupIdentity,
);

struct StreamIntroductionCleanupIdentity {
    id: MetadataCommandId,
    bucket: crate::BucketName,
    key: crate::ObjectKey,
    session: crate::SessionId,
}

impl StreamIntroductionCleanupIdentity {
    fn capture(window: &RemoteStreamIntroductionWindow<'_>) -> Self {
        let (bucket, key, session) = window.introduced_subject();
        Self {
            id: window.id(),
            bucket: bucket.clone(),
            key: key.clone(),
            session: session.clone(),
        }
    }

    fn subject(&self) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        (&self.bucket, &self.key, &self.session)
    }
}

impl ReleasedStreamIntroductionCleanup {
    pub(in crate::node_runtime::pg_store) fn introduction_id(&self) -> MetadataCommandId {
        self.0.id
    }

    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        self.0.subject()
    }
}

#[must_use = "release was not confirmed; only recovery identity is available"]
pub(in crate::node_runtime::pg_store) struct UnconfirmedStreamIntroductionRelease {
    identity: StreamIntroductionCleanupIdentity,
    error: Error,
}

impl UnconfirmedStreamIntroductionRelease {
    pub(in crate::node_runtime::pg_store) fn introduction_id(&self) -> MetadataCommandId {
        self.identity.id
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        self.identity.subject()
    }
}

/// Allocation and its original held section cannot be supplied independently
/// to the physical handoff. A failed handoff keeps allocation custody, never a
/// fresh allocator, and cannot dispatch shards.
#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionAllocation<'route> {
    client: &'route UnixStorageNodeClient,
    session: &'route UnixStorageNodeMetadataCommandSession,
    allocated: AllocatedStreamWindow<'route>,
}

#[must_use = "ciphertext stays bound to its confirmed allocation until it is staged"]
pub(in crate::node_runtime) struct PreparedRemoteFirstStreamSegment<'route> {
    allocation: RemoteStreamIntroductionAllocation<'route>,
    ciphertext: Vec<u8>,
}

/// A failed inspection or section release retains custody without granting
/// file-write authority or permitting allocation on another section.
#[must_use = "keeps the original allocation and its bound ciphertext"]
pub(in crate::node_runtime) struct RemoteFirstStreamFileHandoffFailure<'route> {
    allocation: StreamStagingFileFailure<'route>,
    ciphertext: Vec<u8>,
}

impl<'route> RemoteFirstStreamFileHandoffFailure<'route> {
    pub(in crate::node_runtime::pg_store) fn into_recovery_parts(
        self,
    ) -> (StreamStagingFileFailure<'route>, Vec<u8>) {
        (self.allocation, self.ciphertext)
    }

    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.allocation.error()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_custody(
        &self,
    ) -> (&StreamStagingFileFailure<'_>, &[u8]) {
        (&self.allocation, &self.ciphertext)
    }
}

impl<'route> PreparedRemoteFirstStreamSegment<'route> {
    pub(in crate::node_runtime) fn into_file_dispatch(
        self,
    ) -> Result<RemoteBoundStreamFileDispatch<'route>, RemoteFirstStreamFileHandoffFailure<'route>>
    {
        let Self {
            allocation,
            ciphertext,
        } = self;
        match allocation.bind_files() {
            Ok(writer) => Ok(RemoteBoundStreamFileDispatch::from_bound_allocation(
                writer, ciphertext,
            )),
            Err(allocation) => Err(RemoteFirstStreamFileHandoffFailure {
                allocation,
                ciphertext,
            }),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_segment(
        &self,
    ) -> &crate::StreamUploadSegmentRecord {
        self.allocation.segment()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_allocation(
        &self,
    ) -> &RemoteStreamIntroductionAllocation<'route> {
        &self.allocation
    }
}

#[must_use = "failed confirmation retains the original terminal owner"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionWindowFailure<'route> {
    terminal: Box<RemoteStreamIntroductionTerminal<'route>>,
    error: Error,
}

#[must_use = "the exact confirmed window remains in custody even before allocation"]
pub(in crate::node_runtime) enum RemoteFirstStreamSegmentFailure<'route, E> {
    BeforeAllocation(Box<RejectedFirstSegment<'route, E>>),
    Allocation(Box<AttemptedFirstSegment<'route>>),
}

#[must_use = "retains the attempted allocation and original ciphertext"]
pub(in crate::node_runtime) struct AttemptedFirstSegment<'route> {
    allocation: StreamWindowAllocationFailure<'route>,
    subject: StreamIntroductionCleanupIdentity,
    ciphertext: Vec<u8>,
}

pub(in crate::node_runtime::pg_store) type FirstAllocationRecoveryParts = (
    MetadataCommandId,
    (crate::BucketName, crate::ObjectKey, crate::SessionId),
    Option<[u8; 32]>,
    Vec<u8>,
    Error,
);

#[must_use = "retains the exact introduced session before any allocation"]
pub(in crate::node_runtime) struct RejectedFirstSegment<'route, E> {
    reason: FirstSegmentRejection<E>,
    window: RemoteStreamIntroductionWindow<'route>,
}

pub(in crate::node_runtime::pg_store) enum FirstSegmentRejection<E> {
    Preparation(E),
    Storage(Error),
}

impl<E> FirstSegmentRejection<E> {
    pub(in crate::node_runtime::pg_store) fn into_preparation(self) -> Result<E, Error> {
        match self {
            Self::Preparation(error) => Ok(error),
            Self::Storage(error) => Err(error),
        }
    }
}

pub(in crate::node_runtime::pg_store) type ClosedFirstSegmentRejection<E> = (
    FirstSegmentRejection<E>,
    Result<ReleasedStreamIntroductionCleanup, Box<UnconfirmedStreamIntroductionRelease>>,
);

impl AttemptedFirstSegment<'_> {
    pub(in crate::node_runtime::pg_store) fn into_recovery_parts(
        self,
    ) -> FirstAllocationRecoveryParts {
        let AttemptedFirstSegment {
            allocation,
            subject,
            ciphertext,
        } = self;
        let (request_sha256, error) = allocation.into_remote_diagnostic();
        (
            subject.id,
            (subject.bucket, subject.key, subject.session),
            request_sha256,
            ciphertext,
            error,
        )
    }
}

impl<'route, E> RemoteFirstStreamSegmentFailure<'route, E> {
    pub(in crate::node_runtime::pg_store) fn close_before_allocation(
        self,
    ) -> Result<ClosedFirstSegmentRejection<E>, Box<AttemptedFirstSegment<'route>>> {
        let rejected = match self {
            Self::BeforeAllocation(rejected) => rejected,
            Self::Allocation(attempt) => return Err(attempt),
        };
        let RejectedFirstSegment { reason, window } = *rejected;
        Ok((reason, window.close_for_cleanup()))
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn into_parts(
        self,
    ) -> (StreamWindowAllocationFailure<'route>, Option<E>) {
        match self {
            Self::BeforeAllocation(rejected) => {
                let (diagnostic, caller_error) = match rejected.reason {
                    FirstSegmentRejection::Preparation(error) => (
                        Error::Window("first segment preparation declined".into()),
                        Some(error),
                    ),
                    FirstSegmentRejection::Storage(error) => (error, None),
                };
                (
                    rejected.window.window.reject_allocation(diagnostic),
                    caller_error,
                )
            }
            Self::Allocation(custody) => (custody.allocation, None),
        }
    }
}

impl<'route> RemoteStreamIntroductionTerminal<'route> {
    pub(in crate::node_runtime) fn into_confirmed_window(
        self,
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        self.confirm_inner(
            #[cfg(test)]
            |_| {},
        )
    }

    fn confirm_inner(
        self,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        if let Err(error) = self.binding.require_valid() {
            return Err(RemoteStreamIntroductionWindowFailure {
                terminal: Box::new(self),
                error: error.into(),
            });
        }
        let Self { binding, terminal } = self;
        // The shared read reacquires the same primary session, requires confirmed
        // retirement, and compares the exact retained window and witness prefix.
        // Do not hold its session mutex across this call.
        match terminal.into_confirmed_window_remote(
            binding.client,
            binding.session,
            binding.deadline,
            #[cfg(test)]
            hook,
        ) {
            Ok(window) => Ok(RemoteStreamIntroductionWindow { binding, window }),
            Err(failure) => {
                let (terminal, error) = failure.into_parts();
                Err(RemoteStreamIntroductionWindowFailure {
                    terminal: Box::new(Self { binding, terminal }),
                    error,
                })
            }
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_confirm_window(
        self,
        hook: impl FnMut(&'static str),
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        self.confirm_inner(hook)
    }
}

impl<'route> RemoteStreamIntroductionWindow<'route> {
    fn reject_first_segment<E>(
        self,
        reason: FirstSegmentRejection<E>,
    ) -> RemoteFirstStreamSegmentFailure<'route, E> {
        RemoteFirstStreamSegmentFailure::BeforeAllocation(Box::new(RejectedFirstSegment {
            reason,
            window: self,
        }))
    }

    fn close_for_cleanup(
        self,
    ) -> Result<ReleasedStreamIntroductionCleanup, Box<UnconfirmedStreamIntroductionRelease>> {
        let result = self.release_introduction();
        let identity = StreamIntroductionCleanupIdentity::capture(&self);
        match result {
            Ok(_) => Ok(ReleasedStreamIntroductionCleanup(identity)),
            Err(error) => Err(Box::new(UnconfirmedStreamIntroductionRelease {
                identity,
                error,
            })),
        }
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.window.id()
    }
    pub(in crate::node_runtime) fn observation(&self) -> &StagingWindowConfirmationObservation {
        self.window.observation()
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), Error> {
        self.binding.require_valid()?;
        self.window.require_valid()
    }

    pub(in crate::node_runtime::pg_store) fn put_promotion_session(
        &self,
    ) -> Option<&crate::SessionId> {
        match &self.binding.first_append {
            crate::types::ExpectedStreamAppendState::PutObject { session, .. } => {
                Some(&session.session_id)
            }
            crate::types::ExpectedStreamAppendState::UploadPart { .. } => None,
        }
    }

    pub(in crate::node_runtime::pg_store) fn upload_part_promotion_session(
        &self,
    ) -> Option<&crate::SessionId> {
        match &self.binding.first_append {
            crate::types::ExpectedStreamAppendState::UploadPart { session, .. } => {
                Some(&session.session_id)
            }
            crate::types::ExpectedStreamAppendState::PutObject { .. } => None,
        }
    }

    pub(in crate::node_runtime::pg_store) fn introduced_session_id(&self) -> &crate::SessionId {
        self.introduced_subject().2
    }

    pub(in crate::node_runtime::pg_store) fn introduced_subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let session = self.binding.first_append.session();
        (&session.bucket, &session.key, &session.session_id)
    }

    /// Confirm peer teardown before a canceled promotion returns to its
    /// armed cleanup owner. This cannot reopen or substitute the section.
    pub(in crate::node_runtime::pg_store) fn release_canceled_promotion(
        &self,
    ) -> Result<(), Error> {
        self.release_introduction().map(drop)
    }

    pub(in crate::node_runtime::pg_store) fn park_empty_upload_part(
        self,
    ) -> Result<ParkedEmptyUploadPart, EmptyUploadPartParkFailure<'route>> {
        if self.upload_part_promotion_session().is_none() {
            return Err(EmptyUploadPartParkFailure::WrongTarget(Box::new(
                WrongEmptyUploadPartTarget {
                    window: self,
                    error: Error::Window("empty EOF requires an UploadPart introduction".into()),
                },
            )));
        }
        match self.release_introduction() {
            Ok(receipt) => Ok(ParkedEmptyUploadPart::from_released_introduction(
                ReleasedEmptyUploadPart {
                    window: self.window,
                    expected: self.binding.first_append,
                    receipt,
                },
            )),
            Err(error) => Err(EmptyUploadPartParkFailure::ReleaseUnconfirmed(Box::new(
                UnconfirmedStreamIntroductionRelease {
                    identity: StreamIntroductionCleanupIdentity::capture(&self),
                    error,
                },
            ))),
        }
    }

    fn release_introduction(
        &self,
    ) -> Result<crate::node_client::CompletePrimaryReleaseReceipt, Error> {
        self.require_valid()?;
        self.window
            .release_confirmed_primary(self.binding.session.borrow_complete_primary(
                self.binding.client,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                self.binding.deadline,
            )?)
    }

    /// Run the coordinator's encryption callback once on already-buffered
    /// plaintext, then allocate on the original held section. The callback
    /// must not reenter storage or wait for more request-body data.
    pub(in crate::node_runtime) fn prepare_and_allocate_first_segment<E>(
        self,
        logical_size: u64,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> Result<PreparedRemoteFirstStreamSegment<'route>, RemoteFirstStreamSegmentFailure<'route, E>>
    {
        use RemoteFirstStreamSegmentFailure as Failure;
        if let Err(error) = self.require_valid() {
            return Err(self.reject_first_segment(FirstSegmentRejection::Storage(error)));
        }
        let expected = &self.binding.first_append;
        let Some(prepared) = expected.with_segment_encryption_context(0, logical_size, prepare)
        else {
            let error = Error::Window("first segment requires retained stream target".into());
            return Err(self.reject_first_segment(FirstSegmentRejection::Storage(error)));
        };
        let (bytes, payload_crc64) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return Err(self.reject_first_segment(FirstSegmentRejection::Preparation(error)))
            }
        };
        if !expected
            .session()
            .encryption
            .segment_stored_size(logical_size)
            .is_some_and(|size| u64::try_from(bytes.len()) == Ok(size))
        {
            let error = Error::Window("first segment ciphertext length".into());
            return Err(self.reject_first_segment(FirstSegmentRejection::Storage(error)));
        }
        let crc = checksum::crc64::checksum(&bytes);
        // The callback and CRC may consume CPU time. Recheck the same
        // authority before passing the bytes to the consuming allocator.
        if let Err(error) = self.require_valid() {
            return Err(self.reject_first_segment(FirstSegmentRejection::Storage(error)));
        }
        self.allocate_segment_zero(logical_size, crc, payload_crc64, bytes)
            .map_err(Failure::Allocation)
    }

    /// The installed introduction supplies both the first window identity and
    /// the exact session/MPU comparison evidence. The request supplies only
    /// properties of the segment it is about to write.
    fn allocate_segment_zero(
        self,
        size: u64,
        segment_crc64: u64,
        payload_crc64: u64,
        ciphertext: Vec<u8>,
    ) -> Result<PreparedRemoteFirstStreamSegment<'route>, Box<AttemptedFirstSegment<'route>>> {
        let Self { binding, window } = self;
        let expected = &binding.first_append;
        let session = expected.session();
        let request = crate::PrepareStreamUploadSegmentAppendReq {
            session_id: session.session_id.clone(),
            segment_index: 0,
            size,
            segment_crc64,
            payload_crc64,
        };
        // The shared consuming allocator retains the exact session identity and
        // cutoff in its captured read, including on ambiguous transport failure.
        // Its failure owner cannot retry allocation or extract a fresh window.
        match window.allocate_stream_remote(binding.client, binding.session, &request, expected) {
            Ok(allocated) => Ok(PreparedRemoteFirstStreamSegment {
                allocation: RemoteStreamIntroductionAllocation {
                    client: binding.client,
                    session: binding.session,
                    allocated,
                },
                ciphertext,
            }),
            Err(allocation) => {
                let subject = StreamIntroductionCleanupIdentity {
                    id: allocation.id(),
                    bucket: session.bucket.clone(),
                    key: session.key.clone(),
                    session: request.session_id,
                };
                Err(Box::new(AttemptedFirstSegment {
                    allocation,
                    subject,
                    ciphertext,
                }))
            }
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn allocate_first_segment(
        self,
        size: u64,
        segment_crc64: u64,
        payload_crc64: u64,
    ) -> Result<RemoteStreamIntroductionAllocation<'route>, StreamWindowAllocationFailure<'route>>
    {
        self.allocate_segment_zero(size, segment_crc64, payload_crc64, Vec::new())
            .map(|prepared| prepared.allocation)
            .map_err(|attempt| attempt.allocation)
    }
}

impl<'route> RemoteStreamIntroductionAllocation<'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.allocated.id()
    }

    /// The shared owner revalidates under the original session and waits for
    /// explicit peer release acknowledgement before returning physical authority.
    fn bind_files(
        self,
    ) -> Result<RemoteStreamStagingFileWriter<'route>, StreamStagingFileFailure<'route>> {
        self.allocated
            .into_stream_file_writer_remote(self.client, self.session)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn into_file_dispatch(
        self,
    ) -> Result<RemoteStreamStagingFileWriter<'route>, StreamStagingFileFailure<'route>> {
        self.bind_files()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn segment(&self) -> &crate::StreamUploadSegmentRecord {
        self.allocated.segment()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<submission::ContextSubmissionObservation>) {
        self.allocated.test_binding_state()
    }
}

impl<'route> RemoteStreamIntroductionWindowFailure<'route> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (RemoteStreamIntroductionTerminal<'route>, Error) {
        (*self.terminal, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(self) -> RemoteStreamIntroductionTerminal<'route> {
        *self.terminal
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_window_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionWindow<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionWindowFailure<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionAllocation<'_> as NotClone<_>>::check;
        let _ = <PreparedRemoteFirstStreamSegment<'_> as NotClone<_>>::check;
        let _ = <RemoteFirstStreamFileHandoffFailure<'_> as NotClone<_>>::check;
        let _ = <RemoteBoundStreamFileDispatch<'_> as NotClone<_>>::check;
    }
}
