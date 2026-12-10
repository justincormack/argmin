// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request-owned append preparation through successor confirmation. The acknowledged
//! payload, admitted client and newly held section cannot be split by callers.

use super::{
    publication::{AcknowledgedStreamAppendPublication, RemoteStreamAppendTerminal},
    *,
};

#[path = "owned_remote_append_buffered.rs"]
mod buffered;
#[path = "owned_remote_append_finish.rs"]
mod finish;
#[cfg(any(test, feature = "test-hooks"))]
#[path = "fixture_worker.rs"]
mod fixture_worker;
#[path = "owned_remote_append_park.rs"]
mod park;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use buffered::RemoteUploadPartFirstBodyHandoff;
#[cfg(any(test, feature = "test-hooks"))]
pub use fixture_worker::TestRetainedUploadPartBody;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use fixture_worker::{BufferedAppendRecovery, RemotePartEofStopped};
pub(in crate::node_runtime::pg_store) use park::ParkedEmptyUploadPart;
pub(in crate::node_runtime::pg_store) use park::{
    DeclinedPartParkResult, DeclinedPartSnapshotPark,
};

struct AppendPrimary<'route> {
    client: &'route UnixStorageNodeClient,
    session: UnixStorageNodeMetadataCommandSession,
    expected: ExpectedStreamAppendState,
    appended_index: Option<u32>,
}

#[must_use = "retains the exact append and its preparation section"]
pub(in crate::node_runtime) struct OwnedRemoteAppendSubmission<'route> {
    submission: AcknowledgedStreamAppendSubmission<'route>,
    primary: AppendPrimary<'route>,
}

#[must_use = "retains the exact append publication and its preparation section"]
pub(in crate::node_runtime) struct OwnedRemoteAppendPublication<'route> {
    publication: AcknowledgedStreamAppendPublication<'route>,
    primary: AppendPrimary<'route>,
}

#[must_use]
pub(in crate::node_runtime) struct OwnedRemoteAppendPublicationFailure<'route> {
    submission: Box<OwnedRemoteAppendSubmission<'route>>,
    error: Error,
}

#[must_use = "keeps the confirmed publication and its original section until retirement"]
pub(in crate::node_runtime) struct OwnedRemoteAppendTerminal<'route> {
    terminal: RemoteStreamAppendTerminal<'route>,
    primary: AppendPrimary<'route>,
}

#[must_use = "keeps the confirmed successor with its original section"]
pub(in crate::node_runtime) struct OwnedRemoteAppendSuccessor<'route> {
    window: ConfirmedStagingWindow<'route>,
    primary: AppendPrimary<'route>,
}

#[must_use = "keeps the allocated successor, ciphertext and original section"]
pub(in crate::node_runtime) struct AllocatedRemoteAppendSuccessor<'route> {
    allocated: AllocatedStreamWindow<'route>,
    primary: AppendPrimary<'route>,
    ciphertext: Vec<u8>,
}

#[must_use = "retains failed allocation custody without reissuing allocation"]
pub(in crate::node_runtime) struct RemoteSuccessorAllocationFailure<'route, E> {
    custody: Box<FailedSuccessorAllocation<'route>>,
    ciphertext: Option<Vec<u8>>,
    error: RemoteSuccessorAllocationError<E>,
}

struct FailedSuccessorAllocation<'route> {
    successor: OwnedRemoteAppendSuccessor<'route>,
    phase: SuccessorAllocatorPhase,
}

enum SuccessorAllocatorPhase {
    BeforeAllocator,
    EnteredAllocator(Option<[u8; 32]>),
}

#[must_use = "retains successor allocation diagnostics without granting cleanup or retry"]
pub(in crate::node_runtime::pg_store) struct StoppedSuccessorAllocation<E> {
    anchor: MetadataCommandId,
    subject: finish::AppendSubject,
    next_index: Option<u32>,
    ciphertext: Option<Vec<u8>>,
    error: RemoteSuccessorAllocationError<E>,
    phase: SuccessorAllocatorPhase,
}

impl<E> StoppedSuccessorAllocation<E> {
    pub(in crate::node_runtime::pg_store) fn anchor_id(&self) -> MetadataCommandId {
        self.anchor
    }

    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let (bucket, key, session) = &self.subject;
        (bucket, key, session)
    }

    pub(in crate::node_runtime::pg_store) fn next_segment_index(&self) -> Option<u32> {
        self.next_index
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &RemoteSuccessorAllocationError<E> {
        &self.error
    }

    pub(in crate::node_runtime::pg_store) fn entered_allocator(&self) -> bool {
        matches!(self.phase, SuccessorAllocatorPhase::EnteredAllocator(_))
    }

    /// Match the encoded request when available; this proves neither its
    /// dispatch nor acceptance, and never recovers a physical-write grant.
    pub(in crate::node_runtime::pg_store) fn matches_attempt(
        &self,
        sha256: [u8; 32],
        ciphertext: &[u8],
    ) -> bool {
        matches!(self.phase, SuccessorAllocatorPhase::EnteredAllocator(Some(digest)) if digest == sha256)
            && self.ciphertext.as_deref() == Some(ciphertext)
    }
}

#[derive(Debug)]
pub(in crate::node_runtime) enum RemoteSuccessorAllocationError<E> {
    Prepare(E),
    Storage(Error),
}

impl<E> RemoteSuccessorAllocationFailure<'_, E> {
    fn into_recovery(self) -> StoppedSuccessorAllocation<E> {
        StoppedSuccessorAllocation {
            anchor: self.custody.successor.window.id(),
            subject: finish::append_subject(self.custody.successor.primary.expected.session()),
            next_index: self
                .custody
                .successor
                .primary
                .appended_index
                .and_then(|index| index.checked_add(1)),
            ciphertext: self.ciphertext,
            error: self.error,
            phase: self.custody.phase,
        }
    }

    pub(in crate::node_runtime) fn error(&self) -> &RemoteSuccessorAllocationError<E> {
        &self.error
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_custody(
        &self,
    ) -> (MetadataCommandId, Option<&[u8]>) {
        (
            self.custody.successor.window.id(),
            self.ciphertext.as_deref(),
        )
    }
}

#[must_use = "retains the owning phase and exact retry history"]
pub(in crate::node_runtime) struct OwnedRemoteAppendHandoffFailure<O, E> {
    owner: Box<O>,
    error: E,
}

impl<O, E> OwnedRemoteAppendHandoffFailure<O, E> {
    pub(in crate::node_runtime) fn error(&self) -> &E {
        &self.error
    }

    pub(in crate::node_runtime) fn into_owner(self) -> O {
        *self.owner
    }
}

impl<'route> AcknowledgedStreamStagingSegment<'route> {
    /// Resolve the object primary from the retained map. A preparation failure
    /// closes this read-only section and returns the acknowledged payload;
    /// after success every attempt uses the original preparation section.
    pub(in crate::node_runtime) fn prepare_owned_remote_append(
        self,
    ) -> Result<OwnedRemoteAppendSubmission<'route>, StreamAppendPreparationFailure<'route>> {
        let primary = (|| {
            let Custody::Remote(remote) = &self.custody else {
                return Err(Error::Window(
                    "owned append requires remote physical custody".into(),
                ));
            };
            let client = remote
                .writer
                .allocated
                .window
                .terminal
                .owner
                .route
                .remote_append_primary_client()?;
            let session = self.open_append_primary_session(client)?;
            Ok(AppendPrimary {
                client,
                session,
                expected: remote.writer.allocated.expected.clone(),
                appended_index: Some(remote.writer.allocated.segment.segment_index),
            })
        })();
        let primary = match primary {
            Ok(primary) => primary,
            Err(error) => {
                return Err(StreamAppendPreparationFailure {
                    custody: Box::new(self),
                    error,
                })
            }
        };
        let submission = self
            .prepare_append_remote(primary.client, &primary.session)?
            .into_submission();
        Ok(OwnedRemoteAppendSubmission {
            submission,
            primary,
        })
    }
}

impl<'route> OwnedRemoteAppendSubmission<'route> {
    pub(in crate::node_runtime) fn install(&mut self) -> Result<(), Error> {
        self.submission
            .install_remote(self.primary.client, &self.primary.session)
    }

    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<OwnedRemoteAppendPublication<'route>, OwnedRemoteAppendPublicationFailure<'route>>
    {
        let Self {
            submission,
            primary,
        } = self;
        match submission.into_publication() {
            Ok(publication) => Ok(OwnedRemoteAppendPublication {
                publication,
                primary,
            }),
            Err(failure) => {
                let (submission, error) = failure.into_parts();
                Err(OwnedRemoteAppendPublicationFailure {
                    submission: Box::new(Self {
                        submission: *submission,
                        primary,
                    }),
                    error,
                })
            }
        }
    }
}

impl<'route> OwnedRemoteAppendPublicationFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime) fn into_submission(self) -> OwnedRemoteAppendSubmission<'route> {
        *self.submission
    }
}

impl<'route> OwnedRemoteAppendPublication<'route> {
    pub(in crate::node_runtime) fn publish(&mut self) -> Result<(), FanoutError> {
        self.publication
            .publish_remote(self.primary.client, &self.primary.session)
    }

    pub(in crate::node_runtime) fn apply_remaining(&mut self) -> Result<(), FanoutError> {
        self.publication
            .apply_remaining_remote_cohort(self.primary.client, &self.primary.session)
    }

    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<OwnedRemoteAppendTerminal<'route>, OwnedRemoteAppendHandoffFailure<Self, FanoutError>>
    {
        let Self {
            publication,
            primary,
        } = self;
        match publication.into_remote_terminal() {
            Ok(terminal) => Ok(OwnedRemoteAppendTerminal { terminal, primary }),
            Err(failure) => {
                let (publication, error) = failure.into_parts();
                Err(OwnedRemoteAppendHandoffFailure {
                    owner: Box::new(Self {
                        publication: *publication,
                        primary,
                    }),
                    error,
                })
            }
        }
    }
}

impl<'route> OwnedRemoteAppendTerminal<'route> {
    pub(in crate::node_runtime) fn retire(&mut self) -> Result<(), CompleteRetirementSendError> {
        self.terminal
            .retire(self.primary.client, &self.primary.session)
    }

    pub(in crate::node_runtime) fn into_successor(
        self,
    ) -> Result<OwnedRemoteAppendSuccessor<'route>, OwnedRemoteAppendHandoffFailure<Self, Error>>
    {
        let Self { terminal, primary } = self;
        match terminal.into_confirmed_window(primary.client, &primary.session) {
            Ok(window) => Ok(OwnedRemoteAppendSuccessor { window, primary }),
            Err(failure) => {
                let (terminal, error) = failure.into_parts();
                Err(OwnedRemoteAppendHandoffFailure {
                    owner: Box::new(Self {
                        terminal: *terminal,
                        primary,
                    }),
                    error,
                })
            }
        }
    }
}

impl<'route> OwnedRemoteAppendSuccessor<'route> {
    pub(in crate::node_runtime) fn observation(&self) -> &StagingWindowConfirmationObservation {
        self.window.observation()
    }

    /// Encrypt already-buffered bytes for exactly the next segment. The
    /// original preparation section is still held, so this callback must not
    /// wait for body bytes or call back into storage.
    pub(in crate::node_runtime) fn prepare_and_allocate<E>(
        self,
        size: u64,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> Result<AllocatedRemoteAppendSuccessor<'route>, RemoteSuccessorAllocationFailure<'route, E>>
    {
        use RemoteSuccessorAllocationError as Failure;
        let fail = |successor, error, ciphertext| RemoteSuccessorAllocationFailure {
            custody: Box::new(FailedSuccessorAllocation {
                successor,
                phase: SuccessorAllocatorPhase::BeforeAllocator,
            }),
            ciphertext,
            error,
        };
        if let Err(error) = self.window.require_valid() {
            return Err(fail(self, Failure::Storage(error), None));
        }
        let Some(index) = self
            .primary
            .appended_index
            .and_then(|index| index.checked_add(1))
        else {
            return Err(fail(
                self,
                Failure::Storage(Error::Window("successor segment index overflow".into())),
                None,
            ));
        };
        let Some(prepared) = self
            .primary
            .expected
            .with_segment_encryption_context(index, size, prepare)
        else {
            return Err(fail(
                self,
                Failure::Storage(Error::Window(
                    "successor requires retained stream target".into(),
                )),
                None,
            ));
        };
        let (ciphertext, payload_crc64) = match prepared {
            Ok(payload) => payload,
            Err(error) => return Err(fail(self, Failure::Prepare(error), None)),
        };
        let session = self.primary.expected.session();
        if !session
            .encryption
            .segment_stored_size(size)
            .is_some_and(|stored| u64::try_from(ciphertext.len()) == Ok(stored))
        {
            return Err(fail(
                self,
                Failure::Storage(Error::Window("successor segment ciphertext length".into())),
                Some(ciphertext),
            ));
        }
        let request = crate::PrepareStreamUploadSegmentAppendReq {
            session_id: session.session_id.clone(),
            segment_index: index,
            size,
            segment_crc64: checksum::crc64::checksum(&ciphertext),
            payload_crc64,
        };
        let Self { window, primary } = self;
        match window.allocate_stream_remote(
            primary.client,
            &primary.session,
            &request,
            &primary.expected,
        ) {
            Ok(allocated) => Ok(AllocatedRemoteAppendSuccessor {
                allocated,
                primary,
                ciphertext,
            }),
            Err(StreamWindowAllocationFailure { custody, error }) => {
                Err(RemoteSuccessorAllocationFailure {
                    custody: Box::new(FailedSuccessorAllocation {
                        phase: SuccessorAllocatorPhase::EnteredAllocator(
                            custody.remote_request_sha256,
                        ),
                        successor: Self {
                            window: custody.window,
                            primary,
                        },
                    }),
                    error: Failure::Storage(error),
                    ciphertext: Some(ciphertext),
                })
            }
        }
    }
}

#[must_use = "retains the allocated successor, original section and its ciphertext"]
pub(in crate::node_runtime) struct RemoteSuccessorFileHandoffFailure<'route> {
    allocation: StreamStagingFileFailure<'route>,
    primary: AppendPrimary<'route>,
    ciphertext: Vec<u8>,
}

impl RemoteSuccessorFileHandoffFailure<'_> {
    fn into_recovery(self) -> buffered::StoppedStreamFileHandoff {
        let (anchor, (bucket, key), segment, error) = self.allocation.into_recovery_parts();
        buffered::StoppedStreamFileHandoff::new(
            anchor,
            bucket,
            key,
            segment,
            self.ciphertext,
            error,
        )
    }

    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.allocation.error()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_custody(&self) -> (MetadataCommandId, &[u8]) {
        (self.allocation.id(), &self.ciphertext)
    }
}

impl<'route> AllocatedRemoteAppendSuccessor<'route> {
    pub(in crate::node_runtime) fn into_file_dispatch(
        self,
    ) -> Result<RemoteBoundStreamFileDispatch<'route>, Box<RemoteSuccessorFileHandoffFailure<'route>>>
    {
        let Self {
            allocated,
            primary,
            ciphertext,
        } = self;
        match allocated.into_stream_file_writer_remote(primary.client, &primary.session) {
            Ok(writer) => Ok(RemoteBoundStreamFileDispatch::from_bound_allocation(
                writer, ciphertext,
            )),
            Err(allocation) => Err(Box::new(RemoteSuccessorFileHandoffFailure {
                allocation,
                primary,
                ciphertext,
            })),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_payload(
        &self,
    ) -> (&crate::StreamUploadSegmentRecord, &[u8]) {
        (&self.allocated.segment, &self.ciphertext)
    }
}
