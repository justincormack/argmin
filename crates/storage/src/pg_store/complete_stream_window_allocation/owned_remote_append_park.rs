// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A request can wait for more body data only after the peer confirms release
//! of the append section. A parked successor has no live transport capability.

use super::buffered::{
    BoundedSuccessorAppendFailure, BufferedRemoteAppendReopen, RequestStoppedAppend,
    StoppedStreamFileHandoff,
};
use super::*;
#[path = "owned_remote_put_abort.rs"]
mod abort;
#[cfg(test)]
pub(super) use abort::{ConfirmedRemotePartAbort, RemotePartAbortRequestFailure};
pub(in crate::node_runtime::pg_store) use abort::{
    DeclinedPartParkResult, DeclinedPartSnapshotPark,
};
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use abort::{RemotePartEofRequestError, RemotePartEofStopped};
#[path = "owned_remote_put_eof_request.rs"]
mod request;

struct ParkedSuccessorState {
    terminal: ParkedAppendTerminalEvidence,
    read: CapturedWindowRead,
    route_identity: crate::cluster::ParkedAppendRouteIdentity,
    id: MetadataCommandId,
    expected: ExpectedStreamAppendState,
    appended_index: Option<u32>,
}

#[must_use = "retains the confirmed successor without a held section"]
pub(in crate::node_runtime) struct ParkedRemoteAppendSuccessor {
    state: ParkedSuccessorState,
    released: crate::node_client::CompletePrimaryReleaseReceipt,
}

#[must_use = "retains the confirmed UploadPart introduction at EOF"]
pub(in crate::node_runtime::pg_store) struct ParkedEmptyUploadPart(ParkedRemoteAppendSuccessor);

#[must_use = "parked UploadPart custody cannot be used for streamed PutObject"]
pub(in crate::node_runtime::pg_store) struct ParkedUploadPartBody(ParkedRemoteAppendSuccessor);

#[must_use = "EOF consumes body custody and cannot restore append authority"]
pub(in crate::node_runtime::pg_store) struct ParkedUploadPartEof {
    parked: ParkedRemoteAppendSuccessor,
    size: u64,
    crc64: u64,
}

impl ParkedUploadPartBody {
    pub(super) fn from_buffered(parked: ParkedRemoteAppendSuccessor) -> Self {
        Self(parked)
    }

    pub(in crate::node_runtime::pg_store) fn next_buffered_segment(
        &self,
    ) -> Option<(&crate::SessionId, u32)> {
        self.0.next_buffered_segment()
    }

    pub(in crate::node_runtime::pg_store) fn observation(
        &self,
    ) -> &StagingWindowConfirmationObservation {
        self.0.observation()
    }

    pub(in crate::node_runtime::pg_store) fn into_eof(
        self,
        size: u64,
        crc64: u64,
    ) -> ParkedUploadPartEof {
        ParkedUploadPartEof {
            parked: self.0,
            size,
            crc64,
        }
    }

    pub(in crate::node_runtime::pg_store) fn append_buffered_bounded<'route, F, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
        size: u64,
        prepare: F,
    ) -> Result<Self, UploadPartBufferedFailure<'route, F, E>>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        self.0
            .append_buffered_bounded(admission, size, prepare)
            .map(Self)
            .map_err(UploadPartBufferedFailure)
    }
}

#[must_use]
pub(in crate::node_runtime::pg_store) struct UploadPartBufferedFailure<'route, F, E>(
    BoundedSuccessorAppendFailure<'route, F, E>,
);

impl<'route, F, E> UploadPartBufferedFailure<'route, F, E> {
    pub(in crate::node_runtime::pg_store) fn into_reopen(
        self,
    ) -> Result<UploadPartBufferedReopen<F>, Self> {
        self.0
            .into_reopen()
            .map(UploadPartBufferedReopen)
            .map_err(Self)
    }

    pub(in crate::node_runtime::pg_store) fn into_stop(
        self,
    ) -> Result<RequestStoppedAppend<'route>, Self> {
        self.0.into_stop().map_err(Self)
    }

    pub(in crate::node_runtime::pg_store) fn into_allocation_failure(
        self,
    ) -> Result<Box<StoppedSuccessorAllocation<E>>, Self> {
        self.0.into_allocation_failure().map_err(Self)
    }

    pub(in crate::node_runtime::pg_store) fn into_file_handoff_failure(
        self,
    ) -> Result<Box<StoppedStreamFileHandoff>, Self> {
        self.0.into_file_handoff_failure().map_err(Self)
    }

    pub(in crate::node_runtime::pg_store) fn into_unconfirmed_park(
        self,
    ) -> Result<Box<RemoteAppendParkFailure>, Self> {
        match self.0 {
            BoundedSuccessorAppendFailure::Park(failure) => Ok(failure),
            other => Err(Self(other)),
        }
    }
}

#[must_use = "explicit reopen retains the original uncalled UploadPart body callback"]
pub(in crate::node_runtime::pg_store) struct UploadPartBufferedReopen<F>(
    Box<BufferedRemoteAppendReopen<F>>,
);

impl<F> UploadPartBufferedReopen<F> {
    pub(in crate::node_runtime::pg_store) fn error(&self) -> &Error {
        self.0.error()
    }

    pub(in crate::node_runtime::pg_store) fn retry<'route, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
    ) -> Result<ParkedUploadPartBody, UploadPartBufferedFailure<'route, F, E>>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        self.0
            .retry_bounded(admission)
            .map(ParkedUploadPartBody)
            .map_err(UploadPartBufferedFailure)
    }
}

impl ParkedEmptyUploadPart {
    pub(super) fn subject(&self) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let session = self.0.state.expected.session();
        (&session.bucket, &session.key, &session.session_id)
    }

    pub(super) fn introduction_id(&self) -> MetadataCommandId {
        self.0.state.id
    }

    #[cfg(test)]
    pub(super) fn abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'_>> {
        self.0.abort_upload_part(admission)
    }

    pub(in crate::node_runtime::pg_store) fn into_eof(self) -> ParkedUploadPartEof {
        ParkedUploadPartEof {
            parked: self.0,
            size: 0,
            crc64: checksum::crc64::checksum(&[]),
        }
    }

    pub(in crate::node_runtime::pg_store) fn from_released_introduction(
        introduction: crate::node_runtime::pg_store::payload_staging::ReleasedEmptyUploadPart<'_>,
    ) -> Self {
        let (window, expected, released) = introduction.into_parts();
        let id = window.id();
        let ConfirmedStagingWindow { terminal, read } = window;
        let route_identity = terminal.owner.route.parked_append_identity();
        Self(ParkedRemoteAppendSuccessor {
            state: ParkedSuccessorState {
                terminal: terminal.into_parked_append_terminal(),
                read,
                route_identity,
                id,
                expected,
                appended_index: None,
            },
            released,
        })
    }
}

#[must_use = "release was not confirmed; this does not authorize a body wait or reopen"]
pub(in crate::node_runtime) struct RemoteAppendParkFailure {
    state: ParkedSuccessorState,
    error: Error,
}

#[must_use = "retains the same detached successor after a read-only resume failure"]
pub(in crate::node_runtime) struct RemoteAppendResumeFailure {
    parked: Box<ParkedRemoteAppendSuccessor>,
    error: Error,
}

#[must_use = "retains parked EOF custody without restoring append authority"]
pub(in crate::node_runtime) struct RemotePutEofReopenFailure {
    failure: RemoteAppendResumeFailure,
}

impl RemotePutEofReopenFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePutEof<'_>, Self> {
        self.failure.into_parked().reopen_put_eof(admission)
    }

    pub(in crate::node_runtime) fn reopen_abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<abort::ReopenedRemotePutAbort<'_>, abort::RemotePutAbortReopenFailure> {
        self.failure.into_parked().reopen_put_abort(admission)
    }
}

#[must_use = "EOF retains the exact reopened primary section and has no append entry point"]
pub(in crate::node_runtime) struct ReopenedRemotePutEof<'route>(OwnedRemoteAppendSuccessor<'route>);

#[must_use = "the read-only finalization snapshot and its original session stay together"]
pub(in crate::node_runtime) struct PreparedRemotePutEof<'route> {
    snapshot: PreparedStreamPutSnapshot<'route>,
    binding: RemoteEofSection<'route>,
}

struct RemoteEofSection<'route> {
    client: &'route UnixStorageNodeClient,
    session: UnixStorageNodeMetadataCommandSession,
    replicas: Vec<&'route UnixStorageNodeClient>,
    id: MetadataCommandId,
    deadline: Instant,
}

impl<'route> RemoteEofSection<'route> {
    fn capture_replicas(
        window: &ConfirmedStagingWindow<'route>,
    ) -> Result<Vec<&'route UnixStorageNodeClient>, StoreError> {
        let route = &window.terminal.owner.route;
        route
            .nodes()
            .filter(|&node| node != route.primary())
            .map(|node| route.remote_append_member_client(node))
            .collect()
    }

    fn release(self) -> Result<(), StoreError> {
        self.session
            .borrow_complete_primary(
                self.client,
                self.id.pg_id(),
                self.id.cluster_epoch(),
                self.deadline,
            )?
            .release_until()
    }
}

#[must_use = "snapshot failure retains the EOF owner on the original section"]
pub(in crate::node_runtime) struct RemotePutEofSnapshotFailure<'route> {
    eof: Box<ReopenedRemotePutEof<'route>>,
    error: Error,
}

impl<'route> ReopenedRemotePutEof<'route> {
    pub(in crate::node_runtime) fn prepare_snapshot(
        self,
    ) -> Result<PreparedRemotePutEof<'route>, RemotePutEofSnapshotFailure<'route>> {
        let Self(OwnedRemoteAppendSuccessor { window, primary }) = self;
        let fail = |window, primary, error| RemotePutEofSnapshotFailure {
            eof: Box::new(Self(OwnedRemoteAppendSuccessor { window, primary })),
            error,
        };
        let expected = match window
            .read
            .stream_put_eof_expected(window.terminal.owner.route.topology(), &primary.expected)
        {
            Ok(expected) => expected,
            Err(error) => return Err(fail(window, primary, error)),
        };
        let replicas = match RemoteEofSection::capture_replicas(&window) {
            Ok(replicas) => replicas,
            Err(error) => return Err(fail(window, primary, error.into())),
        };
        let id = window.id();
        let deadline = window
            .read
            .deadline()
            .min(window.terminal.owner.work_deadline());
        match window.prepare_stream_put_remote(primary.client, &primary.session, &expected) {
            Ok(snapshot) => Ok(PreparedRemotePutEof {
                snapshot,
                binding: RemoteEofSection {
                    client: primary.client,
                    session: primary.session,
                    replicas,
                    id,
                    deadline,
                },
            }),
            Err(failure) => {
                let (window, error) = failure.into_parts();
                Err(fail(window, primary, error))
            }
        }
    }
}

impl<'route> RemotePutEofSnapshotFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn retry(self) -> Result<PreparedRemotePutEof<'route>, Self> {
        self.eof.prepare_snapshot()
    }

    pub(in crate::node_runtime) fn into_abort(self) -> abort::ReopenedRemotePutAbort<'route> {
        abort::ReopenedRemotePutAbort::from_eof(*self.eof)
    }
}

impl PreparedRemotePutEof<'_> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_snapshot(
        &self,
    ) -> &crate::StreamPutFinalizeStorageSnapshot {
        self.snapshot.test_snapshot()
    }
}

impl RemoteAppendResumeFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime) fn into_parked(self) -> ParkedRemoteAppendSuccessor {
        *self.parked
    }
}

impl<'route> OwnedRemoteAppendSuccessor<'route> {
    /// Release the exact section which confirmed the successor. This is not
    /// allocation and does not renew any cutoff. On failure the connection is
    /// closed but that best-effort teardown is not accepted as release evidence.
    pub(in crate::node_runtime) fn park(
        self,
    ) -> Result<ParkedRemoteAppendSuccessor, Box<RemoteAppendParkFailure>> {
        let Self { window, primary } = self;
        let AppendPrimary {
            client,
            session,
            expected,
            appended_index,
        } = primary;
        let result = (|| {
            window.require_valid()?;
            let owner = &window.terminal.owner;
            owner.require_primary(client, &session)?;
            let held = session.borrow_complete_primary(
                client,
                window.id().pg_id(),
                window.id().cluster_epoch(),
                window.read.deadline().min(owner.work_deadline()),
            )?;
            window.read.require_remote_session(&held)?;
            Ok(held.release_with_receipt()?)
        })();
        drop(session);
        let id = window.id();
        let ConfirmedStagingWindow { terminal, read } = window;
        let route_identity = terminal.owner.route.parked_append_identity();
        let state = ParkedSuccessorState {
            terminal: terminal.into_parked_append_terminal(),
            read,
            route_identity,
            id,
            expected,
            appended_index,
        };
        match result {
            Ok(released) => Ok(ParkedRemoteAppendSuccessor { state, released }),
            Err(error) => Err(Box::new(RemoteAppendParkFailure { state, error })),
        }
    }
}

impl ParkedRemoteAppendSuccessor {
    pub(in crate::node_runtime) fn reopen_put_eof<'route>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePutEof<'route>, RemotePutEofReopenFailure> {
        if !matches!(
            &self.state.expected,
            ExpectedStreamAppendState::PutObject { .. }
        ) {
            return Err(RemotePutEofReopenFailure {
                failure: RemoteAppendResumeFailure {
                    parked: Box::new(self),
                    error: Error::Window("parked EOF requires a streamed PUT".into()),
                },
            });
        }
        self.resume(admission)
            .map(ReopenedRemotePutEof)
            .map_err(|failure| RemotePutEofReopenFailure { failure })
    }

    pub(in crate::node_runtime) fn observation(&self) -> &StagingWindowConfirmationObservation {
        self.state.read.observation()
    }

    /// Logical request-loop position only. Inspecting it neither opens a
    /// section nor authorizes the next append. The session and ordinal come
    /// from the same custody that the next buffered append will consume.
    pub(in crate::node_runtime) fn next_buffered_segment(
        &self,
    ) -> Option<(&crate::SessionId, u32)> {
        Some((
            &self.state.expected.session().session_id,
            self.state.appended_index?.checked_add(1)?,
        ))
    }

    /// A match is necessary but not sufficient to resume: this checks only
    /// in-process route provenance, not the durable successor or section.
    pub(in crate::node_runtime) fn require_resume_admission(
        &self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<(), Error> {
        self.state.route_identity.require_admission(admission)?;
        self.state.read.require_valid()
    }

    /// Reopen only under the original map generation, and reinspect the exact
    /// retained descriptor against the witness and the primary. A changed
    /// prefix needs an anchored, witnessed suffix; allocation still compares
    /// the exact captured session and reservation under the mutation lock.
    pub(in crate::node_runtime) fn resume<'route>(
        mut self,
        admission: &'route crate::StorageClusterRouteAdmission,
    ) -> Result<OwnedRemoteAppendSuccessor<'route>, RemoteAppendResumeFailure> {
        let reopened = (|| {
            self.require_resume_admission(admission)?;
            let id = self.state.id;
            let bound = self.state.terminal.captured_deadline();
            let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch())?;
            let client = route.remote_append_primary_client()?;
            let (deadline, cutoff) = route.intersect_deadline(
                bound.local.min(self.state.read.deadline()),
                crate::storage_rpc::StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: bound.portable.portable_wall_valid_until_ms.min(
                        self.state
                            .read
                            .publication_cutoff()
                            .portable_wall_valid_until_ms,
                    ),
                },
            );
            if Instant::now() >= deadline
                || crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms
            {
                return Err(StoreError::OperationDeadlineExceeded {
                    context: "parked append original resume cutoff",
                }
                .into());
            }
            let deadline = deadline.min(cutoff.local_deadline());
            let session = client.open_complete_fanout_primary(&route, deadline)?;
            self.state.read.reconfirm_parked_append(
                &self.released,
                &route,
                client,
                &session,
                (deadline, cutoff),
                || self.state.terminal.anchor_request(),
            )?;
            Ok((route, client, session))
        })();
        let (route, client, session) = match reopened {
            Ok(reopened) => reopened,
            Err(error) => {
                return Err(RemoteAppendResumeFailure {
                    parked: Box::new(self),
                    error,
                })
            }
        };
        let ParkedSuccessorState {
            terminal,
            read,
            expected,
            appended_index,
            ..
        } = self.state;
        Ok(OwnedRemoteAppendSuccessor {
            window: ConfirmedStagingWindow {
                terminal: terminal.into_resumed_terminal(route),
                read,
            },
            primary: AppendPrimary {
                client,
                session,
                expected,
                appended_index,
            },
        })
    }
}

impl RemoteAppendParkFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.state.id
    }

    pub(in crate::node_runtime) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let session = self.state.expected.session();
        (&session.bucket, &session.key, &session.session_id)
    }

    /// Compare recovery evidence without obtaining the retained command,
    /// route, or a release receipt. This does not permit another attempt.
    pub(in crate::node_runtime) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        self.id() == id
            && self
                .state
                .terminal
                .anchor_request()
                .is_ok_and(|request| request.id() == id && request.command_sha256() == sha256)
    }
}
