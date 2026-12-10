// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! UploadPart EOF is an irreversible handoff from append custody. Snapshot
//! validation borrows only the original reopened primary section.
use super::*;
#[path = "owned_remote_part_eof_reservation.rs"]
mod reservation;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use reservation::{RemotePartEofRequestError, RemotePartEofStopped};

#[must_use = "retains parked UploadPart EOF custody without append authority"]
pub(in crate::node_runtime) struct RemotePartEofReopenFailure {
    failure: RemoteAppendResumeFailure,
}

#[must_use = "retains the exact reopened UploadPart section without append authority"]
pub(in crate::node_runtime) struct ReopenedRemotePartEof<'route>(
    OwnedRemoteAppendSuccessor<'route>,
);

#[must_use = "keeps the confirmed part snapshot and original section together"]
pub(in crate::node_runtime) struct PreparedRemotePartEof<'route> {
    snapshot: PreparedStreamPartSnapshot<'route>,
    section: RemoteEofSection<'route>,
    append_origin: (ExpectedStreamAppendState, Option<u32>),
}

// Constructed only by consuming EOF failures before installation. The snapshot
// can give its window to this operation, but cannot expose it to the caller.
pub(in crate::node_runtime::pg_store) struct DeclinedPartSnapshotPark<'route>(
    AppendPrimary<'route>,
);
pub(in crate::node_runtime::pg_store) type DeclinedPartParkResult =
    Result<ParkedRemoteAppendSuccessor, Box<RemoteAppendParkFailure>>;

impl<'route> DeclinedPartSnapshotPark<'route> {
    fn new(
        section: RemoteEofSection<'route>,
        (expected, appended_index): (ExpectedStreamAppendState, Option<u32>),
    ) -> Self {
        Self(AppendPrimary {
            client: section.client,
            session: section.session,
            expected,
            appended_index,
        })
    }

    pub(in crate::node_runtime::pg_store) fn park_window(
        self,
        window: ConfirmedStagingWindow<'route>,
    ) -> DeclinedPartParkResult {
        OwnedRemoteAppendSuccessor {
            window,
            primary: self.0,
        }
        .park()
    }
}

#[must_use = "snapshot failure retains the original UploadPart EOF section"]
pub(in crate::node_runtime) struct RemotePartEofSnapshotFailure<'route> {
    eof: Box<ReopenedRemotePartEof<'route>>,
    error: Error,
}

impl ParkedRemoteAppendSuccessor {
    pub(in crate::node_runtime) fn reopen_part_eof(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePartEof<'_>, RemotePartEofReopenFailure> {
        if !matches!(
            &self.state.expected,
            ExpectedStreamAppendState::UploadPart { .. }
        ) {
            return Err(RemotePartEofReopenFailure {
                failure: RemoteAppendResumeFailure {
                    parked: Box::new(self),
                    error: Error::Window("parked EOF requires an UploadPart stream".into()),
                },
            });
        }
        self.resume(admission)
            .map(ReopenedRemotePartEof)
            .map_err(|failure| RemotePartEofReopenFailure { failure })
    }
}

impl RemotePartEofReopenFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePartEof<'_>, Self> {
        self.failure.into_parked().reopen_part_eof(admission)
    }

    /// Reopen is read-only and has not constructed a terminal command. This
    /// handoff can abort the original parked stream, but cannot append to it.
    #[cfg(test)]
    pub(in crate::node_runtime) fn abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'_>> {
        self.failure.into_parked().abort_upload_part(admission)
    }
}

impl<'route> ReopenedRemotePartEof<'route> {
    pub(in crate::node_runtime) fn prepare_snapshot(
        self,
    ) -> Result<PreparedRemotePartEof<'route>, RemotePartEofSnapshotFailure<'route>> {
        let Self(OwnedRemoteAppendSuccessor { window, primary }) = self;
        let fail = |window, primary, error| RemotePartEofSnapshotFailure {
            eof: Box::new(Self(OwnedRemoteAppendSuccessor { window, primary })),
            error,
        };
        let expected = match window
            .read
            .stream_part_eof_expected(window.terminal.owner.route.topology(), &primary.expected)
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
        match window.prepare_stream_part_remote(primary.client, &primary.session, &expected) {
            Ok(snapshot) => Ok(PreparedRemotePartEof {
                snapshot,
                append_origin: (primary.expected, primary.appended_index),
                section: RemoteEofSection {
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

impl<'route> RemotePartEofSnapshotFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime) fn retry(self) -> Result<PreparedRemotePartEof<'route>, Self> {
        self.eof.prepare_snapshot()
    }

    /// A failed read-only snapshot has not attempted terminal installation.
    /// Consume its original held section without restoring append or EOF.
    #[cfg(test)]
    pub(in crate::node_runtime) fn abort(
        self,
    ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'route>> {
        let ReopenedRemotePartEof(window) = *self.eof;
        ReopenedRemotePartAbort(window).finish_request()
    }
}

#[cfg(test)]
impl PreparedRemotePartEof<'_> {
    pub(in crate::node_runtime::pg_store) fn test_snapshot(
        &self,
    ) -> &crate::StreamUploadPartStorageSnapshot {
        self.snapshot.test_snapshot()
    }
}
