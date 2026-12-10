// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Owning handoff for aborting an already parked streamed PUT. The exact
//! retained window and original cutoff travel with the abort-only owner.
use super::*;
#[path = "owned_remote_stream_abort_finish.rs"]
mod finish;
// Keep the read-only UploadPart EOF failure and the abort-only constructor
// under the same private owner; neither exposes the held window.
#[path = "owned_remote_part_eof.rs"]
mod part_eof;
use crate::node_runtime::client_facade::ParkedPutAbortTransport;
use crate::node_runtime::pg_store::{
    CompletePendingEvidence, PendingMetadataCommandSlotInsertError as InsertError,
};
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use finish::{
    ConfirmedRemotePartAbort, RemotePartAbortRequestFailure,
};
pub(in crate::node_runtime::pg_store) use part_eof::{
    DeclinedPartParkResult, DeclinedPartSnapshotPark,
};
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use part_eof::{RemotePartEofRequestError, RemotePartEofStopped};

#[cfg(test)]
#[must_use = "the reopened section can only install the exact UploadPart abort"]
pub(in crate::node_runtime) struct ReopenedRemotePartAbort<'route>(
    OwnedRemoteAppendSuccessor<'route>,
);

#[must_use = "retains the exact abort request and the original held section"]
pub(in crate::node_runtime) struct RemotePutAbortInstallation<'route> {
    abort: ReopenedRemotePutAbort<'route>,
    transport: ParkedPutAbortTransport,
    expected: ExpectedStreamAppendState,
    replicas: Vec<&'route UnixStorageNodeClient>,
    uncertain: bool,
}

#[must_use = "abort is installed, not yet applied or retired"]
pub(in crate::node_runtime) struct InstalledRemotePutAbort<'route> {
    abort: ReopenedRemotePutAbort<'route>,
    pending: CompletePendingEvidence,
    replicas: Vec<&'route UnixStorageNodeClient>,
}

#[must_use = "failed installation retains the exact abort request"]
pub(in crate::node_runtime) struct RemotePutAbortInstallFailure<'route> {
    installation: Box<RemotePutAbortInstallation<'route>>,
    error: Error,
}

impl<'route> RemotePutAbortInstallFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn may_have_installed(&self) -> bool {
        self.installation.uncertain
    }
    pub(in crate::node_runtime) fn retry(self) -> Result<InstalledRemotePutAbort<'route>, Self> {
        self.installation.install()
    }
}

#[must_use = "no request was sent; retains the original abort-only section"]
pub(in crate::node_runtime) struct RemotePutAbortBindingFailure<'route> {
    abort: Box<ReopenedRemotePutAbort<'route>>,
    error: Error,
}

impl<'route> RemotePutAbortBindingFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn retry(self) -> Result<RemotePutAbortInstallation<'route>, Self> {
        self.abort.bind_installation()
    }
}

impl<'route> RemotePutAbortInstallation<'route> {
    pub(in crate::node_runtime) fn install(
        mut self,
    ) -> Result<InstalledRemotePutAbort<'route>, RemotePutAbortInstallFailure<'route>> {
        let result = (|| {
            let OwnedRemoteAppendSuccessor { window, primary } = &self.abort.0;
            window.require_valid()?;
            let id = window.id();
            let mut held = primary.session.borrow_complete_primary(
                primary.client,
                id.pg_id(),
                id.cluster_epoch(),
                window.read.deadline(),
            )?;
            window.read.require_remote_session(&held)?;
            let prior = std::mem::replace(&mut self.uncertain, true);
            let bytes = match held.install_parked_put_abort(&self.transport) {
                Ok(bytes) => bytes,
                Err(InsertError::Definitive(error)) => {
                    self.uncertain = prior;
                    return Err(error.into());
                }
                Err(InsertError::MayHaveApplied(error)) => return Err(error.into()),
            };
            let reply = self
                .transport
                .decode_response(&bytes)
                .map_err(|e| Error::Window(e.to_string()))?;
            let topology = window.terminal.owner.route.topology();
            let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                id.pg_id(),
                id.cluster_epoch(),
                topology,
            )
            .map_err(|e| Error::Window(e.to_string()))?;
            // The installation reply alone is not evidence of its manifest.
            // Read the validated slot while still borrowing the same section
            // and compare the entire complete command, not just its subject.
            let pending = held.inspect_stream_introduction_pending(
                primary.client,
                &pending,
                window.read.publication_cutoff(),
            )?;
            pending.require_exact_unstarted_command(&reply)?;
            window
                .read
                .capture_parked_put_abort_reply(topology, &self.expected, reply)?;
            Ok(pending)
        })();
        match result {
            Ok(pending) => Ok(InstalledRemotePutAbort {
                abort: self.abort,
                pending,
                replicas: self.replicas,
            }),
            Err(error) => Err(RemotePutAbortInstallFailure {
                installation: Box::new(self),
                error,
            }),
        }
    }
}

#[must_use = "abort reopen failed; the same parked PUT can only retry abort"]
pub(in crate::node_runtime) struct RemotePutAbortReopenFailure {
    failure: RemoteAppendResumeFailure,
}

#[must_use = "retains the reopened primary section without append or publication authority"]
pub(in crate::node_runtime) struct ReopenedRemotePutAbort<'route>(
    OwnedRemoteAppendSuccessor<'route>,
);

impl ParkedRemoteAppendSuccessor {
    pub(in crate::node_runtime) fn reopen_put_abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePutAbort<'_>, RemotePutAbortReopenFailure> {
        if !matches!(
            &self.state.expected,
            ExpectedStreamAppendState::PutObject { .. }
        ) {
            return Err(RemotePutAbortReopenFailure {
                failure: RemoteAppendResumeFailure {
                    parked: Box::new(self),
                    error: Error::Window("parked PUT abort requires a streamed PUT".into()),
                },
            });
        }
        self.resume(admission)
            .map(ReopenedRemotePutAbort)
            .map_err(|failure| RemotePutAbortReopenFailure { failure })
    }
}

impl RemotePutAbortReopenFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePutAbort<'_>, Self> {
        self.failure.into_parked().reopen_put_abort(admission)
    }
}

impl<'route> ReopenedRemotePutAbort<'route> {
    pub(super) fn from_eof(eof: ReopenedRemotePutEof<'route>) -> Self {
        Self(eof.0)
    }

    pub(in crate::node_runtime) fn bind_installation(
        self,
    ) -> Result<RemotePutAbortInstallation<'route>, RemotePutAbortBindingFailure<'route>> {
        let binding = (|| {
            let OwnedRemoteAppendSuccessor { window, primary } = &self.0;
            let route = &window.terminal.owner.route;
            let mut replicas = route
                .nodes()
                .filter(|&node| node != route.primary())
                .map(|node| route.remote_append_member_client(node))
                .collect::<Result<Vec<_>, _>>()?;
            replicas.sort_unstable_by_key(|client| client.node_id());
            let expected = window.read.stream_put_eof_expected(
                window.terminal.owner.route.topology(),
                &primary.expected,
            )?;
            let transport = window.bind_parked_put_abort_transport(
                primary.client,
                &primary.session,
                &expected,
            )?;
            Ok((transport, expected, replicas))
        })();
        match binding {
            Ok((transport, expected, replicas)) => Ok(RemotePutAbortInstallation {
                abort: self,
                transport,
                expected,
                replicas,
                uncertain: false,
            }),
            Err(error) => Err(RemotePutAbortBindingFailure {
                abort: Box::new(self),
                error,
            }),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_observation(
        &self,
    ) -> &StagingWindowConfirmationObservation {
        self.0.window.read.observation()
    }
}

impl InstalledRemotePutAbort<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.pending.id().expect("validated exact pending abort")
    }
}
