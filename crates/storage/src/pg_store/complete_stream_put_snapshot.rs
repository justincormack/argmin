// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming, read-only finalization preparation. The original complete command,
//! window and deadline stay with the snapshot; no command or new authority is
//! minted here. Terminal construction must revalidate these facts under its lock.
use super::*;
use crate::node_runtime::engine::EmbeddedPublicationAuthority;
use crate::node_runtime::pg_store::{CompletePublicationRequest, PgStore};
use crate::types::ExpectedStreamAppendState;

#[path = "complete_stream_put_snapshot_remote.rs"]
mod remote;

#[path = "complete_stream_put_terminal.rs"]
mod terminal;
pub(in crate::node_runtime::pg_store) use terminal::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};
pub(in crate::node_runtime) use terminal::{
    StreamPutTerminalInstallation, StreamPutTerminalInstallationObservation,
    StreamPutTerminalInstallationProof, StreamPutTerminalPreparation,
};

pub(in crate::node_runtime) struct StreamPutStagingSnapshot {
    snapshot: crate::StreamPutFinalizeStorageSnapshot,
    subject: crate::ObjectEncryptionSubject,
    // Exact request/cutoff used to obtain the remote snapshot, not a request
    // rebuilt from a potentially lease-renewed response session.
    remote_request: Option<Vec<u8>>,
}

#[must_use]
pub(in crate::node_runtime) struct PreparedStreamPutSnapshot<'route> {
    custody: ConfirmedStagingWindow<'route>,
    captured: StreamPutStagingSnapshot,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutSnapshotFailure<'route> {
    custody: Box<ConfirmedStagingWindow<'route>>,
    error: Error,
}

impl<'route> StreamPutSnapshotFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_window(self) -> ConfirmedStagingWindow<'route> {
        *self.custody
    }
    pub(super) fn into_parts(self) -> (ConfirmedStagingWindow<'route>, Error) {
        (*self.custody, self.error)
    }
}

/// Comparison evidence is not authority: only the consuming window owner can
/// lend this permit, and the admitted node must check it against durable state.
pub(in crate::node_runtime) struct StreamPutSnapshotPreparation<'a, 'route> {
    custody: &'a ConfirmedStagingWindow<'route>,
    expected: &'a ExpectedStreamAppendState,
}

impl<'route> ConfirmedStagingWindow<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_stream_put_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        (self.read.deadline(), self.installation_observation())
    }

    pub(in crate::node_runtime) fn prepare_stream_put_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        expected: &ExpectedStreamAppendState,
    ) -> Result<PreparedStreamPutSnapshot<'route>, StreamPutSnapshotFailure<'route>> {
        let captured = section.prepare_stream_put_snapshot(&StreamPutSnapshotPreparation {
            custody: &self,
            expected,
        });
        match captured {
            Ok(captured) => Ok(PreparedStreamPutSnapshot {
                custody: self,
                captured,
            }),
            Err(error) => Err(StreamPutSnapshotFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl PreparedStreamPutSnapshot<'_> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_cross_existing_etag(&mut self) {
        self.captured.snapshot.existing_etag = Some("crossed snapshot".into());
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reinspection_evidence(
        &self,
    ) -> (
        crate::metadata_command::MetadataCommandReplicaState,
        Vec<u8>,
        Instant,
        u64,
    ) {
        self.custody
            .read
            .test_refresh_evidence(self.custody.terminal.owner.route.topology())
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        (
            self.custody.read.deadline(),
            self.custody.installation_observation(),
        )
    }
    pub(in crate::node_runtime) fn encryption_subject(&self) -> &crate::ObjectEncryptionSubject {
        &self.captured.subject
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.custody.id()
    }
    /// Logical conditional-write input, not a detachable storage snapshot.
    pub(in crate::node_runtime) fn existing_etag(&self) -> Option<&str> {
        self.captured.snapshot.existing_etag.as_deref()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_snapshot(
        &self,
    ) -> &crate::StreamPutFinalizeStorageSnapshot {
        &self.captured.snapshot
    }
}

impl StreamPutSnapshotPreparation<'_, '_> {
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        self.custody.require_valid()?;
        self.custody
            .terminal
            .owner
            .route
            .require_embedded_section(section)?;
        if !matches!(self.expected, ExpectedStreamAppendState::PutObject { .. }) {
            return Err(Error::Window(
                "stream PUT snapshot requires PUT comparison evidence".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn publication_request(
        &self,
    ) -> Result<CompletePublicationRequest<'_>, Error> {
        let owner = &self.custody.terminal.owner;
        owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime) fn capture_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<StreamPutStagingSnapshot, Error> {
        self.custody.require_valid()?;
        authority.require_stream_put_snapshot(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window("stream PUT snapshot original command".into()));
        }
        // Confirmation already captured the settled primary/witness prefix.
        // A contender invalidates this observation; it must not be silently
        // drained or replaced by a new prefix during finalization preparation.
        let transaction = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        let captured = self.custody.read.stream_put_finalize_snapshot(
            pg,
            request.node_id(),
            request.topology(),
            self.expected,
        )?;
        transaction
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        self.custody.require_valid()?;
        authority.require_stream_put_snapshot(self)?;
        authority.require_effect(pg, request)?;
        pg.require_live_allocation_lifetime()?;
        let subject = crate::ObjectEncryptionSubject::standard_object(
            captured.session.bucket_incarnation_generation,
            &captured.session.bucket,
            &captured.session.key,
            captured.generation_id,
            &captured.session.encryption,
        );
        Ok(StreamPutStagingSnapshot {
            snapshot: captured,
            subject,
            remote_request: None,
        })
    }
}
