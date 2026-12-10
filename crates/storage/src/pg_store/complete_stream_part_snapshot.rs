// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only UploadPart finalization capture. Retains exact session/upload and
//! predecessor facts beside confirmed custody; no reservation, command or write
//! authority is minted. MPU encryption remains provisional until completion.
use super::*;
use crate::node_runtime::engine::EmbeddedPublicationAuthority;
use crate::node_runtime::pg_store::{CompletePublicationRequest, PgStore};
use crate::types::ExpectedStreamAppendState;

#[path = "complete_stream_part_snapshot_remote.rs"]
mod remote;

#[path = "complete_stream_part_terminal.rs"]
mod terminal;
pub(crate) use terminal::StreamPartRequestCustody;
pub(in crate::node_runtime::pg_store) use terminal::{
    RemoteStreamPartFinishError, RemoteStreamPartFinishFailure, RemoteStreamPartPreparationFailure,
    RequestStreamPartTerminal,
};
pub(in crate::node_runtime) use terminal::{
    RemoteStreamPartPreparation, StreamPartTerminalPreparation,
};
pub(in crate::node_runtime) use terminal::{
    StreamPartTerminalInstallation, StreamPartTerminalInstallationObservation,
    StreamPartTerminalInstallationProof,
};

pub(in crate::node_runtime) struct StreamPartStagingSnapshot {
    snapshot: crate::StreamUploadPartStorageSnapshot,
    logical: crate::StreamPartFinalizeSnapshot,
    // Preserve the exact confirmed prefix/cutoff for later remote preparation.
    // Never rebuild authority from renewable fields in a reply.
    remote_request: Option<Vec<u8>>,
}

#[must_use]
pub(in crate::node_runtime) struct PreparedStreamPartSnapshot<'route> {
    custody: ConfirmedStagingWindow<'route>,
    captured: StreamPartStagingSnapshot,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartSnapshotFailure<'route> {
    custody: Box<ConfirmedStagingWindow<'route>>,
    error: Error,
}

impl<'route> StreamPartSnapshotFailure<'route> {
    pub(super) fn into_parts(self) -> (ConfirmedStagingWindow<'route>, Error) {
        (*self.custody, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_window(self) -> ConfirmedStagingWindow<'route> {
        *self.custody
    }
}

/// Borrowed solely from the consuming confirmed-window operation.
pub(in crate::node_runtime) struct StreamPartSnapshotPreparation<'a, 'route> {
    custody: &'a ConfirmedStagingWindow<'route>,
    expected: &'a ExpectedStreamAppendState,
}

impl<'route> ConfirmedStagingWindow<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_stream_part_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        (self.read.deadline(), self.installation_observation())
    }

    pub(in crate::node_runtime) fn prepare_stream_part_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        expected: &ExpectedStreamAppendState,
    ) -> Result<PreparedStreamPartSnapshot<'route>, StreamPartSnapshotFailure<'route>> {
        match section.prepare_stream_part_snapshot(&StreamPartSnapshotPreparation {
            custody: &self,
            expected,
        }) {
            Ok(captured) => Ok(PreparedStreamPartSnapshot {
                custody: self,
                captured,
            }),
            Err(error) => Err(StreamPartSnapshotFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl PreparedStreamPartSnapshot<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.custody.id()
    }
    pub(in crate::node_runtime) fn logical(&self) -> &crate::StreamPartFinalizeSnapshot {
        &self.captured.logical
    }
    pub(in crate::node_runtime::pg_store) fn has_empty_manifest(&self) -> bool {
        self.captured
            .snapshot
            .auth_snapshot
            .staging_segments
            .is_empty()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_snapshot(
        &self,
    ) -> &crate::StreamUploadPartStorageSnapshot {
        &self.captured.snapshot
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
}

impl<'route> PreparedStreamPartSnapshot<'route> {
    pub(super) fn park_declined(
        self,
        park: super::allocation::DeclinedPartSnapshotPark<'route>,
    ) -> super::allocation::DeclinedPartParkResult {
        park.park_window(self.custody)
    }
}

impl StreamPartSnapshotPreparation<'_, '_> {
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
        if !matches!(self.expected, ExpectedStreamAppendState::UploadPart { .. }) {
            return Err(Error::Window(
                "stream UploadPart snapshot requires part comparison evidence".into(),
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
    ) -> Result<StreamPartStagingSnapshot, Error> {
        self.custody.require_valid()?;
        authority.require_stream_part_snapshot(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window(
                "stream UploadPart snapshot original command".into(),
            ));
        }
        let transaction = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        let snapshot = self.custody.read.stream_part_finalize_snapshot(
            pg,
            request.node_id(),
            request.topology(),
            self.expected,
        )?;
        let logical = StreamPartStagingSnapshot::logical(&snapshot)?;
        transaction
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        self.custody.require_valid()?;
        authority.require_stream_part_snapshot(self)?;
        authority.require_effect(pg, request)?;
        pg.require_live_allocation_lifetime()?;
        Ok(StreamPartStagingSnapshot {
            snapshot,
            logical,
            remote_request: None,
        })
    }
}

impl StreamPartStagingSnapshot {
    fn logical(
        snapshot: &crate::StreamUploadPartStorageSnapshot,
    ) -> Result<crate::StreamPartFinalizeSnapshot, Error> {
        let auth = &snapshot.auth_snapshot;
        let staged_size = auth
            .staging_segments
            .iter()
            .try_fold(0u64, |size, segment| size.checked_add(segment.size))
            .ok_or_else(|| Error::Window("stream UploadPart staged size exceeds u64".into()))?;
        let staged_payload_crc64 = auth
            .staging_segments
            .iter()
            .fold(checksum::crc64::checksum(&[]), |crc, segment| {
                checksum::crc64::combine(crc, segment.payload_crc64, segment.size)
            });
        Ok(crate::StreamPartFinalizeSnapshot {
            upload_checksum: auth.upload.checksum,
            managed_encryption: auth.upload.encryption.managed_encryption_algorithm(),
            staged_size,
            staged_payload_crc64,
        })
    }
}
