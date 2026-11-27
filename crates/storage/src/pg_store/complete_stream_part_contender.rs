// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Capture one exact contender beside the waiting UploadPart's exclusive
//! finalizer binding. Only a consuming drain may perform its admitted effects.
use super::*;
use crate::node_runtime::pg_store::{CompletePendingEvidence, CompletePendingRequest};

#[path = "complete_stream_part_request.rs"]
mod request;

#[path = "complete_stream_part_request_remote.rs"]
mod remote_request;

#[path = "complete_stream_part_contender_remote.rs"]
mod remote;

#[path = "complete_stream_part_contender_drain.rs"]
mod drain;

enum Phase<'route> {
    Captured(Box<CompletePendingEvidence>),
    Publishing(Box<CompleteFanoutSender<'route>>),
    Terminal(Box<CompleteTerminalHandoff<'route>>),
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartContender<'request, 'route> {
    waiting: StreamPartReinspection<'request, 'route>,
    pending: Phase<'route>,
}

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime) fn inspect_contender_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        StreamPartContender<'request, 'route>,
        StreamPartReinspectionFailure<'request, 'route>,
    > {
        let result = (|| {
            self.require_section(section)?;
            let old = &self.snapshot.captured.snapshot;
            let expected = ExpectedStreamAppendState::UploadPart {
                session: old.auth_snapshot.session.clone(),
                upload: Box::new(old.auth_snapshot.upload.clone()),
                part_generation_id: old.part_generation_id,
            };
            let pending =
                section.inspect_stream_part_contender(&StreamPartSnapshotPreparation {
                    custody: &self.snapshot.custody,
                    expected: &expected,
                })?;
            self.require_section(section)?;
            Ok(pending)
        })();
        match result {
            Ok(pending) => Ok(StreamPartContender {
                waiting: self,
                pending: Phase::Captured(Box::new(pending)),
            }),
            Err(error) => Err(StreamPartReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl<'request, 'route> StreamPartReinspectionFailure<'request, 'route> {
    pub(in crate::node_runtime) fn retry_contender_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPartContender<'request, 'route>, Self> {
        self.owner.inspect_contender_embedded(section)
    }
}

impl StreamPartSnapshotPreparation<'_, '_> {
    pub(in crate::node_runtime) fn capture_contender_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<CompletePendingEvidence, Error> {
        self.custody.require_valid()?;
        authority.require_stream_part_snapshot(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window(
                "stream UploadPart contender original command".into(),
            ));
        }
        // Do not refresh the waiting snapshot or require a settled prefix: the
        // exact pending slot is the barrier we are inspecting. Both snapshots
        // remain under the same admitted primary section and PG mutex.
        let snapshot = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        self.custody.read.require_stream_part_contender_owner(
            pg,
            request.node_id(),
            request.topology(),
            self.expected,
        )?;
        snapshot
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        let pending = CompletePendingRequest::new(
            request.id().pg_id(),
            request.id().cluster_epoch(),
            request.topology(),
        )
        .map_err(|e| Error::Window(e.to_string()))?
        .read_current_slot(pg, request.node_id())
        .map_err(|e| Error::Window(e.to_string()))?;
        if pending.id() == Some(original.id()) {
            return Err(Error::Window(
                "stream UploadPart predecessor slot was not retired".into(),
            ));
        }
        self.custody.require_valid()?;
        authority.require_stream_part_snapshot(self)?;
        authority.require_effect(pg, request)?;
        pg.require_live_allocation_lifetime()?;
        Ok(pending)
    }
}

#[cfg(test)]
impl StreamPartContender<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn test_prefix(
        &self,
    ) -> crate::metadata_command::MetadataCommandReplicaState {
        let custody = &self.waiting.snapshot.custody;
        custody
            .read
            .test_refresh_evidence(custody.terminal.owner.route.topology())
            .0
    }
    pub(in crate::node_runtime::pg_store) fn test_capture(
        &self,
    ) -> (Option<MetadataCommandId>, bool, Option<Vec<u8>>) {
        let Phase::Captured(pending) = &self.pending else {
            panic!("captured phase required")
        };
        (
            pending.id(),
            pending.publication_started(),
            pending
                .context()
                .map(|c| c.encode_command().unwrap().bytes().to_vec()),
        )
    }
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (
        Instant,
        Option<ContextSubmissionObservation>,
        BucketWriteReservationProof,
    ) {
        self.waiting.test_binding_state()
    }
}
