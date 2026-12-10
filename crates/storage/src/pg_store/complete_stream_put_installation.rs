// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One owner for the prepared terminal, predecessor custody and install history.
//! No command extraction, renewed deadline, publication or cleanup transition.
use super::*;
use crate::types::AdmittedRouteEffectFence;

#[path = "complete_stream_put_installation_remote.rs"]
mod remote;

#[path = "complete_stream_put_publication.rs"]
mod publication;
use publication::RemoteStreamPutFinishFailure;
use publication::StreamPutFinishFailure;

#[path = "complete_stream_put_reinspection.rs"]
mod reinspection;
use reinspection::StreamPutReinspection;
pub(in crate::node_runtime::pg_store) use reinspection::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime) enum StreamPutTerminalInstallationObservation {
    NoAcceptanceObserved,
    Unconfirmed,
    Installed,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutTerminalSubmission<'route> {
    prepared: PreparedStreamPutTerminal<'route>,
}

impl<'route> PreparedStreamPutTerminal<'route> {
    pub(in crate::node_runtime) fn into_submission(self) -> StreamPutTerminalSubmission<'route> {
        StreamPutTerminalSubmission { prepared: self }
    }
}

impl StreamPutTerminalSubmission<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.prepared.id()
    }
    pub(in crate::node_runtime) fn installation(&self) -> StreamPutTerminalInstallationObservation {
        self.prepared.command.installation()
    }
    pub(in crate::node_runtime) fn install_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        let owner = &self.prepared.custody.custody.terminal.owner;
        let request = owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))?;
        section.install_stream_put_terminal(
            &request,
            StreamPutTerminalInstallation {
                custody: &self.prepared.custody,
                captured: &mut self.prepared.command,
            },
        )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        self.prepared.test_binding_state()
    }
}

pub(in crate::node_runtime) struct StreamPutTerminalInstallation<'a, 'route> {
    custody: &'a PreparedStreamPutSnapshot<'route>,
    captured: &'a mut CapturedStreamPutTerminal,
}

pub(in crate::node_runtime) struct StreamPutTerminalInstallationProof<'a, 'route> {
    custody: &'a PreparedStreamPutSnapshot<'route>,
    id: MetadataCommandId,
    digest: [u8; 32],
    remote_preparation: Option<[u8; 32]>,
}

impl StreamPutTerminalInstallation<'_, '_> {
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.custody.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        require_section(self.custody, section)
    }
    pub(in crate::node_runtime) fn execute_in_store(
        self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<(), Error> {
        let proof = StreamPutTerminalInstallationProof {
            custody: self.custody,
            id: self.captured.id(),
            digest: self.captured.digest()?,
            remote_preparation: None,
        };
        self.captured
            .install_in_store(&proof, pg, authority, request)
    }
}

fn require_section(
    custody: &PreparedStreamPutSnapshot<'_>,
    section: &EmbeddedPublicationSection<'_>,
) -> Result<(), Error> {
    custody.custody.require_valid()?;
    custody
        .custody
        .terminal
        .owner
        .route
        .require_embedded_section(section)?;
    Ok(())
}

impl StreamPutTerminalInstallationProof<'_, '_> {
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        require_section(self.custody, section)
    }
    pub(in crate::node_runtime::pg_store) fn require_identity(
        &self,
        id: MetadataCommandId,
        digest: [u8; 32],
    ) -> Result<(), Error> {
        if self.id != id || self.digest != digest {
            return Err(Error::Window(
                "stream PUT installation exact command identity".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_captured(
        &self,
        captured: &CapturedStreamPutTerminal,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<AdmittedRouteEffectFence, Error> {
        self.require_identity(captured.id(), captured.digest()?)?;
        let owner = &self.custody.custody.terminal.owner;
        let original = owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))?;
        if original.id() != request.id()
            || original.command_sha256() != request.command_sha256()
            || original.node_id() != request.node_id()
            || original.topology() != request.topology()
        {
            return Err(Error::Window(
                "stream PUT installation original source identity".into(),
            ));
        }
        self.custody.custody.read.file_effect_fence()
    }
    pub(in crate::node_runtime::pg_store) fn require_snapshot(
        &self,
        pg: &PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
    ) -> Result<(), Error> {
        self.custody
            .custody
            .read
            .require_stream_put_terminal_snapshot(
                pg,
                node,
                topology,
                &self.custody.captured.snapshot,
            )
    }
}
