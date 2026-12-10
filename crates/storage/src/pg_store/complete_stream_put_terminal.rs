// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Terminal preparation retains the snapshot/window and new submission together.
//! This is not installation authority, and no raw command escapes in production.
use super::*;
use crate::node_runtime::pg_store::payload_staging::CapturedStreamPutTerminal;

#[path = "complete_stream_put_terminal_remote.rs"]
mod remote;

#[path = "complete_stream_put_installation.rs"]
mod installation;
pub(in crate::node_runtime::pg_store) use installation::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};
pub(in crate::node_runtime) use installation::{
    StreamPutTerminalInstallation, StreamPutTerminalInstallationObservation,
    StreamPutTerminalInstallationProof,
};

#[must_use]
pub(in crate::node_runtime) struct PreparedStreamPutTerminal<'route> {
    custody: PreparedStreamPutSnapshot<'route>,
    command: CapturedStreamPutTerminal,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutTerminalPreparationFailure<'route> {
    custody: Box<PreparedStreamPutSnapshot<'route>>,
    error: Error,
}

impl<'route> StreamPutTerminalPreparationFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_snapshot(self) -> PreparedStreamPutSnapshot<'route> {
        *self.custody
    }
}

pub(in crate::node_runtime) struct StreamPutTerminalPreparation<'a, 'route> {
    custody: &'a PreparedStreamPutSnapshot<'route>,
    input: &'a crate::StreamPutCommitInput,
    committed: &'a crate::types::CommittedObjectEncryption,
}

impl<'route> PreparedStreamPutSnapshot<'route> {
    pub(in crate::node_runtime) fn prepare_terminal_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        input: &crate::StreamPutCommitInput,
        committed: &crate::types::CommittedObjectEncryption,
    ) -> Result<PreparedStreamPutTerminal<'route>, StreamPutTerminalPreparationFailure<'route>>
    {
        let result = section.prepare_stream_put_terminal(&StreamPutTerminalPreparation {
            custody: &self,
            input,
            committed,
        });
        match result {
            Ok(command) => Ok(PreparedStreamPutTerminal {
                custody: self,
                command,
            }),
            Err(error) => Err(StreamPutTerminalPreparationFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl PreparedStreamPutTerminal<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.command.id()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_command(
        &self,
    ) -> crate::metadata_command::MetadataCommandEnvelope {
        self.command.test_command()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        (
            self.custody.custody.read.deadline(),
            self.custody.custody.installation_observation(),
        )
    }
}

impl StreamPutTerminalPreparation<'_, '_> {
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        self.custody.custody.require_valid()?;
        self.custody
            .custody
            .terminal
            .owner
            .route
            .require_embedded_section(section)?;
        if !self
            .committed
            .matches(self.custody.encryption_subject(), &self.input.encryption)
        {
            return Err(Error::Window(
                "stream PUT terminal committed encryption subject".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.custody.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn publication_request(
        &self,
    ) -> Result<CompletePublicationRequest<'_>, Error> {
        let owner = &self.custody.custody.terminal.owner;
        owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn require_authority(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<(), Error> {
        self.custody.custody.require_valid()?;
        authority.require_stream_put_terminal(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window("stream PUT terminal original command".into()));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn command_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<crate::metadata_command::CommitDirectPutObjectCommand, Error> {
        self.require_authority(pg, authority, request)?;
        self.custody.custody.read.stream_put_terminal_command(
            pg,
            request,
            &self.custody.captured.snapshot,
            self.input,
        )
    }
    pub(in crate::node_runtime) fn capture_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<CapturedStreamPutTerminal, Error> {
        CapturedStreamPutTerminal::capture(self, pg, authority, request)
    }
}
