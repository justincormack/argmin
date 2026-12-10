// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Command preparation retains the exact snapshot. Only the request-bound
//! reservation owner can install and consume it into publication/terminal work.
use super::*;
use crate::metadata_command::BucketWriteReservationProof;
use crate::node_runtime::pg_store::CapturedStreamPartTerminal;

#[path = "complete_stream_part_terminal_remote.rs"]
mod remote;
pub(in crate::node_runtime) use remote::{
    RemoteStreamPartPreparation, RemoteStreamPartPreparationFailure,
};

#[path = "complete_stream_part_installation.rs"]
mod installation;
#[path = "complete_stream_part_publication.rs"]
mod publication;
#[path = "complete_stream_part_reinspection.rs"]
mod reinspection;
pub(crate) use installation::StreamPartRequestCustody;
pub(in crate::node_runtime) use installation::{
    StreamPartTerminalInstallation, StreamPartTerminalInstallationObservation,
    StreamPartTerminalInstallationProof,
};
use publication::StreamPartFinishFailure;
pub(in crate::node_runtime::pg_store) use publication::{
    RemoteStreamPartFinishError, RemoteStreamPartFinishFailure,
};
use reinspection::StreamPartReinspection;

/// The command and exclusive reservation borrow must remain in the request
/// scope. Only this request-bound holder can install; a detached preparation
/// cannot authorize a terminal effect or take reservation custody.
#[must_use]
pub(in crate::node_runtime) struct RequestStreamPartTerminal<'request, 'route> {
    terminal: PreparedStreamPartTerminal<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
}

impl RequestStreamPartTerminal<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn recovery_evidence(
        &self,
    ) -> Result<([u8; 32], BucketWriteReservationProof), Error> {
        Ok((
            self.terminal.command.digest()?,
            self.binding.proof().clone(),
        ))
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        self.terminal.test_binding_state()
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_command(
        &self,
    ) -> crate::metadata_command::MetadataCommandEnvelope {
        self.terminal.test_command()
    }
}

#[must_use]
pub(in crate::node_runtime) struct PreparedStreamPartTerminal<'route> {
    custody: PreparedStreamPartSnapshot<'route>,
    command: CapturedStreamPartTerminal,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartTerminalPreparationFailure<'route> {
    custody: Box<PreparedStreamPartSnapshot<'route>>,
    error: Error,
}

impl<'route> StreamPartTerminalPreparationFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_snapshot(self) -> PreparedStreamPartSnapshot<'route> {
        *self.custody
    }
}

pub(in crate::node_runtime) struct StreamPartTerminalPreparation<'a, 'route> {
    custody: &'a PreparedStreamPartSnapshot<'route>,
    input: &'a crate::StreamPartFinalizeInput<'a>,
    checksum: Option<&'a crate::ChecksumBytes>,
    proof: &'a BucketWriteReservationProof,
}

impl<'route> PreparedStreamPartSnapshot<'route> {
    pub(in crate::node_runtime) fn prepare_terminal_in_scope<'request>(
        self,
        section: &EmbeddedPublicationSection<'_>,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        scope: &'request mut crate::cluster::StreamPartFinalizationScope<'_, '_>,
    ) -> Result<
        RequestStreamPartTerminal<'request, 'route>,
        StreamPartTerminalPreparationFailure<'route>,
    > {
        let binding = match scope.bind(section, input) {
            Ok(binding) => binding,
            Err(error) => {
                return Err(StreamPartTerminalPreparationFailure {
                    custody: Box::new(self),
                    error: Error::Window(error.to_string()),
                })
            }
        };
        let terminal = self.prepare_terminal_embedded(section, input, checksum, binding.proof())?;
        if let Err(error) = binding.require_valid() {
            return Err(StreamPartTerminalPreparationFailure {
                custody: Box::new(terminal.custody),
                error: Error::Window(error.to_string()),
            });
        }
        Ok(RequestStreamPartTerminal { terminal, binding })
    }

    pub(in crate::node_runtime) fn prepare_terminal_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        proof: &BucketWriteReservationProof,
    ) -> Result<PreparedStreamPartTerminal<'route>, StreamPartTerminalPreparationFailure<'route>>
    {
        let result = section.prepare_stream_part_terminal(&StreamPartTerminalPreparation {
            custody: &self,
            input,
            checksum,
            proof,
        });
        match result {
            Ok(command) => Ok(PreparedStreamPartTerminal {
                custody: self,
                command,
            }),
            Err(error) => Err(StreamPartTerminalPreparationFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl PreparedStreamPartTerminal<'_> {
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
        self.custody.test_binding_state()
    }
}

impl StreamPartTerminalPreparation<'_, '_> {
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
        authority.require_stream_part_terminal(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window(
                "stream UploadPart terminal original command".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn command_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<crate::metadata_command::CommitStreamPartCommand, Error> {
        self.require_authority(pg, authority, request)?;
        self.custody.custody.read.stream_part_terminal_command(
            pg,
            request,
            &self.custody.captured.snapshot,
            self.input,
            self.checksum,
            self.proof,
        )
    }
    pub(in crate::node_runtime) fn capture_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<CapturedStreamPartTerminal, Error> {
        CapturedStreamPartTerminal::capture(self, pg, authority, request)
    }
}
