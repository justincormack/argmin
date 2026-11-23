// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Only the consuming preparation can mint this ordinary terminal submission.
use super::super::StagingWindowConfirmationError as Error;
use super::*;
use crate::metadata_command::MetadataCommandLogIndex;
use crate::node_runtime::engine::EmbeddedPublicationAuthority;
use crate::node_runtime::pg_store::{
    CompletePublicationRequest, PgStore, StreamPutTerminalPreparation,
};

impl ContextualCommand {
    pub(super) fn require_stream_put_terminal_installation(
        &self,
        pg: &PgStore,
    ) -> Result<(), crate::StoreError> {
        let invalid = || crate::StoreError::RouteCapabilitySubjectMismatch {
            operation: "stream PUT terminal installation position/sequence",
        };
        let Input::Ordinary(command) = &self.input else {
            return Err(invalid());
        };
        let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
            return Err(invalid());
        };
        let state = pg.metadata_command_replica_state()?;
        let max = pg.max_metadata_command_log_index(command.id().cluster_epoch())?;
        if state.cluster_epoch != command.id().cluster_epoch()
            || state.applied_log_index != max
            || max.checked_add(1) != Some(command.id().log_index().get())
            || pg
                .next_object_write_sequence(
                    commit.object.bucket.as_str(),
                    commit.object.key.as_str(),
                )
                .map_err(|_| invalid())?
                != commit.write_sequence
        {
            return Err(invalid());
        }
        self.require_direct_terminal_installation(pg)
    }
}

pub(in crate::node_runtime) struct CapturedStreamPutTerminal {
    submission: super::super::submission::ContextualSubmission,
    remote_preparation: Option<crate::storage_rpc::complete_stream_put_prepare::EncodedRequest>,
    #[cfg(test)]
    command: MetadataCommandEnvelope,
}

impl CapturedStreamPutTerminal {
    pub(in crate::node_runtime::pg_store) fn remote_preparation_digest(
        &self,
    ) -> Result<[u8; 32], Error> {
        self.remote_preparation
            .as_ref()
            .map(|r| crate::storage_rpc::complete_stream_allocation::digest(r.bytes()))
            .ok_or_else(|| {
                Error::Window("stream PUT installation requires remote preparation".into())
            })
    }
    pub(in crate::node_runtime::pg_store) fn install_remote(
        &mut self,
        proof: &crate::node_runtime::pg_store::StreamPutTerminalInstallationProof<'_, '_>,
        held: &mut crate::node_client::CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        let preparation = self.remote_preparation.as_ref().ok_or_else(|| {
            Error::Window("stream PUT installation requires remote preparation".into())
        })?;
        self.submission
            .install_remote_stream_put(proof, preparation, held)
    }
    pub(in crate::node_runtime) fn decode_remote(
        permit: &StreamPutTerminalPreparation<'_, '_>,
        held: &crate::node_client::CompletePrimarySessionBorrow<'_>,
        request: crate::storage_rpc::complete_stream_put_prepare::EncodedRequest,
        bytes: &[u8],
    ) -> Result<Self, Error> {
        permit.require_remote_session(held)?;
        if request.bytes() != permit.remote_request()?.bytes() {
            return Err(Error::Window(
                "remote stream PUT terminal request changed".into(),
            ));
        }
        let reply = request
            .decode_response(bytes)
            .map_err(|e| Error::Window(e.to_string()))?;
        let original = permit.publication_request()?;
        let context =
            ContextualCommand::decode_command(reply.command, reply.checksum, original.topology())
                .map_err(|e| Error::Window(e.to_string()))?;
        let Input::Ordinary(command) = &context.input else {
            return Err(Error::Window(
                "remote stream PUT terminal context kind".into(),
            ));
        };
        let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
            return Err(Error::Window(
                "remote stream PUT terminal command kind".into(),
            ));
        };
        permit.require_remote_command(command.id(), commit)?;
        permit.require_remote_session(held)?;
        #[cfg(test)]
        let command = command.clone();
        Ok(Self {
            submission: context.into_submission(),
            remote_preparation: Some(request),
            #[cfg(test)]
            command,
        })
    }
    pub(in crate::node_runtime::pg_store) fn into_publication_sender(
        self,
        primary: crate::NodeId,
        read: &super::super::CapturedWindowRead,
    ) -> crate::node_runtime::pg_store::CompletePublicationSender {
        self.submission.into_publication_sender_with_cutoff(
            primary,
            read.deadline(),
            read.publication_cutoff(),
        )
    }
    pub(in crate::node_runtime::pg_store) fn installation(
        &self,
    ) -> crate::node_runtime::pg_store::StreamPutTerminalInstallationObservation {
        use super::super::submission::InstallationObservation as Input;
        use crate::node_runtime::pg_store::StreamPutTerminalInstallationObservation as Output;
        match self.submission.observation().installation {
            Input::NoAcceptanceObserved => Output::NoAcceptanceObserved,
            Input::Unconfirmed => Output::Unconfirmed,
            Input::Installed => Output::Installed,
        }
    }
    pub(in crate::node_runtime::pg_store) fn digest(&self) -> Result<[u8; 32], Error> {
        self.submission
            .complete_command_sha256()
            .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn install_in_store(
        &mut self,
        proof: &crate::node_runtime::pg_store::StreamPutTerminalInstallationProof<'_, '_>,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<(), Error> {
        if self.remote_preparation.is_some() {
            return Err(Error::Window(
                "remote prepared stream PUT terminal requires its original remote section".into(),
            ));
        }
        let deadline = authority.stream_put_terminal_installation_deadline(proof)?;
        authority.require_effect(pg, request)?;
        let fence = proof.require_captured(self, request)?;
        // Confirmation is historical evidence, not renewed current authority.
        // Do not erase it if a later retry encounters damaged state or expiry.
        if self.installation()
            == crate::node_runtime::pg_store::StreamPutTerminalInstallationObservation::Installed
        {
            return Ok(());
        }
        self.submission
            .install_stream_put_terminal(
                pg,
                request.node_id().as_u32(),
                request.topology(),
                fence,
                deadline,
                proof,
            )
            .map_err(|e| match e {
                super::super::submission::SubmissionError::Rejected(e)
                | super::super::submission::SubmissionError::Unconfirmed(e) => Error::Store(e),
                other => Error::Window(other.to_string()),
            })
    }
    pub(in crate::node_runtime::pg_store) fn id(&self) -> MetadataCommandId {
        self.submission.observation().command_id
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_command(&self) -> MetadataCommandEnvelope {
        self.submission.assert_command_for_test(&self.command);
        self.command.clone()
    }
    pub(in crate::node_runtime::pg_store) fn capture(
        permit: &StreamPutTerminalPreparation<'_, '_>,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<Self, Error> {
        permit.require_authority(pg, authority, request)?;
        let transaction = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        let command = permit.command_in_store(pg, authority, request)?;
        let index = pg
            .max_metadata_command_log_index(request.id().cluster_epoch())?
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or_else(|| Error::Window("stream PUT terminal command index exhausted".into()))?;
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(request.id().cluster_epoch(), request.id().pg_id(), index),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(command)),
        );
        super::super::object::validate_in_open_transaction(pg, request.topology(), &command)
            .map_err(|e| Error::Window(e.to_string()))?;
        #[cfg(test)]
        let expected = command.clone();
        let context = ContextualCommand {
            input: Input::Ordinary(command),
            topology: request.topology().clone(),
        };
        context
            .observe_pending_inventory_in_open_transaction(pg, request.topology())
            .map_err(|e| Error::Window(e.to_string()))?;
        transaction
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        permit.require_authority(pg, authority, request)?;
        pg.require_live_allocation_lifetime()?;
        Ok(Self {
            submission: context.into_submission(),
            remote_preparation: None,
            #[cfg(test)]
            command: expected,
        })
    }
}
