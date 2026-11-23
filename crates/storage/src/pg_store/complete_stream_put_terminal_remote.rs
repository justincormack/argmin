// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A remote terminal is derived only by consuming its original snapshot owner.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::storage_rpc::complete_stream_put_prepare as wire;

impl<'route> PreparedStreamPutSnapshot<'route> {
    pub(in crate::node_runtime) fn prepare_terminal_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        input: &crate::StreamPutCommitInput,
        committed: &crate::types::CommittedObjectEncryption,
    ) -> Result<PreparedStreamPutTerminal<'route>, StreamPutTerminalPreparationFailure<'route>>
    {
        let result = (|| {
            let permit = StreamPutTerminalPreparation {
                custody: &self,
                input,
                committed,
            };
            permit.require_committed()?;
            self.custody
                .terminal
                .owner
                .require_primary(client, session)?;
            let held = session.borrow_complete_primary(
                client,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                permit.deadline(),
            )?;
            held.prepare_stream_put_terminal(client, &permit)
        })();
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

impl StreamPutTerminalPreparation<'_, '_> {
    fn require_committed(&self) -> Result<(), Error> {
        self.custody.custody.require_valid()?;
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
    pub(in crate::node_runtime) fn require_remote_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        self.require_committed()?;
        self.custody.custody.read.require_remote_session(held)
    }
    pub(in crate::node_runtime) fn remote_request(&self) -> Result<wire::EncodedRequest, Error> {
        self.require_committed()?;
        let captured = &self.custody.captured;
        let snapshot_request = captured
            .remote_request
            .as_deref()
            .ok_or_else(|| Error::Window("stream PUT terminal requires remote snapshot".into()))?;
        wire::encode_request(&wire::Request {
            snapshot_request,
            snapshot_sha256: wire::snapshot_digest(&captured.snapshot)
                .map_err(|e| Error::Window(e.to_string()))?,
            commit: self.input.clone(),
        })
        .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn require_remote_command(
        &self,
        id: MetadataCommandId,
        command: &crate::metadata_command::CommitDirectPutObjectCommand,
    ) -> Result<(), Error> {
        self.require_committed()?;
        if id.pg_id() != self.custody.id().pg_id() {
            return Err(Error::Window("remote stream PUT terminal PG".into()));
        }
        self.custody
            .custody
            .read
            .require_stream_put_terminal_response(
                self.custody.custody.terminal.owner.route.topology(),
                &self.custody.captured.snapshot,
                self.input,
                id,
                command,
            )
    }
}
