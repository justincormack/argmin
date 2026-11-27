// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The original snapshot/window, prepared command and installation history
//! remain owned together; the transport only borrows a scoped attempt.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;

impl RequestStreamPartTerminal<'_, '_> {
    pub(in crate::node_runtime) fn install_remote(
        &mut self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), Error> {
        self.binding.require_valid()?;
        let preparation = self.terminal.command.remote_preparation_digest()?;
        let custody = &self.terminal.custody;
        custody.custody.require_valid()?;
        custody
            .custody
            .terminal
            .owner
            .require_primary(client, session)?;
        let mut held = session.borrow_complete_primary(
            client,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            custody.custody.read.deadline(),
        )?;
        let proof = StreamPartTerminalInstallationProof {
            custody,
            id: self.terminal.command.id(),
            digest: self.terminal.command.digest()?,
            remote_preparation: Some(preparation),
            reservation_fence: self.binding.fence(),
        };
        // Scope custody changes before entering the effect-capable boundary.
        // Unwind must never restore frontend release authority.
        let attempt = self.binding.custody().begin();
        let result = self.terminal.command.install_remote(&proof, &mut held);
        attempt.finish(self.terminal.command.installation());
        result
    }
}

impl StreamPartTerminalInstallationProof<'_, '_> {
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.custody.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn require_remote_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        if self.remote_preparation.is_none() {
            return Err(Error::Window(
                "stream UploadPart installation requires remote preparation".into(),
            ));
        }
        self.reservation_fence
            .require_valid_for(self.id.cluster_epoch())?;
        self.custody.custody.require_valid()?;
        self.custody.custody.read.require_remote_session(held)
    }
    pub(in crate::node_runtime::pg_store) fn require_remote_preparation(
        &self,
        id: MetadataCommandId,
        digest: [u8; 32],
        preparation: &[u8],
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        self.require_remote_session(held)?;
        self.require_identity(id, digest)?;
        if self.remote_preparation
            != Some(crate::storage_rpc::complete_stream_allocation::digest(
                preparation,
            ))
        {
            return Err(Error::Window(
                "stream UploadPart installation exact preparation identity".into(),
            ));
        }
        Ok(())
    }
}
