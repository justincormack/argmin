// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Borrow history for one exact-session dispatch; only NotSent restores it.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::payload_staging::stream_introduction::RemoteStreamIntroductionBinding;
use crate::node_runtime::pg_store::StagingWindowConfirmationError as Error;
use crate::storage_rpc::complete_stream_introduction_install as wire;
use crate::StoreError;
use std::time::Instant;

pub(in crate::node_runtime) struct RemoteStreamIntroductionAttempt<'a, 'route> {
    binding: &'a RemoteStreamIntroductionBinding<'route>,
    ticket: wire::Request,
    bytes: Vec<u8>,
    observation: &'a mut InstallationObservation,
    previous: InstallationObservation,
}
impl ContextualSubmission {
    pub(in crate::node_runtime::pg_store) fn install_remote_stream_introduction(
        &mut self,
        binding: &RemoteStreamIntroductionBinding<'_>,
        held: &mut CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        binding.require_session(held)?;
        let ticket = binding.installation_ticket(
            self.context.id(),
            self.complete_command_sha256()
                .map_err(|e| Error::Window(e.to_string()))?,
        )?;
        if self.installation == InstallationObservation::Installed {
            return Ok(());
        }
        let bytes = wire::encode(ticket);
        let previous = self.installation;
        self.installation = InstallationObservation::Unconfirmed;
        held.install_stream_introduction(RemoteStreamIntroductionAttempt {
            binding,
            ticket,
            bytes,
            observation: &mut self.installation,
            previous,
        })
    }
}
impl RemoteStreamIntroductionAttempt<'_, '_> {
    pub(in crate::node_runtime) fn require_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), StoreError> {
        self.binding.require_session(held)
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.binding.deadline()
    }
    pub(in crate::node_runtime) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(in crate::node_runtime) fn not_sent(self, error: StoreError) -> Error {
        *self.observation = self.previous;
        error.into()
    }
    pub(in crate::node_runtime) fn unconfirmed(self, error: StoreError) -> Error {
        error.into()
    }
    pub(in crate::node_runtime) fn confirm(self, reply: &[u8]) -> Result<(), Error> {
        wire::require_confirmation(self.ticket, reply).map_err(|e| Error::Window(e.to_string()))?;
        *self.observation = InstallationObservation::Installed;
        Ok(())
    }
}
