// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! All-member confirmation permits exact finalizer release, then slot retirement.
//! The original request borrow, primary session and cutoff remain inseparable.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::CompleteRetirementSendError;

#[path = "complete_stream_part_remote_outcome.rs"]
mod outcome;

#[path = "complete_stream_part_remote_finish.rs"]
mod finish;
pub(in crate::node_runtime) use finish::{
    RemoteStreamPartFinishError, RemoteStreamPartFinishFailure,
};

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartTerminal<'request, 'route> {
    terminal: CompleteTerminalHandoff<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
    identity: crate::node_client::MetadataCommandSessionIdentity,
}

impl<'request, 'route> RemoteStreamPartTerminal<'request, 'route> {
    pub(super) fn new(
        terminal: CompleteTerminalHandoff<'route>,
        binding: crate::cluster::StreamPartFinalizationBinding<'request>,
        identity: crate::node_client::MetadataCommandSessionIdentity,
    ) -> Self {
        Self {
            terminal,
            binding,
            identity,
        }
    }
}

impl RemoteStreamPartTerminal<'_, '_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
    pub(in crate::node_runtime) fn work(&self) -> TerminalWorkObservation {
        self.terminal.work()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.terminal.application_observation(node)
    }
    pub(in crate::node_runtime) fn reservation(&self) -> TerminalReservationObservation {
        self.terminal.reservation_observation()
    }
    pub(in crate::node_runtime) fn retirement(&self) -> TerminalSlotRetirementObservation {
        self.terminal.slot_retirement_observation()
    }
    fn require_session(
        &self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), StoreError> {
        self.binding.require_valid()?;
        self.terminal.owner.require_primary(primary, session)?;
        let cutoff = self.terminal.owner.captured_deadline();
        if Instant::now() >= cutoff.local
            || crate::clock::current_time_millis() >= cutoff.portable.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "remote UploadPart terminal original cutoff",
            });
        }
        session.require_identity(&self.identity)
    }
    fn borrow_primary<'session>(
        &self,
        primary: &UnixStorageNodeClient,
        session: &'session UnixStorageNodeMetadataCommandSession,
    ) -> Result<CompletePrimarySessionBorrow<'session>, StoreError> {
        self.require_session(primary, session)?;
        let held = session.borrow_complete_primary(
            primary,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            self.terminal.owner.captured_deadline().local,
        )?;
        // Waiting cannot extend either reservation or publication authority.
        self.require_session(primary, session)?;
        Ok(held)
    }
    pub(in crate::node_runtime) fn release_reservation(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        // Keep the original object-primary section while the independent
        // historical bucket route releases only this command's finalizer proof.
        let _held = self.borrow_primary(primary, session)?;
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), CompleteRetirementSendError> {
        let mut held = self
            .borrow_primary(primary, session)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal
            .retire_remote_held(&mut held, self.terminal.owner.captured_deadline().local)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_cutoff(&self) -> (Instant, u64) {
        let cutoff = self.terminal.owner.captured_deadline();
        (cutoff.local, cutoff.portable.portable_wall_valid_until_ms)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_installation(
        &self,
    ) -> Option<ContextSubmissionObservation> {
        self.terminal.installation_observation()
    }
}
