// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact resource release and slot retirement after all-member application.
//! No reconnect, renewed deadline, generic terminal extraction or Drop cleanup.
use super::*;
use crate::node_runtime::pg_store::CompleteRetirementSendError;

#[path = "complete_stream_put_remote_outcome.rs"]
mod outcome;

#[path = "complete_stream_put_remote_finish.rs"]
mod finish;
pub(in crate::node_runtime) use finish::RemoteStreamPutFinishFailure;

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutTerminal<'route> {
    terminal: CompleteTerminalHandoff<'route>,
    identity: crate::node_client::MetadataCommandSessionIdentity,
}

impl<'route> RemoteStreamPutTerminal<'route> {
    pub(super) fn new(
        terminal: CompleteTerminalHandoff<'route>,
        identity: crate::node_client::MetadataCommandSessionIdentity,
    ) -> Self {
        Self { terminal, identity }
    }
}

impl RemoteStreamPutTerminal<'_> {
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
        self.terminal.owner.require_primary(primary, session)?;
        let cutoff = self.terminal.owner.captured_deadline();
        if Instant::now() >= cutoff.local
            || crate::clock::current_time_millis() >= cutoff.portable.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "remote stream PUT terminal original cutoff",
            });
        }
        session.require_identity(&self.identity)
    }
    pub(in crate::node_runtime) fn release_reservation(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_session(primary, session)?;
        // Bucket release has its own historical route. Keep the original
        // object-primary borrow throughout that separate effect and reply.
        let _held = session.borrow_complete_primary(
            primary,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            self.terminal.owner.captured_deadline().local,
        )?;
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_session(primary, session)
            .map_err(CompleteRetirementSendError::NotSent)?;
        // Even confirmed retries require a live original section. Keep a
        // single bounded borrow through dispatch and confirmation.
        let deadline = self.terminal.owner.captured_deadline().local;
        let mut held = session
            .borrow_complete_primary(
                primary,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                deadline,
            )
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal.retire_remote_held(&mut held, deadline)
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
