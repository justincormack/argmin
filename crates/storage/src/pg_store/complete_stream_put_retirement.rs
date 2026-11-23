// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Streamed-PUT terminal effects borrow only the all-member owner and its
//! original deadline. Slot retirement is not durable payload-owner retirement.
use super::*;
use crate::node_runtime::pg_store::CompleteRetirementSendError;

#[path = "complete_stream_put_outcome.rs"]
mod outcome;
pub(in crate::node_runtime) use outcome::StreamPutFinishFailure;

#[must_use]
pub(in crate::node_runtime) struct StreamPutTerminal<'route> {
    terminal: CompleteTerminalHandoff<'route>,
}

impl<'route> StreamPutTerminal<'route> {
    pub(super) fn new(terminal: CompleteTerminalHandoff<'route>) -> Self {
        Self { terminal }
    }
}

impl StreamPutTerminal<'_> {
    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), StoreError> {
        self.terminal.require_valid()?;
        self.terminal
            .owner
            .route
            .require_embedded_section(section)?;
        section.require_effect()
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
    pub(in crate::node_runtime) fn work(&self) -> TerminalWorkObservation {
        self.terminal.work()
    }
    pub(in crate::node_runtime) fn application_observation(
        &self,
        node: NodeId,
    ) -> ApplicationObservation {
        self.terminal.application_observation(node)
    }
    pub(in crate::node_runtime) fn reservation(&self) -> TerminalReservationObservation {
        self.terminal.reservation_observation()
    }
    pub(in crate::node_runtime) fn retirement(&self) -> TerminalSlotRetirementObservation {
        self.terminal.slot_retirement_observation()
    }
    pub(in crate::node_runtime) fn release_reservation_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_section(section)?;
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_section(section)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal
            .retire_embedded(section, self.terminal.owner.captured_deadline().local)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn installation_observation(
        &self,
    ) -> Option<ContextSubmissionObservation> {
        self.terminal.installation_observation()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_interrupt_release(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_section(section)?;
        self.terminal.test_interrupt_reservation_release()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_lose_release_reply(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_section(section)?;
        self.terminal.test_lose_reservation_release_reply()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retire(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_section(section)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal.test_retire_embedded_with_hook(
            section,
            self.terminal.owner.captured_deadline().local,
            hook,
        )
    }
}
