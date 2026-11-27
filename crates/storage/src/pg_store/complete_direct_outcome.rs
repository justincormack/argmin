// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! No-effect response projection from exact confirmed terminal custody. This
//! does not retire durable payload owners or authorize any further mutation.
use super::*;
use crate::node_runtime::pg_store::payload_staging::ContextualCommand;

impl CompleteTerminalHandoff<'_> {
    pub(in crate::node_runtime::pg_store) fn require_stream_part_result_context(
        &self,
        context: &ContextualCommand,
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        if crate::clock::current_time_millis()
            >= self
                .owner
                .captured_deadline()
                .portable
                .portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream UploadPart result original publication cutoff",
            });
        }
        if !matches!(
            self.slot_work,
            TerminalSlotWork::FirstPartPublication | TerminalSlotWork::PartReplacementPublication
        ) || self.reservation != TerminalReservationObservation::Released
            || self.retirement != TerminalSlotRetirementObservation::Retired
            || !self.holds_result_context(context)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "stream UploadPart result requires its exact released and retired command",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn stream_part_outcome(
        &self,
    ) -> Result<crate::FinalizeStreamPartOutcome<()>, StoreError> {
        match &self.owner.sender.source {
            PublicationSource::Submitted { evidence, .. } => evidence.stream_part_outcome(self),
            PublicationSource::Inspected(evidence) => evidence
                .pending
                .as_ref()
                .expect("terminal command")
                .0
                .stream_part_outcome(self),
        }
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_put_result_context(
        &self,
        context: &ContextualCommand,
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        let cutoff = self.owner.captured_deadline();
        if crate::clock::current_time_millis() >= cutoff.portable.portable_wall_valid_until_ms {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream PUT result original publication cutoff",
            });
        }
        if self.slot_work != TerminalSlotWork::StreamPutPublication
            || self.reservation != TerminalReservationObservation::Released
            || self.retirement != TerminalSlotRetirementObservation::Retired
            || !self.holds_result_context(context)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream PUT result requires its exact released and retired command",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn stream_put_outcome(
        &self,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, StoreError> {
        match &self.owner.sender.source {
            PublicationSource::Submitted { evidence, .. } => evidence.stream_put_outcome(self),
            PublicationSource::Inspected(evidence) => evidence
                .pending
                .as_ref()
                .expect("terminal command")
                .0
                .stream_put_outcome(self),
        }
    }

    fn holds_result_context(&self, context: &ContextualCommand) -> bool {
        match &self.owner.sender.source {
            PublicationSource::Submitted { evidence, .. } => evidence.holds_result_context(context),
            PublicationSource::Inspected(evidence) => std::ptr::eq(
                context,
                &evidence
                    .pending
                    .as_ref()
                    .expect("terminal handoff retains its command")
                    .0,
            ),
        }
    }

    pub(in crate::node_runtime::pg_store) fn require_direct_result_context(
        &self,
        context: &ContextualCommand,
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        if self.slot_work != TerminalSlotWork::DirectPutPublication
            || self.reservation != TerminalReservationObservation::Released
            || self.retirement != TerminalSlotRetirementObservation::Retired
            || !self.holds_result_context(context)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "direct put result requires its exact released and retired command",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn direct_put_outcome(
        &self,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, StoreError> {
        match &self.owner.sender.source {
            PublicationSource::Submitted { evidence, .. } => evidence.direct_put_outcome(self),
            PublicationSource::Inspected(evidence) => evidence
                .pending
                .as_ref()
                .expect("terminal command")
                .0
                .direct_put_outcome(self),
        }
    }
}
