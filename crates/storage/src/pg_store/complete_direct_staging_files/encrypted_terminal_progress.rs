// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One terminal effect per call, selected from the owning confirmations. No
//! retry loop, error remapping, deadline renewal or independent cleanup owner.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum DirectTerminalProgress {
    ReservationReleased,
    /// Only the command slot is retired; durable payload owners remain.
    SlotRetired,
}

impl DirectTerminalProgress {
    pub(in crate::node_runtime) fn is_complete(self) -> bool {
        self == Self::SlotRetired
    }
}

#[derive(Debug)]
pub(in crate::node_runtime) enum DirectTerminalProgressError {
    Authority(StoreError),
    Reservation(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
}

impl std::fmt::Display for DirectTerminalProgressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authority(error) => write!(f, "direct terminal progress authority: {error}"),
            Self::Reservation(error) => write!(f, "direct terminal reservation release: {error}"),
            Self::Retirement(error) => write!(f, "direct terminal slot retirement: {error}"),
        }
    }
}

impl std::error::Error for DirectTerminalProgressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Authority(error) => error,
            Self::Reservation(error) => error,
            Self::Retirement(error) => error,
        })
    }
}

impl From<StoreError> for DirectTerminalProgressError {
    fn from(error: StoreError) -> Self {
        Self::Authority(error)
    }
}

impl From<crate::BucketSnapshotLoadError> for DirectTerminalProgressError {
    fn from(error: crate::BucketSnapshotLoadError) -> Self {
        Self::Reservation(error)
    }
}

impl From<CompleteRetirementSendError> for DirectTerminalProgressError {
    fn from(error: CompleteRetirementSendError) -> Self {
        Self::Retirement(error)
    }
}

impl BudgetedDirectOwner<DirectPutTerminal<'_>> {
    pub(in crate::node_runtime) fn advance_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<DirectTerminalProgress, DirectTerminalProgressError> {
        self.advance_embedded_inner(
            section,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn advance_embedded_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<DirectTerminalProgress, DirectTerminalProgressError> {
        self.budget.require_deadline()?;
        self.owner.require_embedded_progress(section)?;
        match self.reservation() {
            TerminalReservationObservation::NoAttemptObserved
            | TerminalReservationObservation::Unconfirmed => {
                self.release_reservation()?;
                return Ok(DirectTerminalProgress::ReservationReleased);
            }
            TerminalReservationObservation::NotRequired
            | TerminalReservationObservation::Released => {}
        }
        if self.retirement() != TerminalSlotRetirementObservation::Retired {
            #[cfg(not(test))]
            self.retire_embedded(section)?;
            #[cfg(test)]
            {
                self.budget
                    .begin_attempt()
                    .map_err(CompleteRetirementSendError::NotSent)?;
                self.owner.test_retire(section, hook)?;
            }
        }
        Ok(DirectTerminalProgress::SlotRetired)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_advance_embedded_with_hook(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<DirectTerminalProgress, DirectTerminalProgressError> {
        self.advance_embedded_inner(section, hook)
    }
}

impl BudgetedDirectOwner<RemoteDirectPutTerminal<'_>> {
    pub(in crate::node_runtime) fn advance_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<DirectTerminalProgress, DirectTerminalProgressError> {
        self.budget.require_deadline()?;
        self.owner.require_remote_progress(primary, session)?;
        match self.reservation() {
            TerminalReservationObservation::NoAttemptObserved
            | TerminalReservationObservation::Unconfirmed => {
                self.release_reservation(primary, session)?;
                return Ok(DirectTerminalProgress::ReservationReleased);
            }
            TerminalReservationObservation::NotRequired
            | TerminalReservationObservation::Released => {}
        }
        if self.retirement() != TerminalSlotRetirementObservation::Retired {
            self.retire(primary, session)?;
        }
        Ok(DirectTerminalProgress::SlotRetired)
    }
}
