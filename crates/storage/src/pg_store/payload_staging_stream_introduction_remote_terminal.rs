// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Creation-proof release and pending-slot retirement retain their exact
//! command, original primary session, cutoffs and separately confirmed progress.
use super::*;
use crate::node_runtime::pg_store::{
    CompleteRetirementSendError, CompleteTerminalHandoff, TerminalReservationObservation,
    TerminalSlotRetirementObservation,
};

#[path = "payload_staging_stream_introduction_remote_window.rs"]
mod window;
pub(in crate::node_runtime::pg_store) use window::{
    ClosedFirstSegmentRejection, EmptyUploadPartParkFailure, ReleasedEmptyUploadPart,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteStreamIntroductionWindow,
};

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionTerminal<'route> {
    binding: RemoteStreamIntroductionBinding<'route>,
    terminal: CompleteTerminalHandoff<'route>,
}
#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionTerminalFailure<'route> {
    owner: Box<RemoteStreamIntroductionPublication<'route>>,
    error: Error,
}
impl<'route> RemoteStreamIntroductionTerminalFailure<'route> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (RemoteStreamIntroductionPublication<'route>, Error) {
        (*self.owner, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> RemoteStreamIntroductionPublication<'route> {
        *self.owner
    }
}

// Constructed only inside into_terminal, never returned by an external API.
pub(in crate::node_runtime::pg_store) struct RemoteStreamIntroductionTerminalTransfer<'route> {
    sender: CompletePublicationSender,
    route: CompleteFanoutRoute<'route>,
}
impl<'route> RemoteStreamIntroductionTerminalTransfer<'route> {
    pub(in crate::node_runtime::pg_store) fn parts(
        &self,
    ) -> (&CompletePublicationSender, &CompleteFanoutRoute<'route>) {
        (&self.sender, &self.route)
    }
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (CompletePublicationSender, CompleteFanoutRoute<'route>) {
        (self.sender, self.route)
    }
}

impl<'route> RemoteStreamIntroductionPublication<'route> {
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<
        RemoteStreamIntroductionTerminal<'route>,
        RemoteStreamIntroductionTerminalFailure<'route>,
    > {
        let route = match self
            .confirmed_members()
            .and_then(|_| self.binding.route.retain_current().map_err(Error::from))
        {
            Ok(route) => route,
            Err(error) => {
                return Err(RemoteStreamIntroductionTerminalFailure {
                    owner: Box::new(self),
                    error,
                })
            }
        };
        let Self { binding, sender } = self;
        match CompletePublicationSender::remote_stream_introduction_terminal(
            RemoteStreamIntroductionTerminalTransfer { sender, route },
        ) {
            Ok(terminal) => Ok(RemoteStreamIntroductionTerminal { binding, terminal }),
            Err((transfer, error)) => Err(RemoteStreamIntroductionTerminalFailure {
                owner: Box::new(Self {
                    binding,
                    sender: transfer.sender,
                }),
                error,
            }),
        }
    }
}

impl RemoteStreamIntroductionTerminal<'_> {
    pub(in crate::node_runtime::pg_store) fn into_recovery_identity(
        self,
    ) -> RemoteIntroductionRecoveryIdentity {
        self.binding.recovery
    }

    pub(in crate::node_runtime::pg_store) fn retry_bounds(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        self.binding.retry_bounds()
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
    pub(in crate::node_runtime) fn release(&self) -> TerminalReservationObservation {
        self.terminal.reservation_observation()
    }
    pub(in crate::node_runtime) fn retirement(&self) -> TerminalSlotRetirementObservation {
        self.terminal.slot_retirement_observation()
    }
    pub(in crate::node_runtime) fn release_creation_proof(
        &mut self,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        let b = &self.binding;
        let held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        b.require_session(&held)?;
        // Keep the original object-primary section through the independent
        // bucket-PG release and its acknowledgement. No caller chooses a proof.
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire(&mut self) -> Result<(), Error> {
        self.retire_exact()
            .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn retire_exact(
        &mut self,
    ) -> Result<(), CompleteRetirementSendError> {
        let b = &self.binding;
        let mut held = b
            .session
            .borrow_complete_primary(b.client, b.route.pg_id(), b.route.epoch(), b.deadline)
            .map_err(CompleteRetirementSendError::NotSent)?;
        b.require_session(&held)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal.retire_remote_held(&mut held, b.deadline)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_release_fault(
        &mut self,
        unwind: bool,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        let b = &self.binding;
        let held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        b.require_session(&held)?;
        if unwind {
            self.terminal.test_interrupt_reservation_release()
        } else {
            self.terminal.test_lose_reservation_release_reply()
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (
            self.binding.deadline,
            self.binding.cutoff.portable_wall_valid_until_ms,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_terminal_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionTerminal<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionTerminalFailure<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionTerminalTransfer<'_> as NotClone<_>>::check;
    }
}
