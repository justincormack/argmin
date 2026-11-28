// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Closed creation-proof release/slot retirement, borrowing the original section.
//! The shared terminal protocol derives work only from the retained command.
use super::*;
use crate::node_runtime::pg_store::{
    CompleteTerminalHandoff, TerminalReservationObservation, TerminalSlotRetirementObservation,
};

#[path = "payload_staging_stream_introduction_window.rs"]
mod window;
pub(in crate::node_runtime::pg_store) use window::StreamIntroductionWindow;

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionTerminal<'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    terminal: CompleteTerminalHandoff<'route>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
    fence: AdmittedRouteEffectFence,
}

/// Only into_terminal constructs this consuming bridge. It is never returned
/// from a production API, so callers cannot detach sender or cohort custody.
pub(in crate::node_runtime::pg_store) struct StreamIntroductionTerminalTransfer<'section, 'route> {
    owner: StreamIntroductionPublication<'section, 'route>,
}
impl<'route> StreamIntroductionTerminalTransfer<'_, 'route> {
    pub(in crate::node_runtime::pg_store) fn parts(
        &self,
    ) -> (
        &CompletePublicationSender,
        &crate::cluster::CompleteFanoutRoute<'route>,
    ) {
        (&self.owner.sender, &self.owner.cohort)
    }
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (
        CompletePublicationSender,
        crate::cluster::CompleteFanoutRoute<'route>,
    ) {
        (self.owner.sender, self.owner.cohort)
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionTerminalFailure<'section, 'route> {
    owner: Box<StreamIntroductionPublication<'section, 'route>>,
    error: Error,
}
impl<'section, 'route> StreamIntroductionTerminalFailure<'section, 'route> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (StreamIntroductionPublication<'section, 'route>, Error) {
        (*self.owner, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> StreamIntroductionPublication<'section, 'route> {
        *self.owner
    }
}

impl<'section, 'route> StreamIntroductionPublication<'section, 'route> {
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<
        StreamIntroductionTerminal<'section, 'route>,
        StreamIntroductionTerminalFailure<'section, 'route>,
    > {
        if let Err(error) = self.confirmed_members() {
            return Err(StreamIntroductionTerminalFailure {
                owner: Box::new(self),
                error,
            });
        }
        let section = self.section;
        let deadline = self.deadline;
        let cutoff = self.cutoff;
        let fence = self.fence;
        match CompletePublicationSender::stream_introduction_terminal(
            StreamIntroductionTerminalTransfer { owner: self },
        ) {
            Ok(terminal) => Ok(StreamIntroductionTerminal {
                section,
                terminal,
                deadline,
                cutoff,
                fence,
            }),
            Err((transfer, error)) => Err(StreamIntroductionTerminalFailure {
                owner: Box::new(transfer.owner),
                error,
            }),
        }
    }
}

impl StreamIntroductionTerminal<'_, '_> {
    fn require_valid(&self) -> Result<(), StoreError> {
        self.section.require_effect()?;
        self.fence.require_valid_for(self.section.epoch())?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction terminal cutoff",
            });
        }
        self.terminal.require_valid()?;
        Ok(())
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
        self.require_valid()?;
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire(&mut self) -> Result<(), Error> {
        self.retire_inner(
            #[cfg(test)]
            |_| Ok(()),
        )
    }
    fn retire_inner(
        &mut self,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.require_valid()?;
        #[cfg(not(test))]
        let result = self.terminal.retire_embedded(self.section, self.deadline);
        #[cfg(test)]
        let result =
            self.terminal
                .test_retire_embedded_with_hook(self.section, self.deadline, hook);
        result.map_err(|e| Error::Window(e.to_string()))
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (self.deadline, self.cutoff.portable_wall_valid_until_ms)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retire(
        &mut self,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.retire_inner(hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_lose_release_reply(
        &mut self,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_valid()?;
        self.terminal.test_lose_reservation_release_reply()
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_terminal_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <StreamIntroductionTerminal<'_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionTerminalTransfer<'_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionTerminalFailure<'_, '_> as NotClone<_>>::check;
    }
}
