// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming handoff on the original remote section. No replacement session,
//! independent window or refreshed deadline can be supplied by the caller.
use super::*;
use crate::node_runtime::pg_store::{
    AllocatedStreamWindow, ConfirmedStagingWindow, StagingWindowConfirmationObservation,
    StreamWindowAllocationFailure,
};

#[must_use = "retains introduction custody, not physical-write permission"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionWindow<'route> {
    binding: RemoteStreamIntroductionBinding<'route>,
    window: ConfirmedStagingWindow<'route>,
}

#[must_use = "failed confirmation retains the original terminal owner"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionWindowFailure<'route> {
    terminal: Box<RemoteStreamIntroductionTerminal<'route>>,
    error: Error,
}

impl<'route> RemoteStreamIntroductionTerminal<'route> {
    pub(in crate::node_runtime) fn into_confirmed_window(
        self,
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        self.confirm_inner(
            #[cfg(test)]
            |_| {},
        )
    }

    fn confirm_inner(
        self,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        if let Err(error) = self.binding.require_valid() {
            return Err(RemoteStreamIntroductionWindowFailure {
                terminal: Box::new(self),
                error: error.into(),
            });
        }
        let Self { binding, terminal } = self;
        // The shared read reacquires the same primary session, requires confirmed
        // retirement, and compares the exact retained window and witness prefix.
        // Do not hold its session mutex across this call.
        match terminal.into_confirmed_window_remote(
            binding.client,
            binding.session,
            binding.deadline,
            #[cfg(test)]
            hook,
        ) {
            Ok(window) => Ok(RemoteStreamIntroductionWindow { binding, window }),
            Err(failure) => {
                let (terminal, error) = failure.into_parts();
                Err(RemoteStreamIntroductionWindowFailure {
                    terminal: Box::new(Self { binding, terminal }),
                    error,
                })
            }
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_confirm_window(
        self,
        hook: impl FnMut(&'static str),
    ) -> Result<RemoteStreamIntroductionWindow<'route>, RemoteStreamIntroductionWindowFailure<'route>>
    {
        self.confirm_inner(hook)
    }
}

impl<'route> RemoteStreamIntroductionWindow<'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.window.id()
    }
    pub(in crate::node_runtime) fn observation(&self) -> &StagingWindowConfirmationObservation {
        self.window.observation()
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), Error> {
        self.binding.require_valid()?;
        self.window.require_valid()
    }
    pub(in crate::node_runtime) fn allocate_stream(
        self,
        request: &crate::PrepareStreamUploadSegmentAppendReq,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<AllocatedStreamWindow<'route>, StreamWindowAllocationFailure<'route>> {
        // The shared consuming allocator retains the exact session identity and
        // cutoff in its captured read, including on ambiguous transport failure.
        // Its failure owner cannot retry allocation or extract a fresh window.
        self.window.allocate_stream_remote(
            self.binding.client,
            self.binding.session,
            request,
            expected,
        )
    }
}

impl<'route> RemoteStreamIntroductionWindowFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(self) -> RemoteStreamIntroductionTerminal<'route> {
        *self.terminal
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_window_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionWindow<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionWindowFailure<'_> as NotClone<_>>::check;
    }
}
