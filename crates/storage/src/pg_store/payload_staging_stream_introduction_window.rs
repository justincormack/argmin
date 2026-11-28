// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming introduction-to-window handoff. The original section remains
//! borrowed; neither an independent descriptor nor a refreshed deadline escapes.
use super::*;
use crate::node_runtime::pg_store::{
    AllocatedStreamWindow, ConfirmedStagingWindow, StagingWindowConfirmationObservation,
    StreamWindowAllocationFailure,
};

#[must_use = "retains introduction custody, not physical-write permission"]
pub(in crate::node_runtime) struct StreamIntroductionWindow<'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    window: ConfirmedStagingWindow<'route>,
}

#[must_use = "failed confirmation retains the original terminal owner"]
pub(in crate::node_runtime) struct StreamIntroductionWindowFailure<'section, 'route> {
    terminal: Box<StreamIntroductionTerminal<'section, 'route>>,
    error: Error,
}

impl<'section, 'route> StreamIntroductionTerminal<'section, 'route> {
    pub(in crate::node_runtime) fn into_confirmed_window(
        self,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionWindowFailure<'section, 'route>,
    > {
        self.confirm_inner(
            false,
            #[cfg(test)]
            |_| {},
        )
    }

    fn confirm_inner(
        self,
        reinspect: bool,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionWindowFailure<'section, 'route>,
    > {
        if let Err(error) = self.require_valid() {
            return Err(StreamIntroductionWindowFailure {
                terminal: Box::new(self),
                error: error.into(),
            });
        }
        let Self {
            section,
            terminal,
            deadline,
            cutoff,
            fence,
        } = self;
        // The shared handoff requires confirmed retirement, compares the exact
        // retained window and settled primary/witness prefixes, then checks the
        // immutable authority again after inspection. No mutation occurs here.
        let result = if reinspect {
            terminal.into_reinspected_window_embedded(section, deadline)
        } else {
            terminal.into_confirmed_window_embedded(
                section,
                deadline,
                #[cfg(test)]
                hook,
            )
        };
        match result {
            Ok(window) => Ok(StreamIntroductionWindow { section, window }),
            Err(failure) => {
                // Preserve the typed diagnostic before consuming its owner.
                let (terminal, error) = failure.into_parts();
                Err(StreamIntroductionWindowFailure {
                    terminal: Box::new(Self {
                        section,
                        terminal,
                        deadline,
                        cutoff,
                        fence,
                    }),
                    error,
                })
            }
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_reinspected_window(
        self,
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionWindowFailure<'section, 'route>,
    > {
        self.confirm_inner(
            true,
            #[cfg(test)]
            |_| {},
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_confirm_window(
        self,
        hook: impl FnMut(&'static str),
    ) -> Result<
        StreamIntroductionWindow<'section, 'route>,
        StreamIntroductionWindowFailure<'section, 'route>,
    > {
        self.confirm_inner(false, hook)
    }
}

impl<'route> StreamIntroductionWindow<'_, 'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.window.id()
    }
    pub(in crate::node_runtime) fn observation(&self) -> &StagingWindowConfirmationObservation {
        self.window.observation()
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), Error> {
        self.section.require_effect()?;
        self.window.require_valid()
    }

    // Allocation has its own final transactional authority check. The caller
    // cannot choose a new section, read, cutoff, topology or generation.
    pub(in crate::node_runtime) fn allocate_stream(
        self,
        request: &crate::PrepareStreamUploadSegmentAppendReq,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<AllocatedStreamWindow<'route>, StreamWindowAllocationFailure<'route>> {
        self.window.allocate_stream_embedded(
            self.section,
            request,
            expected,
            #[cfg(test)]
            |_| Ok(()),
        )
    }
}

impl<'section, 'route> StreamIntroductionWindowFailure<'section, 'route> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (StreamIntroductionTerminal<'section, 'route>, Error) {
        (*self.terminal, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> StreamIntroductionTerminal<'section, 'route> {
        *self.terminal
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_window_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <StreamIntroductionWindow<'_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionWindowFailure<'_, '_> as NotClone<_>>::check;
    }
}
