// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The exclusive finalization reservation borrow follows the exact installed
//! command through witness-first publication and all-member terminal handoff.
//! No detached sender, renewed deadline, raw command, or cleanup on Drop.
use super::*;

#[path = "complete_stream_part_publication_remote.rs"]
mod remote;

#[path = "complete_stream_part_retirement.rs"]
mod retirement;
pub(in crate::node_runtime) use retirement::StreamPartFinishFailure;
use retirement::StreamPartTerminal;

#[path = "complete_stream_part_remote_terminal.rs"]
mod remote_terminal;
use remote_terminal::RemoteStreamPartTerminal;
pub(in crate::node_runtime) use remote_terminal::{
    RemoteStreamPartFinishError, RemoteStreamPartFinishFailure,
};

struct TerminalParts<'request, 'route> {
    terminal: CompleteTerminalHandoff<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
    identity: Option<crate::node_client::MetadataCommandSessionIdentity>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartTerminalPublication<'request, 'route> {
    custody: PreparedStreamPartSnapshot<'route>,
    sender: CompletePublicationSender,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartPublicationFailure<'request, 'route> {
    terminal: Box<RequestStreamPartTerminal<'request, 'route>>,
    error: Error,
}

impl<'request, 'route> StreamPartPublicationFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> RequestStreamPartTerminal<'request, 'route> {
        *self.terminal
    }
}

impl<'request, 'route> RequestStreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<
        StreamPartTerminalPublication<'request, 'route>,
        StreamPartPublicationFailure<'request, 'route>,
    > {
        if self.installation() != StreamPartTerminalInstallationObservation::Installed {
            return Err(StreamPartPublicationFailure {
                terminal: Box::new(self),
                error: Error::Window(
                    "stream UploadPart publication requires confirmed installation".into(),
                ),
            });
        }
        // This transfer has no effects and preserves expired custody. Every
        // effect checks the original admission, reservation and window bounds.
        let Self {
            terminal: PreparedStreamPartTerminal { custody, command },
            binding,
        } = self;
        let sender = command.into_publication_sender(
            custody.custody.terminal.owner.route.primary(),
            &custody.custody.read,
        );
        Ok(StreamPartTerminalPublication {
            custody,
            sender,
            binding,
        })
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartTerminalHandoffFailure<'request, 'route> {
    publication: Box<StreamPartTerminalPublication<'request, 'route>>,
    error: FanoutError,
}

impl<'request, 'route> StreamPartTerminalHandoffFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &FanoutError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> StreamPartTerminalPublication<'request, 'route> {
        *self.publication
    }
}

impl<'request, 'route> StreamPartTerminalPublication<'request, 'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.sender
            .id()
            .expect("UploadPart retains its terminal command")
    }
    pub(in crate::node_runtime) fn publication(&self) -> PublicationObservation {
        self.sender.observation()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.sender.application_observation(node)
    }
    fn require_embedded_origin(&self) -> Result<(), FanoutError> {
        if self.custody.captured.remote_request.is_some() {
            return Err(Error::Window(
                "remote UploadPart publication requires its original remote section".into(),
            )
            .into());
        }
        Ok(())
    }
    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), FanoutError> {
        self.require_embedded_origin()?;
        self.binding.require_valid()?;
        installation::require_section(&self.custody, section)?;
        Ok(())
    }
    pub(in crate::node_runtime) fn publish_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), FanoutError> {
        self.publish_inner(
            section,
            #[cfg(test)]
            |_| Ok(()),
        )
    }
    fn publish_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), FanoutError> {
        self.require_section(section)?;
        let deadline = self.custody.custody.read.deadline();
        #[cfg(not(test))]
        self.sender.send_embedded(section, deadline)?;
        #[cfg(test)]
        self.sender
            .test_send_embedded_with_hook(section, deadline, hook)?;
        Ok(())
    }
    pub(in crate::node_runtime) fn apply_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        node: NodeId,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.apply_inner(
            section,
            node,
            #[cfg(test)]
            |_| Ok(()),
        )
    }
    fn apply_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        node: NodeId,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.require_section(section)?;
        require_cohort_application_order(
            &self.custody.custody.terminal.owner.route,
            &self.sender,
            node,
        )?;
        let target = section.application_target(node)?;
        let deadline = self.custody.custody.read.deadline();
        #[cfg(not(test))]
        let state = self.sender.apply_embedded(&target, deadline)?;
        #[cfg(test)]
        let state = self
            .sender
            .test_apply_embedded_with_hook(&target, deadline, hook)?;
        Ok(state)
    }
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<
        StreamPartTerminal<'request, 'route>,
        StreamPartTerminalHandoffFailure<'request, 'route>,
    > {
        self.into_terminal_parts(false)
            .map(|parts| StreamPartTerminal::new(parts.terminal, parts.binding))
    }
    pub(in crate::node_runtime) fn into_remote_terminal(
        self,
    ) -> Result<
        RemoteStreamPartTerminal<'request, 'route>,
        StreamPartTerminalHandoffFailure<'request, 'route>,
    > {
        self.into_terminal_parts(true).map(|parts| {
            RemoteStreamPartTerminal::new(
                parts.terminal,
                parts.binding,
                parts.identity.expect("remote snapshot retains session"),
            )
        })
    }
    fn into_terminal_parts(
        self,
        remote: bool,
    ) -> Result<TerminalParts<'request, 'route>, StreamPartTerminalHandoffFailure<'request, 'route>>
    {
        let checked = (|| {
            if remote {
                if self.custody.captured.remote_request.is_none() {
                    return Err(Error::Window(
                        "remote UploadPart terminal requires remote preparation".into(),
                    )
                    .into());
                }
            } else {
                self.require_embedded_origin()?;
            }
            self.binding.require_valid()?;
            self.custody.custody.require_valid()?;
            let route = &self.custody.custody.terminal.owner.route;
            require_cohort_completion(route, &self.sender)?;
            terminal_work_for_handoff(route, &self.sender)
        })();
        let (work, slot_work) = match checked {
            Ok(work) => work,
            Err(error) => {
                return Err(StreamPartTerminalHandoffFailure {
                    publication: Box::new(self),
                    error,
                })
            }
        };
        let Self {
            custody,
            sender,
            binding,
        } = self;
        let identity = custody.custody.read.into_remote_session_identity();
        let route = custody.custody.terminal.owner.route;
        Ok(TerminalParts {
            terminal: CompleteTerminalHandoff::from_confirmed_owner(
                CompleteFanoutSender { route, sender },
                work,
                slot_work,
            ),
            binding,
            identity,
        })
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_publish(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), FanoutError> {
        self.publish_inner(section, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        node: NodeId,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.apply_inner(section, node, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        self.custody.test_binding_state()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_cutoff(&self) -> (Instant, u64) {
        let PublicationSource::Submitted { deadline, .. } = &self.sender.source else {
            unreachable!()
        };
        let cutoff = deadline.0.get().unwrap();
        (cutoff.local, cutoff.portable.portable_wall_valid_until_ms)
    }
}
