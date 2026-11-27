// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming publication keeps the captured stream snapshot and predecessor
//! custody until every original member confirms the exact terminal command.
//! No deadline renewal, sender extraction, reinspection or cleanup on Drop.
use super::*;

#[path = "complete_stream_put_publication_remote.rs"]
mod remote;

#[path = "complete_stream_put_retirement.rs"]
mod retirement;
pub(in crate::node_runtime) use retirement::StreamPutFinishFailure;
use retirement::StreamPutTerminal;

#[path = "complete_stream_put_remote_terminal.rs"]
mod remote_terminal;
pub(in crate::node_runtime) use remote_terminal::RemoteStreamPutFinishFailure;
use remote_terminal::RemoteStreamPutTerminal;

#[must_use]
pub(in crate::node_runtime) struct StreamPutTerminalPublication<'route> {
    custody: PreparedStreamPutSnapshot<'route>,
    sender: CompletePublicationSender,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutPublicationFailure<'route> {
    submission: Box<StreamPutTerminalSubmission<'route>>,
    error: Error,
}

impl<'route> StreamPutPublicationFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_submission(self) -> StreamPutTerminalSubmission<'route> {
        *self.submission
    }
}

impl<'route> StreamPutTerminalSubmission<'route> {
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<StreamPutTerminalPublication<'route>, StreamPutPublicationFailure<'route>> {
        if self.installation() != StreamPutTerminalInstallationObservation::Installed {
            return Err(StreamPutPublicationFailure {
                submission: Box::new(self),
                error: Error::Window(
                    "stream PUT publication requires confirmed installation".into(),
                ),
            });
        }
        // This transfer has no effects and can retain expired custody. Every
        // publication/apply/terminal transition rechecks the original bounds.
        let PreparedStreamPutTerminal { custody, command } = self.prepared;
        let sender = command.into_publication_sender(
            custody.custody.terminal.owner.route.primary(),
            &custody.custody.read,
        );
        Ok(StreamPutTerminalPublication { custody, sender })
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutTerminalHandoffFailure<'route> {
    publication: Box<StreamPutTerminalPublication<'route>>,
    error: FanoutError,
}

impl<'route> StreamPutTerminalHandoffFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &FanoutError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_publication(self) -> StreamPutTerminalPublication<'route> {
        *self.publication
    }
}

impl<'route> StreamPutTerminalPublication<'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.sender.id().expect("stream PUT retains its terminal")
    }
    pub(in crate::node_runtime) fn publication(&self) -> PublicationObservation {
        self.sender.observation()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.sender.application_observation(node)
    }
    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), FanoutError> {
        self.require_embedded_origin()?;
        super::require_section(&self.custody, section)?;
        Ok(())
    }
    fn require_embedded_origin(&self) -> Result<(), FanoutError> {
        if self.custody.captured.remote_request.is_some() {
            return Err(Error::Window(
                "remote stream PUT publication requires its original remote section".into(),
            )
            .into());
        }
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
    ) -> Result<StreamPutTerminal<'route>, StreamPutTerminalHandoffFailure<'route>> {
        self.into_terminal_parts(false)
            .map(|(terminal, _)| StreamPutTerminal::new(terminal))
    }

    pub(in crate::node_runtime) fn into_remote_terminal(
        self,
    ) -> Result<RemoteStreamPutTerminal<'route>, StreamPutTerminalHandoffFailure<'route>> {
        self.into_terminal_parts(true).map(|(terminal, identity)| {
            RemoteStreamPutTerminal::new(
                terminal,
                identity.expect("remote snapshot retains session"),
            )
        })
    }

    fn into_terminal_parts(
        self,
        remote: bool,
    ) -> Result<
        (
            CompleteTerminalHandoff<'route>,
            Option<crate::node_client::MetadataCommandSessionIdentity>,
        ),
        StreamPutTerminalHandoffFailure<'route>,
    > {
        let checked = (|| {
            if remote {
                if self.custody.captured.remote_request.is_none() {
                    return Err(Error::Window(
                        "remote stream PUT terminal requires remote preparation".into(),
                    )
                    .into());
                }
            } else {
                self.require_embedded_origin()?;
            }
            self.custody.custody.require_valid()?;
            let route = &self.custody.custody.terminal.owner.route;
            require_cohort_completion(route, &self.sender)?;
            terminal_work_for_handoff(route, &self.sender)
        })();
        let (work, slot_work) = match checked {
            Ok(work) => work,
            Err(error) => {
                return Err(StreamPutTerminalHandoffFailure {
                    publication: Box::new(self),
                    error,
                })
            }
        };
        // All members now retain exact object/reclaim references and resource
        // obligations. Only resolved predecessor/snapshot bookkeeping is dropped.
        let Self { custody, sender } = self;
        let identity = custody.custody.read.into_remote_session_identity();
        let route = custody.custody.terminal.owner.route;
        Ok((
            CompleteTerminalHandoff::from_confirmed_owner(
                CompleteFanoutSender { route, sender },
                work,
                slot_work,
            ),
            identity,
        ))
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
