// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming introduction publication keeps the exact submission, admission,
//! original cohort and both cutoffs. Completion is observation only: it cannot
//! release creation proofs, retire the slot or grant physical-write authority.
use super::*;
use crate::metadata_command::MetadataCommandReplicaState;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompletePublicationSender, PublicationObservation,
    StagingWindowConfirmationError as Error,
};

#[path = "payload_staging_stream_introduction_terminal.rs"]
mod terminal;
pub(in crate::node_runtime::pg_store) use terminal::StreamIntroductionTerminalTransfer;
pub(super) use terminal::{StreamIntroductionTerminal, StreamIntroductionWindow};

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionPublication<'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    cohort: crate::cluster::CompleteFanoutRoute<'route>,
    sender: CompletePublicationSender,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionPublicationFailure<'section, 'route> {
    owner: Box<CapturedStreamIntroduction<'section, 'route>>,
    error: StagingWindowConfirmationError,
}

impl<'section, 'route> StreamIntroductionPublicationFailure<'section, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StagingWindowConfirmationError {
        &self.error
    }

    pub(in crate::node_runtime) fn into_introduction(
        self,
    ) -> CapturedStreamIntroduction<'section, 'route> {
        *self.owner
    }
}

impl<'section, 'route> CapturedStreamIntroduction<'section, 'route> {
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<
        StreamIntroductionPublication<'section, 'route>,
        StreamIntroductionPublicationFailure<'section, 'route>,
    > {
        if self.installation() != StreamIntroductionInstallation::Installed {
            return Err(StreamIntroductionPublicationFailure {
                owner: Box::new(self),
                error: StagingWindowConfirmationError::Window(
                    "stream introduction publication requires confirmed installation".into(),
                ),
            });
        }
        // Transfer is effect-free, including after expiry. No new deadline is
        // sampled, and neither sender nor original history can be detached.
        let sender = self.submission.into_publication_sender_with_cutoff(
            self.section.node_id(),
            self.deadline,
            self.cutoff,
        );
        Ok(StreamIntroductionPublication {
            section: self.section,
            cohort: self.cohort,
            sender,
            fence: self.fence,
            deadline: self.deadline,
            cutoff: self.cutoff,
        })
    }
}

impl StreamIntroductionPublication<'_, '_> {
    /// Finite original cohort, witness first. Confirmed work is skipped on
    /// explicit retry; no contender or fresh authority can enter this pass.
    pub(super) fn finish_application(
        &mut self,
        replicas: &[&crate::node_client::UnixStorageNodeClient],
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.require_valid()?;
        self.cohort.require_complete_replica_clients(replicas)?;
        let primary = self.cohort.primary();
        let mut nodes: Vec<_> = self.cohort.nodes().collect();
        nodes.sort_unstable();
        if let Some(witness) = nodes.iter().copied().find(|node| *node != primary) {
            nodes.retain(|node| *node != witness && *node != primary);
            nodes.insert(0, primary);
            nodes.insert(0, witness);
        }
        if self.publication() != PublicationObservation::MarkerConfirmed {
            self.publish_inner(
                #[cfg(test)]
                |point| hook("marker", point),
            )?;
        }
        for node in nodes {
            if self.application(node) != ApplicationObservation::Applied {
                if let Some(client) = replicas.iter().find(|client| client.node_id() == node) {
                    // The section stays borrowed through the remote attempt.
                    self.require_valid()?;
                    #[cfg(test)]
                    hook("remote application", "before")?;
                    self.sender
                        .apply_remote_replica_in_cohort(&self.cohort, client, self.deadline)
                        .map_err(|error| Error::Window(error.to_string()))?;
                    #[cfg(test)]
                    hook("remote application", "after")?;
                } else {
                    self.apply_inner(
                        node,
                        #[cfg(test)]
                        |point| hook("application", point),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn require_valid(&self) -> Result<(), Error> {
        self.section.require_effect()?;
        self.cohort.require_embedded_section(self.section)?;
        self.fence.require_valid_for(self.section.epoch())?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction original publication cutoff",
            }
            .into());
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.sender
            .id()
            .expect("stream introduction retains submission")
    }

    pub(in crate::node_runtime) fn publication(&self) -> PublicationObservation {
        self.sender.observation()
    }

    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.sender.application_observation(node)
    }

    pub(in crate::node_runtime) fn publish(&mut self) -> Result<(), Error> {
        self.publish_inner(
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn publish_inner(
        &mut self,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.require_valid()?;
        #[cfg(not(test))]
        let result = self.sender.send_embedded(self.section, self.deadline);
        #[cfg(test)]
        let result = self
            .sender
            .test_send_embedded_with_hook(self.section, self.deadline, hook);
        result.map_err(|error| Error::Window(error.to_string()))
    }

    pub(in crate::node_runtime) fn apply(
        &mut self,
        node: NodeId,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.apply_inner(
            node,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn apply_inner(
        &mut self,
        node: NodeId,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.require_valid()?;
        self.sender
            .apply_embedded_in_cohort(
                &self.cohort,
                self.section,
                node,
                self.deadline,
                #[cfg(test)]
                hook,
            )
            .map_err(|error| Error::Window(error.to_string()))
    }

    /// Scalar observation, not independently usable terminal authority. Any
    /// future consuming handoff must revalidate the retained cohort itself.
    pub(in crate::node_runtime) fn confirmed_members(&self) -> Result<usize, Error> {
        self.require_valid()?;
        self.sender
            .confirmed_cohort_members(&self.cohort)
            .map_err(|error| Error::Window(error.to_string()))
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_publish(
        &mut self,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.publish_inner(hook)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply(
        &mut self,
        node: NodeId,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.apply_inner(node, hook)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retained_bounds(
        &self,
    ) -> (
        Instant,
        StorageRpcOperationDeadline,
        submission::InstallationObservation,
    ) {
        (
            self.deadline,
            self.sender.test_captured_cutoff(),
            self.sender
                .installation_observation()
                .expect("submitted introduction")
                .installation,
        )
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_publication_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <StreamIntroductionPublication<'_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionPublicationFailure<'_, '_> as NotClone<_>>::check;
    }
}
