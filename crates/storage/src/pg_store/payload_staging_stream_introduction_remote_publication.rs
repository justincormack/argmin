// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consume installed custody, preserving the original primary session through
//! publication and witness-first application. Terminal handoff is consuming;
//! neither publication nor terminal observation grants physical authority.
use super::*;
use crate::metadata_command::MetadataCommandReplicaState;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompletePublicationSender, FanoutError, PublicationObservation,
    StagingWindowConfirmationError as Error,
};

#[path = "payload_staging_stream_introduction_remote_terminal.rs"]
mod terminal;
pub(in crate::node_runtime::pg_store) use terminal::RemoteStreamIntroductionTerminalTransfer;
pub(in crate::node_runtime::pg_store) use terminal::{
    ClosedFirstSegmentRejection, EmptyUploadPartParkFailure, ReleasedEmptyUploadPart,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteStreamIntroductionTerminal, RemoteStreamIntroductionWindow,
};

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionPublication<'a> {
    binding: RemoteStreamIntroductionBinding<'a>,
    sender: CompletePublicationSender,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionPublicationFailure<'a> {
    owner: Box<RemoteStreamIntroductionSubmission<'a>>,
    error: Error,
}
impl<'a> RemoteStreamIntroductionPublicationFailure<'a> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_submission(self) -> RemoteStreamIntroductionSubmission<'a> {
        *self.owner
    }
}
impl<'a> RemoteStreamIntroductionSubmission<'a> {
    pub(in crate::node_runtime) fn into_publication(
        self,
    ) -> Result<
        crate::node_runtime::pg_store::RemoteStreamIntroductionPublication<'a>,
        crate::node_runtime::pg_store::RemoteStreamIntroductionPublicationFailure<'a>,
    > {
        if self.installation() != StreamIntroductionInstallation::Installed {
            return Err(RemoteStreamIntroductionPublicationFailure {
                owner: Box::new(self),
                error: Error::Window(
                    "remote stream introduction publication requires confirmed installation".into(),
                ),
            });
        }
        // Effect-free transfer works after expiry; it never renews authority.
        let RemoteStreamIntroductionPreparation {
            binding,
            submission,
        } = self.prepared;
        let sender = submission.into_publication_sender_with_cutoff(
            binding.route.primary(),
            binding.deadline,
            binding.cutoff,
        );
        Ok(RemoteStreamIntroductionPublication { binding, sender })
    }
}
impl RemoteStreamIntroductionPublication<'_> {
    pub(in crate::node_runtime::pg_store) fn into_recovery_identity(
        self,
    ) -> RemoteIntroductionRecoveryIdentity {
        self.binding.recovery
    }

    pub(in crate::node_runtime::pg_store) fn recovery_applications(
        &self,
    ) -> Vec<(NodeId, ApplicationObservation)> {
        self.binding
            .route
            .nodes()
            .map(|node| (node, self.application(node)))
            .collect()
    }

    pub(in crate::node_runtime::pg_store) fn retry_bounds(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        self.binding.retry_bounds()
    }

    pub(in crate::node_runtime::pg_store) fn finish_application(
        &mut self,
        replicas: &[&UnixStorageNodeClient],
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<(), FanoutError> {
        self.binding.require_valid()?;
        self.binding
            .route
            .require_complete_replica_clients(replicas)?;
        let primary = self.binding.route.primary();
        let mut nodes: Vec<_> = self.binding.route.nodes().collect();
        nodes.sort_unstable();
        if let Some(witness) = nodes.iter().copied().find(|n| *n != primary) {
            nodes.retain(|n| *n != witness && *n != primary);
            nodes.insert(0, primary);
            nodes.insert(0, witness);
        }
        if self.publication() != PublicationObservation::MarkerConfirmed {
            #[cfg(test)]
            hook("marker", "before")?;
            self.publish_exact()?;
            #[cfg(test)]
            hook("marker", "after")?;
        }
        for node in nodes {
            if self.application(node) == ApplicationObservation::Applied {
                continue;
            }
            #[cfg(test)]
            hook("application", "before")?;
            if node == primary {
                self.apply_remote_exact(self.binding.client)?;
            } else if let Some(client) = replicas.iter().find(|p| p.node_id() == node) {
                self.apply_remote_exact(client)?;
            } else {
                self.apply_embedded_replica(node)?;
            }
            #[cfg(test)]
            hook("application", "after")?;
        }
        Ok(())
    }

    fn borrow_primary(&self) -> Result<CompletePrimarySessionBorrow<'_>, Error> {
        let b = &self.binding;
        let held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        b.require_session(&held)?;
        Ok(held)
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.sender
            .id()
            .expect("introduction retains its submission")
    }
    pub(in crate::node_runtime) fn publication(&self) -> PublicationObservation {
        self.sender.observation()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.sender.application_observation(node)
    }
    pub(in crate::node_runtime) fn publish(&mut self) -> Result<(), Error> {
        self.publish_exact()
            .map_err(|e| Error::Window(e.to_string()))
    }
    fn publish_exact(&mut self) -> Result<(), FanoutError> {
        // Borrow the binding, not the whole owner, while mutating sender history.
        let b = &self.binding;
        let mut held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        b.require_session(&held)?;
        self.sender
            .send_remote_held(&mut held, b.deadline)
            .map_err(Into::into)
    }
    pub(in crate::node_runtime) fn apply_remote(
        &mut self,
        target: &UnixStorageNodeClient,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.apply_remote_exact(target)
            .map_err(|e| Error::Window(e.to_string()))
    }
    fn apply_remote_exact(
        &mut self,
        target: &UnixStorageNodeClient,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        let b = &self.binding;
        let mut held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        b.require_session(&held)?;
        b.route.require_client(target)?;
        self.sender
            .require_cohort_application(b.route, target.node_id())?;
        if target.node_id() == b.route.primary() {
            b.session.require_origin(target)?;
            self.sender
                .apply_remote_held(&mut held, b.deadline)
                .map_err(Into::into)
        } else {
            // Keep the original primary mutex held across the replica response.
            self.sender
                .apply_remote_replica_in_cohort(b.route, target, b.deadline)
        }
    }
    pub(in crate::node_runtime) fn apply_embedded_replica(
        &mut self,
        node: NodeId,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.apply_embedded_inner(
            node,
            #[cfg(test)]
            |_| Ok(()),
        )
    }
    fn apply_embedded_inner(
        &mut self,
        node: NodeId,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, Error> {
        let b = &self.binding;
        b.require_valid()?;
        self.sender
            .require_cohort_application(b.route, node)
            .map_err(|e| Error::Window(e.to_string()))?;
        let target = b.route.embedded_replica_target_in_session(
            b.client,
            b.session,
            &b.identity,
            node,
            b.deadline,
        )?;
        // Target retains the primary mutex. Do not recursively acquire it here.
        b.route.window_confirmation_deadline(b.client, b.deadline)?;
        #[cfg(not(test))]
        let result = self.sender.apply_embedded(&target, b.deadline);
        #[cfg(test)]
        let result = self
            .sender
            .test_apply_embedded_with_hook(&target, b.deadline, hook);
        result.map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime) fn confirmed_members(&self) -> Result<usize, Error> {
        let _held = self.borrow_primary()?;
        self.sender
            .confirmed_cohort_members(self.binding.route)
            .map_err(|e| Error::Window(e.to_string()))
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply_embedded(
        &mut self,
        node: NodeId,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, Error> {
        self.apply_embedded_inner(node, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(
        &self,
    ) -> (
        Instant,
        StorageRpcOperationDeadline,
        submission::InstallationObservation,
    ) {
        (
            self.binding.deadline,
            self.sender.test_captured_cutoff(),
            self.sender.installation_observation().unwrap().installation,
        )
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_publication_is_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <RemoteStreamIntroductionPublication<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionPublicationFailure<'_> as NotClone<_>>::check;
    }
}
