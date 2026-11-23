// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Advance the retained remote pair, never rebuild an ordinary sender from the
//! cleanup. Primary serialization remains held through each member's outcome.
use super::*;
use crate::node_runtime::pg_store::CompleteApplicationRequest;

impl RemotePreparedAbandonedPart<'_, '_> {
    pub(in crate::node_runtime) fn cleanup_publication(&self) -> PublicationObservation {
        self.prepared.cleanup_publication()
    }
    pub(in crate::node_runtime) fn cleanup_application(
        &self,
        node: NodeId,
    ) -> ApplicationObservation {
        self.prepared.cleanup_application(node)
    }
    pub(in crate::node_runtime) fn publish(&mut self) -> Result<(), FanoutError> {
        let mut held = self.binding.borrow_primary(&self.prepared.owner)?;
        let permit = AbandonedPartPublication {
            source: &self.prepared.owner,
            candidate: &self.prepared.candidate,
            installation: &self.prepared.installation,
        };
        let request = CompletePublicationRequest::abandoned_part_cleanup_request(&permit)?;
        let transport =
            request.prepare_transport_with_upper_bound(self.binding.deadline, self.binding.cutoff);
        held.send_complete_publication(CompletePublicationAttempt::new(
            &transport,
            &mut self.prepared.publication,
        ))
        .map_err(PublicationAttemptError::from)?;
        Ok(())
    }
    fn require_application(&self, node: NodeId) -> Result<(), FanoutError> {
        self.binding.require_authority(&self.prepared.owner)?;
        if self.prepared.installation != AbandonedPartInstallationObservation::Installed {
            return Err(mismatch("remote part application requires confirmed installation").into());
        }
        if self.prepared.publication != PublicationObservation::MarkerConfirmed {
            return Err(ApplicationAttemptError::PublicationNotConfirmed.into());
        }
        self.prepared.require_cleanup_application_order(node)
    }

    pub(in crate::node_runtime) fn apply_remote(
        &mut self,
        target: &UnixStorageNodeClient,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        let node = target.node_id();
        self.require_application(node)?;
        let mut held = self.binding.borrow_primary(&self.prepared.owner)?;
        let route = &self.prepared.owner.owner.owner.route;
        route.require_client(target)?;
        let permit = AbandonedPartPublication {
            source: &self.prepared.owner,
            candidate: &self.prepared.candidate,
            installation: &self.prepared.installation,
        };
        let request = CompletePublicationRequest::abandoned_part_member_request(&permit, node)?;
        let transport =
            request.prepare_transport_with_upper_bound(self.binding.deadline, self.binding.cutoff);
        let observation = self
            .prepared
            .applications
            .entry(node)
            .or_insert(ApplicationObservation::NoAttemptObserved);
        let result = if node == route.primary() {
            self.binding.session.require_origin(target)?;
            transport.send_application_held(&mut held, observation)
        } else {
            transport.send_application_in_fanout(route, target, observation)
        };
        Ok(result.map_err(ApplicationAttemptError::Remote)?)
    }

    pub(in crate::node_runtime) fn apply_embedded_replica(
        &mut self,
        node: NodeId,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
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
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.require_application(node)?;
        let b = &self.binding;
        let route = &self.prepared.owner.owner.owner.route;
        let target = route.embedded_replica_target_in_session(
            b.client,
            b.session,
            &b.identity,
            node,
            b.deadline,
        )?;
        // Target owns the original session borrow until after local commit.
        b.require_authority(&self.prepared.owner)?;
        let permit = AbandonedPartPublication {
            source: &self.prepared.owner,
            candidate: &self.prepared.candidate,
            installation: &self.prepared.installation,
        };
        let request = CompletePublicationRequest::abandoned_part_member_request(&permit, node)?;
        let transport = request.prepare_transport_with_upper_bound(b.deadline, b.cutoff);
        let application = CompleteApplicationRequest::from_publication_transport(&transport);
        let observation = self
            .prepared
            .applications
            .entry(node)
            .or_insert(ApplicationObservation::NoAttemptObserved);
        if *observation != ApplicationObservation::Applied {
            *observation = ApplicationObservation::Unconfirmed;
        }
        #[cfg(not(test))]
        let result = target.apply_complete_command(&application);
        #[cfg(test)]
        let result = target.test_with_application_authority(&application, |pg, authority| {
            pg.test_apply_embedded_complete_command_with_hook(authority, hook)
        });
        let state = result.map_err(ApplicationAttemptError::Embedded)?;
        *observation = ApplicationObservation::Applied;
        Ok(state)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply_embedded_replica(
        &mut self,
        node: NodeId,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.apply_embedded_inner(node, hook)
    }
}

#[must_use = "the terminal pair still owns its exact preparation session and clocks"]
pub(in crate::node_runtime) struct RemotePartTerminalHandoff<'session, 'route> {
    owner: AbandonedPartTerminalHandoff<'route>,
    binding: Binding<'session>,
}
#[must_use = "failed terminal handoff retains the entire remote pair"]
pub(in crate::node_runtime) struct RemotePartTerminalFailure<'session, 'route> {
    owner: Box<RemotePreparedAbandonedPart<'session, 'route>>,
    error: FanoutError,
}
impl<'session, 'route> RemotePreparedAbandonedPart<'session, 'route> {
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<
        RemotePartTerminalHandoff<'session, 'route>,
        RemotePartTerminalFailure<'session, 'route>,
    > {
        if let Err(error) = self.binding.borrow_primary(&self.prepared.owner).map(drop) {
            return Err(RemotePartTerminalFailure {
                owner: Box::new(self),
                error: error.into(),
            });
        }
        let Self { prepared, binding } = self;
        match prepared.into_terminal() {
            Ok(owner) => Ok(RemotePartTerminalHandoff { owner, binding }),
            Err(failure) => {
                let (prepared, error) = failure.into_parts();
                Err(RemotePartTerminalFailure {
                    owner: Box::new(Self { prepared, binding }),
                    error,
                })
            }
        }
    }
}
impl<'session, 'route> RemotePartTerminalFailure<'session, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &FanoutError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_prepared(
        self,
    ) -> RemotePreparedAbandonedPart<'session, 'route> {
        *self.owner
    }
}
impl RemotePartTerminalHandoff<'_, '_> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_source_valid(&self) -> Result<(), StoreError> {
        self.owner.require_valid()
    }
    pub(in crate::node_runtime) fn release_retained_finalizer_reservation(
        &mut self,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.owner.release_remote_bound(&self.binding)
    }
    pub(in crate::node_runtime) fn retained_finalizer_reservation_observation(
        &self,
    ) -> TerminalReservationObservation {
        self.owner.retained_finalizer_reservation_observation()
    }
    pub(in crate::node_runtime) fn retire(&mut self) -> Result<(), CompleteRetirementSendError> {
        self.owner.retire_remote_bound(&self.binding)
    }
    pub(in crate::node_runtime) fn slot_retirement_observation(
        &self,
    ) -> TerminalSlotRetirementObservation {
        self.owner.slot_retirement_observation()
    }
    pub(in crate::node_runtime) fn source_id(&self) -> MetadataCommandId {
        self.owner.source_id()
    }
    pub(in crate::node_runtime) fn cleanup_id(&self) -> MetadataCommandId {
        self.owner.cleanup_id()
    }
    pub(in crate::node_runtime) fn cleanup_application(
        &self,
        node: NodeId,
    ) -> ApplicationObservation {
        self.owner.cleanup_application(node)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_custody(
        &self,
        source: &ContextualCommand,
        cleanup: &ContextualCommand,
        topology: &crate::PgTopology,
        history: Option<ContextSubmissionObservation>,
    ) {
        self.owner
            .assert_custody_for_test(source, cleanup, topology, history);
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (
            self.binding.deadline,
            self.binding.cutoff.portable_wall_valid_until_ms,
        )
    }
}
