// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Publication and member application borrow the original primary section and
//! retain the complete terminal, predecessor custody and immutable cutoff.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;

impl StreamPutTerminalPublication<'_> {
    pub(in crate::node_runtime) fn apply_embedded_replica(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        node: NodeId,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.apply_embedded_replica_inner(
            primary,
            session,
            node,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn apply_embedded_replica_inner(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        node: NodeId,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        let custody = &self.custody.custody;
        custody.require_valid()?;
        let owner = &custody.terminal.owner;
        owner.require_primary(primary, session)?;
        require_cohort_application_order(&owner.route, &self.sender, node)?;
        let target = custody.read.stream_put_embedded_replica_target(
            &owner.route,
            primary,
            session,
            node,
        )?;
        // Target acquisition may wait for the original primary mutex. Recheck
        // all custody after that wait, and hold the target through confirmation.
        custody.require_valid()?;
        #[cfg(not(test))]
        let state = self
            .sender
            .apply_embedded(&target, custody.read.deadline())?;
        #[cfg(test)]
        let state =
            self.sender
                .test_apply_embedded_with_hook(&target, custody.read.deadline(), hook)?;
        Ok(state)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply_embedded_replica(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        node: NodeId,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        self.apply_embedded_replica_inner(primary, session, node, hook)
    }

    fn borrow_remote_primary<'session>(
        &self,
        client: &UnixStorageNodeClient,
        session: &'session UnixStorageNodeMetadataCommandSession,
    ) -> Result<CompletePrimarySessionBorrow<'session>, FanoutError> {
        let custody = &self.custody.custody;
        custody.require_valid()?;
        custody.terminal.owner.require_primary(client, session)?;
        let held = session.borrow_complete_primary(
            client,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            custody.read.deadline(),
        )?;
        custody.read.require_remote_session(&held)?;
        Ok(held)
    }

    pub(in crate::node_runtime) fn publish_remote(
        &mut self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), FanoutError> {
        let mut held = self.borrow_remote_primary(client, session)?;
        self.sender
            .send_remote_held(&mut held, self.custody.custody.read.deadline())?;
        Ok(())
    }

    pub(in crate::node_runtime) fn apply_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        target: &UnixStorageNodeClient,
    ) -> Result<MetadataCommandReplicaState, FanoutError> {
        let mut held = self.borrow_remote_primary(primary, session)?;
        let custody = &self.custody.custody;
        let route = &custody.terminal.owner.route;
        route.require_client(target)?;
        require_cohort_application_order(route, &self.sender, target.node_id())?;
        let state = if target.node_id() == route.primary() {
            session.require_origin(target)?;
            self.sender
                .apply_remote_held(&mut held, custody.read.deadline())?
        } else {
            // Hold the original primary borrow through replica confirmation;
            // neither another local RPC nor shutdown can detach that section.
            self.sender
                .apply_remote_in_fanout(target, route, custody.read.deadline())?
        };
        Ok(state)
    }
}
