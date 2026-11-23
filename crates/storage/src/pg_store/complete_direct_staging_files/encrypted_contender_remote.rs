// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bounded contender publication under the original remote-primary section.
//! Connectivity never chooses the command, member order, or another deadline.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;

impl AcknowledgedEncryptedDirectPayload<'_> {
    pub(super) fn borrow_contender_primary<'session>(
        &self,
        primary: &UnixStorageNodeClient,
        session: &'session UnixStorageNodeMetadataCommandSession,
    ) -> Result<CompletePrimarySessionBorrow<'session>, Error> {
        self.work.require_deadline()?;
        let permit = DirectStagingPreparation {
            custody: &self.custody,
        };
        permit.require_valid()?;
        self.custody
            .writer()
            .window
            .terminal
            .owner
            .require_primary(primary, session)?;
        let identity = self.custody.preparation_session.as_ref().ok_or_else(|| {
            Error::Window("remote contender requires original primary session".into())
        })?;
        session.require_identity(identity)?;
        let held = session.borrow_complete_primary(
            primary,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            self.work.bounds().0,
        )?;
        permit.require_remote_session(&held)?;
        Ok(held)
    }
}

impl<'route> DirectContenderInspection<'route> {
    pub(in crate::node_runtime) fn into_remote_drain(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<DirectContenderPublication<'route>, StagingFileHandoffFailure<Self>> {
        if let Err(error) = self
            .payload
            .borrow_contender_primary(primary, session)
            .map(drop)
        {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        self.into_checked_drain()
    }
}

impl<'route> DirectContenderPublication<'route> {
    pub(in crate::node_runtime) fn into_remote_terminal(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<DirectContenderTerminal<'route>, StagingFileHandoffFailure<Self>> {
        if let Err(error) = self
            .payload
            .borrow_contender_primary(primary, session)
            .map(drop)
        {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        self.into_checked_terminal()
    }

    /// None selects embedded transport for the derived replica, never a local
    /// shadow of a remote member. Marker publication uses the original primary
    /// session and takes no target. Primary application requires that client.
    pub(in crate::node_runtime) fn advance_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        target: Option<&UnixStorageNodeClient>,
    ) -> Result<ContenderProgress, FanoutError> {
        let mut held = self.payload.borrow_contender_primary(primary, session)?;
        let route = &self.payload.custody.writer().window.terminal.owner.route;
        self.sender.require_cohort_subject(route)?;
        let deadline = self.payload.work.bounds().0;
        let unexpected = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "remote contender progress requires the next captured cohort target",
        };
        if self.publication() != PublicationObservation::MarkerConfirmed {
            if target.is_some() {
                return Err(unexpected().into());
            }
            self.payload.work.begin_attempt()?;
            self.sender.send_remote_held(&mut held, deadline)?;
            return Ok(ContenderProgress::MarkerConfirmed);
        }
        let Some(node) = self.next_application() else {
            if target.is_some() {
                return Err(unexpected().into());
            }
            return Ok(ContenderProgress::ReadyForTerminal);
        };
        require_cohort_application_order(route, &self.sender, node)?;
        if let Some(target) = target {
            if target.node_id() != node {
                return Err(unexpected().into());
            }
            route.require_client(target)?;
            self.payload.work.begin_attempt()?;
            if node == route.primary() {
                session.require_origin(target)?;
                self.sender.apply_remote_held(&mut held, deadline)?;
            } else {
                self.sender
                    .apply_remote_in_fanout(target, route, deadline)?;
            }
        } else {
            // The closed target owns its own live borrow throughout local
            // admission and application. Release only this local mutex borrow,
            // not the connection's primary section, before acquiring it.
            drop(held);
            let identity = self
                .payload
                .custody
                .preparation_session
                .as_ref()
                .expect("validated original primary session");
            let target = route
                .embedded_replica_target_in_session(primary, session, identity, node, deadline)?;
            DirectStagingPreparation {
                custody: &self.payload.custody,
            }
            .require_valid()?;
            self.payload.work.begin_attempt()?;
            self.sender.apply_embedded(&target, deadline)?;
        }
        Ok(ContenderProgress::ReplicaApplied(node))
    }
}

impl DirectContenderTerminal<'_> {
    /// Keep the original object-primary section live across the contender's
    /// separate bucket-PG release. No waiting-request resource is released.
    pub(in crate::node_runtime) fn release_reservation_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), DirectContenderReleaseError> {
        let _held = self
            .payload
            .borrow_contender_primary(primary, session)
            .map_err(DirectContenderReleaseError::Authority)?;
        if matches!(
            self.reservation(),
            TerminalReservationObservation::NotRequired | TerminalReservationObservation::Released
        ) {
            return Ok(());
        }
        self.payload
            .work
            .begin_attempt()
            .map_err(|e| DirectContenderReleaseError::Authority(e.into()))?;
        if self.terminal.work().retained_finalization_proof {
            self.terminal.release_retained_finalizer_reservation()
        } else {
            self.terminal.release_reservation()
        }
        .map_err(DirectContenderReleaseError::Reservation)
    }

    pub(in crate::node_runtime) fn retire_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), Error> {
        // Validate the original identity with a live bounded borrow. The closed
        // retirement sender reacquires that same connection's mutex; it cannot
        // reopen it or renew its deadline. Do not recursively hold the mutex.
        self.payload
            .borrow_contender_primary(primary, session)
            .map(drop)?;
        if self.retirement() == TerminalSlotRetirementObservation::Retired {
            return Ok(());
        }
        self.payload.work.begin_attempt()?;
        self.terminal
            .retire_remote(primary, session, self.payload.work.bounds().0)
            .map_err(|e| Error::Window(e.to_string()))
    }
}
