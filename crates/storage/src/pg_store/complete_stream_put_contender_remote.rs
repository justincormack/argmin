// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One retained contender, original session and finite cohort. No slot loop or
//! reconnect. Completion (including a clear slot) permits only reinspection.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation;

#[path = "complete_stream_put_request_remote.rs"]
mod request;
pub(in crate::node_runtime::pg_store) use request::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutAfterContender<'route> {
    waiting: StreamPutReinspection<'route>,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutAfterContenderFailure<'route> {
    failure: StreamPutReinspectionFailure<'route>,
}

impl<'route> RemoteStreamPutAfterContender<'route> {
    pub(in crate::node_runtime) fn reinspect_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<PreparedStreamPutSnapshot<'route>, RemoteStreamPutAfterContenderFailure<'route>>
    {
        self.waiting
            .reinspect_remote(primary, session)
            .map_err(|failure| RemoteStreamPutAfterContenderFailure { failure })
    }
}
impl<'route> RemoteStreamPutAfterContenderFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }
    pub(in crate::node_runtime) fn retry_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<PreparedStreamPutSnapshot<'route>, Self> {
        self.failure
            .retry_remote(primary, session)
            .map_err(|failure| Self { failure })
    }
}

fn borrow_primary<'session>(
    waiting: &StreamPutReinspection<'_>,
    primary: &UnixStorageNodeClient,
    session: &'session UnixStorageNodeMetadataCommandSession,
) -> Result<CompletePrimarySessionBorrow<'session>, Error> {
    let custody = &waiting.snapshot.custody;
    custody.require_valid()?;
    custody.terminal.owner.require_primary(primary, session)?;
    let held = session.borrow_complete_primary(
        primary,
        custody.id().pg_id(),
        custody.id().cluster_epoch(),
        custody.read.deadline(),
    )?;
    custody.read.require_remote_session(&held)?;
    Ok(held)
}

impl<'route> StreamPutContender<'route> {
    pub(in crate::node_runtime) fn finish_remote(
        mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<RemoteStreamPutAfterContender<'route>, StreamPutContenderFailure<'route>> {
        let checked = (|| {
            let _held = borrow_primary(&self.waiting, primary, session)?;
            self.waiting
                .snapshot
                .custody
                .terminal
                .owner
                .route
                .require_complete_replica_clients(replicas)?;
            Ok::<_, Error>(())
        })();
        if let Err(error) = checked {
            return Err(self.fail(error));
        }
        if let Phase::Captured(pending) = &mut self.phase {
            let Some((context, _)) = pending.pending.as_ref() else {
                return Ok(RemoteStreamPutAfterContender {
                    waiting: self.waiting,
                });
            };
            // Expand only with waiting-stream coverage for the additional
            // terminal obligations. No cleanup is inferred from empty vectors.
            if !matches!(
                context.terminal_slot_work(),
                TerminalSlotWork::Quiescent
                    | TerminalSlotWork::ReservationOnly
                    | TerminalSlotWork::UploadPartCreation
                    | TerminalSlotWork::ObjectDeletion
                    | TerminalSlotWork::DirectPutPublication
                    | TerminalSlotWork::StreamPutPublication
                    | TerminalSlotWork::FirstPartPublication
                    | TerminalSlotWork::PartReplacementPublication
                    | TerminalSlotWork::MultipartCompletion
                    | TerminalSlotWork::StreamAbort
                    | TerminalSlotWork::MultipartAbort
                    | TerminalSlotWork::AbandonedPart
            ) {
                return Err(self.fail(Error::Window(
                    "remote stream contender terminal work is not integrated".into(),
                )));
            }
            let route = match self
                .waiting
                .snapshot
                .custody
                .terminal
                .owner
                .route
                .retain_current()
            {
                Ok(route) => route,
                Err(error) => return Err(self.fail(error.into())),
            };
            let cutoff = CapturedPublicationDeadline {
                local: self.waiting.snapshot.custody.read.deadline(),
                portable: self.waiting.snapshot.custody.read.publication_cutoff(),
            };
            let deadline = cutoff.local;
            pending.publication_deadline = PublicationDeadline(std::sync::OnceLock::from(cutoff));
            let Phase::Captured(pending) = self.phase else {
                unreachable!()
            };
            let sender = pending.into_publication_sender(route.primary(), deadline);
            self.phase = Phase::Publishing(Box::new(CompleteFanoutSender { route, sender }));
        }
        let deadline = self.waiting.snapshot.custody.read.deadline();
        if let Phase::Publishing(owner) = &mut self.phase {
            let result = (|| {
                owner.sender.require_cohort_subject(&owner.route)?;
                let primary_node = owner.route.primary();
                let mut nodes: Vec<_> = owner.route.nodes().collect();
                nodes.sort_unstable();
                if let Some(witness) = nodes.iter().copied().find(|node| *node != primary_node) {
                    nodes.retain(|node| *node != primary_node && *node != witness);
                    nodes.insert(0, primary_node);
                    nodes.insert(0, witness);
                }
                if owner.sender.observation() != PublicationObservation::MarkerConfirmed {
                    let mut held = borrow_primary(&self.waiting, primary, session)?;
                    owner.sender.send_remote_held(&mut held, deadline)?;
                }
                for node in nodes {
                    if owner.sender.application_observation(node) == ApplicationObservation::Applied
                    {
                        continue;
                    }
                    require_cohort_application_order(&owner.route, &owner.sender, node)?;
                    let mut held = borrow_primary(&self.waiting, primary, session)?;
                    if node == primary_node {
                        owner.sender.apply_remote_held(&mut held, deadline)?;
                    } else if let Some(target) =
                        replicas.iter().find(|target| target.node_id() == node)
                    {
                        owner
                            .sender
                            .apply_remote_in_fanout(target, &owner.route, deadline)?;
                    } else {
                        // Preflight proved this is embedded, not a remote shadow.
                        // The closed target retains the original session borrow.
                        drop(held);
                        let custody = &self.waiting.snapshot.custody;
                        let target = custody.read.stream_embedded_replica_target(
                            &owner.route,
                            primary,
                            session,
                            node,
                        )?;
                        custody.require_valid()?;
                        owner.sender.apply_embedded(&target, deadline)?;
                    }
                }
                require_cohort_completion(&owner.route, &owner.sender)?;
                terminal_work_for_handoff(&owner.route, &owner.sender)
            })();
            let (work, slot_work) = match result {
                Ok(work) => work,
                Err(error) => return Err(self.failed(StreamPutContenderError::Publication(error))),
            };
            let Phase::Publishing(owner) = self.phase else {
                unreachable!()
            };
            self.phase = Phase::Terminal(Box::new(CompleteTerminalHandoff::from_confirmed_owner(
                *owner, work, slot_work,
            )));
        }
        let Phase::Terminal(owner) = &mut self.phase else {
            unreachable!()
        };
        if !matches!(
            required_reservation(owner),
            TerminalReservationObservation::NotRequired | TerminalReservationObservation::Released
        ) {
            // This is only the contender's exact proof; never the waiting stream's.
            let _held = match borrow_primary(&self.waiting, primary, session) {
                Ok(held) => held,
                Err(error) => return Err(self.fail(error)),
            };
            let released = if owner.work().retained_finalization_proof {
                owner.release_retained_finalizer_reservation()
            } else {
                owner.release_reservation()
            };
            if let Err(error) = released {
                return Err(self.failed(StreamPutContenderError::Release(error)));
            }
        }
        if owner.slot_retirement_observation() != TerminalSlotRetirementObservation::Retired {
            let mut held = match borrow_primary(&self.waiting, primary, session) {
                Ok(held) => held,
                Err(error) => return Err(self.fail(error)),
            };
            if let Err(error) = owner.retire_remote_held(&mut held, deadline) {
                return Err(self.failed(StreamPutContenderError::Retirement(error)));
            }
        }
        Ok(RemoteStreamPutAfterContender {
            waiting: self.waiting,
        })
    }
}

impl<'route> StreamPutContenderFailure<'route> {
    pub(in crate::node_runtime) fn retry_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<RemoteStreamPutAfterContender<'route>, Self> {
        self.owner.finish_remote(primary, session, replicas)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_remote_observations(
        &self,
        node: NodeId,
    ) -> (
        &'static str,
        PublicationObservation,
        ApplicationObservation,
        Option<TerminalReservationObservation>,
        Option<TerminalSlotRetirementObservation>,
    ) {
        match &self.owner.phase {
            Phase::Captured(_) => (
                "captured",
                PublicationObservation::NoAttemptObserved,
                ApplicationObservation::NoAttemptObserved,
                None,
                None,
            ),
            Phase::Publishing(owner) => (
                "publishing",
                owner.sender.observation(),
                owner.sender.application_observation(node),
                None,
                None,
            ),
            Phase::Terminal(owner) => (
                "terminal",
                PublicationObservation::MarkerConfirmed,
                owner.application_observation(node),
                Some(required_reservation(owner)),
                Some(owner.slot_retirement_observation()),
            ),
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_remote_evidence(
        &self,
    ) -> (MetadataCommandReplicaState, Vec<u8>, Instant, u64) {
        self.owner.waiting.snapshot.test_reinspection_evidence()
    }
}
