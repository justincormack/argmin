// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One captured, current-epoch contender with integrated terminal work. Each
//! call performs at most one effect; no scanning, sleeping, budget renewal or
//! payload extraction.
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;

#[path = "encrypted_contender_remote.rs"]
mod remote;

#[path = "encrypted_contender_finish.rs"]
mod finish;
pub(in crate::node_runtime::pg_store) use finish::DirectContenderDrainFailure;

#[cfg(test)]
enum ContenderReleaseFault {
    Interrupt,
    LoseReply,
}

#[derive(Debug)]
pub(in crate::node_runtime) enum DirectContenderReleaseError {
    Authority(Error),
    Reservation(crate::BucketSnapshotLoadError),
}

impl std::fmt::Display for DirectContenderReleaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authority(error) => write!(f, "contender release authority: {error}"),
            Self::Reservation(error) => write!(f, "contender reservation release: {error}"),
        }
    }
}

impl std::error::Error for DirectContenderReleaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Authority(error) => error,
            Self::Reservation(error) => error,
        })
    }
}

impl DirectContenderReleaseError {
    pub(in crate::node_runtime) fn authority_error(&self) -> Option<&Error> {
        match self {
            Self::Authority(error) => Some(error),
            Self::Reservation(_) => None,
        }
    }

    pub(in crate::node_runtime) fn reservation_error(
        &self,
    ) -> Option<&crate::BucketSnapshotLoadError> {
        match self {
            Self::Reservation(error) => Some(error),
            Self::Authority(_) => None,
        }
    }
}

#[must_use]
pub(in crate::node_runtime) struct DirectContenderPublication<'route> {
    payload: AcknowledgedEncryptedDirectPayload<'route>,
    sender: CompletePublicationSender,
}

#[must_use]
pub(in crate::node_runtime) struct DirectContenderTerminal<'route> {
    payload: AcknowledgedEncryptedDirectPayload<'route>,
    terminal: CompleteTerminalHandoff<'route>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum ContenderProgress {
    MarkerConfirmed,
    ReplicaApplied(NodeId),
    ReadyForTerminal,
}

impl ContenderProgress {
    pub(in crate::node_runtime) fn is_ready(self) -> bool {
        self == Self::ReadyForTerminal
    }
    pub(in crate::node_runtime) fn applied_node(self) -> Option<NodeId> {
        match self {
            Self::ReplicaApplied(node) => Some(node),
            _ => None,
        }
    }
}

impl AcknowledgedEncryptedDirectPayload<'_> {
    fn require_contender_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        self.work.require_deadline()?;
        DirectStagingPreparation {
            custody: &self.custody,
        }
        .require_section(section)?;
        section.require_effect()?;
        Ok(())
    }
}

impl<'route> DirectContenderInspection<'route> {
    pub(in crate::node_runtime) fn into_embedded_drain(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<DirectContenderPublication<'route>, StagingFileHandoffFailure<Self>> {
        if let Err(error) = self.payload.require_contender_section(section) {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        self.into_checked_drain()
    }

    fn into_checked_drain(
        mut self,
    ) -> Result<DirectContenderPublication<'route>, StagingFileHandoffFailure<Self>> {
        let checked = (|| {
            self.payload.require_contender_capture()?;
            let Some((context, _)) = self.contender.pending.as_ref() else {
                return Err(Error::Window(
                    "direct contender drain requires a captured command".into(),
                ));
            };
            if !matches!(
                context.terminal_slot_work(),
                TerminalSlotWork::Quiescent
                    | TerminalSlotWork::UploadPartCreation
                    | TerminalSlotWork::DirectPutPublication
                    | TerminalSlotWork::StreamPutPublication
                    | TerminalSlotWork::ReservationOnly
                    | TerminalSlotWork::ObjectDeletion
                    | TerminalSlotWork::FirstPartPublication
                    | TerminalSlotWork::PartReplacementPublication
                    | TerminalSlotWork::StreamAbort
                    | TerminalSlotWork::MultipartAbort
                    | TerminalSlotWork::MultipartCompletion
                    | TerminalSlotWork::AbandonedPart
            ) {
                return Err(Error::Window(
                    "direct contender drain requires integrated terminal work".into(),
                ));
            }
            Ok(())
        })();
        if let Err(error) = checked {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        let (local, portable) = self.payload.work.bounds();
        // Preserve both already-captured clocks, rather than deriving a new
        // portable cutoff from time remaining when the contender is selected.
        self.contender.publication_deadline =
            PublicationDeadline(std::sync::OnceLock::from(CapturedPublicationDeadline {
                local,
                portable,
            }));
        let primary = self
            .payload
            .custody
            .writer()
            .window
            .terminal
            .owner
            .route
            .primary();
        let sender = self.contender.into_publication_sender(primary, local);
        Ok(DirectContenderPublication {
            payload: self.payload,
            sender,
        })
    }
}

impl<'route> DirectContenderPublication<'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.sender.id().expect("captured contender")
    }
    pub(in crate::node_runtime) fn publication(&self) -> PublicationObservation {
        self.sender.observation()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.sender.application_observation(node)
    }

    pub(in crate::node_runtime) fn advance_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<ContenderProgress, FanoutError> {
        self.advance_embedded_inner(
            section,
            None,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    /// Advance the derived next member through its admitted Unix/TLS endpoint.
    /// The embedded primary section stays borrowed through transport. A client
    /// supplies connectivity only; it cannot select another node or command.
    pub(in crate::node_runtime) fn advance_mixed(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        target: &UnixStorageNodeClient,
    ) -> Result<ContenderProgress, FanoutError> {
        self.advance_embedded_inner(
            section,
            Some(target),
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn advance_embedded_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        target: Option<&UnixStorageNodeClient>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<ContenderProgress, FanoutError> {
        self.payload.require_contender_section(section)?;
        let route = &self.payload.custody.writer().window.terminal.owner.route;
        self.sender.require_cohort_subject(route)?;
        let deadline = self.payload.work.bounds().0;
        let unexpected_target = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "direct contender progress requires the next captured cohort target",
        };
        if self.sender.observation() != PublicationObservation::MarkerConfirmed {
            if target.is_some() {
                return Err(unexpected_target().into());
            }
            self.payload.work.begin_attempt()?;
            #[cfg(not(test))]
            self.sender.send_embedded(section, deadline)?;
            #[cfg(test)]
            self.sender
                .test_send_embedded_with_hook(section, deadline, hook)?;
            return Ok(ContenderProgress::MarkerConfirmed);
        }
        if let Some(node) = self.next_application() {
            if let Some(target) = target {
                if target.node_id() != node || node == route.primary() {
                    return Err(unexpected_target().into());
                }
                route.require_client(target)?;
                self.payload.work.begin_attempt()?;
                self.sender
                    .apply_remote_replica_in_cohort(route, target, deadline)?;
                return Ok(ContenderProgress::ReplicaApplied(node));
            }
            self.payload.work.begin_attempt()?;
            self.sender.apply_embedded_in_cohort(
                route,
                section,
                node,
                deadline,
                #[cfg(test)]
                hook,
            )?;
            return Ok(ContenderProgress::ReplicaApplied(node));
        }
        if target.is_some() {
            return Err(unexpected_target().into());
        }
        Ok(ContenderProgress::ReadyForTerminal)
    }

    fn next_application(&self) -> Option<NodeId> {
        let route = &self.payload.custody.writer().window.terminal.owner.route;
        let unapplied =
            |node| self.sender.application_observation(node) != ApplicationObservation::Applied;
        let witness = route.nodes().filter(|node| *node != route.primary()).min();
        witness
            .filter(|node| unapplied(*node))
            .or_else(|| unapplied(route.primary()).then_some(route.primary()))
            .or_else(|| route.nodes().filter(|node| unapplied(*node)).min())
    }

    pub(in crate::node_runtime) fn into_terminal(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<DirectContenderTerminal<'route>, StagingFileHandoffFailure<Self>> {
        if let Err(error) = self.payload.require_contender_section(section) {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        self.into_checked_terminal()
    }

    fn into_checked_terminal(
        self,
    ) -> Result<DirectContenderTerminal<'route>, StagingFileHandoffFailure<Self>> {
        let checked = (|| {
            let route = &self.payload.custody.writer().window.terminal.owner.route;
            require_cohort_completion(route, &self.sender)
                .map_err(|e| Error::Window(e.to_string()))?;
            let (work, slot_work) = terminal_work_for_handoff(route, &self.sender)
                .map_err(|e| Error::Window(e.to_string()))?;
            Ok((route.retain_current()?, work, slot_work))
        })();
        let (route, work, slot_work) = match checked {
            Ok(checked) => checked,
            Err(error) => return Err(StagingFileHandoffFailure::new(self, error)),
        };
        Ok(DirectContenderTerminal {
            payload: self.payload,
            terminal: CompleteTerminalHandoff::from_confirmed_owner(
                CompleteFanoutSender {
                    route,
                    sender: self.sender,
                },
                work,
                slot_work,
            ),
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_attempts(&self) -> usize {
        self.payload.work.test_attempts()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_terminal_bounds(&self) -> (Instant, u64) {
        self.payload.test_terminal_bounds()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_limit_attempts(&mut self, limit: usize) {
        self.payload.work.test_limit_attempts(limit);
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_advance_embedded_with_hook(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<ContenderProgress, FanoutError> {
        self.advance_embedded_inner(section, None, hook)
    }
}

impl<'route> DirectContenderTerminal<'route> {
    pub(in crate::node_runtime) fn reservation(&self) -> TerminalReservationObservation {
        if self.terminal.work().retained_finalization_proof {
            self.terminal.retained_finalizer_reservation_observation()
        } else {
            self.terminal.reservation_observation()
        }
    }

    /// Release only the contender's required proof after all-member apply:
    /// either its command proof or the retained abandoned finalizer's proof.
    /// The waiting PUT's proof, payload and original budget remain in custody.
    pub(in crate::node_runtime) fn release_reservation_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), DirectContenderReleaseError> {
        self.release_reservation_inner(
            section,
            #[cfg(test)]
            None,
        )
    }

    fn release_reservation_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] fault: Option<ContenderReleaseFault>,
    ) -> Result<(), DirectContenderReleaseError> {
        self.payload
            .require_contender_section(section)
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
        #[cfg(test)]
        if let Some(fault) = fault {
            return match (self.terminal.work().retained_finalization_proof, fault) {
                (true, ContenderReleaseFault::Interrupt) => {
                    self.terminal.test_interrupt_retained_finalizer_release()
                }
                (true, ContenderReleaseFault::LoseReply) => {
                    self.terminal.test_lose_retained_finalizer_release_reply()
                }
                (false, ContenderReleaseFault::Interrupt) => {
                    self.terminal.test_interrupt_reservation_release()
                }
                (false, ContenderReleaseFault::LoseReply) => {
                    self.terminal.test_lose_reservation_release_reply()
                }
            }
            .map_err(DirectContenderReleaseError::Reservation);
        }
        self.release_required_reservation()
    }

    fn release_required_reservation(&mut self) -> Result<(), DirectContenderReleaseError> {
        if self.terminal.work().retained_finalization_proof {
            self.terminal.release_retained_finalizer_reservation()
        } else {
            self.terminal.release_reservation()
        }
        .map_err(DirectContenderReleaseError::Reservation)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_interrupt_reservation_release(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), DirectContenderReleaseError> {
        self.release_reservation_inner(section, Some(ContenderReleaseFault::Interrupt))
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_lose_reservation_release_reply(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), DirectContenderReleaseError> {
        self.release_reservation_inner(section, Some(ContenderReleaseFault::LoseReply))
    }

    pub(in crate::node_runtime) fn retirement(&self) -> TerminalSlotRetirementObservation {
        self.terminal.slot_retirement_observation()
    }

    pub(in crate::node_runtime) fn retire_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        self.retire_embedded_inner(
            section,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    fn retire_embedded_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.payload.require_contender_section(section)?;
        if self.retirement() == TerminalSlotRetirementObservation::Retired {
            return Ok(());
        }
        self.payload.work.begin_attempt()?;
        let deadline = self.payload.work.bounds().0;
        #[cfg(not(test))]
        let result = self.terminal.retire_embedded(section, deadline);
        #[cfg(test)]
        let result = self
            .terminal
            .test_retire_embedded_with_hook(section, deadline, hook);
        result.map_err(|e| Error::Window(e.to_string()))
    }

    /// Only confirmation of this exact slot ends the drain. The returned PUT
    /// must reinspect/revalidate before preparing; another contender is not
    /// silently selected here, and the original budget is never renewed.
    pub(in crate::node_runtime) fn into_payload(
        mut self,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, StagingFileHandoffFailure<Self>> {
        if self.retirement() != TerminalSlotRetirementObservation::Retired {
            return Err(StagingFileHandoffFailure::new(
                self,
                Error::Window("direct contender retirement is not confirmed".into()),
            ));
        }
        self.payload.reinspect_prefix = true;
        Ok(self.payload)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_attempts(&self) -> usize {
        self.payload.work.test_attempts()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_limit_attempts(&mut self, limit: usize) {
        self.payload.work.test_limit_attempts(limit);
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retire_embedded_with_hook(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), Error> {
        self.retire_embedded_inner(section, hook)
    }
}
