// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One admitted contender, then mandatory reinspection. Failures retain both
//! the exact effect phase and the waiting request's exclusive finalizer borrow.
use super::*;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;
use crate::node_runtime::pg_store::{CompleteRetirementSendError, TerminalReservationObservation};

#[path = "complete_stream_part_contender_remote_drain.rs"]
mod remote_drain;

#[derive(Debug)]
pub(in crate::node_runtime) enum StreamPartContenderError {
    Authority(Error),
    Publication(FanoutError),
    Release(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
}
impl std::fmt::Display for StreamPartContenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authority(e) => write!(f, "UploadPart contender authority: {e}"),
            Self::Publication(e) => write!(f, "UploadPart contender publication: {e}"),
            Self::Release(e) => write!(f, "UploadPart contender release: {e}"),
            Self::Retirement(e) => write!(f, "UploadPart contender retirement: {e}"),
        }
    }
}
impl std::error::Error for StreamPartContenderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Authority(e) => e,
            Self::Publication(e) => e,
            Self::Release(e) => e,
            Self::Retirement(e) => e,
        })
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartContenderFailure<'request, 'route> {
    owner: Box<StreamPartContender<'request, 'route>>,
    error: Box<StreamPartContenderError>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartAfterContender<'request, 'route> {
    waiting: StreamPartReinspection<'request, 'route>,
}

// Do not expose the ordinary reinspection failure: it also permits capturing a
// contender. Even failed post-drain reinspection must retain this barrier.
#[must_use]
pub(in crate::node_runtime) struct StreamPartAfterContenderFailure<'request, 'route> {
    failure: StreamPartReinspectionFailure<'request, 'route>,
}

fn required_reservation(owner: &CompleteTerminalHandoff<'_>) -> TerminalReservationObservation {
    if owner.work().retained_finalization_proof {
        owner.retained_finalizer_reservation_observation()
    } else {
        owner.reservation_observation()
    }
}

impl<'request, 'route> StreamPartContender<'request, 'route> {
    fn fail(self, error: StreamPartContenderError) -> StreamPartContenderFailure<'request, 'route> {
        StreamPartContenderFailure {
            owner: Box::new(self),
            error: Box::new(error),
        }
    }
    pub(in crate::node_runtime) fn finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        StreamPartAfterContender<'request, 'route>,
        StreamPartContenderFailure<'request, 'route>,
    > {
        self.finish(
            section,
            #[cfg(test)]
            false,
            #[cfg(test)]
            |_, _| Ok(()),
        )
    }
    fn finish(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] lose_release_reply: bool,
        #[cfg(test)] mut hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamPartAfterContender<'request, 'route>,
        StreamPartContenderFailure<'request, 'route>,
    > {
        if let Err(error) = self.waiting.require_section(section) {
            return Err(self.fail(StreamPartContenderError::Authority(error)));
        }
        if let Phase::Captured(pending) = &mut self.pending {
            let Some((context, _)) = pending.pending.as_ref() else {
                return Ok(StreamPartAfterContender {
                    waiting: self.waiting,
                });
            };
            if !matches!(
                context.terminal_slot_work(),
                TerminalSlotWork::Quiescent
                    | TerminalSlotWork::ReservationOnly
                    | TerminalSlotWork::UploadPartCreation
                    | TerminalSlotWork::DirectPutPublication
                    | TerminalSlotWork::StreamPutPublication
                    | TerminalSlotWork::FirstPartPublication
                    | TerminalSlotWork::PartReplacementPublication
                    | TerminalSlotWork::ObjectDeletion
                    | TerminalSlotWork::MultipartCompletion
                    | TerminalSlotWork::StreamAbort
                    | TerminalSlotWork::MultipartAbort
                    | TerminalSlotWork::AbandonedPart
            ) {
                return Err(self.fail(StreamPartContenderError::Authority(Error::Window(
                    "UploadPart contender terminal work is not integrated".into(),
                ))));
            }
            if context.terminal_releases_reservation(self.waiting.binding.proof()) {
                return Err(self.fail(StreamPartContenderError::Authority(Error::Window(
                    "UploadPart contender cannot release the waiting finalizer".into(),
                ))));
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
                Err(error) => {
                    return Err(self.fail(StreamPartContenderError::Authority(error.into())))
                }
            };
            let cutoff = CapturedPublicationDeadline {
                local: self.waiting.snapshot.custody.read.deadline(),
                portable: self.waiting.snapshot.custody.read.publication_cutoff(),
            };
            let deadline = cutoff.local;
            pending.publication_deadline = PublicationDeadline(std::sync::OnceLock::from(cutoff));
            let Phase::Captured(pending) = self.pending else {
                unreachable!()
            };
            let sender = pending.into_publication_sender(route.primary(), deadline);
            self.pending = Phase::Publishing(Box::new(CompleteFanoutSender { route, sender }));
        }
        let deadline = self.waiting.snapshot.custody.read.deadline();
        if let Phase::Publishing(owner) = &mut self.pending {
            let result = (|| {
                let primary = owner.route.primary();
                let mut nodes: Vec<_> = owner.route.nodes().collect();
                nodes.sort_unstable();
                for &node in &nodes {
                    section.application_target(node)?;
                }
                if let Some(witness) = nodes.iter().copied().find(|n| *n != primary) {
                    nodes.retain(|n| *n != witness && *n != primary);
                    nodes.insert(0, primary);
                    nodes.insert(0, witness);
                }
                if owner.sender.observation() != PublicationObservation::MarkerConfirmed {
                    #[cfg(not(test))]
                    owner.publish_embedded(section, deadline)?;
                    #[cfg(test)]
                    owner.test_publish_embedded_with_hook(section, deadline, |at| {
                        hook("marker", at)
                    })?;
                }
                for node in nodes {
                    if owner.sender.application_observation(node) != ApplicationObservation::Applied
                    {
                        #[cfg(not(test))]
                        owner.apply_embedded(section, node, deadline)?;
                        #[cfg(test)]
                        owner.test_apply_embedded_with_hook(section, node, deadline, |at| {
                            hook("application", at)
                        })?;
                    }
                }
                require_cohort_completion(&owner.route, &owner.sender)?;
                terminal_work_for_handoff(&owner.route, &owner.sender)
            })();
            let (work, slot_work) = match result {
                Ok(work) => work,
                Err(error) => return Err(self.fail(StreamPartContenderError::Publication(error))),
            };
            let Phase::Publishing(owner) = self.pending else {
                unreachable!()
            };
            self.pending = Phase::Terminal(Box::new(
                CompleteTerminalHandoff::from_confirmed_owner(*owner, work, slot_work),
            ));
        }
        let Phase::Terminal(owner) = &mut self.pending else {
            unreachable!()
        };
        // Release only the captured contender's command/source proof, after every
        // replica applied. The waiting UploadPart's exclusive finalizer remains
        // borrowed throughout release, retirement and subsequent reinspection.
        if !matches!(
            required_reservation(owner),
            TerminalReservationObservation::NotRequired | TerminalReservationObservation::Released
        ) {
            #[cfg(test)]
            if let Err(error) = hook("release", "before-dispatch") {
                return Err(self.fail(StreamPartContenderError::Release(error.into())));
            }
            #[cfg(not(test))]
            let release = if owner.work().retained_finalization_proof {
                owner.release_retained_finalizer_reservation()
            } else {
                owner.release_reservation()
            };
            #[cfg(test)]
            let release = match (owner.work().retained_finalization_proof, lose_release_reply) {
                (true, true) => owner.test_lose_retained_finalizer_release_reply(),
                (true, false) => owner.release_retained_finalizer_reservation(),
                (false, true) => owner.test_lose_reservation_release_reply(),
                (false, false) => owner.release_reservation(),
            };
            if let Err(error) = release {
                return Err(self.fail(StreamPartContenderError::Release(error)));
            }
        }
        #[cfg(not(test))]
        let result = owner.retire_embedded(section, deadline);
        #[cfg(test)]
        let result =
            owner.test_retire_embedded_with_hook(section, deadline, |at| hook("retirement", at));
        if let Err(error) = result {
            return Err(self.fail(StreamPartContenderError::Retirement(error)));
        }
        Ok(StreamPartAfterContender {
            waiting: self.waiting,
        })
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<
        StreamPartAfterContender<'request, 'route>,
        StreamPartContenderFailure<'request, 'route>,
    > {
        self.finish(section, false, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_losing_release_reply(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        StreamPartAfterContender<'request, 'route>,
        StreamPartContenderFailure<'request, 'route>,
    > {
        self.finish(section, true, |_, _| Ok(()))
    }
}

impl<'request, 'route> StreamPartContenderFailure<'request, 'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<StreamPartAfterContender<'request, 'route>, Self> {
        self.owner.test_finish(section, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reservation(
        &self,
    ) -> TerminalReservationObservation {
        let Phase::Terminal(owner) = &self.owner.pending else {
            panic!("terminal phase required")
        };
        required_reservation(owner)
    }
    pub(in crate::node_runtime) fn error(&self) -> &StreamPartContenderError {
        &self.error
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPartAfterContender<'request, 'route>, Self> {
        self.owner.finish_embedded(section)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (
        Instant,
        Option<ContextSubmissionObservation>,
        BucketWriteReservationProof,
    ) {
        self.owner.test_binding_state()
    }
}
impl<'request, 'route> StreamPartAfterContender<'request, 'route> {
    pub(in crate::node_runtime) fn reinspect_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        ReinspectedStreamPart<'request, 'route>,
        StreamPartAfterContenderFailure<'request, 'route>,
    > {
        self.waiting
            .reinspect_embedded(section)
            .map_err(|failure| StreamPartAfterContenderFailure { failure })
    }
}
impl<'request, 'route> StreamPartAfterContenderFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<ReinspectedStreamPart<'request, 'route>, Self> {
        self.failure
            .retry_embedded(section)
            .map_err(|failure| Self { failure })
    }
}
