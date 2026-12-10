// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One exact contender with integrated terminal work. Retirement yields reinspection-only
//! custody, never another drain or an installable stale stream preparation.
use super::*;

#[path = "complete_stream_put_request.rs"]
mod request;

#[path = "complete_stream_put_contender_remote.rs"]
mod remote;
use crate::node_runtime::pg_store::payload_staging::TerminalSlotWork;
use crate::node_runtime::pg_store::{
    CompletePendingEvidence, CompletePendingRequest, CompleteRetirementSendError,
    TerminalReservationObservation,
};
pub(in crate::node_runtime::pg_store) use remote::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};

#[derive(Debug)]
pub(in crate::node_runtime) enum StreamPutContenderError {
    Authority(Error),
    Publication(FanoutError),
    Release(crate::BucketSnapshotLoadError),
    Retirement(CompleteRetirementSendError),
}

impl std::fmt::Display for StreamPutContenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authority(e) => write!(f, "stream contender authority: {e}"),
            Self::Publication(e) => write!(f, "stream contender publication: {e}"),
            Self::Release(e) => write!(f, "stream contender release: {e}"),
            Self::Retirement(e) => write!(f, "stream contender retirement: {e}"),
        }
    }
}
impl std::error::Error for StreamPutContenderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Authority(e) => e,
            Self::Publication(e) => e,
            Self::Release(e) => e,
            Self::Retirement(e) => e,
        })
    }
}

enum Phase<'route> {
    Captured(Box<CompletePendingEvidence>),
    Publishing(Box<CompleteFanoutSender<'route>>),
    Terminal(Box<CompleteTerminalHandoff<'route>>),
}

fn required_reservation(owner: &CompleteTerminalHandoff<'_>) -> TerminalReservationObservation {
    if owner.work().retained_finalization_proof {
        owner.retained_finalizer_reservation_observation()
    } else {
        owner.reservation_observation()
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutContender<'route> {
    waiting: StreamPutReinspection<'route>,
    phase: Phase<'route>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutContenderFailure<'route> {
    owner: Box<StreamPutContender<'route>>,
    error: Box<StreamPutContenderError>,
}

/// Only fresh snapshot loading is permitted after finishing this contender.
#[must_use]
pub(in crate::node_runtime) struct StreamPutAfterContender<'route> {
    waiting: StreamPutReinspection<'route>,
}

impl<'route> StreamPutReinspection<'route> {
    pub(in crate::node_runtime) fn inspect_contender_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<StreamPutContender<'route>, StreamPutReinspectionFailure<'route>> {
        let result = (|| {
            let custody = &self.snapshot.custody;
            custody.require_valid()?;
            custody.terminal.owner.require_primary(client, session)?;
            let mut held = session.borrow_complete_primary(
                client,
                custody.id().pg_id(),
                custody.id().cluster_epoch(),
                custody.read.deadline(),
            )?;
            let old = &self.snapshot.captured.snapshot;
            held.inspect_stream_put_contender(
                client,
                &StreamPutSnapshotPreparation {
                    custody,
                    expected: &ExpectedStreamAppendState::PutObject {
                        session: old.session.clone(),
                        generation_id: old.generation_id,
                    },
                },
            )
        })();
        match result {
            Ok(pending) => Ok(StreamPutContender {
                waiting: self,
                phase: Phase::Captured(Box::new(pending)),
            }),
            Err(error) => Err(StreamPutReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
    pub(in crate::node_runtime) fn inspect_contender_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPutContender<'route>, StreamPutReinspectionFailure<'route>> {
        let old = &self.snapshot.captured.snapshot;
        let expected = ExpectedStreamAppendState::PutObject {
            session: old.session.clone(),
            generation_id: old.generation_id,
        };
        let pending = section.inspect_stream_put_contender(&StreamPutSnapshotPreparation {
            custody: &self.snapshot.custody,
            expected: &expected,
        });
        match pending {
            Ok(pending) => Ok(StreamPutContender {
                waiting: self,
                phase: Phase::Captured(Box::new(pending)),
            }),
            Err(error) => Err(StreamPutReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl StreamPutSnapshotPreparation<'_, '_> {
    pub(in crate::node_runtime) fn capture_remote_contender_reply(
        &self,
        held: &crate::node_client::CompletePrimarySessionBorrow<'_>,
        request: &crate::storage_rpc::complete_stream_put_snapshot::EncodedRequest,
        bytes: &[u8],
    ) -> Result<CompletePendingEvidence, Error> {
        self.require_remote_session(held)?;
        if request.bytes() != self.remote_request()?.bytes() {
            return Err(Error::Window("stream contender request changed".into()));
        }
        let body = crate::storage_rpc::complete_stream_put_contender::decode_response(
            request.bytes(),
            bytes,
        )
        .map_err(|e| Error::Window(e.to_string()))?;
        let pending = CompletePendingRequest::new(
            self.custody.id().pg_id(),
            self.custody.id().cluster_epoch(),
            self.custody.terminal.owner.route.topology(),
        )
        .and_then(|scope| scope.decode_response(body))
        .map_err(|e| Error::Window(e.to_string()))?;
        if pending.id() == Some(self.custody.id()) {
            return Err(Error::Window(
                "stream predecessor slot was not retired".into(),
            ));
        }
        self.require_remote_session(held)?;
        Ok(pending)
    }
    pub(in crate::node_runtime) fn capture_contender_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<CompletePendingEvidence, Error> {
        self.custody.require_valid()?;
        authority.require_stream_put_snapshot(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window("stream contender original command".into()));
        }
        // Both read transactions stay inside the same admitted primary section.
        let snapshot = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        self.custody.read.require_stream_put_contender_owner(
            pg,
            request.node_id(),
            request.topology(),
            self.expected,
        )?;
        snapshot
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        let pending = CompletePendingRequest::new(
            request.id().pg_id(),
            request.id().cluster_epoch(),
            request.topology(),
        )
        .map_err(|e| Error::Window(e.to_string()))?
        .read_current_slot(pg, request.node_id())
        .map_err(|e| Error::Window(e.to_string()))?;
        if pending.id() == Some(original.id()) {
            return Err(Error::Window(
                "stream predecessor slot was not retired".into(),
            ));
        }
        self.custody.require_valid()?;
        authority.require_stream_put_snapshot(self)?;
        authority.require_effect(pg, request)?;
        pg.require_live_allocation_lifetime()?;
        Ok(pending)
    }
}

impl<'route> StreamPutContender<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_capture(
        &self,
    ) -> (Option<MetadataCommandId>, bool, Option<Vec<u8>>) {
        let Phase::Captured(pending) = &self.phase else {
            panic!("captured contender")
        };
        (
            pending.id(),
            pending.publication_started(),
            pending
                .context()
                .map(|c| c.encode_command().unwrap().bytes().to_vec()),
        )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reinspection_evidence(
        &self,
    ) -> (MetadataCommandReplicaState, Vec<u8>, Instant, u64) {
        self.waiting.snapshot.test_reinspection_evidence()
    }
    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), Error> {
        require_section(&self.waiting.snapshot, section)?;
        section.require_effect()?;
        Ok(())
    }
    fn fail(self, error: Error) -> StreamPutContenderFailure<'route> {
        self.failed(StreamPutContenderError::Authority(error))
    }
    fn failed(self, error: StreamPutContenderError) -> StreamPutContenderFailure<'route> {
        StreamPutContenderFailure {
            owner: Box::new(self),
            error: Box::new(error),
        }
    }
    pub(in crate::node_runtime) fn finish_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPutAfterContender<'route>, StreamPutContenderFailure<'route>> {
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
    ) -> Result<StreamPutAfterContender<'route>, StreamPutContenderFailure<'route>> {
        if let Err(error) = self.require_section(section) {
            return Err(self.fail(error));
        }
        if let Phase::Captured(pending) = &mut self.phase {
            let Some((context, _)) = pending.pending.as_ref() else {
                return Ok(StreamPutAfterContender {
                    waiting: self.waiting,
                });
            };
            // No physical cleanup or proof release is inferred from empty
            // vectors. Broader terminal families remain separately gated.
            if !matches!(
                context.terminal_slot_work(),
                TerminalSlotWork::Quiescent
                    | TerminalSlotWork::UploadPartCreation
                    | TerminalSlotWork::ReservationOnly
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
                    "stream contender terminal work is not integrated".into(),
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
                Ok(value) => value,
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
        // Only the captured contender's required command or retained finalizer
        // proof is released. Waiting-stream
        // resources remain inseparable from its snapshot custody. A failed or
        // lost release must leave the exact slot available for retry.
        if !matches!(
            required_reservation(owner),
            TerminalReservationObservation::NotRequired | TerminalReservationObservation::Released
        ) {
            #[cfg(test)]
            if let Err(error) = hook("release", "before-dispatch") {
                return Err(self.fail(error.into()));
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
                return Err(self.failed(StreamPutContenderError::Release(error)));
            }
        }
        #[cfg(not(test))]
        let result = owner.retire_embedded(section, deadline);
        #[cfg(test)]
        let result =
            owner.test_retire_embedded_with_hook(section, deadline, |at| hook("retirement", at));
        if let Err(error) = result {
            return Err(self.failed(StreamPutContenderError::Retirement(error)));
        }
        Ok(StreamPutAfterContender {
            waiting: self.waiting,
        })
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish(
        self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str, &'static str) -> Result<(), StoreError>,
    ) -> Result<StreamPutAfterContender<'route>, StreamPutContenderFailure<'route>> {
        self.finish(section, false, hook)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_losing_release_reply(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPutAfterContender<'route>, StreamPutContenderFailure<'route>> {
        self.finish(section, true, |_, _| Ok(()))
    }
}

impl<'route> StreamPutContenderFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StreamPutContenderError {
        &self.error
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reservation(
        &self,
    ) -> TerminalReservationObservation {
        let Phase::Terminal(owner) = &self.owner.phase else {
            panic!("terminal phase required")
        };
        required_reservation(owner)
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<StreamPutAfterContender<'route>, Self> {
        self.owner.finish_embedded(section)
    }
}
impl<'route> StreamPutReinspectionFailure<'route> {
    pub(in crate::node_runtime) fn retry_contender_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<StreamPutContender<'route>, Self> {
        self.owner.inspect_contender_remote(client, session)
    }
}
impl<'route> StreamPutAfterContender<'route> {
    pub(in crate::node_runtime) fn reinspect_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<PreparedStreamPutSnapshot<'route>, StreamPutReinspectionFailure<'route>> {
        self.waiting.reinspect_embedded(section)
    }
}
