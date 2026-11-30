// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request-bound pending observations. Retaining an inspected context does not
//! grant recovery admission, installation custody or permission to clean up.

use super::*;
use crate::storage_rpc::{
    complete_pending as wire, StorageRpcOperationDeadline, StorageRpcPayloadError,
};
pub(in crate::node_runtime) use applied::{CompleteAbandonmentQuery, CompleteAbandonmentRequest};
pub(in crate::node_runtime) use applied::{
    CompleteReplicaAbandonmentQuery, CompleteReplicaAbandonmentRequest,
};
pub(crate) use publication_sender::StreamPartRequestCustody;
pub(in crate::node_runtime) use publication_sender::{
    AbandonedPartInstallation, AbandonedPartInstallationObservation, AbandonedPartPreparation,
    AbandonedPartPreparationError, AbandonedPartPreparationFailure, AbandonedPartPublication,
    AbandonedPartTerminalFailure, AbandonedPartTerminalHandoff, PreparedAbandonedPart,
    PreparedAbandonedPartBorrow, RemotePartInstallationAttempt, RemotePartTerminalFailure,
    RemotePartTerminalHandoff, RemotePreparedAbandonedPart,
};
pub(in crate::node_runtime) use publication_sender::{
    AbandonmentHandoffError, AbandonmentHandoffFailure, CompleteAbandonmentHandoff,
    CompleteReplicaAbandonmentAttempt,
};
pub(in crate::node_runtime) use publication_sender::{
    CompleteAbandonmentAttempt, CompleteAbandonmentSendError,
};
pub(in crate::node_runtime) use publication_sender::{
    DirectIntroductionFilePreparation, DirectStagingFileFailure,
};
pub(in crate::node_runtime) use publication_sender::{
    DirectStagingPreparation, DirectStagingSnapshot, DirectTerminalInstallation,
    DirectTerminalInstallationObservation, DirectTerminalInstallationProof,
    DirectTerminalPreparation, StreamAppendInstallation, StreamAppendInstallationObservation,
    StreamAppendInstallationProof, StreamAppendPreparation,
};
pub(in crate::node_runtime) use publication_sender::{
    RemoteStagingAcknowledgementAttempt, StagingAcknowledgementBatch,
};
pub(in crate::node_runtime) use publication_sender::{
    RemoteStreamPartPreparation, StreamPartSnapshotPreparation, StreamPartStagingSnapshot,
    StreamPartTerminalPreparation, StreamPutSnapshotPreparation, StreamPutStagingSnapshot,
    StreamPutTerminalInstallation, StreamPutTerminalInstallationObservation,
    StreamPutTerminalInstallationProof, StreamPutTerminalPreparation,
};
pub(in crate::node_runtime) use publication_sender::{
    StreamPartTerminalInstallation, StreamPartTerminalInstallationObservation,
    StreamPartTerminalInstallationProof,
};
use std::{sync::OnceLock, time::Instant};

#[allow(dead_code)] // Candidate owning sender; live publication selection remains gated.
#[path = "complete_publication_sender.rs"]
mod publication_sender;
pub(in crate::node_runtime) use publication_sender::ApplicationObservation;
pub(in crate::node_runtime) use publication_sender::PublicationObservation;
pub(in crate::node_runtime) use publication_sender::RemoteDirectStagingFileWriter;
pub(in crate::node_runtime) use publication_sender::{
    AllocatedStreamWindow, CompleteApplicationAttempt, CompleteApplicationSendError,
    CompleteFanoutCompletion, CompleteFanoutSender, CompletePublicationAttempt,
    CompletePublicationSendError, CompletePublicationSender, CompleteRetirementAttempt,
    CompleteRetirementSendError, CompleteTerminalHandoff, CompleteUnstartedAbandonment,
    ConfirmedStagingWindow, FanoutError, RemoteStreamAllocationAttempt,
    ReplicaAbandonmentObservation, ReplicaAbandonmentPermit, StagingWindowHandoffFailure,
    StreamWindowAllocationFailure, StreamWindowAllocationPermit, TerminalHandoffFailure,
    TerminalReservationAuthority, TerminalReservationObservation, TerminalSlotRetirementAuthority,
    TerminalSlotRetirementObservation, UnstartedAbandonmentAuthority,
    UnstartedAbandonmentObservation,
};
pub(in crate::node_runtime) use publication_sender::{
    DirectStagingFileWriter, RemoteDirectFileAttempt, RemoteStreamFileAttempt,
    StreamStagingFileWriter,
};
pub(in crate::node_runtime) use publication_sender::{
    RemoteStreamStagingFileWriter, StreamStagingFileFailure,
};

#[path = "complete_applied_probe.rs"]
mod applied;
#[cfg(test)]
pub(in crate::node_runtime) use applied::CompleteAcceptanceDisposition;
pub(in crate::node_runtime) use applied::CompletePublicationError;
pub(in crate::node_runtime) use applied::CompletePublicationQuery;
pub(in crate::node_runtime) use applied::CompletePublicationTransport;
pub(in crate::node_runtime) use applied::{
    CompleteAbandonedEvidence, CompleteAbandonedQuery, CompleteAcceptanceEvidence,
    CompleteAcceptanceKind, CompleteAcceptanceQuery, CompleteAppliedEvidence, CompleteAppliedQuery,
    CompletePublicationRequest,
};
pub(in crate::node_runtime) use applied::{CompleteRetirementQuery, CompleteRetirementRequest};

pub(in crate::node_runtime) struct CompletePendingRequest<'a> {
    pg_id: PgId,
    epoch: ClusterEpoch,
    topology: &'a PgTopology,
}

/// The complete context cannot be detached into a fresh submission. Future
/// recovery must consume this observation through its own admitted boundary.
pub(in crate::node_runtime) struct CompletePendingEvidence {
    pg_id: PgId,
    epoch: ClusterEpoch,
    topology: PgTopology,
    pending: Option<(ContextualCommand, bool)>,
    mixed_subject: Option<payload_staging::RetainedMixedContenderSubject>,
    remote_introduction_inspected: bool,
    publication_deadline: PublicationDeadline,
}

/// Owned by the retained evidence/query, never by a disposable request view.
/// Once initialized, no retry or new projection can renew either clock bound.
#[derive(Default)]
struct PublicationDeadline(OnceLock<CapturedPublicationDeadline>);

#[derive(Clone, Copy)]
struct CapturedPublicationDeadline {
    local: Instant,
    portable: StorageRpcOperationDeadline,
}

impl CompletePendingEvidence {
    pub(in crate::node_runtime::pg_store) fn require_remote_stream_introduction_contender(
        &self,
        proof: &crate::metadata_command::BucketWriteReservationProof,
    ) -> Result<(), StoreError> {
        if !self.pending.as_ref().is_some_and(|(context, _)| {
            (!context.requires_stream_introduction_retained_subject()
                || self.remote_introduction_inspected)
                && context.permits_remote_stream_introduction_contender(proof)
        }) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream introduction contender requires a covered family with matching placement and independent custody",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_mixed_stream_introduction_contender(
        &self,
        proof: &crate::metadata_command::BucketWriteReservationProof,
    ) -> Result<(), StoreError> {
        if !self.pending.as_ref().is_some_and(|(context, _)| {
            context.has_mixed_stream_introduction_contender_shape(proof)
        }) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "mixed stream introduction contender requires a covered command family",
            });
        }
        if self.mixed_subject.is_none() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "mixed stream introduction contender requires validated retained subject",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_introduction_contender(
        &self,
        proof: &crate::metadata_command::BucketWriteReservationProof,
    ) -> Result<(), StoreError> {
        if !self
            .pending
            .as_ref()
            .is_some_and(|(context, _)| context.permits_stream_introduction_contender(proof))
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "stream introduction contender requires integrated work and independent custody",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn into_publication_sender_with_cutoff(
        mut self,
        node: NodeId,
        deadline: Instant,
        cutoff: StorageRpcOperationDeadline,
    ) -> CompletePublicationSender {
        let (deadline, cutoff) =
            self.publication_deadline
                .0
                .get()
                .map_or((deadline, cutoff), |original| {
                    (
                        deadline.min(original.local),
                        StorageRpcOperationDeadline {
                            portable_wall_valid_until_ms: cutoff
                                .portable_wall_valid_until_ms
                                .min(original.portable.portable_wall_valid_until_ms),
                        },
                    )
                });
        self.publication_deadline =
            PublicationDeadline(OnceLock::from(CapturedPublicationDeadline {
                local: deadline,
                portable: cutoff,
            }));
        self.into_publication_sender(node, deadline)
    }
}

impl PublicationDeadline {
    fn received(portable: StorageRpcOperationDeadline) -> Self {
        Self(OnceLock::from(CapturedPublicationDeadline {
            local: portable.local_deadline(),
            portable,
        }))
    }

    fn capture(&self, deadline: Instant) -> CapturedPublicationDeadline {
        *self.0.get_or_init(|| CapturedPublicationDeadline {
            local: deadline,
            portable: StorageRpcOperationDeadline::from_instant(deadline),
        })
    }
}

impl CompletePendingEvidence {
    pub(in crate::node_runtime::pg_store) fn encode_contender_response(
        &self,
    ) -> Result<Vec<u8>, StagingWindowConfirmationError> {
        let encoded = self
            .pending
            .as_ref()
            .map(|(context, _)| context.encode_command())
            .transpose()
            .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))?;
        wire::encode(
            encoded.as_ref().map(|e| (e.checksum_crc64(), e.bytes())),
            self.publication_started(),
        )
        .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))
    }
    pub(in crate::node_runtime) fn id(&self) -> Option<MetadataCommandId> {
        self.pending.as_ref().map(|(context, _)| context.id())
    }

    pub(in crate::node_runtime) fn publication_started(&self) -> bool {
        self.pending.as_ref().is_some_and(|(_, started)| *started)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn context(&self) -> Option<&ContextualCommand> {
        self.pending.as_ref().map(|(context, _)| context)
    }
}

fn invalid(reason: &'static str) -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope(reason)
}

impl<'a> CompletePendingRequest<'a> {
    pub(in crate::node_runtime) fn encode_stream_introduction_request(
        &self,
        node: NodeId,
        deadline: StorageRpcOperationDeadline,
    ) -> Vec<u8> {
        use crate::storage_rpc::complete_settled_prefix as route;
        route::encode_request(route::Request {
            node,
            epoch: self.epoch,
            pg: self.pg_id,
            deadline,
            topology: route::topology_digest(self.topology),
        })
    }

    pub(in crate::node_runtime) fn new(
        pg_id: PgId,
        epoch: ClusterEpoch,
        topology: &'a PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        if !topology.contains_pg(pg_id) || i64::try_from(epoch.get()).is_err() {
            return Err(invalid("complete pending request scope"));
        }
        Ok(Self {
            pg_id,
            epoch,
            topology,
        })
    }

    pub(in crate::node_runtime) fn read(
        &self,
        pg: &PgStore,
        node_id: u32,
    ) -> Result<CompletePendingEvidence, CompletePendingInspectionError> {
        self.read_slot(pg, node_id, false)
    }

    /// Unlike an epoch-scoped query, a contender inspection must never project
    /// a historical slot as clear. Recovery of that slot needs separate admission.
    pub(in crate::node_runtime) fn read_current_slot(
        &self,
        pg: &PgStore,
        node_id: crate::NodeId,
    ) -> Result<CompletePendingEvidence, CompletePendingInspectionError> {
        self.read_slot(pg, node_id.as_u32(), true)
    }

    fn read_slot(
        &self,
        pg: &PgStore,
        node_id: u32,
        require_current: bool,
    ) -> Result<CompletePendingEvidence, CompletePendingInspectionError> {
        if pg.pg_id != self.pg_id.get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "read complete pending PG",
            }
            .into());
        }
        let snapshot = pg.command_build_snapshot()?;
        let pending = pg.load_complete_pending_in_open_transaction(node_id, self.topology)?;
        if require_current
            && pending
                .as_ref()
                .is_some_and(|pending| pending.observation.id.cluster_epoch() != self.epoch)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "inspect direct contender epoch",
            }
            .into());
        }
        // Validate the actual slot even when it belongs to a different epoch.
        // Absence for this request is not permission to retire that slot.
        let pending = pending
            .filter(|pending| pending.observation.id.cluster_epoch() == self.epoch)
            .map(|pending| (pending.context, pending.observation.publication_started));
        // A failed target check must not turn inspection into permission. Keep
        // ordinary recovery inspection available, but refuse mixed admission.
        let mixed_subject = pending
            .as_ref()
            .and_then(|(context, _)| context.inspect_mixed_contender_subject(pg).ok());
        snapshot.finish()?;
        let mut evidence = self.evidence(pending);
        evidence.mixed_subject = mixed_subject;
        Ok(evidence)
    }

    pub(in crate::node_runtime) fn read_response(
        &self,
        pg: &PgStore,
        node_id: u32,
    ) -> Result<Vec<u8>, CompletePendingInspectionError> {
        let evidence = self.read(pg, node_id)?;
        Self::encode_evidence(&evidence)
    }

    pub(in crate::node_runtime) fn read_stream_introduction_response(
        &self,
        pg: &PgStore,
        node_id: NodeId,
    ) -> Result<Vec<u8>, CompletePendingInspectionError> {
        let evidence = self.read_current_slot(pg, node_id)?;
        if evidence
            .pending
            .as_ref()
            .is_some_and(|(context, _)| context.requires_stream_introduction_retained_subject())
            && evidence.mixed_subject.is_none()
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction contender requires validated retained subject",
            }
            .into());
        }
        Self::encode_evidence(&evidence)
    }

    fn encode_evidence(
        evidence: &CompletePendingEvidence,
    ) -> Result<Vec<u8>, CompletePendingInspectionError> {
        match evidence.pending.as_ref() {
            None => Ok(wire::encode(None, false)?),
            Some((context, started)) => {
                let encoded = context
                    .encode_command()
                    .map_err(|_| invalid("encode complete pending context"))?;
                Ok(wire::encode(
                    Some((encoded.checksum_crc64(), encoded.bytes())),
                    *started,
                )?)
            }
        }
    }

    pub(in crate::node_runtime) fn decode_stream_introduction_response(
        &self,
        reply: crate::node_client::StreamIntroductionPendingReply,
    ) -> Result<CompletePendingEvidence, StorageRpcPayloadError> {
        let mut evidence = self.decode_response(reply.bytes())?;
        evidence.remote_introduction_inspected = true;
        Ok(evidence)
    }

    pub(in crate::node_runtime) fn decode_response(
        &self,
        bytes: &[u8],
    ) -> Result<CompletePendingEvidence, StorageRpcPayloadError> {
        let wire::BorrowedPendingResponse {
            command,
            publication_started,
        } = wire::decode(bytes)?;
        let pending = command
            .map(|(checksum, bytes)| {
                let context = ContextualCommand::decode_command(bytes, checksum, self.topology)
                    .map_err(|_| invalid("decode complete pending context"))?;
                if context.id().pg_id() != self.pg_id || context.id().cluster_epoch() != self.epoch
                {
                    return Err(invalid("complete pending response subject"));
                }
                Ok((context, publication_started))
            })
            .transpose()?;
        Ok(self.evidence(pending))
    }

    fn evidence(&self, pending: Option<(ContextualCommand, bool)>) -> CompletePendingEvidence {
        CompletePendingEvidence {
            pg_id: self.pg_id,
            epoch: self.epoch,
            topology: self.topology.clone(),
            pending,
            // Wire command bytes alone do not authenticate a retained owner.
            mixed_subject: None,
            remote_introduction_inspected: false,
            publication_deadline: PublicationDeadline::default(),
        }
    }
}
