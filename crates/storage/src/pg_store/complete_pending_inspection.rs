// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only pending custody inspection for coordinated startup integration.
//! This is not full startup validation, replay, convergence or cleanup authority.
//! It never clears pending custody, repairs indexes or reconstructs a submission.

use super::*;
use crate::PgTopology;
use payload_staging::ContextualCommand;
pub(crate) use transport::StreamPartRequestCustody;
pub(in crate::node_runtime) use transport::{
    AbandonedPartInstallation, AbandonedPartInstallationObservation, AbandonedPartPreparation,
    AbandonedPartPreparationError, AbandonedPartPreparationFailure, AbandonedPartPublication,
    AbandonedPartTerminalFailure, AbandonedPartTerminalHandoff, PreparedAbandonedPart,
    PreparedAbandonedPartBorrow, RemotePartInstallationAttempt, RemotePartTerminalFailure,
    RemotePartTerminalHandoff, RemotePreparedAbandonedPart,
};
pub(in crate::node_runtime) use transport::{
    AbandonmentHandoffError, AbandonmentHandoffFailure, CompleteAbandonmentHandoff,
    CompleteReplicaAbandonmentAttempt,
};
pub(in crate::node_runtime) use transport::{
    CompleteAbandonmentAttempt, CompleteAbandonmentSendError,
};
pub(in crate::node_runtime) use transport::{CompleteAbandonmentQuery, CompleteAbandonmentRequest};
pub(in crate::node_runtime) use transport::{
    CompleteReplicaAbandonmentQuery, CompleteReplicaAbandonmentRequest,
};
pub(in crate::node_runtime) use transport::{
    DirectIntroductionFilePreparation, DirectStagingFileFailure,
};
pub(in crate::node_runtime) use transport::{
    DirectStagingPreparation, DirectStagingSnapshot, DirectTerminalInstallation,
    DirectTerminalInstallationObservation, DirectTerminalInstallationProof,
    DirectTerminalPreparation, StreamAppendInstallation, StreamAppendInstallationObservation,
    StreamAppendInstallationProof, StreamAppendPreparation,
};
pub(in crate::node_runtime) use transport::{
    RemoteStagingAcknowledgementAttempt, StagingAcknowledgementBatch,
};
pub(in crate::node_runtime) use transport::{
    RemoteStreamPartPreparation, StreamPartSnapshotPreparation, StreamPartStagingSnapshot,
    StreamPartTerminalPreparation, StreamPutSnapshotPreparation, StreamPutStagingSnapshot,
    StreamPutTerminalInstallation, StreamPutTerminalInstallationObservation,
    StreamPutTerminalInstallationProof, StreamPutTerminalPreparation,
};
pub(in crate::node_runtime) use transport::{
    StreamPartTerminalInstallation, StreamPartTerminalInstallationObservation,
    StreamPartTerminalInstallationProof,
};

#[path = "complete_peering_abandonment_restart.rs"]
mod peering_abandonment_restart;
pub(crate) use peering_abandonment_restart::PeeringReceiptRemovalProof;
#[cfg(test)]
pub(crate) use peering_abandonment_restart::PeeringRetirementReport;
#[cfg(test)]
pub(in crate::node_runtime) use peering_abandonment_restart::PeeringSuccessorProbeMaterial;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use peering_abandonment_restart::RetiredRemoteFinalizerSubject;
pub(crate) use peering_abandonment_restart::{
    PeeringAbandonmentRestart, PeeringAbandonmentSuccessorReport, PeeringSuccessorPhase,
};
#[path = "payload_staging_remote_part_preparation.rs"]
mod remote_part_preparation;
#[path = "complete_pending_transport.rs"]
mod transport;
pub(in crate::node_runtime) use transport::ApplicationObservation;
#[cfg(test)]
pub(in crate::node_runtime) use transport::CompleteAcceptanceDisposition;
pub(in crate::node_runtime) use transport::CompletePublicationError;
pub(in crate::node_runtime) use transport::CompletePublicationQuery;
pub(super) use transport::CompletePublicationTransport;
pub(in crate::node_runtime::pg_store) use transport::ParkedEmptyUploadPart;
pub(in crate::node_runtime) use transport::PublicationObservation;
pub(in crate::node_runtime::pg_store) use transport::RemoteBoundStreamFileDispatch;
pub(in crate::node_runtime) use transport::RemoteDirectStagingFileWriter;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use transport::RemoteUploadPartFirstBodyHandoff;
#[cfg(any(test, feature = "test-hooks"))]
pub use transport::TestRetainedUploadPartBody;
pub(in crate::node_runtime::pg_store) use transport::UploadPartAppliedLogPermit;
pub(in crate::node_runtime) use transport::{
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
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use transport::{BufferedAppendRecovery, RemotePartEofStopped};
pub(in crate::node_runtime) use transport::{
    CompleteAbandonedEvidence, CompleteAbandonedQuery, CompleteAcceptanceEvidence,
    CompleteAcceptanceKind, CompleteAcceptanceQuery, CompleteAppliedEvidence, CompleteAppliedQuery,
    CompletePendingEvidence, CompletePendingRequest, CompletePublicationRequest,
};
pub(in crate::node_runtime) use transport::{CompleteRetirementQuery, CompleteRetirementRequest};
pub(in crate::node_runtime) use transport::{
    DirectStagingFileWriter, RemoteDirectFileAttempt, RemoteStreamFileAttempt,
    StreamStagingFileWriter,
};
pub(in crate::node_runtime) use transport::{
    RemoteStreamStagingFileWriter, StreamStagingFileFailure,
};

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum CompletePendingInspectionError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Snapshot(#[from] MetadataError),
    #[error(transparent)]
    Response(#[from] crate::storage_rpc::StorageRpcPayloadError),
}

/// Scalar diagnostics only. In particular, `Absent` is the absence of local
/// terminal evidence, NOT proof that no participant accepted publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) struct CompletePendingObservation {
    pub(in super::super) id: MetadataCommandId,
    pub(in super::super) stored_epoch: ClusterEpoch,
    pub(in super::super) publication_started: bool,
    pub(in super::super) terminal: MetadataCommandStartupDisposition,
}

struct RetainedPending {
    context: ContextualCommand,
    observation: CompletePendingObservation,
}

impl RetainedPending {
    /// A linked tombstone somewhere in the retained log is insufficient for
    /// carrying a pending source into another epoch. The slot must be
    /// unstarted and its exact tombstone must be the stored prefix tip.
    /// This observation belongs to the transaction that loaded the slot; it
    /// grants neither destination admission nor installation authority.
    fn require_abandoned_source_tip(
        &self,
        pg: &PgStore,
        node_id: u32,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        let id = self.observation.id;
        let invalid = || StoreError::MetadataCommandLogConflict {
            node_id,
            pg_id: pg.pg_id,
            cluster_epoch: id.cluster_epoch(),
            log_index: id.log_index().get(),
        };
        let MetadataCommandStartupDisposition::Abandoned { log_hash, .. } =
            self.observation.terminal
        else {
            return Err(invalid());
        };
        let prefix = pg.metadata_command_replica_state()?;
        if pg.conn.is_autocommit()
            || self.observation.publication_started
            || prefix.cluster_epoch != id.cluster_epoch()
            || prefix.applied_log_index != id.log_index().get()
            || prefix.applied_log_hash.value() != log_hash
        {
            return Err(invalid());
        }
        Ok(prefix)
    }
}

#[cfg(any(test, feature = "test-hooks"))]
use crate::node_runtime::server::retained_upload_part_fixture::FixturePendingSlotState;

#[cfg(any(test, feature = "test-hooks"))]
impl CompletePendingObservation {
    fn matches_fixture_state(&self, state: FixturePendingSlotState) -> bool {
        use FixturePendingSlotState as Slot;
        use MetadataCommandStartupDisposition as Terminal;
        matches!(
            (state, self.publication_started, self.terminal),
            (Slot::Unmarked, false, Terminal::Absent)
                | (Slot::Marked, true, Terminal::Absent)
                | (Slot::Applied, true, Terminal::Applied { .. })
        )
    }
}

impl PgStore {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_pending_part_eof(
        &self,
        node_id: u32,
        topology: &PgTopology,
        session: &crate::StreamUploadRecord,
        segments: &[crate::StreamUploadSegmentRecord],
        stopped: &super::RemotePartEofStopped,
        expectation: (
            &crate::BucketWriteReservationRecord,
            FixturePendingSlotState,
        ),
    ) -> Result<bool, CompletePendingInspectionError> {
        let (proof, state) = expectation;
        if stopped.id().log_index().get() != segments.len() as u64 + 2 {
            return Ok(false);
        }
        self.fixture_exact_part_eof_slot(
            node_id,
            topology,
            &session.bucket,
            stopped,
            state,
            |context| context.fixture_matches_part_eof_install(session, segments, proof),
        )
    }

    /// Only used with the fixture's independent applied-log and manifest checks.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_pending_applied_part_eof(
        &self,
        node_id: u32,
        topology: &PgTopology,
        bucket: &BucketName,
        stopped: &super::RemotePartEofStopped,
    ) -> Result<bool, CompletePendingInspectionError> {
        self.fixture_exact_part_eof_slot(
            node_id,
            topology,
            bucket,
            stopped,
            FixturePendingSlotState::Applied,
            |_| true,
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn fixture_exact_part_eof_slot(
        &self,
        node_id: u32,
        topology: &PgTopology,
        bucket: &BucketName,
        stopped: &super::RemotePartEofStopped,
        state: FixturePendingSlotState,
        matches_context: impl FnOnce(&ContextualCommand) -> bool,
    ) -> Result<bool, CompletePendingInspectionError> {
        let snapshot = self.command_build_snapshot()?;
        let mut exact = false;
        let pending = self.inspect_pending_with_slot_observation(node_id, topology, |slot| {
            exact = slot.scope_bucket.as_ref() == Some(bucket)
                && stopped.matches_command(slot.id, checksum::sha256::digest(&slot.command_bytes));
        })?;
        let matches = exact
            && pending.is_some_and(|pending| {
                pending.observation.matches_fixture_state(state)
                    && matches_context(&pending.context)
            });
        snapshot.finish()?;
        Ok(matches)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_pending_part_append(
        &self,
        node_id: u32,
        topology: &PgTopology,
        session: &crate::StreamUploadRecord,
        recovery: &super::BufferedAppendRecovery,
        expected: (u32, FixturePendingSlotState),
    ) -> Result<Option<crate::StreamUploadSegmentRecord>, CompletePendingInspectionError> {
        let snapshot = self.command_build_snapshot()?;
        let mut matches = false;
        let pending = self.inspect_pending_with_slot_observation(node_id, topology, |slot| {
            matches = slot.id.log_index().get() == u64::from(expected.0) + 2
                && slot.scope_bucket.as_ref() == Some(&session.bucket)
                && recovery.matches_command(slot.id, checksum::sha256::digest(&slot.command_bytes));
        })?;
        let segment = pending
            .filter(|pending| matches && pending.observation.matches_fixture_state(expected.1))
            .and_then(|pending| {
                pending
                    .context
                    .fixture_stream_part_segment(session, expected.0)
                    .cloned()
            });
        snapshot.finish()?;
        Ok(segment)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn matches_fixture_retirement_slot(
        &self,
        request: &CompleteRetirementRequest<'_>,
    ) -> Result<bool, CompletePendingInspectionError> {
        let snapshot = self.command_build_snapshot()?;
        let mut matches_identity = false;
        let pending = self.inspect_pending_with_slot_observation(
            request.node_id().as_u32(),
            request.topology(),
            |slot| {
                matches_identity = slot.id == request.id()
                    && checksum::sha256::digest(&slot.command_bytes) == request.command_sha256();
            },
        )?;
        let matches = matches_identity
            && pending.is_some_and(|pending| {
                pending.observation.publication_started
                    && matches!(
                        pending.observation.terminal,
                        MetadataCommandStartupDisposition::Applied { .. }
                    )
            });
        snapshot.finish()?;
        Ok(matches)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn matches_retained_part_fixture_pending(
        &self,
        node_id: u32,
        topology: &PgTopology,
        bucket: &BucketName,
        expected: Option<(
            &crate::node_runtime::pg_store::StoppedRemoteIntroduction,
            FixturePendingSlotState,
        )>,
    ) -> Result<bool, CompletePendingInspectionError> {
        let snapshot = self.command_build_snapshot()?;
        let mut matches_bytes = false;
        let pending = self.inspect_pending_with_slot_observation(node_id, topology, |slot| {
            matches_bytes = expected.is_some_and(|(expected, _)| {
                slot.scope_bucket.as_ref() == Some(bucket)
                    && expected
                        .matches_command(slot.id, checksum::sha256::digest(&slot.command_bytes))
            });
        })?;
        let matches = match (pending, expected) {
            (None, None) => self
                .conn
                .query_row(
                    "SELECT NOT (EXISTS(SELECT 1 FROM metadata_command_pending_route_dependencies)
                 OR EXISTS(SELECT 1 FROM metadata_command_pending_staging_protection)
                 OR EXISTS(SELECT 1 FROM metadata_command_pending_placed_reference_pages)
                 OR EXISTS(SELECT 1 FROM metadata_command_pending_reclaim_reference_pages))",
                    [],
                    |row| row.get(0),
                )
                .map_err(|source| StoreError::Db {
                    context: "inspect fixture retired slot indexes",
                    source: source.into(),
                })?,
            (Some(pending), Some((_, state))) => {
                matches_bytes && pending.observation.matches_fixture_state(state)
            }
            _ => false,
        };
        snapshot.finish()?;
        Ok(matches)
    }

    pub(in super::super) fn inspect_complete_pending_command(
        &self,
        node_id: u32,
        topology: &PgTopology,
    ) -> Result<Option<CompletePendingObservation>, CompletePendingInspectionError> {
        self.require_usable_connection()?;
        if !topology.contains_pg(PgId::new(self.pg_id)) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "inspect complete pending topology",
            }
            .into());
        }
        let snapshot = self.command_build_snapshot()?;
        let observation = self.inspect_complete_pending_in_open_transaction(node_id, topology)?;
        snapshot.finish()?;
        Ok(observation)
    }

    // Shared only with the complete startup transaction. No caller-selected
    // projection, slot clearing, or transaction ownership is exposed.
    pub(super) fn inspect_complete_pending_in_open_transaction(
        &self,
        node_id: u32,
        topology: &PgTopology,
    ) -> Result<Option<CompletePendingObservation>, StoreError> {
        Ok(self
            .load_complete_pending_in_open_transaction(node_id, topology)?
            .map(|pending| pending.observation))
    }

    // Retain the context privately for transport from this exact validated
    // snapshot. Do not reload the slot after validating its indexes/terminal.
    fn load_complete_pending_in_open_transaction(
        &self,
        node_id: u32,
        topology: &PgTopology,
    ) -> Result<Option<RetainedPending>, StoreError> {
        self.inspect_pending_with_slot_observation(node_id, topology, |_| ())
    }

    fn inspect_pending_with_slot_observation(
        &self,
        node_id: u32,
        topology: &PgTopology,
        observe: impl FnOnce(&PendingMetadataCommandSlot),
    ) -> Result<Option<RetainedPending>, StoreError> {
        self.inspect_pending_checked(node_id, topology, None, |_| Ok(()), observe)
    }

    fn inspect_pending_checked(
        &self,
        node_id: u32,
        topology: &PgTopology,
        work: Option<&PrefixValidationWork>,
        check_subject: impl FnOnce(&ContextualCommand) -> Result<(), StoreError>,
        observe: impl FnOnce(&PendingMetadataCommandSlot),
    ) -> Result<Option<RetainedPending>, StoreError> {
        self.require_usable_connection()?;
        if self.conn.is_autocommit() || !topology.contains_pg(PgId::new(self.pg_id)) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "inspect complete pending transaction/topology",
            });
        }
        let state = self.metadata_command_replica_state()?;
        let mut context = None;
        let slot =
            self.pending_metadata_command_slot_with_validator(node_id, |bytes, checksum, id| {
                let conflict = || StoreError::MetadataCommandLogConflict {
                    node_id,
                    pg_id: self.pg_id,
                    cluster_epoch: id.cluster_epoch(),
                    log_index: id.log_index().get(),
                };
                let decoded = ContextualCommand::decode_command(bytes, checksum, topology)
                    .map_err(|_| conflict())?;
                if decoded.id() != id {
                    return Err(conflict());
                }
                context = Some(decoded);
                Ok(())
            })?;
        let observation = if let Some(slot) = slot {
            let context = context.expect("slot validator retains the complete context");
            check_subject(&context)?;
            let encoded =
                context
                    .encode_command()
                    .map_err(|_| StoreError::MetadataCommandLogConflict {
                        node_id,
                        pg_id: self.pg_id,
                        cluster_epoch: slot.id.cluster_epoch(),
                        log_index: slot.id.log_index().get(),
                    })?;
            encoded.require_retained_pending_indexes_with_work(self, node_id, topology, work)?;
            let terminal = encoded.inspect_terminal_with_work(self, node_id, work)?;
            // A same-epoch missing terminal can only occupy the next slot. An
            // older/newer epoch stays explicitly unresolved for route-aware
            // recovery; this observation does not decide whether it may apply.
            if terminal == MetadataCommandStartupDisposition::Absent
                && slot.id.cluster_epoch() == state.cluster_epoch
                && state.applied_log_index.checked_add(1) != Some(slot.id.log_index().get())
            {
                return Err(StoreError::MetadataCommandLogConflict {
                    node_id,
                    pg_id: self.pg_id,
                    cluster_epoch: slot.id.cluster_epoch(),
                    log_index: slot.id.log_index().get(),
                });
            }
            observe(&slot);
            Some(RetainedPending {
                context,
                observation: CompletePendingObservation {
                    id: slot.id,
                    stored_epoch: state.cluster_epoch,
                    publication_started: slot.publication_started,
                    terminal,
                },
            })
        } else {
            None
        };
        Ok(observation)
    }
}
