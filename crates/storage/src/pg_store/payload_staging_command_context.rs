// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Required context-field codec for the coordinated command-carrier switch.
//! V1 is u16(version), u8(kind), then, for nonordinary kinds, u32(length) and
//! the existing independently versioned descriptor/source bytes. Ordinary has
//! an explicit tag, never an absent-field/default interpretation.
//!
//! This is NOT an authenticated command codec. No current command/RPC embeds
//! this field. Activation must put the complete field under the enclosing
//! command's checksum/hash, advance that grammar, and account for the combined
//! size at admission. In particular a v13 abort cannot authenticate the choice
//! between ordinary closure and an abandoned-part follow-up. Do not dispatch
//! this based on owner existence, caller flags or a separately supplied field.

use super::abandonment::{
    source::{AbandonedPartCleanupCommand, MAX_SOURCE_BYTES},
    AbandonmentError,
};
use super::candidate::{CandidateBindingError, DescribedStagingCommand};
use super::descriptor::{DescriptorError, MAX_DESCRIPTOR_BYTES};
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandId, MetadataCommandPayload};
use crate::PgTopology;

#[path = "payload_staging_application.rs"]
mod application;

#[path = "payload_staging_direct_terminal.rs"]
mod direct_terminal;
#[path = "payload_staging_stream_part_terminal.rs"]
mod stream_part_terminal;
#[path = "payload_staging_stream_put_terminal.rs"]
mod stream_put_terminal;
pub(in crate::node_runtime) use stream_part_terminal::CapturedStreamPartTerminal;
pub(in crate::node_runtime) use stream_put_terminal::CapturedStreamPutTerminal;
#[path = "payload_staging_parked_put_abort_installation.rs"]
mod parked_put_abort_installation;
#[path = "payload_staging_remote_direct_preparation.rs"]
mod remote_direct_preparation;
#[path = "payload_staging_remote_stream_part_preparation.rs"]
mod remote_stream_part_preparation;
#[path = "payload_staging_remote_stream_put_preparation.rs"]
mod remote_stream_put_preparation;
pub(in crate::node_runtime) use direct_terminal::CapturedDirectTerminal;
pub(in crate::node_runtime::pg_store) use parked_put_abort_installation::ParkedStreamAbortInstallation;
pub(in crate::node_runtime::pg_store) use remote_direct_preparation::DirectInstallationCheck;
pub(in crate::node_runtime) use remote_direct_preparation::RemoteDirectPreparationQuery;
pub(in crate::node_runtime::pg_store) use remote_stream_part_preparation::RemoteStreamPartInstallation;
pub(in crate::node_runtime) use remote_stream_part_preparation::RemoteStreamPartPreparationQuery;
pub(in crate::node_runtime::pg_store) use remote_stream_put_preparation::RemoteStreamPutInstallation;
pub(in crate::node_runtime) use remote_stream_put_preparation::RemoteStreamPutPreparationQuery;

#[path = "payload_staging_context_carrier.rs"]
mod carrier;

// Source capture lives below the retained context so it can copy only an
// ordinary finalizer without exposing a raw envelope to surrounding callers.
#[path = "payload_staging_abandonment_source.rs"]
pub(super) mod finalization_source;

#[path = "payload_staging_context_reissue.rs"]
mod reissue;

#[path = "payload_staging_context_match.rs"]
mod pending_match;

#[path = "payload_staging_context_epoch_match.rs"]
mod epoch_match;

#[path = "payload_staging_context_inventory.rs"]
mod inventory;

#[path = "payload_staging_context_preparation.rs"]
mod preparation;

#[path = "payload_staging_direct_outcome.rs"]
mod direct_outcome;
#[path = "payload_staging_terminal_custody.rs"]
mod terminal_custody;
#[path = "payload_staging_terminal_work.rs"]
mod terminal_work;
#[path = "payload_staging_window_read.rs"]
mod window_read;
pub(crate) use finalization_source::CompleteTerminalReservationRelease;
#[cfg(test)]
pub(in crate::node_runtime) use finalization_source::PeeringFinalizerRelease;
pub(in crate::node_runtime) use terminal_custody::{
    AbandonedPartCustodyError, AbandonedPartCustodyObservation,
};
pub(in crate::node_runtime::pg_store) use terminal_work::{
    TerminalPayloadWork, TerminalReservationWork, TerminalSlotWork, TerminalWorkObservation,
};
pub(in crate::node_runtime::pg_store) use window_read::CapturedWindowRead;

#[cfg(test)]
pub(in super::super) use application::Applied;
pub(in super::super) use application::{ApplicationError, CommandApplication};
pub(in super::super) use carrier::CarrierError;
pub(crate) use carrier::CommandContextCodecAuthority;
pub(in super::super) use carrier::EncodedContextualCommand;
pub(in super::super) use carrier::{CompletePendingIndexes, CompletePendingProjection};
#[cfg(test)]
pub(in super::super) use inventory::ContextPendingRetention;
pub(in crate::node_runtime::pg_store) use inventory::RetainedMixedContenderSubject;
pub(in super::super) use inventory::{ContextPendingInventory, PendingInventoryObservation};
pub(in super::super) use pending_match::PendingContextMatch;
pub(in super::super) use preparation::{ContextPreparationFailure, PendingContextPreparation};
pub(in super::super) use reissue::ContextReissueFailure;

const VERSION: u16 = 1;
const HEADER_BYTES: usize = 3;
const LENGTH_BYTES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Ordinary = 0,
    Introduction = 1,
    Append = 2,
    AbandonedPart = 3,
}

impl Kind {
    fn decode(tag: u8) -> Result<Self, ContextError> {
        match tag {
            0 => Ok(Self::Ordinary),
            1 => Ok(Self::Introduction),
            2 => Ok(Self::Append),
            3 => Ok(Self::AbandonedPart),
            _ => Err(ContextError::Encoding("unknown context kind")),
        }
    }

    fn maximum_bytes(self) -> usize {
        match self {
            Self::Ordinary => 0,
            Self::Introduction | Self::Append => MAX_DESCRIPTOR_BYTES,
            Self::AbandonedPart => MAX_SOURCE_BYTES,
        }
    }

    fn encode(self, body: &[u8]) -> Result<Vec<u8>, ContextError> {
        if body.len() > self.maximum_bytes() {
            return Err(ContextError::Encoding("context exceeds kind bound"));
        }
        let mut output = Vec::with_capacity(HEADER_BYTES + LENGTH_BYTES + body.len());
        output.extend_from_slice(&VERSION.to_le_bytes());
        output.push(self as u8);
        if self != Self::Ordinary {
            output.extend_from_slice(
                &u32::try_from(body.len())
                    .expect("bounded field")
                    .to_le_bytes(),
            );
            output.extend_from_slice(body);
        }
        Ok(output)
    }

    /// Exhaustive over the production command enum, including explicitly
    /// ordinary commands. Adding a command cannot silently select ordinary.
    fn require_command(self, command: &MetadataCommandEnvelope) -> Result<(), ContextError> {
        use MetadataCommandPayload as P;
        let allowed = match command.payload() {
            P::ReserveObjectGeneration(_) | P::CreateStreamUpload(_) => self == Self::Introduction,
            P::AppendStreamSegment(_) => self == Self::Append,
            P::AbortStreamUpload(_) => matches!(self, Self::Ordinary | Self::AbandonedPart),
            P::CreateBucket(_)
            | P::PutBucketVersioning(_)
            | P::PutBucketAcl(_)
            | P::PutBucketProperty(_)
            | P::PutBucketSubresource(_)
            | P::MarkBucketDeleting(_)
            | P::DeleteFinalizedBucket(_)
            | P::ReleaseObjectGeneration(_)
            | P::ReserveObjectVersion(_)
            | P::CommitDirectPutObject(_)
            | P::CommitMultipartObject(_)
            | P::DeleteObjectVersion(_)
            | P::InsertDeleteMarker(_)
            | P::PutObjectMetadata(_)
            | P::CommitStreamPart(_)
            | P::CreateMultipartUpload(_)
            | P::AbortMultipartUpload(_)
            | P::DeleteObjectPayloadReclaim(_)
            | P::AdvanceMultipartCompletionBarrier(_) => self == Self::Ordinary,
        };
        if allowed {
            Ok(())
        } else {
            Err(ContextError::CommandKind)
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(in super::super) enum ContextError {
    #[error("invalid staging command context: {0}")]
    Encoding(&'static str),
    #[error("staging command context kind does not match the command")]
    CommandKind,
    #[error("staging command reissue must advance within the same PG")]
    ReissuePosition,
    #[error("pending reissue contexts do not describe an exact same-epoch replacement")]
    ReissueContext,
    #[error("recovery proposal is not an exact context-preserving reissue in a newer epoch")]
    EpochReissueContext,
    #[error("staging command context PG is outside the configured topology")]
    CommandPg,
    #[error("pending context inventory requires the owning PG transaction")]
    InventoryTransaction,
    #[error(transparent)]
    Snapshot(#[from] crate::MetadataError),
    #[error(transparent)]
    Candidate(#[from] CandidateBindingError),
    #[error(transparent)]
    Descriptor(#[from] DescriptorError),
    #[error(transparent)]
    Abandonment(#[from] AbandonmentError),
    #[error(transparent)]
    ObjectRetirement(#[from] super::object::ObjectError),
    #[error(transparent)]
    PartRetirement(#[from] super::part::PartError),
    #[error(transparent)]
    ClosureRetirement(#[from] super::close::CloseError),
    #[error(transparent)]
    MultipartRetirement(#[from] super::multipart::MultipartTerminalError),
    #[error(transparent)]
    Retention(#[from] crate::StoreError),
}

enum Input {
    Ordinary(MetadataCommandEnvelope),
    Described(DescribedStagingCommand),
    AbandonedPart(AbandonedPartCleanupCommand),
}

/// Pre-submission description, not installation/custody/recovery authority.
/// No Clone, split, raw envelope projection or borrowed full candidate. Once
/// decoded, dispatch derives solely from the retained variant, not another
/// caller-selected handler. Application construction lives in a private child
/// module and accepts this complete input, never an independently supplied
/// envelope and handler. Raw field decoding is an ingress seam, not authority;
/// it must be enclosed by the future authenticated command decoder.
pub(in super::super) struct ContextualCommand {
    input: Input,
    topology: PgTopology,
}

impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn peering_replica_source(
        &self,
        expected: crate::control_plane::PendingMetadataCommandObservation,
    ) -> Result<&Self, ContextError> {
        let Input::AbandonedPart(cleanup) = &self.input else {
            return Err(ContextError::Encoding(
                "Peering successor must retain its abandoned finalizer",
            ));
        };
        cleanup.require_restart_source(expected)?;
        Ok(cleanup.restart_source())
    }

    pub(in crate::node_runtime::pg_store) fn require_peering_restart_source(
        &self,
        expected: crate::control_plane::PendingMetadataCommandObservation,
    ) -> Result<(), ContextError> {
        let Input::AbandonedPart(cleanup) = &self.input else {
            return Err(ContextError::Encoding(
                "Peering successor must retain its abandoned finalizer",
            ));
        };
        cleanup.require_restart_source(expected)
    }

    pub(in crate::node_runtime::pg_store) fn require_peering_restart_custody(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node_id: u32,
        applied: bool,
        work: &crate::node_runtime::pg_store::command_log::PrefixValidationWork,
    ) -> Result<(), ContextError> {
        let Input::AbandonedPart(cleanup) = &self.input else {
            return Err(ContextError::Encoding(
                "Peering successor must retain its abandoned finalizer",
            ));
        };
        if applied {
            super::abandonment::inspect_terminal_custody_in_open_transaction(
                pg,
                node_id,
                cleanup.bind(&self.topology)?,
                Some(work),
            )?;
            Ok(())
        } else {
            cleanup.require_unapplied_restart_manifest(pg, node_id, work)
        }
    }

    /// Pending recovery only. The primary must still authenticate the exact
    /// abandoned source and validate the follow-up before release is possible.
    pub(in super::super) fn is_source_bound_upload_part_cleanup(&self) -> bool {
        matches!(&self.input, Input::AbandonedPart(candidate)
            if candidate.bind(&self.topology).is_ok())
    }

    pub(in super::super) fn is_ordinary_abort_without_creation_proof(&self) -> bool {
        matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), MetadataCommandPayload::AbortStreamUpload(abort)
                if abort.stream_create_bucket_write_reservation.is_none()))
    }

    /// A family check only. Recovery must still prove exact application on
    /// every member and rerun the admitted primary's retirement transaction.
    /// For a proof-free abort that transaction accepts only a closed retained
    /// UploadPart owner, not a streamed PUT owner with missing command proof.
    pub(in super::super) fn supports_absent_reported_upload_part_retirement(&self) -> bool {
        self.is_reported_upload_part_recovery_command()
            || self.is_ordinary_abort_without_creation_proof()
            || self.is_source_bound_upload_part_cleanup()
    }

    /// Only the covered request phases of a retained UploadPart may use
    /// reported recovery. An unrelated stream, ordinary legacy append,
    /// or source-bound cleanup cannot acquire this authority.
    pub(in super::super) fn is_reported_upload_part_recovery_command(&self) -> bool {
        use crate::StreamUploadTarget::UploadPart;
        match &self.input {
            Input::Described(candidate) => {
                let command = candidate.command();
                let upload_part = match command.payload() {
                    MetadataCommandPayload::CreateStreamUpload(create) => {
                        matches!(create.session.target, UploadPart { .. })
                            && command.bucket_write_reservation_subject_matches(
                                &create.bucket_write_reservation,
                            )
                    }
                    MetadataCommandPayload::AppendStreamSegment(append) => {
                        matches!(append.target, UploadPart { .. })
                    }
                    _ => false,
                };
                upload_part && candidate.bind(&self.topology).is_ok()
            }
            Input::Ordinary(_) => self.is_reported_upload_part_finalization(),
            Input::AbandonedPart(_) => false,
        }
    }

    pub(in super::super) fn is_reported_upload_part_finalization(&self) -> bool {
        matches!(
            self.terminal_slot_work(),
            TerminalSlotWork::FirstPartPublication | TerminalSlotWork::PartReplacementPublication
        )
    }

    /// Project comparison evidence only. Keep the command in its contextual
    /// owner, and do not accept independent session or generation fields.
    pub(super) fn capture_remote_first_append(
        &self,
        request: crate::storage_rpc::complete_stream_introduction::Request,
        cutoff: u64,
    ) -> Result<crate::types::ExpectedStreamAppendState, ContextError> {
        use crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition as Precondition;
        use crate::types::ExpectedStreamAppendState;
        let invalid = || ContextError::Encoding("stream introduction reply differs from request");
        let Input::Described(candidate) = &self.input else {
            return Err(invalid());
        };
        let envelope = candidate.command();
        let MetadataCommandPayload::CreateStreamUpload(command) = envelope.payload() else {
            return Err(invalid());
        };
        if envelope.id().pg_id() != request.route.pg
            || envelope.id().cluster_epoch() != request.route.epoch
            || !candidate.matches_remote_stream_request(&request, cutoff)
        {
            return Err(invalid());
        }
        let session = &command.session;
        let record = crate::StreamUploadRecord {
            session_id: session.session_id.clone(),
            bucket: session.bucket.clone(),
            key: session.key.clone(),
            target: session.target.clone(),
            state: session.state,
            created_at: session.created_at,
            bucket_incarnation_generation: session.bucket_incarnation_generation,
            cleanup_after: command.cleanup_after,
            encryption: session.encryption.clone(),
            next_segment_vid: command.initial_next_segment_vid,
            // Only PutObject keeps its creation reservation in the session row.
            bucket_write_reservation: (session.target == crate::StreamUploadTarget::PutObject)
                .then(|| command.bucket_write_reservation.clone()),
        };
        match (&session.target, request.precondition) {
            (
                crate::StreamUploadTarget::PutObject,
                Precondition::PutObject { .. } | Precondition::PutObjectNoCurrentCheck {},
            ) => Ok(ExpectedStreamAppendState::PutObject {
                session: record,
                generation_id: command.payload_generation,
            }),
            (
                crate::StreamUploadTarget::UploadPart { .. },
                Precondition::UploadPart { expected_upload },
            ) => Ok(ExpectedStreamAppendState::UploadPart {
                session: record,
                upload: Box::new(expected_upload),
                part_generation_id: command.payload_generation,
            }),
            _ => Err(ContextError::Encoding(
                "stream introduction first append target",
            )),
        }
    }
    pub(super) fn require_remote_direct_introduction(
        &self,
        request: &crate::storage_rpc::complete_direct_introduction::Request,
        cutoff: u64,
    ) -> Result<(), ContextError> {
        if self.id().pg_id() != request.route.pg
            || self.id().cluster_epoch() != request.route.epoch
            || !matches!(&self.input, Input::Described(candidate) if candidate.matches_remote_direct_request(request, cutoff))
        {
            return Err(ContextError::Encoding(
                "direct introduction reply differs from request",
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn inspect_window_confirmation_remote(
        &self,
        route: &crate::cluster::CompleteFanoutRoute<'_>,
        client: &crate::node_client::UnixStorageNodeClient,
        session: &crate::node_client::UnixStorageNodeMetadataCommandSession,
        deadline: std::time::Instant,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<super::StagingWindowConfirmationObservation, super::StagingWindowConfirmationError>
    {
        let Input::Described(candidate) = &self.input else {
            return Err(super::StagingWindowConfirmationError::Window(
                "command has no future window".into(),
            ));
        };
        let bound = candidate
            .bind(&self.topology)
            .map_err(|error| super::StagingWindowConfirmationError::Window(error.to_string()))?;
        route
            .inspect_staging_window_remote(
                &bound.pending_protection().confirmation_request(),
                client,
                session,
                deadline,
                #[cfg(test)]
                hook,
            )
            .map(|(observation, _, _)| observation)
    }

    /// Read-only candidate integration. Keep the complete context borrowed while
    /// deriving and checking its future window; do not expose a detachable index
    /// or mint a physical grant from the resulting scalar observation.
    pub(in crate::node_runtime::pg_store) fn inspect_window_confirmation_embedded(
        &self,
        section: &crate::cluster::EmbeddedPublicationSection<'_>,
        deadline: std::time::Instant,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<super::StagingWindowConfirmationObservation, super::StagingWindowConfirmationError>
    {
        let Input::Described(candidate) = &self.input else {
            return Err(super::StagingWindowConfirmationError::Window(
                "command has no future window".into(),
            ));
        };
        let bound = candidate
            .bind(&self.topology)
            .map_err(|error| super::StagingWindowConfirmationError::Window(error.to_string()))?;
        section.inspect_staging_window(
            &bound.pending_protection().confirmation_request(),
            deadline,
            #[cfg(test)]
            hook,
        )
    }

    pub(in super::super) fn described(
        candidate: DescribedStagingCommand,
        topology: &PgTopology,
    ) -> Result<Self, ContextError> {
        candidate.bind(topology)?;
        Ok(Self::from_described(candidate))
    }

    /// Consuming handoff of an existing description, not receiver validation
    /// against a new topology. Preserve its original captured topology; there
    /// is no separately supplied field/command or new authority here.
    pub(super) fn from_described(candidate: DescribedStagingCommand) -> Self {
        let topology = candidate.captured_topology().clone();
        Self {
            input: Input::Described(candidate),
            topology,
        }
    }

    pub(in super::super) fn abandoned_part(
        candidate: AbandonedPartCleanupCommand,
        topology: &PgTopology,
    ) -> Result<Self, ContextError> {
        candidate.bind(topology)?;
        Ok(Self {
            input: Input::AbandonedPart(candidate),
            topology: topology.clone(),
        })
    }

    pub(in super::super) fn id(&self) -> MetadataCommandId {
        match &self.input {
            Input::Ordinary(command) => command.id(),
            Input::Described(candidate) => candidate.command().id(),
            Input::AbandonedPart(candidate) => candidate.command().id(),
        }
    }

    // Expose only the semantic observation, not a detachable command envelope.
    pub(in super::super) fn is_version_reservation_for_other_object(
        &self,
        bucket: &crate::BucketName,
        key: &crate::ObjectKey,
    ) -> bool {
        let Input::Ordinary(command) = &self.input else {
            return false;
        };
        let MetadataCommandPayload::ReserveObjectVersion(reserved) = command.payload() else {
            return false;
        };
        (&reserved.bucket != bucket || &reserved.key != key)
            && self.topology.object_pg_for(&reserved.bucket, &reserved.key)
                == command.id().pg_id().get()
    }

    pub(in crate::node_runtime::pg_store) fn require_part_cleanup_source(
        &self,
        expected: &[u8],
    ) -> Result<(), ContextError> {
        let Input::AbandonedPart(cleanup) = &self.input else {
            return Err(ContextError::Encoding(
                "expected source-bearing part cleanup",
            ));
        };
        cleanup.require_exact_source(expected)
    }

    /// Consuming pre-submission transformation, never recovery or installation
    /// authority. Preserve the exact context and captured topology, or return
    /// this complete input on rejection. Unresolved submission holders must
    /// retain their separate history/pair; they must not lend this owning value.
    pub(in super::super) fn into_reissue(
        self,
        id: MetadataCommandId,
    ) -> Result<Self, ContextReissueFailure> {
        reissue::derive(self, id)
    }

    /// Internal consuming description handoff. The owning submission transition
    /// keeps both candidates and its original observation; it never lends this
    /// input or exposes either result separately to its callers.
    pub(super) fn into_same_epoch_reissue_pair(
        self,
        id: MetadataCommandId,
    ) -> Result<(Self, Self), ContextReissueFailure> {
        reissue::derive_same_epoch_pair(self, id)
    }

    /// Descriptive epoch transition only. The owning recovery holder must keep
    /// both inputs and all prior installation observations; this neither proves
    /// source abandonment nor admits recovery under the proposed target epoch.
    pub(super) fn into_epoch_reissue_pair(
        self,
        id: MetadataCommandId,
    ) -> Result<(Self, Self), ContextReissueFailure> {
        reissue::derive_epoch_pair(self, id)
    }

    /// Descriptive exact retry / ordinary same-epoch replacement comparison.
    /// Not slot, recovery or custody authority; callers still need the atomic
    /// pending engine, authenticated carrier and retained submission history.
    pub(in super::super) fn pending_match(
        &self,
        source: &Self,
        configured_topology: &PgTopology,
    ) -> Result<PendingContextMatch, ContextError> {
        pending_match::classify(self, source, configured_topology)
    }

    /// Relationship inspection only, never recovery or pending-replacement
    /// permission. In particular ordinary MPU takeover matching is not allowed.
    pub(super) fn require_epoch_reissue_of(
        &self,
        source: &Self,
        configured_topology: &PgTopology,
    ) -> Result<(), ContextError> {
        epoch_match::require(self, source, configured_topology)
    }

    /// Only the retained ordinary finalizer can supply the original source.
    /// This is a read-only proposal, not a certificate of recovery authority.
    /// Submission holders never lend this input to their callers.
    pub(super) fn capture_part_abandonment_in_open_transaction(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node_id: u32,
        topology: &PgTopology,
        id: MetadataCommandId,
    ) -> Result<Self, ContextError> {
        self.capture_part_abandonment_with_work(pg, node_id, topology, id, None)
    }

    pub(in crate::node_runtime::pg_store) fn capture_part_abandonment_with_work(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node_id: u32,
        topology: &PgTopology,
        id: MetadataCommandId,
        work: Option<&crate::node_runtime::pg_store::command_log::PrefixValidationWork>,
    ) -> Result<Self, ContextError> {
        if topology != &self.topology {
            return Err(CandidateBindingError::Topology.into());
        }
        let Input::Ordinary(source) = &self.input else {
            return Err(ContextError::CommandKind);
        };
        if !matches!(
            source.payload(),
            MetadataCommandPayload::CommitStreamPart(_)
        ) {
            return Err(ContextError::CommandKind);
        }
        let retained = finalization_source::PartFinalizationSource::capture(self)
            .map_err(AbandonmentError::from)?;
        let candidate = super::abandonment::capture_part_cleanup_in_open_transaction(
            pg, node_id, topology, retained, id, work,
        )?;
        Self::abandoned_part(candidate, topology)
    }

    pub(in super::super) fn encode_field(&self) -> Result<Vec<u8>, ContextError> {
        let (kind, body) = match &self.input {
            Input::Ordinary(_) => (Kind::Ordinary, Vec::new()),
            Input::Described(candidate) => (
                match candidate.command().payload() {
                    MetadataCommandPayload::ReserveObjectGeneration(_)
                    | MetadataCommandPayload::CreateStreamUpload(_) => Kind::Introduction,
                    MetadataCommandPayload::AppendStreamSegment(_) => Kind::Append,
                    _ => unreachable!("private described candidate"),
                },
                candidate.encode_descriptor_field()?,
            ),
            Input::AbandonedPart(candidate) => {
                (Kind::AbandonedPart, candidate.encode_source_field())
            }
        };
        kind.encode(&body)
    }

    /// Decodes only a bounded field, not a whole authenticated command. The
    /// future envelope decoder must invoke this on checksum/hash-covered bytes.
    /// Unknown kinds/versions, missing required data and trailing bytes reject;
    /// there is no fallback to an ordinary command on any decoding failure.
    pub(in super::super) fn decode_field(
        command: MetadataCommandEnvelope,
        field: &[u8],
        topology: &PgTopology,
    ) -> Result<Self, ContextError> {
        let (header, rest) = field
            .split_at_checked(HEADER_BYTES)
            .ok_or(ContextError::Encoding("missing context header"))?;
        if u16::from_le_bytes([header[0], header[1]]) != VERSION {
            return Err(ContextError::Encoding("unsupported context version"));
        }
        let kind = Kind::decode(header[2])?;
        kind.require_command(&command)?;
        if kind == Kind::Ordinary {
            if !rest.is_empty() {
                return Err(ContextError::Encoding(
                    "ordinary context has trailing bytes",
                ));
            }
            return Ok(Self {
                input: Input::Ordinary(command),
                topology: topology.clone(),
            });
        }
        let (length, body) = rest
            .split_at_checked(LENGTH_BYTES)
            .ok_or(ContextError::Encoding("missing context length"))?;
        let len = u32::from_le_bytes(length.try_into().expect("fixed length")) as usize;
        if len > kind.maximum_bytes() {
            return Err(ContextError::Encoding("context exceeds kind bound"));
        }
        if len != body.len() {
            return Err(ContextError::Encoding("context length/trailing bytes"));
        }
        match kind {
            Kind::Ordinary => unreachable!("handled above"),
            Kind::Introduction | Kind::Append => Self::described(
                DescribedStagingCommand::decode_descriptor_field(command, body, topology)?,
                topology,
            ),
            Kind::AbandonedPart => Self::abandoned_part(
                AbandonedPartCleanupCommand::decode_source_field(command, body, topology)?,
                topology,
            ),
        }
    }

    pub(in super::super) fn application<'a>(
        &'a self,
        topology: &'a PgTopology,
    ) -> Result<CommandApplication<'a>, ApplicationError> {
        CommandApplication::from_context(self, topology)
    }

    /// Owner-local exact-retention evidence for component tests. Production
    /// derivation is private to inventory and exposes only scalar observations.
    #[cfg(test)]
    pub(in super::super) fn pending_retention(
        &self,
        topology: &PgTopology,
    ) -> Result<ContextPendingRetention, ContextError> {
        inventory::derive_retention_for_test(self, topology)
    }

    /// Own this complete context and a read-only PG snapshot while inspecting
    /// its pending requirements. Not installation or acceptance authority.
    pub(in super::super) fn prepare_pending<'pg>(
        self,
        pg: &'pg crate::node_runtime::pg_store::PgStore,
        topology: &PgTopology,
    ) -> Result<PendingContextPreparation<'pg>, ContextPreparationFailure> {
        preparation::prepare(self, pg, topology)
    }

    /// Inspect the exact durable source of a source-bearing follow-up in the
    /// same snapshot as its inventory. Ordinary aborts cannot select this path.
    /// Only the owning submission layer may recover/retain submission history.
    pub(super) fn prepare_abandoned_part_pending<'pg>(
        self,
        pg: &'pg crate::node_runtime::pg_store::PgStore,
        node_id: u32,
        topology: &PgTopology,
    ) -> Result<PendingContextPreparation<'pg>, ContextPreparationFailure> {
        preparation::prepare_abandoned_part(self, pg, node_id, topology)
    }

    /// Scalar-only inspection for an owning multi-command scope. The caller
    /// keeps the complete contexts/history and one PG snapshot; no exact
    /// retention projection or installable pages escape this operation.
    pub(super) fn observe_pending_inventory_in_open_transaction(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        topology: &PgTopology,
    ) -> Result<PendingInventoryObservation, ContextError> {
        Ok(inventory::derive(self, pg, topology)?.observation())
    }

    /// Source-readiness inspection for an owning reissue scope. No bound source,
    /// raw context or reusable validation certificate escapes. Both candidates
    /// must be inspected in the caller's single pinned view; apply still reruns
    /// source authentication in its own mutation transaction.
    pub(super) fn observe_abandoned_part_inventory_in_open_transaction(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node_id: u32,
        topology: &PgTopology,
    ) -> Result<PendingInventoryObservation, ContextError> {
        let Input::AbandonedPart(candidate) = &self.input else {
            return Err(ContextError::CommandKind);
        };
        candidate
            .bind(topology)?
            .require_abandoned_source_in_open_transaction(pg, node_id)?;
        self.observe_pending_inventory_in_open_transaction(pg, topology)
    }

    /// Owner-local component seam for tests already inside an apply transaction.
    /// Production inspection uses the owning, read-only preparation scope.
    #[cfg(test)]
    pub(in super::super) fn pending_inventory(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        topology: &PgTopology,
    ) -> Result<ContextPendingInventory, ContextError> {
        inventory::derive(self, pg, topology)
    }

    // Owner-local full-identity canary without reintroducing a raw projection.
    // Only test compilation provides this assertion; it returns no command or
    // candidate that could be reconstructed as another context.
    #[cfg(test)]
    pub(in super::super) fn assert_command_for_test(&self, expected: &MetadataCommandEnvelope) {
        let command = match &self.input {
            Input::Ordinary(command) => command,
            Input::Described(candidate) => candidate.command(),
            Input::AbandonedPart(candidate) => candidate.command(),
        };
        assert_eq!(command, expected);
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in super::super) fn fixture_matches_upload_part_introduction_session(
        &self,
        session: &crate::StreamUploadRecord,
        allocated_vid: Option<crate::GenerationId>,
    ) -> bool {
        let Input::Described(candidate) = &self.input else {
            return false;
        };
        let MetadataCommandPayload::CreateStreamUpload(create) = candidate.command().payload()
        else {
            return false;
        };
        matches!(session.target, crate::StreamUploadTarget::UploadPart { .. })
            && session.state == crate::StreamUploadState::InProgress
            && crate::types::StreamUploadCommandRecord::from(session) == create.session
            && match allocated_vid {
                None => session.next_segment_vid == create.initial_next_segment_vid,
                Some(vid) => {
                    vid == create.initial_next_segment_vid
                        && vid.get().checked_add(1) == Some(session.next_segment_vid.get())
                }
            }
            && session.cleanup_after == create.cleanup_after
            && session.bucket_write_reservation.is_none()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in super::super) fn fixture_stream_part_segment(
        &self,
        session: &crate::StreamUploadRecord,
        segment_index: u32,
    ) -> Option<&crate::StreamUploadSegmentRecord> {
        let Input::Described(candidate) = &self.input else {
            return None;
        };
        let MetadataCommandPayload::AppendStreamSegment(append) = candidate.command().payload()
        else {
            return None;
        };
        (append.bucket == session.bucket
            && append.key == session.key
            && append.target == session.target
            && append.segment.session_id == session.session_id
            && append.segment.segment_index == segment_index)
            .then_some(&append.segment)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in super::super) fn fixture_matches_part_eof_install(
        &self,
        session: &crate::StreamUploadRecord,
        staged: &[crate::StreamUploadSegmentRecord],
        proof: &crate::BucketWriteReservationRecord,
    ) -> bool {
        let Input::Ordinary(envelope) = &self.input else {
            return false;
        };
        let MetadataCommandPayload::CommitStreamPart(commit) = envelope.payload() else {
            return false;
        };
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session.target
        else {
            return false;
        };
        let Some(size) = staged
            .iter()
            .try_fold(0_u64, |sum, segment| sum.checked_add(segment.size))
        else {
            return false;
        };
        let crc = staged.iter().fold(0, |crc, segment| {
            checksum::crc64::combine(crc, segment.payload_crc64, segment.size)
        });
        commit.has_consistent_subject()
            && commit.session_id == session.session_id
            && commit.bucket == session.bucket
            && commit.key == session.key
            && commit.upload.upload_id == *upload_id
            && commit.upload.encryption == session.encryption
            && commit.part.part_number == *part_number
            && commit.part.size == size
            && commit.part.payload_crc64 == crc
            && commit.existing_part.is_none()
            && commit.displaced_segments.is_empty()
            && commit.bucket_write_reservation.matches_record(proof)
            && commit.segments.len() == staged.len()
            && commit.segments.iter().zip(staged).all(|(segment, staged)| {
                segment.version_id == crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64()
                    && segment.segment_index == staged.segment_index
                    && segment.size == staged.size
                    && segment.segment_crc64 == staged.segment_crc64
                    && segment.segment_okh == staged.segment_okh
                    && segment.segment_vid == staged.segment_vid
                    && segment.data_pg_id == staged.data_pg_id
                    && segment.placement_cluster_epoch == staged.placement_cluster_epoch
                    && segment.ec_k == staged.ec_k
                    && segment.ec_m == staged.ec_m
                    && segment.shard_integrity == staged.shard_integrity
            })
    }

    /// Observe only the common session of one expected canary step; never
    /// project an envelope or recover effect authority from the inspection.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in super::super) fn fixture_upload_part_step(
        &self,
        upload: &crate::types::MultipartUploadRecord,
        part: &crate::types::MultipartPartRecord,
        segments: &[crate::types::MultipartPartSegmentRecord],
        position: usize,
    ) -> Option<&crate::SessionId> {
        use MetadataCommandPayload as Payload;
        let target = crate::StreamUploadTarget::UploadPart {
            upload_id: upload.upload_id.clone(),
            part_number: part.part_number,
        };
        match (&self.input, position) {
            (Input::Described(candidate), 0) => match candidate.command().payload() {
                Payload::CreateStreamUpload(create)
                    if create.session.bucket == upload.bucket
                        && create.session.key == upload.key
                        && create.session.target == target
                        && create.session.encryption == upload.encryption
                        && create.payload_generation == part.part_vid =>
                {
                    Some(&create.session.session_id)
                }
                _ => None,
            },
            (Input::Described(candidate), position) => {
                let expected = segments.get(position - 1)?;
                let Payload::AppendStreamSegment(append) = candidate.command().payload() else {
                    return None;
                };
                (append.bucket == upload.bucket
                    && append.key == upload.key
                    && append.target == target
                    && append.segment.segment_index == expected.segment_index
                    && append.segment.segment_vid == expected.segment_vid
                    && append.segment.segment_okh == expected.segment_okh
                    && append.segment.size == expected.size
                    && append.segment.segment_crc64 == expected.segment_crc64)
                    .then_some(&append.segment.session_id)
            }
            (Input::Ordinary(envelope), position) if position == segments.len() + 1 => {
                let Payload::CommitStreamPart(commit) = envelope.payload() else {
                    return None;
                };
                (commit.bucket == upload.bucket
                    && commit.key == upload.key
                    && commit.upload == *upload
                    && commit.part == *part
                    && commit.segments == segments)
                    .then_some(&commit.session_id)
            }
            _ => None,
        }
    }

    #[cfg(test)]
    pub(in super::super) fn test_cross_parked_abort_manifest(self, alter: bool) -> Self {
        let Input::Ordinary(command) = self.input else {
            panic!("expected an ordinary abort");
        };
        let MetadataCommandPayload::AbortStreamUpload(mut abort) = command.payload().clone() else {
            panic!("expected a stream abort");
        };
        assert_eq!(abort.staged_segments.len(), 2);
        if alter {
            abort.staged_segments[1].payload_crc64 ^= 1;
        } else {
            abort.staged_segments.pop().unwrap();
        }
        Self {
            input: Input::Ordinary(MetadataCommandEnvelope::new(
                command.id(),
                MetadataCommandPayload::AbortStreamUpload(abort),
            )),
            topology: self.topology,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_command_context_v1_source_v1_command_v13_frozen_composite() {
        // Exact source bytes remain the existing immutable specimen, including
        // its nested command version, length and CRC. Do not regenerate it.
        let source = crate::tests::frozen_hex_fixture(include_str!(
            "testdata/staging_abandonment_source_v1_command_v13.hex"
        ));
        assert_eq!(source.len(), 1728);
        let expected = [&[1, 0, 3, 192, 6, 0, 0][..], &source].concat();
        assert_eq!(Kind::AbandonedPart.encode(&source).unwrap(), expected);
    }
}
