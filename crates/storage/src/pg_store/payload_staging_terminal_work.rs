// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Scalar diagnostics derived from the retained complete context. These are not
//! release/deletion authority, an installable inventory, or proof of cleanup.
//! Exact resources and source bytes remain inaccessible inside their owner.

use super::{ContextualCommand, Input};
use crate::metadata_command::{
    DeleteObjectVersionMode, DeleteObjectVersionTarget, MetadataCommandPayload as P,
    MetadataCommandReservationDisposition as R, ObjectPayloadReclaimCommand,
};

/// Eligibility derived only from the retained complete command, never supplied
/// by a caller. Creation and standard-object publication require confirmed release
/// at the sender and exact durable custody at the receiver, including an
/// overwrite's independent displaced-payload reclaim handoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime::pg_store) enum TerminalSlotWork {
    Quiescent,
    UploadPartCreation,
    DirectPutPublication,
    StreamPutPublication,
    /// These exact command kinds neither transfer payload references nor leave
    /// physical cleanup behind. Applied evidence plus confirmed proof release
    /// is sufficient; this is not inferred from an empty cleanup vector.
    ReservationOnly,
    /// Payload ownership is transferred to independent reclaim, never deleted
    /// by this terminal holder. Marker-only cases carry no physical manifest.
    ObjectDeletion,
    /// No replaced part exists.
    FirstPartPublication,
    /// The displaced part's exact unreferenced owner must retain all physical
    /// windows and resource responsibility, even for an empty displaced part.
    PartReplacementPublication,
    /// Ordinary abort retains closed ownership, not finalizer-abandonment custody.
    StreamAbort,
    /// Every part/session retains closed cleanup ownership after whole-MPU abort.
    MultipartAbort,
    /// Selected, omitted/session and displaced payload custody must all survive.
    MultipartCompletion,
    /// Authenticated abandoned finalizer plus cleanup, never an ordinary abort.
    AbandonedPart,
    Gated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime) enum TerminalReservationWork {
    NoCommandProof,
    RetainForStream,
    ReleaseCommandProof,
    ReleaseStreamCreationProof,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime) enum TerminalPayloadWork {
    None,
    StreamAbort {
        segments: usize,
    },
    PartReplacement {
        segments: usize,
    },
    MultipartAbort {
        parts: usize,
        part_segments: usize,
        sessions: usize,
        session_segments: usize,
    },
    // Completion's physical exclusion and autonomous retry remain separate
    // activation gates. This is deliberately not folded into None or a claim
    // that diagnostic counts alone permit pending-slot removal.
    MultipartCompletion {
        omitted_parts: usize,
        omitted_segments: usize,
        sessions: usize,
        session_segments: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime) struct TerminalWorkObservation {
    pub(in crate::node_runtime) reservation: TerminalReservationWork,
    pub(in crate::node_runtime) payload: TerminalPayloadWork,
    /// Applied metadata hands displaced payload to the durable reclaim path;
    /// this is not a request to delete that payload from the command holder.
    pub(in crate::node_runtime) durable_reclaim_handoff: bool,
    /// Source-bound abandonment retains an additional exact finalizer proof in
    /// durable owner state, even when the abort carries no creation proof.
    pub(in crate::node_runtime) retained_finalization_proof: bool,
}

impl TerminalWorkObservation {
    pub(in crate::node_runtime::pg_store) fn has_reservation_release(self) -> bool {
        matches!(
            self.reservation,
            TerminalReservationWork::ReleaseCommandProof
                | TerminalReservationWork::ReleaseStreamCreationProof
        ) || self.retained_finalization_proof
    }

    // Eligibility only, never a release/removal capability. Both the sender and
    // the receiver derive this from their retained complete context.
    pub(in crate::node_runtime::pg_store) fn is_quiescent(self) -> bool {
        self.payload == TerminalPayloadWork::None
            && matches!(
                self.reservation,
                TerminalReservationWork::NoCommandProof | TerminalReservationWork::RetainForStream
            )
            && !self.durable_reclaim_handoff
            && !self.retained_finalization_proof
    }
}

impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn requires_stream_introduction_retained_subject(
        &self,
    ) -> bool {
        matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::AbortStreamUpload(_)))
            || matches!(&self.input, Input::AbandonedPart(_))
    }

    fn has_stream_introduction_abort_shape(
        command: &crate::metadata_command::MetadataCommandEnvelope,
    ) -> bool {
        let P::AbortStreamUpload(abort) = command.payload() else {
            return false;
        };
        abort.has_consistent_segment_subjects()
            && abort.stream_create_bucket_write_reservation.as_ref().is_none_or(|proof|
                command.bucket_write_reservation_subject_matches(proof)
                    && proof.matches_exact_mutation_subject(
                        command.id().cluster_epoch(),
                        &abort.bucket,
                        crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
                        Some(abort.key.as_str()),
                    ))
    }

    pub(in crate::node_runtime::pg_store) fn permits_remote_stream_introduction_contender(
        &self,
        waiting: &crate::metadata_command::BucketWriteReservationProof,
    ) -> bool {
        let covered = match &self.input {
            Input::Described(candidate) => matches!(
                candidate.command().payload(),
                P::CreateStreamUpload(_) | P::AppendStreamSegment(_)
            ),
            Input::Ordinary(command) => match command.payload() {
                P::ReserveObjectVersion(_)
                | P::CreateMultipartUpload(_)
                | P::PutObjectMetadata(_) => true,
                P::AbortStreamUpload(abort) => {
                    self.terminal_slot_work() == TerminalSlotWork::StreamAbort
                        && Self::has_stream_introduction_abort_shape(command)
                        && self.topology.object_pg_for(&abort.bucket, &abort.key)
                            == command.id().pg_id().get()
                }
                P::AbortMultipartUpload(abort) => {
                    self.terminal_slot_work() == TerminalSlotWork::MultipartAbort
                        && abort.bucket_write_reservation.bucket_incarnation_generation != 0
                        && self.topology.object_pg_for(&abort.bucket, &abort.key)
                            == command.id().pg_id().get()
                }
                P::CommitMultipartObject(completion) => {
                    self.terminal_slot_work() == TerminalSlotWork::MultipartCompletion
                        && completion.stale_payload.as_ref().is_none_or(|reclaim| {
                            let (bucket, key, generation, created_at) = match reclaim {
                                ObjectPayloadReclaimCommand::Segments(root) => {
                                    (&root.bucket, &root.key, root.generation_id, root.created_at)
                                }
                                ObjectPayloadReclaimCommand::Multipart(root) => {
                                    (&root.bucket, &root.key, root.generation_id, root.created_at)
                                }
                            };
                            completion.object.version_id.is_null()
                                && bucket == &completion.object.bucket
                                && key == &completion.object.key
                                && generation != completion.object.generation_id
                                && created_at == completion.last_modified_millis
                        })
                        && matches!(completion.object.layout,
                            crate::ObjectLayout::MultipartManifest { parts_count }
                            if usize::try_from(parts_count.get()) == Ok(completion.parts.len()))
                        && completion.bucket_write_reservation.bucket_incarnation_generation != 0
                        && completion.bucket_write_reservation.matches_exact_mutation_subject(
                            command.id().cluster_epoch(),
                            &completion.object.bucket,
                            crate::metadata_command::COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
                            Some(completion.object.key.as_str()),
                        )
                        && self.topology.object_pg_for(&completion.object.bucket, &completion.object.key)
                            == command.id().pg_id().get()
                }
                P::CommitStreamPart(part) => {
                    matches!(
                        self.terminal_slot_work(),
                        TerminalSlotWork::FirstPartPublication
                            | TerminalSlotWork::PartReplacementPublication
                    ) && part
                        .existing_part
                        .as_ref()
                        .is_none_or(|old| old.part_vid != part.part.part_vid)
                        && part.bucket_write_reservation.bucket_incarnation_generation != 0
                        && self.topology.object_pg_for(&part.bucket, &part.key)
                            == command.id().pg_id().get()
                }
                P::CommitDirectPutObject(commit) => {
                    matches!(
                        self.terminal_slot_work(),
                        TerminalSlotWork::DirectPutPublication
                            | TerminalSlotWork::StreamPutPublication
                    ) && commit.stale_payload.as_ref().is_none_or(|reclaim| {
                        let (bucket, key, generation) = match reclaim {
                            ObjectPayloadReclaimCommand::Segments(root) => {
                                (&root.bucket, &root.key, root.generation_id)
                            }
                            ObjectPayloadReclaimCommand::Multipart(root) => {
                                (&root.bucket, &root.key, root.generation_id)
                            }
                        };
                        commit.object.version_id.is_null()
                            && bucket == &commit.object.bucket
                            && key == &commit.object.key
                            && generation != commit.object.generation_id
                    }) && commit.object.layout == crate::ObjectLayout::Standard
                        && commit
                            .bucket_write_reservation
                            .bucket_incarnation_generation
                            != 0
                        && command.bucket_write_reservation_subject_matches(
                            &commit.bucket_write_reservation,
                        )
                        && self
                            .topology
                            .object_pg_for(&commit.object.bucket, &commit.object.key)
                            == command.id().pg_id().get()
                }
                P::InsertDeleteMarker(marker) => {
                    marker
                        .bucket_write_reservation
                        .bucket_incarnation_generation
                        != 0
                        && self.topology.object_pg_for(&marker.bucket, &marker.key)
                            == command.id().pg_id().get()
                        && marker.stale_payload.as_ref().is_none_or(|reclaim| {
                            let (bucket, key) = match reclaim {
                                ObjectPayloadReclaimCommand::Segments(root) => {
                                    (&root.bucket, &root.key)
                                }
                                ObjectPayloadReclaimCommand::Multipart(root) => {
                                    (&root.bucket, &root.key)
                                }
                            };
                            marker.version_id.is_null()
                                && bucket == &marker.bucket
                                && key == &marker.key
                        })
                }
                P::DeleteObjectVersion(delete) => {
                    let covered_target = match (delete.mode, &delete.target) {
                        (
                            DeleteObjectVersionMode::Specific,
                            DeleteObjectVersionTarget::DeleteMarker { .. },
                        ) => true,
                        (
                            DeleteObjectVersionMode::Specific | DeleteObjectVersionMode::Current,
                            DeleteObjectVersionTarget::Live {
                                generation_id,
                                layout: crate::ObjectLayout::Standard,
                                payload: ObjectPayloadReclaimCommand::Segments(root),
                            },
                        ) => {
                            root.generation_id == *generation_id
                                && root.bucket == delete.bucket
                                && root.key == delete.key
                        }
                        (
                            DeleteObjectVersionMode::Specific | DeleteObjectVersionMode::Current,
                            DeleteObjectVersionTarget::Live {
                                generation_id,
                                layout: crate::ObjectLayout::MultipartManifest { parts_count },
                                payload: ObjectPayloadReclaimCommand::Multipart(root),
                            },
                        ) => {
                            root.generation_id == *generation_id
                                && root.bucket == delete.bucket
                                && root.key == delete.key
                                && root.parts.len() == parts_count.get() as usize
                        }
                        _ => false,
                    };
                    covered_target
                        && delete
                            .bucket_write_reservation
                            .bucket_incarnation_generation
                            != 0
                        && self.topology.object_pg_for(&delete.bucket, &delete.key)
                            == command.id().pg_id().get()
                }
                _ => false,
            },
            // The exact source tombstone and retained owner must come from the
            // primary's checked pending snapshot, never from syntax alone.
            Input::AbandonedPart(_) => true,
        };
        covered && self.permits_stream_introduction_contender(waiting)
    }

    /// Covered command shapes only, not admission: proof-free stream aborts
    /// additionally require the retained-owner subject captured by pending
    /// inspection. Never infer transport coverage from quiescence or the
    /// broader embedded eligibility gate.
    pub(in crate::node_runtime::pg_store) fn has_mixed_stream_introduction_contender_shape(
        &self,
        waiting: &crate::metadata_command::BucketWriteReservationProof,
    ) -> bool {
        let covered = match &self.input {
            Input::Described(candidate) => matches!(
                candidate.command().payload(),
                P::CreateStreamUpload(_) | P::AppendStreamSegment(_)
            ),
            Input::Ordinary(command) => match command.payload() {
                P::AbortMultipartUpload(abort) => {
                    self.terminal_slot_work() == TerminalSlotWork::MultipartAbort
                        && command.bucket_write_reservation_subject_matches(
                            &abort.bucket_write_reservation,
                        )
                }
                P::AbortStreamUpload(_) => {
                    self.terminal_slot_work() == TerminalSlotWork::StreamAbort
                        && Self::has_stream_introduction_abort_shape(command)
                }
                P::CommitMultipartObject(_) => {
                    self.terminal_slot_work() == TerminalSlotWork::MultipartCompletion
                }
                P::CommitStreamPart(_) => matches!(
                    self.terminal_slot_work(),
                    TerminalSlotWork::FirstPartPublication
                        | TerminalSlotWork::PartReplacementPublication
                ),
                P::CommitDirectPutObject(_) => matches!(
                    self.terminal_slot_work(),
                    TerminalSlotWork::DirectPutPublication | TerminalSlotWork::StreamPutPublication
                ),
                P::ReserveObjectVersion(_)
                | P::CreateMultipartUpload(_)
                | P::PutObjectMetadata(_) => true,
                P::InsertDeleteMarker(marker) => {
                    marker.stale_payload.is_none() || marker.version_id == crate::VersionId::Null
                }
                P::DeleteObjectVersion(delete) => match &delete.target {
                    crate::metadata_command::DeleteObjectVersionTarget::Live {
                        layout: crate::ObjectLayout::Standard,
                        payload: crate::metadata_command::ObjectPayloadReclaimCommand::Segments(_),
                        ..
                    }
                    | crate::metadata_command::DeleteObjectVersionTarget::Live {
                        layout: crate::ObjectLayout::MultipartManifest { .. },
                        payload: crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(_),
                        ..
                    } => true,
                    crate::metadata_command::DeleteObjectVersionTarget::DeleteMarker { .. } => {
                        delete.mode == crate::metadata_command::DeleteObjectVersionMode::Specific
                    }
                    _ => false,
                },
                _ => false,
            },
            // Syntax cannot distinguish empty unpublished and published cleanup.
            // Pending inspection must bind the retained unpublished lifecycle.
            Input::AbandonedPart(_) => true,
        };
        covered && self.permits_stream_introduction_contender(waiting)
    }

    /// Eligibility for the fresh waiting request, not release authority. Keep
    /// the exact command-family gate: quiescence alone also includes payload
    /// staging operations whose waiting-request interactions are not covered.
    pub(in crate::node_runtime::pg_store) fn permits_stream_introduction_contender(
        &self,
        waiting: &crate::metadata_command::BucketWriteReservationProof,
    ) -> bool {
        if !self.unchanged_subject_matches_placement() {
            return false;
        }
        match &self.input {
            Input::Described(candidate) => match candidate.command().payload() {
                P::CreateStreamUpload(create) => !create
                    .bucket_write_reservation
                    .has_same_stable_identity(waiting),
                // Only described append carries the exact retained windows.
                // Retirement validates those windows and reference custody;
                // no creation proof is released by this contender.
                P::AppendStreamSegment(_) => true,
                _ => false,
            },
            Input::Ordinary(command) => match command.payload() {
                P::AbortMultipartUpload(_) => {
                    // Abort transfers cleanup custody, not physical deletion
                    // authority. Retirement verifies every retained attempt.
                    self.terminal_slot_work() == TerminalSlotWork::MultipartAbort
                        && !self.terminal_releases_reservation(waiting)
                }
                P::AbortStreamUpload(_) => {
                    // Only ordinary abort reaches this arm; source-bound
                    // abandonment remains separately gated below.
                    self.terminal_slot_work() == TerminalSlotWork::StreamAbort
                        && !self.terminal_releases_reservation(waiting)
                }
                P::DeleteObjectVersion(_) | P::InsertDeleteMarker(_) => {
                    // Deletion transfers exact payload custody to reclaim;
                    // marker-only commands introduce no physical cleanup.
                    // Retirement verifies the command-specific handoff, and
                    // a waiting request must never release its own proof.
                    self.terminal_slot_work() == TerminalSlotWork::ObjectDeletion
                        && !self.terminal_releases_reservation(waiting)
                }
                P::CommitMultipartObject(_) => {
                    // Completion retains selected, omitted and unfinished
                    // payload custody, plus any displaced-object reclaim.
                    self.terminal_slot_work() == TerminalSlotWork::MultipartCompletion
                        && !self.terminal_releases_reservation(waiting)
                }
                P::CommitStreamPart(_) => {
                    // Both classes retain creation custody and release only
                    // their independent finalization proof. Replacement also
                    // requires exact displaced-owner custody before retirement.
                    matches!(
                        self.terminal_slot_work(),
                        TerminalSlotWork::FirstPartPublication
                            | TerminalSlotWork::PartReplacementPublication
                    ) && !self.terminal_releases_reservation(waiting)
                }
                // Both standard-object publication lineages transfer exact
                // durable custody and release only their own proof. Retirement
                // validates their distinct retained target/window geometry.
                P::CommitDirectPutObject(_) => {
                    matches!(
                        self.terminal_slot_work(),
                        TerminalSlotWork::DirectPutPublication
                            | TerminalSlotWork::StreamPutPublication
                    ) && !self.terminal_releases_reservation(waiting)
                }
                P::ReserveObjectVersion(_) => true,
                P::CreateMultipartUpload(_) | P::PutObjectMetadata(_) => {
                    self.terminal_slot_work() == TerminalSlotWork::ReservationOnly
                        && !self.terminal_releases_reservation(waiting)
                }
                _ => false,
            },
            Input::AbandonedPart(_) => {
                // Retain the authenticated source and its finalization proof;
                // never dispatch as ordinary abort. Retirement validates exact
                // source/owner custody after confirmed finalization-proof release.
                self.terminal_slot_work() == TerminalSlotWork::AbandonedPart
                    && !self.terminal_releases_reservation(waiting)
            }
        }
    }

    pub(in crate::node_runtime::pg_store) fn terminal_slot_work(&self) -> TerminalSlotWork {
        if self.terminal_work().is_quiescent() {
            TerminalSlotWork::Quiescent
        } else if matches!(&self.input, Input::Described(candidate)
            if matches!(candidate.command().payload(), P::CreateStreamUpload(create)
                if matches!(create.session.target, crate::StreamUploadTarget::UploadPart { .. })))
        {
            TerminalSlotWork::UploadPartCreation
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CommitDirectPutObject(commit)
                if commit.bucket_write_reservation.operation_kind
                        == crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND))
        {
            TerminalSlotWork::DirectPutPublication
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CommitDirectPutObject(commit)
                if commit.bucket_write_reservation.operation_kind
                        == crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND))
        {
            TerminalSlotWork::StreamPutPublication
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CreateMultipartUpload(_) | P::PutObjectMetadata(_))
                && command.payload().primary_bucket_write_reservation_proof()
                    .is_some_and(|proof| command.bucket_write_reservation_subject_matches(proof)))
        {
            TerminalSlotWork::ReservationOnly
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::DeleteObjectVersion(_) | P::InsertDeleteMarker(_))
                && command.payload().primary_bucket_write_reservation_proof()
                    .is_some_and(|proof| command.bucket_write_reservation_subject_matches(proof)))
        {
            TerminalSlotWork::ObjectDeletion
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CommitStreamPart(part)
                if part.existing_part.is_none() && part.displaced_segments.is_empty()
                    && part.part.generation == 0
                    && command.bucket_write_reservation_subject_matches(&part.bucket_write_reservation)))
        {
            TerminalSlotWork::FirstPartPublication
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CommitStreamPart(part)
                if part.existing_part.as_ref().is_some_and(|old| old.generation.checked_add(1) == Some(part.part.generation))
                    && command.bucket_write_reservation_subject_matches(&part.bucket_write_reservation)))
        {
            TerminalSlotWork::PartReplacementPublication
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::AbortStreamUpload(_)))
        {
            TerminalSlotWork::StreamAbort
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::AbortMultipartUpload(abort)
                if command.bucket_write_reservation_subject_matches(&abort.bucket_write_reservation)
                    && abort.has_consistent_subject()))
        {
            TerminalSlotWork::MultipartAbort
        } else if matches!(&self.input, Input::Ordinary(command)
            if matches!(command.payload(), P::CommitMultipartObject(complete)
                if command.bucket_write_reservation_subject_matches(&complete.bucket_write_reservation)))
        {
            TerminalSlotWork::MultipartCompletion
        } else if matches!(&self.input, Input::AbandonedPart(_)) {
            TerminalSlotWork::AbandonedPart
        } else {
            TerminalSlotWork::Gated
        }
    }

    pub(in crate::node_runtime::pg_store) fn require_slot_retirement_custody(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node_id: u32,
    ) -> Result<(), super::ContextError> {
        match self.terminal_slot_work() {
            TerminalSlotWork::Quiescent => {
                // Direct introduction has no command proof to release; streamed
                // PUT creation retains its proof. Both slots still protect the
                // exact durable cleanup owner.
                // Quiescent work must not mean that missing custody is valid.
                if let Input::Described(candidate) = &self.input {
                    candidate
                        .bind(&self.topology)?
                        .require_retirement_custody(pg)?;
                }
                if let Input::Ordinary(command) = &self.input {
                    if matches!(command.payload(), P::ReleaseObjectGeneration(_)) {
                        super::super::close::require_direct_retirement(
                            pg,
                            &self.topology,
                            command,
                        )?;
                    }
                    if matches!(command.payload(), P::DeleteObjectPayloadReclaim(_)) {
                        super::super::object::require_reclaim_retirement(
                            pg,
                            &self.topology,
                            command,
                        )?;
                    }
                }
                Ok(())
            }
            TerminalSlotWork::UploadPartCreation => {
                let Input::Described(candidate) = &self.input else {
                    unreachable!("classified described creation")
                };
                candidate
                    .bind(&self.topology)?
                    .require_retirement_custody(pg)?;
                Ok(())
            }
            TerminalSlotWork::DirectPutPublication | TerminalSlotWork::StreamPutPublication => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary Direct PUT")
                };
                super::super::object::require_direct_retirement(pg, &self.topology, command)?;
                Ok(())
            }
            // The enclosing retirement transaction authenticates exact applied
            // command evidence. These variants do not remove or introduce a
            // physical-payload owner, even if their live metadata later changes.
            TerminalSlotWork::ReservationOnly => Ok(()),
            TerminalSlotWork::ObjectDeletion => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary deletion/marker")
                };
                super::super::object::require_deletion_retirement(pg, &self.topology, command)?;
                Ok(())
            }
            TerminalSlotWork::Gated => Err(super::ContextError::CommandKind),
            TerminalSlotWork::AbandonedPart => {
                let Input::AbandonedPart(candidate) = &self.input else {
                    unreachable!("classified source-bearing cleanup")
                };
                super::super::abandonment::inspect_terminal_custody_in_open_transaction(
                    pg,
                    node_id,
                    candidate.bind(&self.topology)?,
                    None,
                )?;
                Ok(())
            }
            TerminalSlotWork::StreamAbort => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary stream abort")
                };
                super::super::close::require_stream_retirement(pg, &self.topology, command)?;
                Ok(())
            }
            TerminalSlotWork::MultipartAbort => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary multipart abort")
                };
                super::super::multipart::require_abort_retirement(pg, &self.topology, command)?;
                Ok(())
            }
            TerminalSlotWork::MultipartCompletion => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary multipart completion")
                };
                super::super::multipart::require_completion_retirement(
                    pg,
                    &self.topology,
                    command,
                )?;
                Ok(())
            }
            TerminalSlotWork::FirstPartPublication => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary first part")
                };
                super::super::part::require_first_retirement(pg, &self.topology, command)?;
                Ok(())
            }
            TerminalSlotWork::PartReplacementPublication => {
                let Input::Ordinary(command) = &self.input else {
                    unreachable!("classified ordinary part replacement")
                };
                super::super::part::require_replacement_retirement(pg, &self.topology, command)?;
                Ok(())
            }
        }
    }

    pub(in crate::node_runtime::pg_store) fn terminal_work(&self) -> TerminalWorkObservation {
        let (command, retained_finalization_proof) = match &self.input {
            Input::Ordinary(command) => (command, false),
            Input::Described(candidate) => (candidate.command(), false),
            Input::AbandonedPart(candidate) => (candidate.command(), true),
        };
        let reservation = match command.payload().bucket_write_reservation_disposition() {
            R::NoCommandProof => TerminalReservationWork::NoCommandProof,
            R::RetainForStream(_) => TerminalReservationWork::RetainForStream,
            R::ReleaseOnApply(_) => TerminalReservationWork::ReleaseCommandProof,
            R::ReleaseStreamCreationOnApply(_) => {
                TerminalReservationWork::ReleaseStreamCreationProof
            }
        };
        // No wildcard: every new command needs an explicit terminal-work decision.
        let (payload, durable_reclaim_handoff) = match command.payload() {
            P::AbortStreamUpload(abort) => (
                TerminalPayloadWork::StreamAbort {
                    segments: abort.staged_segments.len(),
                },
                false,
            ),
            P::CommitStreamPart(commit) => (
                TerminalPayloadWork::PartReplacement {
                    segments: commit.displaced_segments.len(),
                },
                false,
            ),
            P::AbortMultipartUpload(abort) => (
                TerminalPayloadWork::MultipartAbort {
                    parts: abort.cleanup.parts.len(),
                    part_segments: abort.cleanup.streaming_segments.len(),
                    sessions: abort.cleanup.stream_uploads.len(),
                    session_segments: abort.cleanup.stream_upload_segments.len(),
                },
                false,
            ),
            P::CommitMultipartObject(commit) => (
                TerminalPayloadWork::MultipartCompletion {
                    omitted_parts: commit.omitted_parts.len(),
                    omitted_segments: commit.omitted_streaming_segments.len(),
                    sessions: commit.stream_uploads.len(),
                    session_segments: commit.stream_upload_segments.len(),
                },
                commit.stale_payload.is_some(),
            ),
            P::CommitDirectPutObject(commit) => {
                (TerminalPayloadWork::None, commit.stale_payload.is_some())
            }
            P::InsertDeleteMarker(marker) => {
                (TerminalPayloadWork::None, marker.stale_payload.is_some())
            }
            P::DeleteObjectVersion(delete) => (
                TerminalPayloadWork::None,
                match &delete.target {
                    crate::metadata_command::DeleteObjectVersionTarget::DeleteMarker { .. } => {
                        false
                    }
                    crate::metadata_command::DeleteObjectVersionTarget::Live { .. } => true,
                },
            ),
            P::CreateBucket(_)
            | P::PutBucketVersioning(_)
            | P::PutBucketAcl(_)
            | P::PutBucketProperty(_)
            | P::PutBucketSubresource(_)
            | P::MarkBucketDeleting(_)
            | P::DeleteFinalizedBucket(_)
            | P::ReserveObjectGeneration(_)
            | P::ReleaseObjectGeneration(_)
            | P::ReserveObjectVersion(_)
            | P::PutObjectMetadata(_)
            | P::CreateStreamUpload(_)
            | P::AppendStreamSegment(_)
            | P::CreateMultipartUpload(_)
            | P::DeleteObjectPayloadReclaim(_)
            | P::AdvanceMultipartCompletionBarrier(_) => (TerminalPayloadWork::None, false),
        };
        TerminalWorkObservation {
            reservation,
            payload,
            durable_reclaim_handoff,
            retained_finalization_proof,
        }
    }
}
