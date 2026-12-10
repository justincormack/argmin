// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A command-owned proof never escapes as an independently supplied argument.
//! The only producer executes synchronously under a terminal-holder permit.

use super::{ContextualCommand, Input};
use crate::metadata_command::{
    BucketWriteReservationProof, MetadataCommandPayload as P,
    MetadataCommandReservationDisposition as R,
    COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
    PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_client::RetainedBucketWriteReservationRoute;
use crate::node_runtime::pg_store::TerminalReservationAuthority;
use crate::{BucketName, BucketSnapshotLoadError, ClusterEpoch, StoreError};

pub(crate) struct CompleteTerminalReservationRelease<'a> {
    authority: TerminalReservationAuthority<'a>,
    proof: &'a BucketWriteReservationProof,
}

#[cfg(test)]
use crate::node_runtime::pg_store::command_log::PeeringFinalizerReleasePermit;

/// The command context, not a client argument, supplies the selected proof.
#[cfg(test)]
pub(in crate::node_runtime) struct PeeringFinalizerRelease<'a> {
    permit: &'a PeeringFinalizerReleasePermit<'a>,
    proof: &'a BucketWriteReservationProof,
}

#[cfg(test)]
impl PeeringFinalizerRelease<'_> {
    pub(in crate::node_runtime) fn local_deadline(&self) -> Result<std::time::Instant, StoreError> {
        let (deadline, cutoff) = self.permit.require_live()?;
        Ok(deadline.min(cutoff.local_deadline()))
    }

    pub(in crate::node_runtime) fn send_local(
        &self,
        store: &crate::node_runtime::pg_store::PgStore,
        pg: crate::BucketPgId,
        deadline: std::time::Instant,
    ) -> Result<(), BucketSnapshotLoadError> {
        if store.pg_id() != pg.get() || !store.conn.is_autocommit() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "local Peering finalizer release store",
            }
            .into());
        }
        let (captured, _) = self.permit.begin_release()?;
        store
            .release_metadata_command_bucket_write_reservation_with_deadline(
                self.proof,
                Some(deadline.min(captured)),
            )
            .map_err(|error| match error {
                crate::MetadataError::RouteEffectRejected { source } => {
                    BucketSnapshotLoadError::Store(source)
                }
                error => BucketSnapshotLoadError::Metadata(error),
            })
    }

    pub(in crate::node_runtime) fn matches_installation(
        &self,
        authority: &crate::node_runtime::server::PeeringPrimaryWriteAuthority<'_>,
    ) -> bool {
        self.permit.matches_installation(authority)
    }

    pub(in crate::node_runtime) fn matches_restart(
        &self,
        authority: &crate::node_runtime::server::PeeringSuccessorSection<'_>,
    ) -> bool {
        self.permit.matches_restart(authority)
    }

    pub(in crate::node_runtime) fn bucket(&self) -> &BucketName {
        &self.proof.bucket
    }

    pub(in crate::node_runtime) fn epoch(&self) -> ClusterEpoch {
        self.proof.cluster_epoch
    }

    pub(in crate::node_runtime) fn send(
        &self,
        route: &dyn RetainedBucketWriteReservationRoute,
    ) -> Result<(), BucketSnapshotLoadError> {
        let (deadline, cutoff) = self.permit.begin_release()?;
        route.release_metadata_command_bucket_write_reservation_with_fixed_deadline(
            self.proof, deadline, cutoff,
        )
    }
}

impl ContextualCommand {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn release_peering_finalizer(
        &self,
        permit: PeeringFinalizerReleasePermit<'_>,
        client: Option<&crate::node_runtime::clients::UnixStorageNodeClient>,
    ) -> Result<(), BucketSnapshotLoadError> {
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "Peering abandoned part finalizer release subject",
        };
        permit.require_live()?;
        let encoded = self.encode_command().map_err(|_| invalid())?;
        permit.require_command(encoded.id(), encoded.command_sha256())?;
        let proof = self.peering_finalizer_proof()?;
        permit.dispatch(
            client,
            &PeeringFinalizerRelease {
                permit: &permit,
                proof,
            },
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn peering_finalizer_proof(
        &self,
    ) -> Result<&BucketWriteReservationProof, StoreError> {
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "Peering abandoned part finalizer release subject",
        };
        let Input::AbandonedPart(candidate) = &self.input else {
            return Err(invalid());
        };
        let source = candidate.source.draft();
        super::abandonment::validate_part_closure_subject(
            &self.topology,
            source,
            candidate.command(),
        )
        .map_err(|_| invalid())?;
        let R::ReleaseOnApply(proof) = source.payload().bucket_write_reservation_disposition()
        else {
            return Err(invalid());
        };
        if !source.bucket_write_reservation_subject_matches(proof) {
            return Err(invalid());
        }
        Ok(proof)
    }

    /// Observation only: a contender must not consume the waiting request's
    /// independently owned proof, including through an authenticated source.
    pub(in crate::node_runtime::pg_store) fn terminal_releases_reservation(
        &self,
        waiting: &BucketWriteReservationProof,
    ) -> bool {
        let releases = |command: &crate::metadata_command::MetadataCommandEnvelope| match command
            .payload()
            .bucket_write_reservation_disposition()
        {
            R::ReleaseOnApply(proof) | R::ReleaseStreamCreationOnApply(proof) => {
                proof.has_same_stable_identity(waiting)
            }
            R::NoCommandProof | R::RetainForStream(_) => false,
        };
        match &self.input {
            Input::Ordinary(command) => releases(command),
            Input::Described(candidate) => releases(candidate.command()),
            Input::AbandonedPart(candidate) => {
                releases(candidate.command()) || releases(candidate.source.draft())
            }
        }
    }

    pub(in crate::node_runtime::pg_store) fn release_terminal_reservation(
        &self,
        authority: TerminalReservationAuthority<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        authority.require_context(self)?;
        let command = if authority.is_retained_finalizer() {
            let Input::AbandonedPart(candidate) = &self.input else {
                return Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "terminal release requires retained finalizer context",
                }
                .into());
            };
            let source = candidate.source.draft();
            super::abandonment::validate_part_closure_subject(
                &self.topology,
                source,
                candidate.command(),
            )
            .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
                operation: "terminal finalizer reservation subject",
            })?;
            source
        } else {
            match &self.input {
                Input::Ordinary(command) => command,
                Input::Described(candidate) => candidate.command(),
                Input::AbandonedPart(candidate) => candidate.command(),
            }
        };
        command.payload().validate_terminal_generation_owner()?;
        let proof = match command.payload().bucket_write_reservation_disposition() {
            R::ReleaseOnApply(proof) | R::ReleaseStreamCreationOnApply(proof) => proof,
            R::NoCommandProof | R::RetainForStream(_) => {
                return Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "command has no terminal proof release",
                }
                .into())
            }
        };
        let subject_matches = command.bucket_write_reservation_subject_matches(proof)
            && match command.payload() {
                P::AbortStreamUpload(abort) => {
                    abort.has_consistent_segment_subjects()
                        && proof.matches_exact_mutation_subject(
                            proof.cluster_epoch,
                            &abort.bucket,
                            PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
                            Some(abort.key.as_str()),
                        )
                }
                P::CommitMultipartObject(commit) => proof.matches_exact_mutation_subject(
                    command.id().cluster_epoch(),
                    &commit.object.bucket,
                    COMPLETE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
                    Some(commit.object.key.as_str()),
                ),
                _ => true,
            };
        if !subject_matches {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "terminal command reservation subject",
            }
            .into());
        }
        let release = CompleteTerminalReservationRelease { authority, proof };
        release
            .authority
            .route()
            .release_terminal_reservation(&release)
    }
}

impl CompleteTerminalReservationRelease<'_> {
    pub(crate) fn require_route(
        &self,
        route: &crate::cluster::CompleteFanoutRoute<'_>,
    ) -> Result<(), StoreError> {
        self.authority.require_valid()?;
        if !std::ptr::eq(self.authority.route(), route) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "terminal reservation admitted route identity",
            });
        }
        Ok(())
    }
    pub(crate) fn bucket(&self) -> &BucketName {
        &self.proof.bucket
    }
    pub(crate) fn epoch(&self) -> ClusterEpoch {
        self.proof.cluster_epoch
    }
    pub(crate) fn deadline(&self) -> std::time::Instant {
        self.authority.cutoff().0
    }

    pub(crate) fn send(
        &self,
        route: &dyn RetainedBucketWriteReservationRoute,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.authority.require_valid()?;
        let (local, portable) = self.authority.cutoff();
        // A conflict is not confirmation, including for a stream-creation proof.
        // Exact absence is already idempotent in the storage-owned release API.
        route.release_metadata_command_bucket_write_reservation_with_fixed_deadline(
            self.proof, local, portable,
        )
    }
}
