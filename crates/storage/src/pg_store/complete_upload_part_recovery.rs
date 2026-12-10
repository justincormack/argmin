// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One bounded recovery attempt for a reported UploadPart
//! introduction, append or publication (including replacement). No frontend state, new
//! reservation, reissue or physical cleanup.

use super::*;
use crate::cluster::CompleteFanoutRoute;
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::node_runtime::ReportedUploadPartProgress;

pub(in crate::node_runtime::pg_store) enum ReportedFinalizerDecision<'route> {
    Publish(CompleteFanoutSender<'route>),
    Abandoned(CompleteAbandonmentHandoff<'route>),
}

/// Only this driver may extract context from a retained applied page. It
/// never hands the context back to a caller as a new submission.
pub(in crate::node_runtime::pg_store) struct UploadPartAppliedLogPermit(MetadataCommandId);

impl UploadPartAppliedLogPermit {
    pub(in crate::node_runtime::pg_store) fn id(&self) -> MetadataCommandId {
        self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum UploadPartRecoveryError {
    #[error("UploadPart recovery admission: {0}")]
    Admission(StoreError),
    #[error("UploadPart recovery pending inspection: {0}")]
    Inspection(StoreError),
    #[error("reported UploadPart recovery slot is absent without retained applied command bytes")]
    MissingPending,
    #[error("reported command is not a covered retained UploadPart operation")]
    Unsupported,
    #[error("UploadPart recovery abandoned finalizer handoff: {0}")]
    Abandonment(AbandonmentHandoffError),
    #[error("reported UploadPart finalizer {id:?} is abandoned on all {confirmed_peers} members; cleanup installation remains gated")]
    AbandonedNeedsCleanup {
        id: MetadataCommandId,
        confirmed_peers: usize,
    },
    #[error("UploadPart recovery cleanup handoff: {0}")]
    CleanupInstallation(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("UploadPart recovery primary section: {0}")]
    Primary(StoreError),
    #[error("UploadPart recovery marker: {0}")]
    Mark(FanoutError),
    #[error("UploadPart recovery application on {node:?}: {error}")]
    Apply { node: NodeId, error: FanoutError },
    #[error("UploadPart recovery terminal handoff: {0}")]
    Terminal(FanoutError),
    #[error("UploadPart recovery command reservation release: {0}")]
    Release(crate::BucketSnapshotLoadError),
    #[error("UploadPart recovery retained finalizer reservation release: {0}")]
    FinalizerRelease(crate::BucketSnapshotLoadError),
    #[error("UploadPart recovery slot retirement: {0}")]
    Retirement(CompleteRetirementSendError),
}

#[cfg(test)]
impl UploadPartRecoveryError {
    pub(in crate::node_runtime) fn test_remote_detail(&self) -> Option<&str> {
        match self {
            Self::Retirement(CompleteRetirementSendError::Unconfirmed(
                StoreError::StorageRpc { detail, .. },
            ))
            | Self::Release(crate::BucketSnapshotLoadError::Store(StoreError::StorageRpc {
                detail,
                ..
            })) => Some(detail.as_str()),
            _ => None,
        }
    }
}

impl CompletePendingEvidence {
    /// Use the installed recovery report and exact remote cohort, not a
    /// caller-supplied command or reservation. An error does not authorize
    /// abort; a fresh pass can inspect the pending slot or exact applied evidence.
    pub(in crate::node_runtime) fn recover_reported_upload_part(
        route: CompleteFanoutRoute<'_>,
        primary: &UnixStorageNodeClient,
        replicas: &[&UnixStorageNodeClient],
        deadline: Instant,
    ) -> Result<(ReportedUploadPartProgress, Option<StoreError>), UploadPartRecoveryError> {
        use UploadPartRecoveryError as Error;
        if route.reported_command_id().is_none() || replicas.len() + 1 != route.nodes().count() {
            return Err(Error::Admission(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "UploadPart recovery requires an all-remote reported cohort",
                },
            ));
        }
        route
            .require_complete_replica_clients(replicas)
            .map_err(Error::Admission)?;
        let (pg, epoch, deadline) = route
            .primary_session_parameters(primary, deadline)
            .map_err(Error::Admission)?;
        let mut evidence = primary
            .complete_pending_command_until(pg, epoch, deadline)
            .map_err(Error::Inspection)?;
        let node = route.primary();
        let mut terminal = if let Some((context, started)) = &evidence.pending {
            if context.is_ordinary_abort_without_creation_proof() {
                let encoded = context.encode_command().map_err(|_| Error::Unsupported)?;
                let digest = encoded.command_sha256();
                route
                    .require_command(encoded.id(), encoded.checksum_crc64(), digest)
                    .map_err(Error::Admission)?;
                let (deadline, cutoff) = route.intersect_deadline(
                    deadline,
                    StorageRpcOperationDeadline::from_instant(deadline),
                );
                primary
                    .inspect_reported_part_abort_until(pg, epoch, digest, cutoff, deadline)
                    .map_err(Error::Inspection)?;
            } else if !context.is_reported_upload_part_recovery_command()
                && !context.is_source_bound_upload_part_cleanup()
            {
                return Err(Error::Unsupported);
            }
            let inspect_abandonment = !started && context.is_reported_upload_part_finalization();
            let fanout = evidence
                .into_publication_sender(node, deadline)
                .into_fanout(route)
                .map_err(|(_, error)| Error::Admission(error))?;
            let fanout = if inspect_abandonment {
                match fanout
                    .classify_reported_part_finalizer(primary, replicas)
                    .map_err(Error::Abandonment)?
                {
                    ReportedFinalizerDecision::Publish(fanout) => fanout,
                    ReportedFinalizerDecision::Abandoned(abandoned) => {
                        if !abandoned.can_install_reported_part_cleanup() {
                            return Err(Error::AbandonedNeedsCleanup {
                                id: abandoned.id(),
                                confirmed_peers: abandoned.confirmed_peers(),
                            });
                        }
                        let (cleanup, release_error) = abandoned
                            .install_reported_part_cleanup(primary)
                            .map_err(|error| Error::CleanupInstallation(Box::new(error)))?;
                        // The installed successor now owns the source. Its own
                        // fresh report, not the old report, admits publication.
                        return Ok((
                            ReportedUploadPartProgress::CleanupInstalled(cleanup),
                            release_error,
                        ));
                    }
                }
            } else {
                fanout
            };
            Self::publish_upload_part_for_recovery(fanout, primary, replicas, deadline)?
        } else {
            let id = route.reported_command_id().ok_or(Error::MissingPending)?;
            let context = primary
                .complete_metadata_log_page_until(
                    pg,
                    epoch,
                    id.log_index(),
                    id.log_index(),
                    deadline,
                )
                .map_err(Error::Inspection)?
                .into_single_applied(UploadPartAppliedLogPermit(id))
                .ok_or(Error::MissingPending)?;
            let encoded = context
                .encode_command()
                .map_err(|_| Error::MissingPending)?;
            route
                .require_command(id, encoded.checksum_crc64(), encoded.command_sha256())
                .map_err(Error::Admission)?;
            if !context.supports_absent_reported_upload_part_retirement() {
                return Err(Error::Unsupported);
            }
            // Carry the exact context for applied probes and terminal
            // re-confirmation only. This is not evidence of a pending slot or
            // a confirmed publication marker. For ordinary aborts the
            // primary's retirement transaction verifies the closed part
            // owner; the still-pending inspection does not apply here.
            evidence.pending = Some((context, false));
            let fanout = evidence
                .into_publication_sender(node, deadline)
                .into_fanout(route)
                .map_err(|(_, error)| Error::Admission(error))?;
            fanout
                .into_applied_upload_part_recovery_terminal(primary, replicas)
                .map_err(Error::Terminal)?
        };
        let id = terminal.id();
        terminal.release_reservation().map_err(Error::Release)?;
        if terminal.work().retained_finalization_proof {
            terminal
                .release_retained_finalizer_reservation()
                .map_err(Error::FinalizerRelease)?;
        }
        let session = terminal
            .open_primary_session(primary, deadline)
            .map_err(Error::Primary)?;
        terminal
            .retire_remote(primary, &session, deadline)
            .map_err(Error::Retirement)?;
        // Retirement is already confirmed. Failure releasing this session
        // cannot undo the terminal result or justify replaying the command.
        let section_release_error = session
            .borrow_complete_primary(primary, pg, epoch, deadline)
            .and_then(|held| held.release_until())
            .err();
        Ok((
            ReportedUploadPartProgress::Retired(id),
            section_release_error,
        ))
    }

    fn publish_upload_part_for_recovery<'route>(
        mut fanout: CompleteFanoutSender<'route>,
        primary: &UnixStorageNodeClient,
        replicas: &[&UnixStorageNodeClient],
        deadline: Instant,
    ) -> Result<CompleteTerminalHandoff<'route>, UploadPartRecoveryError> {
        use UploadPartRecoveryError as Error;
        let id = fanout.id();
        let session = fanout
            .open_primary_session(primary, deadline)
            .map_err(Error::Primary)?;
        fanout
            .publish(primary, &session, deadline)
            .map_err(Error::Mark)?;
        let mut ordered = replicas.to_vec();
        ordered.sort_unstable_by_key(|peer| peer.node_id());
        if let Some(witness) = ordered.first() {
            fanout
                .apply_replica(witness, deadline)
                .map_err(|error| Error::Apply {
                    node: witness.node_id(),
                    error,
                })?;
        }
        fanout
            .apply_primary(primary, &session, deadline)
            .map_err(|error| Error::Apply {
                node: primary.node_id(),
                error,
            })?;
        for peer in ordered.into_iter().skip(1) {
            fanout
                .apply_replica(peer, deadline)
                .map_err(|error| Error::Apply {
                    node: peer.node_id(),
                    error,
                })?;
        }
        let terminal = fanout
            .into_terminal()
            .map_err(|failure| Error::Terminal(failure.into_parts().1))?;
        // Proof release uses an independent bucket-PG connection, possibly
        // served by this same node. Do not hold the object section over that
        // round trip. Retirement reopens under the original cutoff and
        // authenticates the exact slot and terminal custody again.
        session
            .borrow_complete_primary(primary, id.pg_id(), id.cluster_epoch(), deadline)
            .and_then(|held| held.release_until())
            .map_err(Error::Primary)?;
        Ok(terminal)
    }
}
