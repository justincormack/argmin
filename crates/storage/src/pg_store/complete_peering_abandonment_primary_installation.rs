// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Store-local atomicity candidate. This entire module is test-only until
//! a distinct receiver can mint mutation admission. Neither nomination nor
//! the authenticated read permit authorizes this SQL.

use super::*;
use crate::control_plane::PendingMetadataCommandObservation;
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::node_runtime::pg_store::command_log::pending_command_installation::PreparedPendingInstallation;
use crate::node_runtime::pg_store::payload_staging::ContextError;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation, TerminalSlotRetirementObservation,
};
use crate::node_runtime::server::{
    PeeringPrimaryWriteAuthority, PeeringReplicaCohortProgress, PeeringSuccessorSection,
};
use crate::node_runtime::PeeringSuccessorPhase;
use crate::storage_rpc::StorageRpcOperationDeadline;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

struct InstalledSuccessor {
    state: MetadataCommandReplicaState,
    identity: PendingMetadataCommandObservation,
    bytes: Vec<u8>,
}

/// Exact installation evidence; it cannot outlive the selected primary section.
pub(in crate::node_runtime) struct InstalledPeeringPrimary<'a, 'route> {
    pg: &'a PgStore,
    authority: PrimaryWork<'a, 'route>,
    old_prefix: MetadataCommandReplicaState,
    successor: InstalledSuccessor,
    delivery_cutoff: StorageRpcOperationDeadline,
    replica_progress: RefCell<BTreeMap<NodeId, publication::RemoteProgress>>,
    finalizer_release: Cell<TerminalReservationObservation>,
    slot_retirement: Cell<TerminalSlotRetirementObservation>,
}

#[derive(Clone, Copy)]
enum PrimaryWork<'a, 'route> {
    Installed(&'a PeeringPrimaryWriteAuthority<'route>),
    Restarted(&'a PeeringSuccessorSection<'route>),
}

impl PrimaryWork<'_, '_> {
    fn require_effect(self, pg: &PgStore) -> Result<(), StoreError> {
        match self {
            Self::Installed(authority) => authority.require_effect(pg),
            Self::Restarted(section) => section.require_effect(pg),
        }
    }

    fn require_replica_client(
        self,
        node: NodeId,
        client: &UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        match self {
            Self::Installed(authority) => authority.require_replica_client(node, client),
            Self::Restarted(section) => section.require_replica_client(node, client),
        }
    }
}

impl<'a, 'route> InstalledPeeringPrimary<'a, 'route> {
    fn inputs(
        &self,
    ) -> (
        &PgTopology,
        PendingMetadataCommandRecovery,
        PgMetadataProof,
        Instant,
        AdmittedRouteEffectFence,
    ) {
        match self.authority {
            PrimaryWork::Installed(authority) => {
                let (_, topology, report, tip, deadline, fence) = authority.inputs();
                (topology, report, tip, deadline, fence)
            }
            PrimaryWork::Restarted(section) => {
                let (topology, deadline, fence, _) = section.bounds();
                let old = self.old_prefix;
                (
                    topology,
                    section.report().source(),
                    PgMetadataProof::from_carriers(
                        old.applied_log_index,
                        old.applied_log_hash,
                        old.state_digest,
                    ),
                    deadline,
                    fence,
                )
            }
        }
    }

    fn require_replica_cohort(&self) -> Result<&[NodeId], StoreError> {
        match self.authority {
            PrimaryWork::Installed(authority) => authority.require_replica_cohort(),
            PrimaryWork::Restarted(section) => section.require_replica_cohort(),
        }
    }

    fn require_replica_member(&self, recipient: NodeId) -> Result<(), StoreError> {
        if recipient == self.inputs().1.reporting_node_id()
            || !self.require_replica_cohort()?.contains(&recipient)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "bind Peering replica delivery recipient",
            });
        }
        Ok(())
    }

    fn signed_cohort(
        &self,
    ) -> Option<(&str, crate::control_plane::AuthorityIncarnation, [u8; 32])> {
        match self.authority {
            PrimaryWork::Installed(authority) => authority.signed_cohort(),
            PrimaryWork::Restarted(section) => section.signed_cohort(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum PeeringRestartResumeError {
    #[error("Peering restart inspection: {0}")]
    Inspection(#[from] CompletePendingInspectionError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("Peering restart delivery to {recipient:?}: {error}")]
    Replica {
        recipient: NodeId,
        error: crate::node_runtime::pg_store::CompleteApplicationSendError,
    },
    #[error("Peering restart finalizer release: {0}")]
    Release(#[from] crate::BucketSnapshotLoadError),
    #[error("Peering restart slot retirement: {0}")]
    Retirement(StoreError),
}

impl InstalledPeeringPrimary<'_, '_> {
    pub(in crate::node_runtime) fn state(&self) -> MetadataCommandReplicaState {
        self.successor.state
    }
}

#[path = "complete_peering_abandonment_primary_publication.rs"]
mod publication;
pub(in crate::node_runtime::pg_store) use publication::PeeringFinalizerReleasePermit;
pub(in crate::node_runtime) use publication::{
    PeeringReplicaDelivery, PeeringReplicaRemoteAttempt,
};

impl PgStore {
    pub(in crate::node_runtime) fn resume_peering_successor(
        &self,
        cohort: PeeringReplicaCohortProgress<'_>,
        clients: &BTreeMap<NodeId, &UnixStorageNodeClient>,
    ) -> Result<MetadataCommandReplicaState, PeeringRestartResumeError> {
        use crate::storage_rpc::complete_peering_replica_delivery::Progress;
        let (section, material, observations) = cohort.into_work();
        section.require_effect(self)?;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "resume exact Peering successor",
        };
        if observations.is_empty() || clients.len() != observations.len() {
            return Err(mismatch().into());
        }
        for &recipient in observations.keys() {
            section
                .require_replica_client(recipient, clients.get(&recipient).ok_or_else(mismatch)?)?;
        }
        let phase = material.report.phase();
        let owner = self.peering_restart_owner(section, material, &observations);
        let published = if phase == PeeringSuccessorPhase::Applied {
            publication::PublishedPeeringPrimary::for_applied_restart(&owner)?
        } else {
            owner.test_start_publication(|_| Ok(()))?
        };
        for (recipient, progress) in observations {
            if progress == Progress::HistoricalTip {
                published
                    .replica_delivery(recipient)?
                    .send_remote(clients[&recipient])
                    .map_err(|error| PeeringRestartResumeError::Replica { recipient, error })?;
            }
        }
        Ok(published.test_apply_primary(|_| Ok(()))?.state())
    }

    pub(in crate::node_runtime) fn finish_peering_successor(
        &self,
        cohort: PeeringReplicaCohortProgress<'_>,
        bucket_client: Option<&UnixStorageNodeClient>,
    ) -> Result<MetadataCommandReplicaState, PeeringRestartResumeError> {
        let (section, material, observations) = cohort.into_work();
        section.require_effect(self)?;
        section.require_terminal()?;
        let owner = self.peering_restart_owner(section, material, &observations);
        let published = publication::PublishedPeeringPrimary::for_applied_restart(&owner)?;
        let applied = published.inspect_applied_restart()?;
        applied.test_release_finalizer(bucket_client)?;
        applied
            .test_retire_primary(|_| Ok(()))
            .map_err(PeeringRestartResumeError::Retirement)?;
        Ok(applied.state())
    }

    fn peering_restart_owner<'a, 'route>(
        &'a self,
        section: &'a PeeringSuccessorSection<'route>,
        material: PeeringSuccessorProbeMaterial,
        observations: &BTreeMap<
            NodeId,
            crate::storage_rpc::complete_peering_replica_delivery::Progress,
        >,
    ) -> InstalledPeeringPrimary<'a, 'route> {
        use crate::storage_rpc::complete_peering_replica_delivery::Progress;
        let identity = material.report.successor();
        let prefix = material.report.prefix();
        InstalledPeeringPrimary {
            pg: self,
            authority: PrimaryWork::Restarted(section),
            successor: InstalledSuccessor {
                state: MetadataCommandReplicaState {
                    cluster_epoch: identity.cluster_epoch(),
                    applied_log_index: prefix.applied_log_index(),
                    applied_log_hash: prefix.applied_log_hash(),
                    state_digest: prefix.state_digest(),
                },
                identity,
                bytes: material.successor,
            },
            old_prefix: material.old_prefix,
            delivery_cutoff: section.bounds().3,
            replica_progress: RefCell::new(
                observations
                    .iter()
                    .filter_map(|(&node, progress)| match *progress {
                        Progress::Applied(state) => {
                            Some((node, publication::RemoteProgress::Applied(state)))
                        }
                        Progress::HistoricalTip => None,
                    })
                    .collect(),
            ),
            finalizer_release: Cell::new(TerminalReservationObservation::NoAttemptObserved),
            slot_retirement: Cell::new(TerminalSlotRetirementObservation::NoAttemptObserved),
        }
    }

    pub(in crate::node_runtime::pg_store) fn test_install_peering_abandonment_primary(
        &self,
        topology: &PgTopology,
        source: &ContextualCommand,
        report: PendingMetadataCommandRecovery,
        tip: PgMetadataProof,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        self.install_peering_abandonment_primary(
            topology,
            source,
            SourceInspection {
                node: report.reporting_node_id(),
                report,
                tip,
                deadline,
                fence,
            },
            None,
        )
        .map(|successor| successor.state)
    }

    pub(in crate::node_runtime) fn install_admitted_peering_abandonment_primary<'a, 'route>(
        &'a self,
        authority: &'a PeeringPrimaryWriteAuthority<'route>,
    ) -> Result<InstalledPeeringPrimary<'a, 'route>, StoreError> {
        authority.require_effect(self)?;
        let (request, topology, report, tip, deadline, fence) = authority.inputs();
        let delivery_cutoff = authority.delivery_cutoff();
        let source = ContextualCommand::decode_command(
            request.source.source,
            request.source.source_checksum,
            topology,
        )
        .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
            operation: "decode admitted Peering abandonment primary source",
        })?;
        let successor = self.install_peering_abandonment_primary(
            topology,
            &source,
            SourceInspection {
                node: report.reporting_node_id(),
                report,
                tip,
                deadline,
                fence,
            },
            Some(authority),
        )?;
        Ok(InstalledPeeringPrimary {
            pg: self,
            authority: PrimaryWork::Installed(authority),
            old_prefix: request.prefix,
            successor,
            delivery_cutoff,
            replica_progress: RefCell::default(),
            finalizer_release: Cell::new(TerminalReservationObservation::NoAttemptObserved),
            slot_retirement: Cell::new(TerminalSlotRetirementObservation::NoAttemptObserved),
        })
    }

    fn install_peering_abandonment_primary(
        &self,
        topology: &PgTopology,
        source: &ContextualCommand,
        source_inspection: SourceInspection,
        authority: Option<&PeeringPrimaryWriteAuthority<'_>>,
    ) -> Result<InstalledSuccessor, StoreError> {
        const OPERATION: &str = "install Peering abandonment primary successor";
        let SourceInspection {
            node,
            deadline,
            fence,
            ..
        } = source_inspection;
        let destination = fence.cluster_epoch();
        let id = source.id();
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        if destination <= id.cluster_epoch() || id.pg_id().get() != self.pg_id {
            return Err(mismatch());
        }
        let mut work = PrefixValidationWork::new(deadline, fence);
        work.check()?;
        let transaction = MetadataTransferTransaction::begin(
            self,
            "begin Peering primary abandonment installation",
            OPERATION,
        )?;
        let mut installed = None;
        let result = (|| {
            let node_id = node.as_u32();
            // The historical chain may be read again during closure capture
            // and index preparation. Charge it and retain the same deadline.
            self.charge_peering_restart_terminal_evidence(id.cluster_epoch(), &mut work)?;
            let prefix = self
                .validate_peering_abandonment_source_in_transaction(
                    topology,
                    source,
                    &source_inspection,
                    &mut work,
                )
                .map_err(|error| match error {
                    CompleteSettledPrefixError::Store(error) => error,
                    other => StoreError::ShardScavengerScanIncomplete {
                        context: OPERATION,
                        errors: other.to_string(),
                    },
                })?;
            let successor_id = MetadataCommandId::new(
                destination,
                id.pg_id(),
                MetadataCommandLogIndex::new(1).unwrap(),
            );
            // The authoritative old snapshot builds the only permitted
            // successor. No caller supplies the new manifest or proof.
            let candidate = source
                .capture_part_abandonment_with_work(
                    self,
                    node_id,
                    topology,
                    successor_id,
                    Some(&work),
                )
                .map_err(|error| match error {
                    ContextError::Abandonment(payload_staging::AbandonmentError::Store(error)) => {
                        error
                    }
                    other => StoreError::ShardScavengerScanIncomplete {
                        context: OPERATION,
                        errors: other.to_string(),
                    },
                })?;
            let candidate = candidate.encode_command().map_err(|_| mismatch())?;
            let source = source.encode_command().map_err(|_| mismatch())?;
            if candidate.scope_bucket() != source.scope_bucket() {
                return Err(mismatch());
            }
            work.row(candidate.bytes().len())?;
            let pending_transaction = PendingInstallationTransaction::new(self);
            let projection = candidate.prepare_pending_with_work(
                &pending_transaction,
                node_id,
                topology,
                Some(&work),
            )?;
            let pages = projection.pages();
            self.require_unpinned_peering_retirement_history()?;
            work.check()?;
            if let Some(authority) = authority {
                authority.require_effect(self)?;
            }
            let state = self
                .update_metadata_command_replica_state_preserving_digest(
                    destination,
                    0,
                    0,
                    prefix.state_digest,
                )?
                .state;
            let updated = self.execute_pending_slot_insert_with_effect_fence(
                "UPDATE metadata_command_pending_slot
                 SET cluster_epoch = ?1, log_index = 1,
                     command_checksum = ?2, command_bytes = ?3,
                     placed_segment_reference_count = ?4, reclaim_reference_count = ?5
                 WHERE singleton = 0 AND cluster_epoch = ?6 AND pg_id = ?7
                   AND log_index = ?8 AND command_checksum = ?9 AND command_bytes = ?10
                   AND scope_bucket = ?11 AND publication_started = 0",
                params![
                    destination.get() as i64,
                    candidate.checksum_crc64() as i64,
                    candidate.bytes(),
                    i64::from(pages.placed_reference_count),
                    i64::from(pages.reclaim_reference_count),
                    id.cluster_epoch().get() as i64,
                    id.pg_id().get(),
                    id.log_index().get() as i64,
                    source.checksum_crc64() as i64,
                    source.bytes(),
                    source.scope_bucket().as_str(),
                ],
                OPERATION,
                PendingSlotEffectBounds {
                    cluster_epoch: destination,
                    fence,
                    operation_deadline: Some(deadline),
                },
                None,
            )?;
            if updated != 1 {
                return Err(mismatch());
            }
            self.replace_pending_placed_reference_pages(
                pages.placed_reference_count,
                &pages.placed_pages,
            )?;
            self.replace_pending_reclaim_reference_pages(
                pages.reclaim_reference_count,
                &pages.reclaim_pages,
            )?;
            PreparedPendingInstallation::Complete(Box::new(projection)).install(self)?;
            installed = Some(InstalledSuccessor {
                state,
                identity: PendingMetadataCommandObservation::new(
                    destination,
                    std::num::NonZeroU64::MIN,
                    candidate.checksum_crc64(),
                    candidate.command_sha256(),
                ),
                bytes: candidate.bytes().to_owned(),
            });
            work.check()?;
            if let Some(authority) = authority {
                authority.require_effect(self)?;
            }
            Ok(state)
        })();
        transaction.finish(result)?;
        Ok(installed.expect("successful installation must retain the exact successor"))
    }
}
