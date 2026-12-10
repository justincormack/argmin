// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Durable, read-only preflight for one nominated Peering member. The result
//! cannot advance an epoch or install a slot. No transport or serving
//! admission is selected by this store-local check.

use super::*;
use crate::control_plane::PendingMetadataCommandRecovery;
use crate::control_plane::{PeeringAbandonmentDestination, PgMetadataProof};
use crate::node_runtime::pg_store::payload_staging::ContextualCommand;
use crate::node_runtime::server::PeeringAbandonmentReadAuthority;

struct SourceInspection {
    node: NodeId,
    report: PendingMetadataCommandRecovery,
    tip: PgMetadataProof,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}

impl PgStore {
    #[cfg(test)]
    pub(in crate::node_runtime) fn peering_reported_finalizer_bucket(
        topology: &PgTopology,
        pg: PgId,
        report: PendingMetadataCommandRecovery,
        bytes: &[u8],
    ) -> Result<crate::BucketName, StoreError> {
        let pending = report.pending();
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "derive ordered Peering bucket PG from reported finalizer",
        };
        let context =
            ContextualCommand::decode_command(bytes, pending.command_checksum(), topology)
                .map_err(|_| invalid())?;
        let id = context.id();
        if id.pg_id() != pg
            || id.cluster_epoch() != pending.cluster_epoch()
            || id.log_index().get() != pending.log_index()
            || !context.is_reported_upload_part_finalization()
        {
            return Err(invalid());
        }
        Ok(context
            .encode_command()
            .map_err(|_| invalid())?
            .scope_bucket()
            .clone())
    }

    pub(in crate::node_runtime) fn inspect_admitted_peering_abandonment_source(
        &self,
        authority: &PeeringAbandonmentReadAuthority<'_>,
    ) -> Result<(), CompleteSettledPrefixError> {
        authority.require_store(self)?;
        let request = authority.request();
        let topology = authority.topology();
        let source = ContextualCommand::decode_command(
            request.source.source,
            request.source.source_checksum,
            topology,
        )
        .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
            operation: "decode reported Peering abandonment source",
        })?;
        self.inspect_peering_abandonment_source(
            topology,
            &source,
            SourceInspection {
                node: request.source.route.node,
                report: authority.report(),
                tip: PgMetadataProof::from_carriers(
                    request.prefix.applied_log_index,
                    request.prefix.applied_log_hash,
                    request.prefix.state_digest,
                ),
                fence: authority.fence(),
                deadline: authority.deadline(),
            },
        )?;
        authority.require_store(self)?;
        Ok(())
    }

    #[allow(dead_code)] // The named Peering receiver is not yet wired.
    pub(in crate::node_runtime::pg_store) fn inspect_nominated_peering_abandonment_source(
        &self,
        destination: &PeeringAbandonmentDestination<'_>,
        node: NodeId,
        topology: &PgTopology,
        source: &ContextualCommand,
        deadline: Instant,
    ) -> Result<(), CompleteSettledPrefixError> {
        let pg = PgId::new(self.pg_id);
        let (report, tip, destination_epoch, valid_until_ms) = destination
            .require_source_member(node, pg, crate::clock::current_time_millis())
            .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
                operation: "inspect nominated Peering abandonment member",
            })?;
        let portable = valid_until_ms
            .saturating_sub(crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS);
        self.inspect_peering_abandonment_source(
            topology,
            source,
            SourceInspection {
                node,
                report,
                tip,
                deadline,
                fence: AdmittedRouteEffectFence::bind_portable(
                    destination_epoch,
                    valid_until_ms,
                    portable,
                ),
            },
        )
    }

    fn inspect_peering_abandonment_source(
        &self,
        topology: &PgTopology,
        source: &ContextualCommand,
        inspection: SourceInspection,
    ) -> Result<(), CompleteSettledPrefixError> {
        let mut work = PrefixValidationWork::new(inspection.deadline, inspection.fence);
        work.check()?;
        let snapshot = self.command_build_snapshot()?;
        self.validate_peering_abandonment_source_in_transaction(
            topology,
            source,
            &inspection,
            &mut work,
        )?;
        snapshot.finish()?;
        work.check()?;
        Ok(())
    }

    // Keep all checks available to the owner of the eventual write transaction;
    // an earlier successful read must never authorize an epoch reset.
    fn validate_peering_abandonment_source_in_transaction(
        &self,
        topology: &PgTopology,
        source: &ContextualCommand,
        inspection: &SourceInspection,
        work: &mut PrefixValidationWork,
    ) -> Result<MetadataCommandReplicaState, CompleteSettledPrefixError> {
        let SourceInspection {
            node, report, tip, ..
        } = *inspection;
        let pg = PgId::new(self.pg_id);
        work.check()?;
        let id = source.id();
        let pending = report.pending();
        let node_id = node.as_u32();
        let conflict = || StoreError::MetadataCommandLogConflict {
            node_id,
            pg_id: self.pg_id,
            cluster_epoch: pending.cluster_epoch(),
            log_index: pending.log_index(),
        };
        if self.conn.is_autocommit()
            || id.pg_id() != pg
            || id.cluster_epoch() != pending.cluster_epoch()
            || id.log_index().get() != pending.log_index()
            || !topology.contains_pg(pg)
            || !source.is_reported_upload_part_finalization()
        {
            return Err(conflict().into());
        }
        let source = source.encode_command().map_err(|_| conflict())?;
        if source.topology() != topology
            || source.checksum_crc64() != pending.command_checksum()
            || source.command_sha256() != pending.command_sha256()
        {
            return Err(conflict().into());
        }
        work.row(source.bytes().len())?;
        let state = self.metadata_command_replica_state()?;
        if state.cluster_epoch != id.cluster_epoch()
            || PgMetadataProof::from_carriers(
                state.applied_log_index,
                state.applied_log_hash,
                state.state_digest,
            ) != tip
        {
            return Err(conflict().into());
        }
        self.validate_complete_prefix_storage(node_id, topology, &state, Some(work))?;
        self.require_exact_peering_tombstone_at_tip(node_id, &source, tip, work)?;

        work.check()?;
        if node != report.reporting_node_id() {
            self.require_empty_peering_replica_pending(work, conflict)?;
            return Ok(state);
        }
        let pending_len = self.query_row_cached_optional(
            "SELECT length(command_bytes) FROM metadata_command_pending_slot",
            [],
            "size nominated Peering abandonment slot",
            |row| row.get::<_, usize>(0),
        )?;
        work.row(pending_len.ok_or_else(conflict)?)?;
        let slot = self
            .pending_metadata_command_slot_with_validator(node_id, |bytes, checksum, position| {
                if position == id && checksum == source.checksum_crc64() && bytes == source.bytes()
                {
                    Ok(())
                } else {
                    Err(conflict())
                }
            })?
            .ok_or_else(conflict)?;
        if slot.publication_started || slot.scope_bucket.as_ref() != Some(source.scope_bucket()) {
            return Err(conflict().into());
        }
        source.require_retained_pending_indexes(self, node_id, topology)?;
        work.check()?;
        Ok(state)
    }

    fn require_exact_peering_tombstone_at_tip(
        &self,
        node_id: u32,
        source: &payload_staging::EncodedContextualCommand<'_>,
        tip: PgMetadataProof,
        work: &mut PrefixValidationWork,
    ) -> Result<(), StoreError> {
        let id = source.id();
        let identity = TerminalCommandIdentity::complete(source);
        let conflict = || identity.conflict(node_id, self.pg_id);
        if id.log_index().get() != tip.applied_log_index() || tip.applied_log_hash().value() == 0 {
            return Err(conflict());
        }
        // The exact tip hash has just been verified against the retained
        // prefix/checkpoint. Compare its terminal row/receipt directly instead
        // of running the general historical inspector's second suffix walk.
        if let Some((len, pre, post)) = self.query_row_cached_optional(
            "SELECT length(command_bytes), pre_state_digest, post_state_digest FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
            params![id.cluster_epoch().get() as i64, self.pg_id, id.log_index().get() as i64],
            "inspect nominated Peering abandonment tombstone state",
            |row| Ok((row.get::<_, usize>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<i64>>(2)?)),
        )? {
            work.entry(len)?;
            // Abandonment does not mutate materialized state. A checkpoint
            // at this exact tip can hide damage to these retained fields
            // from suffix validation; neither is bound by the log hash.
            let settled = Some(tip.state_digest().value() as i64);
            if pre != settled || post != settled {
                return Err(conflict());
            }
        }
        let Some((true, previous, hash)) =
            self.exact_terminal_metadata_command(node_id, &identity)?
        else {
            return Err(conflict());
        };
        // If a checkpoint is exactly at the tip, suffix validation need not
        // read its log row. Still authenticate that row's predecessor link.
        if hash != tip.applied_log_hash().value()
            || metadata_command_log_hash(
                id.cluster_epoch(),
                id.pg_id(),
                id.log_index(),
                previous,
                identity.record(true).0,
            )
            .value()
                != hash
        {
            return Err(conflict());
        }
        work.check()
    }

    fn require_empty_peering_replica_pending(
        &self,
        work: &PrefixValidationWork,
        conflict: impl Fn() -> StoreError,
    ) -> Result<(), StoreError> {
        for table in [
            "metadata_command_pending_slot",
            "metadata_command_pending_route_dependencies",
            "metadata_command_pending_staging_protection",
            "metadata_command_pending_placed_reference_pages",
            "metadata_command_pending_reclaim_reference_pages",
        ] {
            work.check()?;
            if self
                .query_row_cached_optional(
                    &format!("SELECT 1 FROM {table} LIMIT 1"),
                    [],
                    "check nominated Peering abandonment replica sidecars",
                    |_| Ok(()),
                )?
                .is_some()
            {
                return Err(conflict());
            }
        }
        work.check()
    }
}

#[cfg(test)]
#[path = "complete_peering_abandonment_primary_installation.rs"]
mod primary_installation;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use primary_installation::PeeringFinalizerReleasePermit;
#[cfg(test)]
pub(in crate::node_runtime) use primary_installation::{
    PeeringReplicaDelivery, PeeringReplicaRemoteAttempt, PeeringRestartResumeError,
};

#[path = "complete_peering_abandonment_replica_application.rs"]
mod replica_application;
#[cfg(test)]
pub(in crate::node_runtime::pg_store) use replica_application::{
    PeeringReplicaInput as PeeringReplicaFixtureInputs, PeeringReplicaRestartProgress,
};
