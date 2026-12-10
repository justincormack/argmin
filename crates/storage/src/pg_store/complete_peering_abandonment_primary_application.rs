// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Same-section primary apply. The exact installed marker and every replica
//! confirmation must still agree. This does not release resources or clear
//! the pending slot.

use super::*;
use crate::BucketSnapshotLoadError;

const OPERATION: &str = "apply Peering abandonment primary successor";

#[path = "complete_peering_abandonment_primary_terminal.rs"]
mod terminal;
pub(in crate::node_runtime::pg_store) use terminal::PeeringFinalizerReleasePermit;

pub(in crate::node_runtime) struct AppliedPeeringPrimary<'a, 'section, 'route> {
    installed: &'a InstalledPeeringPrimary<'section, 'route>,
    state: MetadataCommandReplicaState,
}

impl AppliedPeeringPrimary<'_, '_, '_> {
    pub(in crate::node_runtime) fn state(&self) -> MetadataCommandReplicaState {
        self.state
    }
}

fn mismatch() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: OPERATION,
    }
}

impl<'section, 'route> PublishedPeeringPrimary<'_, 'section, 'route> {
    fn require_replica_convergence(&self) -> Result<MetadataCommandReplicaState, StoreError> {
        let installed = self.installed;
        let (_, report, _, _, _) = installed.inputs();
        if installed.signed_cohort().is_none() {
            return Err(mismatch());
        }
        let cohort = installed.require_replica_cohort()?;
        let progress = installed.replica_progress.borrow();
        let mut expected = None;
        for peer in cohort
            .iter()
            .filter(|peer| **peer != report.reporting_node_id())
        {
            let Some(RemoteProgress::Applied(state)) = progress.get(peer).copied() else {
                return Err(StoreError::MetadataCommandContention {
                    context: "Peering abandonment replica cohort not confirmed",
                });
            };
            if expected.is_some_and(|previous| state != previous) {
                return Err(mismatch());
            }
            expected = Some(state);
        }
        expected.ok_or_else(mismatch)
    }

    /// Reconstruct terminal custody from an already-applied primary and its
    /// exact cohort. Unlike primary apply, this cannot repair a behind PG.
    /// The terminal operations revalidate the full local provenance before effects.
    pub(in super::super) fn inspect_applied_restart(
        &self,
    ) -> Result<AppliedPeeringPrimary<'_, 'section, 'route>, StoreError> {
        let installed = self.installed;
        let PrimaryWork::Restarted(section) = installed.authority else {
            return Err(mismatch());
        };
        section.require_terminal()?;
        let agreed = self.require_replica_convergence()?;
        if agreed != installed.successor.state
            || agreed != installed.pg.metadata_command_replica_state()?
        {
            return Err(mismatch());
        }
        Ok(AppliedPeeringPrimary {
            installed,
            state: agreed,
        })
    }

    pub(in crate::node_runtime) fn test_apply_primary(
        &self,
        mut hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<AppliedPeeringPrimary<'_, 'section, 'route>, StoreError> {
        let agreed = self.require_replica_convergence()?;
        let installed = self.installed;
        let pg = installed.pg;
        let authority = installed.authority;
        let (topology, report, tip, deadline, fence) = installed.inputs();
        let node = report.reporting_node_id().as_u32();
        let old = report.pending();
        let expected = installed.successor.identity;
        let mut work = PrefixValidationWork::new(deadline, fence);
        pg.require_usable_connection()?;
        authority.require_effect(pg)?;
        if !pg.conn.is_autocommit() {
            return Err(mismatch());
        }
        work.row(installed.successor.bytes.len())?;
        let successor = ContextualCommand::decode_command(
            &installed.successor.bytes,
            expected.command_checksum(),
            topology,
        )
        .map_err(|_| mismatch())?;
        successor
            .require_peering_restart_source(old)
            .map_err(with_context_error)?;
        let encoded = successor.encode_command().map_err(|_| mismatch())?;
        let id = encoded.id();
        if encoded.bytes() != installed.successor.bytes
            || encoded.command_sha256() != expected.command_sha256()
            || encoded.checksum_crc64() != expected.command_checksum()
            || id.cluster_epoch() != installed.successor.state.cluster_epoch
            || id.pg_id().get() != pg.pg_id()
            || id.log_index().get() != 1
        {
            return Err(mismatch());
        }
        let source = successor
            .peering_replica_source(old)
            .map_err(with_context_error)?;
        let source = source.encode_command().map_err(|_| mismatch())?;
        let identity = TerminalCommandIdentity::complete(&encoded);
        let conflict = || identity.conflict(node, pg.pg_id());
        let application = encoded.application(topology).map_err(validation_error)?;
        let transaction = MetadataTransaction::begin(pg, "begin Peering primary application")?;
        let result = (|| {
            work.check()?;
            authority.require_effect(pg)?;
            let state = pg.metadata_command_replica_state()?;
            pg.charge_peering_restart_terminal_evidence(old.cluster_epoch(), &mut work)?;
            if state.applied_log_index != 0 {
                pg.charge_peering_restart_terminal_evidence(id.cluster_epoch(), &mut work)?;
            }
            pg.validate_complete_prefix_storage(node, topology, &state, Some(&mut work))?;
            pg.require_exact_peering_tombstone_at_tip(node, &source, tip, &mut work)?;
            if !installed.require_exact_primary_marker(&encoded, node)? {
                return Err(conflict());
            }
            encoded.require_retained_pending_indexes_with_work(pg, node, topology, Some(&work))?;
            if state == agreed {
                let Some((false, 0, applied_hash)) =
                    pg.exact_terminal_metadata_command(node, &identity)?
                else {
                    return Err(conflict());
                };
                let link = pg.query_row_cached_optional(
                    "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
                     WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1",
                    params![id.cluster_epoch().get() as i64, pg.pg_id()],
                    "inspect Peering primary bridge digests",
                    |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
                )?;
                if applied_hash != agreed.applied_log_hash.value()
                    || link
                        != Some((
                            Some(tip.state_digest().value() as i64),
                            Some(agreed.state_digest.value() as i64),
                        ))
                {
                    return Err(conflict());
                }
                successor
                    .require_peering_restart_custody(pg, node, true, &work)
                    .map_err(with_context_error)?;
                work.check()?;
                authority.require_effect(pg)?;
                return Ok(None);
            }
            if state != installed.successor.state
                || state.applied_log_index != 0
                || state.applied_log_hash != MetadataCommandLogHash::genesis()
                || state.state_digest != tip.state_digest()
            {
                return Err(conflict());
            }

            successor
                .require_peering_restart_custody(pg, node, false, &work)
                .map_err(with_context_error)?;
            hook("before-apply")?;
            pg.require_unpinned_peering_retirement_history()?;
            work.check()?;
            authority.require_effect(pg)?;
            application
                .apply_peering_abandonment_in_open_transaction(pg, node, &work)
                .map_err(validation_error)?;
            work.check()?;
            let record = pg.record_metadata_command_identity_applied_inner(node, &identity)?;
            if record.state != agreed {
                return Err(conflict());
            }
            hook("before-commit")?;
            work.check()?;
            authority.require_effect(pg)?;
            Ok(Some(record.digest_revision))
        })();
        let applied = match result {
            Ok(applied) => {
                transaction.commit("commit Peering primary application")?;
                applied
            }
            Err(error) => return Err(with_rollback_error(error, transaction.rollback())),
        };
        if let Some(revision) = applied {
            pg.mark_metadata_state_digest_clean_at_revision(revision);
            hook("after-commit")?;
        }
        Ok(AppliedPeeringPrimary {
            installed,
            state: agreed,
        })
    }
}
