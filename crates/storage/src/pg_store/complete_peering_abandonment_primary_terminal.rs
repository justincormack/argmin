// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Test-gated terminal handoff. The signed primary section stays held, but
//! no SQLite transaction spans the remote retained-proof release.

use super::*;
use crate::control_plane::PgMetadataProof;
use crate::storage_rpc::{
    complete_peering_finalizer_retirement, encode_metadata_command_state_response,
    StorageRpcMetadataCommandStateResponse,
};

const OPERATION: &str = "finish Peering abandonment primary successor";

pub(in crate::node_runtime::pg_store) struct PeeringFinalizerReleasePermit<'a> {
    applied: &'a AppliedPeeringPrimary<'a, 'a, 'a>,
}

impl PeeringFinalizerReleasePermit<'_> {
    pub(in crate::node_runtime::pg_store) fn matches_installation(
        &self,
        expected: &PeeringPrimaryWriteAuthority<'_>,
    ) -> bool {
        matches!(self.applied.installed.authority, PrimaryWork::Installed(authority) if std::ptr::eq(authority, expected))
    }

    pub(in crate::node_runtime::pg_store) fn matches_restart(
        &self,
        expected: &PeeringSuccessorSection<'_>,
    ) -> bool {
        matches!(self.applied.installed.authority, PrimaryWork::Restarted(authority) if std::ptr::eq(authority, expected))
    }

    pub(in crate::node_runtime::pg_store) fn dispatch(
        &self,
        client: Option<&UnixStorageNodeClient>,
        release: &crate::node_runtime::pg_store::PeeringFinalizerRelease<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        match self.applied.installed.authority {
            PrimaryWork::Installed(authority) => {
                authority.release_historical_finalizer(client, release)
            }
            PrimaryWork::Restarted(section) => {
                section.release_historical_finalizer(client, release)
            }
        }
    }

    pub(in crate::node_runtime::pg_store) fn require_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> Result<(), StoreError> {
        let installed = self.applied.installed;
        let expected = installed.successor.identity;
        if id.cluster_epoch() != expected.cluster_epoch()
            || id.pg_id().get() != installed.pg.pg_id()
            || id.log_index().get() != expected.log_index()
            || sha256 != expected.command_sha256()
        {
            return Err(mismatch());
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_live(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        self.applied.require_terminal_effect()
    }

    pub(in crate::node_runtime::pg_store) fn begin_release(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        let bounds = self.require_live()?;
        self.applied
            .installed
            .finalizer_release
            .set(TerminalReservationObservation::Unconfirmed);
        Ok(bounds)
    }
}

fn mismatch() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: OPERATION,
    }
}

impl AppliedPeeringPrimary<'_, '_, '_> {
    pub(in crate::node_runtime) fn finalizer_release(&self) -> TerminalReservationObservation {
        self.installed.finalizer_release.get()
    }

    pub(in crate::node_runtime) fn slot_retirement(&self) -> TerminalSlotRetirementObservation {
        self.installed.slot_retirement.get()
    }

    fn require_terminal_effect(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        let installed = self.installed;
        installed.authority.require_effect(installed.pg)?;
        let (_, _, _, deadline, _) = installed.inputs();
        let cutoff = installed.delivery_cutoff;
        if crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok((deadline, cutoff))
    }

    fn decode_successor(&self) -> Result<ContextualCommand, StoreError> {
        let installed = self.installed;
        let (topology, report, _, _, _) = installed.inputs();
        let successor = ContextualCommand::decode_command(
            &installed.successor.bytes,
            installed.successor.identity.command_checksum(),
            topology,
        )
        .map_err(|_| mismatch())?;
        successor
            .require_peering_restart_source(report.pending())
            .map_err(with_context_error)?;
        Ok(successor)
    }

    /// The caller holds one exact SQLite snapshot while checking the bridge.
    /// A displaced/corrupt slot is never interpreted as absence.
    fn verify_applied_terminal(
        &self,
        successor: &ContextualCommand,
        allow_absent: bool,
    ) -> Result<bool, StoreError> {
        let installed = self.installed;
        let pg = installed.pg;
        let (topology, report, tip, deadline, fence) = installed.inputs();
        let mut work = PrefixValidationWork::new(deadline, fence);
        work.row(installed.successor.bytes.len())?;
        let source = successor
            .peering_replica_source(report.pending())
            .map_err(with_context_error)?;
        let source = source.encode_command().map_err(|_| mismatch())?;
        let encoded = successor.encode_command().map_err(|_| mismatch())?;
        let id = encoded.id();
        let node = report.reporting_node_id().as_u32();
        let identity = TerminalCommandIdentity::complete(&encoded);
        let conflict = || identity.conflict(node, pg.pg_id());
        if encoded.bytes() != installed.successor.bytes
            || encoded.command_sha256() != installed.successor.identity.command_sha256()
            || encoded.checksum_crc64() != installed.successor.identity.command_checksum()
            || self.state != pg.metadata_command_replica_state()?
        {
            return Err(conflict());
        }
        pg.charge_peering_restart_terminal_evidence(report.pending().cluster_epoch(), &mut work)?;
        pg.charge_peering_restart_terminal_evidence(id.cluster_epoch(), &mut work)?;
        pg.validate_complete_prefix_storage(node, topology, &self.state, Some(&mut work))?;
        pg.require_exact_peering_tombstone_at_tip(node, &source, tip, &mut work)?;
        let Some((false, 0, hash)) = pg.exact_terminal_metadata_command(node, &identity)? else {
            return Err(conflict());
        };
        let link = pg.query_row_cached_optional(
            "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
             WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1",
            params![id.cluster_epoch().get() as i64, pg.pg_id()],
            OPERATION,
            |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
        )?;
        if hash != self.state.applied_log_hash.value()
            || link
                != Some((
                    Some(tip.state_digest().value() as i64),
                    Some(self.state.state_digest.value() as i64),
                ))
        {
            return Err(conflict());
        }
        let present = match installed.exact_primary_marker(&encoded)? {
            Some(1) => {
                encoded.require_retained_pending_indexes_with_work(
                    pg,
                    node,
                    topology,
                    Some(&work),
                )?;
                true
            }
            None if allow_absent => {
                pg.require_empty_peering_replica_pending(&work, conflict)?;
                false
            }
            _ => return Err(conflict()),
        };
        successor
            .require_peering_restart_custody(pg, node, true, &work)
            .map_err(with_context_error)?;
        work.check()?;
        self.require_terminal_effect()?;
        Ok(present)
    }

    /// The exact local terminal proof is not a canonical PG state mutation.
    /// It is written in the same SQLite transaction as the slot deletion.
    fn retirement_receipt(
        &self,
        install: bool,
        request_sha256: Option<[u8; 32]>,
    ) -> Result<(), StoreError> {
        let installed = self.installed;
        let pg = installed.pg;
        let (_, report, _, _, _) = installed.inputs();
        let source = report.pending();
        let successor = installed.successor.identity;
        let source_sha256 = source.command_sha256();
        let successor_sha256 = successor.command_sha256();
        let proof =
            encode_metadata_command_state_response(&StorageRpcMetadataCommandStateResponse {
                state: self.state,
            });
        let values = params![
            pg.pg_id(),
            report.reporting_node_id().as_u32(),
            source.cluster_epoch().get() as i64,
            source.log_index() as i64,
            source.command_checksum() as i64,
            source_sha256.as_slice(),
            successor.cluster_epoch().get() as i64,
            successor.command_checksum() as i64,
            successor_sha256.as_slice(),
            proof,
            request_sha256.as_ref().map(<[u8; 32]>::as_slice),
        ];
        if install {
            if pg.query_row_cached(
                "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirement_removals)",
                [],
                OPERATION,
                |row| row.get::<_, bool>(0),
            )? {
                return Err(mismatch());
            }
            pg.execute_cached(
                "INSERT INTO metadata_command_peering_retirements
                 (singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                  source_sha256, destination_epoch, successor_checksum, successor_sha256,
                  applied_proof, retirement_request_sha256)
                 VALUES (0, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                values,
                OPERATION,
            )?;
        } else if !pg.query_row_cached(
            "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirements
             WHERE singleton = 0 AND pg_id = ?1 AND source_node = ?2 AND source_epoch = ?3 AND
                   source_index = ?4 AND source_checksum = ?5 AND source_sha256 = ?6 AND
                   destination_epoch = ?7 AND successor_checksum = ?8 AND successor_sha256 = ?9 AND
                   applied_proof = ?10 AND retirement_request_sha256 IS ?11)",
            values,
            OPERATION,
            |row| row.get::<_, bool>(0),
        )? {
            return Err(mismatch());
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn test_release_finalizer(
        &self,
        client: Option<&UnixStorageNodeClient>,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.require_terminal_effect()?;
        if self.finalizer_release() == TerminalReservationObservation::Released {
            return Ok(());
        }
        let pg = self.installed.pg;
        let successor = self.decode_successor()?;
        let transaction =
            MetadataTransaction::begin_outer(pg, "inspect Peering finalizer release")?;
        let verified = self.verify_applied_terminal(&successor, false);
        match verified {
            Ok(_) => transaction.commit("finish Peering finalizer release inspection")?,
            Err(error) => return Err(with_rollback_error(error, transaction.rollback()).into()),
        }
        successor
            .release_peering_finalizer(PeeringFinalizerReleasePermit { applied: self }, client)?;
        self.installed
            .finalizer_release
            .set(TerminalReservationObservation::Released);
        Ok(())
    }

    pub(in crate::node_runtime) fn test_retire_primary(
        &self,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.retire_primary(None, hook)
    }

    /// Exercise request-bound receipts under the existing applied owner's
    /// confirmed-release gate. This is not a remote receiver admission path.
    pub(in crate::node_runtime::pg_store) fn test_retire_primary_for_remote_request(
        &self,
        request: complete_peering_finalizer_retirement::Request,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.retire_primary(Some(request), hook)
    }

    fn require_retirement_request(
        &self,
        request: complete_peering_finalizer_retirement::Request,
        successor: &ContextualCommand,
    ) -> Result<[u8; 32], StoreError> {
        let installed = self.installed;
        let (topology, source, _, _, _) = installed.inputs();
        let applied = request.preparation.applied;
        let route = applied.restart.route();
        if applied.restart.source() != source
            || route.pg.get() != installed.pg.pg_id()
            || applied.successor != installed.successor.identity
            || applied.prefix
                != PgMetadataProof::from_carriers(
                    self.state.applied_log_index,
                    self.state.applied_log_hash,
                    self.state.state_digest,
                )
        {
            return Err(mismatch());
        }
        request
            .require_release(successor.peering_finalizer_proof()?, topology)
            .map_err(|_| mismatch())?;
        let bytes = request.encode().map_err(|_| mismatch())?;
        Ok(checksum::sha256::digest(&bytes))
    }

    fn retire_primary(
        &self,
        request: Option<complete_peering_finalizer_retirement::Request>,
        mut hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.require_terminal_effect()?;
        if self.finalizer_release() != TerminalReservationObservation::Released {
            return Err(mismatch());
        }
        let pg = self.installed.pg;
        let successor = self.decode_successor()?;
        let previous = self.slot_retirement();
        let transaction = MetadataTransaction::begin_outer(pg, "begin Peering primary retirement")?;
        let database = |source: rusqlite::Error| StoreError::Db {
            context: OPERATION,
            source: source.into(),
        };
        let result = (|| {
            let present = self.verify_applied_terminal(
                &successor,
                previous != TerminalSlotRetirementObservation::NoAttemptObserved,
            )?;
            let request_sha256 = request
                .map(|request| self.require_retirement_request(request, &successor))
                .transpose()?;
            if !present {
                // Prior uncertainty alone cannot justify success. Only the
                // exact receipt written atomically with deletion can.
                self.retirement_receipt(false, request_sha256)?;
                return Ok(false);
            }
            if previous == TerminalSlotRetirementObservation::Retired {
                return Err(mismatch());
            }
            let encoded = successor.encode_command().map_err(|_| mismatch())?;
            let id = encoded.id();
            let mut remove = pg
                .conn
                .prepare_cached(
                    "DELETE FROM metadata_command_pending_slot
                 WHERE singleton = 0 AND cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
                   AND command_checksum = ?4 AND command_bytes = ?5 AND scope_bucket = ?6
                   AND publication_started = 1",
                )
                .map_err(database)?;
            hook("before-delete")?;
            self.require_terminal_effect()?;
            self.installed
                .slot_retirement
                .set(TerminalSlotRetirementObservation::Unconfirmed);
            if remove
                .execute(params![
                    id.cluster_epoch().get() as i64,
                    id.pg_id().get(),
                    id.log_index().get() as i64,
                    encoded.checksum_crc64() as i64,
                    encoded.bytes(),
                    encoded.scope_bucket(),
                ])
                .map_err(database)?
                != 1
            {
                return Err(mismatch());
            }
            drop(remove);
            self.retirement_receipt(true, request_sha256)?;
            hook("before-commit")?;
            self.require_terminal_effect()?;
            Ok(true)
        })();
        let fresh = match result {
            Ok(fresh) => {
                transaction.commit("commit Peering primary retirement")?;
                fresh
            }
            Err(error) => {
                let rollback = transaction.rollback();
                if rollback.is_ok() {
                    self.installed.slot_retirement.set(previous);
                }
                return Err(with_rollback_error(error, rollback));
            }
        };
        if fresh {
            hook("after-commit")?;
        }
        self.installed
            .slot_retirement
            .set(TerminalSlotRetirementObservation::Retired);
        Ok(())
    }
}
