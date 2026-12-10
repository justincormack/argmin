// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate primary-local restart discovery using the complete pending
//! carrier, not a new sidecar. No heartbeat/RPC integration or effect permit.

use super::*;
use crate::control_plane::{
    PeeringRetirementReceiptQuery, PendingMetadataCommandObservation,
    PendingMetadataCommandRecovery, PgMetadataProof,
};
use std::num::NonZeroU64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeeringSuccessorPhase {
    Installed,
    PublicationStarted,
    Applied,
}

/// Observation only: the historical source remains the recovery anchor.
/// The destination command and its validated local prefix are separate facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PeeringAbandonmentSuccessorReport {
    pg: PgId,
    source: PendingMetadataCommandRecovery,
    successor: PendingMetadataCommandObservation,
    prefix: PgMetadataProof,
    phase: PeeringSuccessorPhase,
}

impl PeeringAbandonmentSuccessorReport {
    pub(crate) fn pg(self) -> PgId {
        self.pg
    }

    pub(crate) fn source(self) -> PendingMetadataCommandRecovery {
        self.source
    }

    pub(crate) fn successor(self) -> PendingMetadataCommandObservation {
        self.successor
    }

    pub(crate) fn prefix(self) -> PgMetadataProof {
        self.prefix
    }

    pub(crate) fn phase(self) -> PeeringSuccessorPhase {
        self.phase
    }

    #[cfg(test)]
    pub(crate) fn installed_for_test(
        pg: PgId,
        source: PendingMetadataCommandRecovery,
        successor: PendingMetadataCommandObservation,
        prefix: PgMetadataProof,
    ) -> Self {
        Self::successor_for_test(
            pg,
            source,
            successor,
            prefix,
            PeeringSuccessorPhase::Installed,
        )
    }

    #[cfg(test)]
    pub(crate) fn successor_for_test(
        pg: PgId,
        source: PendingMetadataCommandRecovery,
        successor: PendingMetadataCommandObservation,
        prefix: PgMetadataProof,
        phase: PeeringSuccessorPhase,
    ) -> Self {
        Self {
            pg,
            source,
            successor,
            prefix,
            phase,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeeringAbandonmentRestart {
    // May mean not installed here, already retired, or lost custody. None
    // of these possibilities can authorize release or a new successor.
    NoPendingEvidence,
    OriginalSourcePending,
    Successor(PeeringAbandonmentSuccessorReport),
}

/// Positive evidence minted only by re-reading an exact durable retirement.
/// A decoded payload is not this store observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PeeringRetirementReport {
    pg: PgId,
    source: PendingMetadataCommandRecovery,
    successor: PendingMetadataCommandObservation,
    state: MetadataCommandReplicaState,
}

struct ValidatedRetirement {
    report: PeeringRetirementReport,
    #[cfg(test)]
    context: ContextualCommand,
    #[cfg(test)]
    request_sha256: Option<[u8; 32]>,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(in crate::node_runtime::pg_store) enum RetiredRemoteFinalizerSubject {
    LocalReceipt,
    ExactRequest,
    DifferentRequest,
}

pub(crate) struct PeeringReceiptRemovalProof(PeeringRetirementReceiptQuery, Option<[u8; 32]>);

struct RemovalMarker {
    matches_receipt: bool,
    prune_command_sha256: Option<Vec<u8>>,
}

impl PeeringReceiptRemovalProof {
    pub(crate) fn subject(self) -> (PeeringRetirementReceiptQuery, Option<[u8; 32]>) {
        (self.0, self.1)
    }
}

#[cfg(test)]
impl PeeringRetirementReport {
    pub(crate) fn parts(
        self,
    ) -> (
        PgId,
        PendingMetadataCommandRecovery,
        PendingMetadataCommandObservation,
        MetadataCommandReplicaState,
    ) {
        (self.pg, self.source, self.successor, self.state)
    }
}

struct Inspection<'a> {
    node: NodeId,
    topology: &'a PgTopology,
    source: PendingMetadataCommandRecovery,
    destination: ClusterEpoch,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

#[cfg(test)]
pub(in crate::node_runtime) struct PeeringSuccessorProbeMaterial {
    pub(in crate::node_runtime) report: PeeringAbandonmentSuccessorReport,
    pub(in crate::node_runtime) old_prefix: MetadataCommandReplicaState,
    pub(in crate::node_runtime) successor: Vec<u8>,
    pub(in crate::node_runtime) bucket: crate::BucketName,
}

impl PgStore {
    #[cfg(test)]
    pub(in crate::node_runtime) fn apply_admitted_remote_finalizer_retirement(
        &self,
        authority: &crate::node_runtime::server::AdmittedRemoteFinalizerRetirement<'_>,
    ) -> Result<(), CompletePendingInspectionError> {
        use super::super::metadata_transaction::MetadataTransaction;
        use crate::storage_rpc::{
            encode_metadata_command_state_response, StorageRpcMetadataCommandStateResponse,
        };
        const OPERATION: &str = "retire admitted remote Peering finalizer";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        let (request, topology, deadline, fence) = authority.sql_subject(self)?;
        let applied = request.preparation.applied;
        let route = applied.restart.route();
        let source = applied.restart.source();
        let binding = checksum::sha256::digest(&request.encode()?);
        let transaction = MetadataTransaction::begin_outer(self, OPERATION)?;
        let result = (|| -> Result<(), CompletePendingInspectionError> {
            if self.query_row_cached(
                "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirement_removals)",
                [],
                OPERATION,
                |row| row.get::<_, bool>(0),
            )? {
                return Err(mismatch().into());
            }
            let (observed, captured) = self.inspect_peering_restart_in_transaction(
                Inspection {
                    node: route.node,
                    topology,
                    source,
                    destination: route.epoch,
                    deadline,
                    fence,
                },
                |report, context, encoded, work| {
                    applied.require_report(report).map_err(|_| mismatch())?;
                    authority.require_release_subject(context.peering_finalizer_proof()?)?;
                    work.check()?;
                    Ok((encoded.bytes().to_vec(), encoded.scope_bucket().clone()))
                },
            )?;
            let verify_retirement = || -> Result<(), CompletePendingInspectionError> {
                let retired = self.validate_peering_retirement(
                    route.node,
                    topology,
                    source,
                    route.epoch,
                    deadline,
                    fence,
                )?;
                let prefix = PgMetadataProof::from_carriers(
                    retired.report.state.applied_log_index,
                    retired.report.state.applied_log_hash,
                    retired.report.state.state_digest,
                );
                if retired.report.successor != applied.successor
                    || prefix != applied.prefix
                    || retired.request_sha256 != Some(binding)
                {
                    return Err(mismatch().into());
                }
                authority.require_release_subject(retired.context.peering_finalizer_proof()?)?;
                authority.sql_subject(self)?;
                Ok(())
            };
            if observed == PeeringAbandonmentRestart::NoPendingEvidence {
                return verify_retirement();
            }
            let (bytes, bucket) = captured.ok_or_else(mismatch)?;
            let identity = applied.successor;
            authority.sql_subject(self)?;
            if self.execute_cached(
                "DELETE FROM metadata_command_pending_slot
                 WHERE singleton = 0 AND cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
                   AND command_checksum = ?4 AND command_bytes = ?5 AND scope_bucket = ?6
                   AND publication_started = 1",
                params![
                    route.epoch.get() as i64,
                    route.pg.get(),
                    identity.log_index() as i64,
                    identity.command_checksum() as i64,
                    bytes,
                    bucket
                ],
                OPERATION,
            )? != 1
            {
                return Err(mismatch().into());
            }
            let old = source.pending();
            self.execute_cached(
                "INSERT INTO metadata_command_peering_retirements
                 (singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                  source_sha256, destination_epoch, successor_checksum, successor_sha256,
                  applied_proof, retirement_request_sha256)
                 VALUES (0, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    route.pg.get(),
                    route.node.as_u32(),
                    old.cluster_epoch().get() as i64,
                    old.log_index() as i64,
                    old.command_checksum() as i64,
                    old.command_sha256().as_slice(),
                    route.epoch.get() as i64,
                    identity.command_checksum() as i64,
                    identity.command_sha256().as_slice(),
                    encode_metadata_command_state_response(
                        &StorageRpcMetadataCommandStateResponse {
                            state: MetadataCommandReplicaState {
                                cluster_epoch: route.epoch,
                                applied_log_index: applied.prefix.applied_log_index(),
                                applied_log_hash: applied.prefix.applied_log_hash(),
                                state_digest: applied.prefix.state_digest(),
                            }
                        }
                    ),
                    binding.as_slice()
                ],
                OPERATION,
            )?;
            // Require the same durable evidence before the first reply that
            // a restart would need to reproduce that reply.
            verify_retirement()
        })();
        match result {
            Ok(()) => transaction.commit(OPERATION).map_err(Into::into),
            Err(error) => {
                transaction.rollback()?;
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn inspect_peering_retirement(
        &self,
        node: NodeId,
        topology: &PgTopology,
        source: PendingMetadataCommandRecovery,
        destination: ClusterEpoch,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<PeeringRetirementReport, CompletePendingInspectionError> {
        self.inspect_peering_retirement_with(
            Inspection {
                node,
                topology,
                source,
                destination,
                deadline,
                fence,
            },
            |retirement| Ok(retirement.report),
        )
    }

    /// Checks the durable subject and reports whether the receipt binds this
    /// exact request. This local observation alone is not remote admission.
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn inspect_retired_remote_finalizer_subject(
        &self,
        topology: &PgTopology,
        request: crate::storage_rpc::complete_peering_finalizer_retirement::Request,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<RetiredRemoteFinalizerSubject, CompletePendingInspectionError> {
        let applied = request.preparation.applied;
        let route = applied.restart.route();
        let source = applied.restart.source();
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "inspect retired remote Peering finalizer subject",
        };
        self.inspect_peering_retirement_with(
            Inspection {
                node: route.node,
                topology,
                source,
                destination: applied.successor.cluster_epoch(),
                deadline,
                fence,
            },
            |retirement| {
                let report = retirement.report;
                if report.pg != route.pg
                    || report.successor != applied.successor
                    || PgMetadataProof::from_carriers(
                        report.state.applied_log_index,
                        report.state.applied_log_hash,
                        report.state.state_digest,
                    ) != applied.prefix
                {
                    return Err(mismatch().into());
                }
                request
                    .require_release(retirement.context.peering_finalizer_proof()?, topology)
                    .map_err(|_| mismatch())?;
                let bytes = request.encode().map_err(|_| mismatch())?;
                Ok(match retirement.request_sha256 {
                    None => RetiredRemoteFinalizerSubject::LocalReceipt,
                    Some(digest) if digest == checksum::sha256::digest(&bytes) => {
                        RetiredRemoteFinalizerSubject::ExactRequest
                    }
                    Some(_) => RetiredRemoteFinalizerSubject::DifferentRequest,
                })
            },
        )
    }

    #[cfg(test)]
    fn inspect_peering_retirement_with<T>(
        &self,
        inspection: Inspection<'_>,
        observe: impl FnOnce(ValidatedRetirement) -> Result<T, CompletePendingInspectionError>,
    ) -> Result<T, CompletePendingInspectionError> {
        let Inspection {
            node,
            topology,
            source,
            destination,
            deadline,
            fence,
        } = inspection;
        PrefixValidationWork::new(deadline, fence).check()?;
        fence.require_valid_for(destination)?;
        let snapshot = self.command_build_snapshot()?;
        let observation = self
            .validate_peering_retirement(node, topology, source, destination, deadline, fence)
            .and_then(observe);
        snapshot.finish()?;
        let observation = observation?;
        if Instant::now() >= deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "finish Peering retirement inspection",
            }
            .into());
        }
        fence.require_valid_for(destination)?;
        Ok(observation)
    }

    fn validate_peering_retirement(
        &self,
        node: NodeId,
        topology: &PgTopology,
        source: PendingMetadataCommandRecovery,
        destination: ClusterEpoch,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<ValidatedRetirement, CompletePendingInspectionError> {
        use crate::storage_rpc::decode_metadata_command_state_response;
        const OPERATION: &str = "inspect exact Peering terminal retirement receipt";
        let pg = PgId::new(self.pg_id);
        let pending = source.pending();
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        if node != source.reporting_node_id()
            || destination <= pending.cluster_epoch()
            || destination > fence.cluster_epoch()
            || !topology.contains_pg(pg)
        {
            return Err(mismatch().into());
        }
        // Original Peering inspection still requires an exact destination
        // fence. Acknowledged local removal may instead use a later access
        // epoch; the receipt's pin must still preserve this settled state.
        fence.require_valid_for(fence.cluster_epoch())?;
        let mut work = PrefixValidationWork::new(deadline, fence);
        work.check()?;
        let (successor_crc, sha, proof, request_sha256) = self
            .query_row_cached_optional(
                "SELECT successor_checksum,
                    CASE WHEN length(successor_sha256) = 32 THEN successor_sha256 END,
                    CASE WHEN length(applied_proof) = 34 THEN applied_proof END,
                    retirement_request_sha256
             FROM metadata_command_peering_retirements WHERE singleton = 0
               AND pg_id = ?1 AND source_node = ?2 AND source_epoch = ?3 AND source_index = ?4
               AND source_checksum = ?5 AND source_sha256 = ?6 AND destination_epoch = ?7",
                params![
                    self.pg_id,
                    node.as_u32(),
                    pending.cluster_epoch().get() as i64,
                    pending.log_index() as i64,
                    pending.command_checksum() as i64,
                    pending.command_sha256().as_slice(),
                    destination.get() as i64
                ],
                OPERATION,
                |row| {
                    Ok((
                        row.get::<_, i64>(0)? as u64,
                        row.get::<_, Option<Vec<u8>>>(1)?,
                        row.get::<_, Option<Vec<u8>>>(2)?,
                        row.get::<_, Option<[u8; 32]>>(3)?,
                    ))
                },
            )?
            .ok_or_else(mismatch)?;
        let sha: [u8; 32] = sha
            .ok_or_else(mismatch)?
            .try_into()
            .map_err(|_| mismatch())?;
        let settled = decode_metadata_command_state_response(&proof.ok_or_else(mismatch)?)?.state;
        if settled.cluster_epoch != destination
            || settled.applied_log_index != 1
            || self.metadata_command_replica_state()? != settled
        {
            return Err(mismatch().into());
        }
        self.require_no_peering_restart_pending(&work)?;
        self.charge_peering_restart_terminal_evidence(pending.cluster_epoch(), &mut work)?;
        self.charge_peering_restart_terminal_evidence(destination, &mut work)?;
        self.validate_complete_prefix_storage(node.as_u32(), topology, &settled, Some(&mut work))?;
        // A compacted successor receipt alone cannot recover its contextual
        // source, nor prove the bridge state links. Keep the exact row until
        // the authority durably acknowledges completion.
        let index = MetadataCommandLogIndex::new(1).expect("successor index");
        let entry = self
            .load_metadata_command_log_entry(OPERATION, destination, pg, index)?
            .ok_or_else(mismatch)?;
        let Some(pre) = entry.pre_state_digest else {
            return Err(mismatch().into());
        };
        if entry.abandoned
            || entry.previous_log_hash != Some(0)
            || entry.log_hash != Some(settled.applied_log_hash.value())
            || entry.post_state_digest != Some(settled.state_digest.value())
            || entry.command_checksum != successor_crc
            || checksum::sha256::digest(&entry.command_bytes) != sha
            || metadata_command_log_hash(destination, pg, index, 0, successor_crc)
                != settled.applied_log_hash
        {
            return Err(mismatch().into());
        }
        work.check()?;
        let context =
            ContextualCommand::decode_command(&entry.command_bytes, successor_crc, topology)
                .map_err(|_| mismatch())?;
        if context.id() != MetadataCommandId::new(destination, pg, index) {
            return Err(mismatch().into());
        }
        let original = context
            .peering_replica_source(pending)
            .map_err(|_| mismatch())?;
        let original = original.encode_command().map_err(|_| mismatch())?;
        let identity = TerminalCommandIdentity::complete(&original);
        let Some((true, _, old_hash)) = self.validated_historical_terminal_metadata_command(
            node.as_u32(),
            &identity,
            Some(&work),
        )?
        else {
            return Err(mismatch().into());
        };
        if old_hash == 0 {
            return Err(mismatch().into());
        }
        self.require_peering_old_state(original.id(), old_hash, pre, &work)?;
        work.check()?;
        #[cfg(not(test))]
        let _ = request_sha256;
        Ok(ValidatedRetirement {
            report: PeeringRetirementReport {
                pg,
                source,
                successor: PendingMetadataCommandObservation::new(
                    destination,
                    NonZeroU64::MIN,
                    successor_crc,
                    sha,
                ),
                state: settled,
            },
            #[cfg(test)]
            context,
            #[cfg(test)]
            request_sha256,
        })
    }

    pub(in crate::node_runtime) fn remove_confirmed_peering_retirement(
        &self,
        authority: &crate::node_runtime::server::PeeringReceiptRetirementAuthority<'_>,
    ) -> Result<crate::node_runtime::server::PeeringReceiptRemoval, CompletePendingInspectionError>
    {
        use super::super::metadata_transaction::MetadataTransaction;
        use crate::node_runtime::server::PeeringReceiptRemoval;
        const OPERATION: &str = "remove confirmed Peering retirement receipt";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        authority.require_effect(self)?;
        let (topology, query, deadline, fence) = authority.inputs();
        let transaction = MetadataTransaction::begin_outer(self, OPERATION)?;
        let result = (|| -> Result<PeeringReceiptRemoval, CompletePendingInspectionError> {
            if let Some(exact) = self.peering_receipt_removal_matches(query)? {
                // A receipt and its removal marker cannot coexist. In particular,
                // never interpret a receipt recreated after removal as success.
                if !exact
                    || self.query_row_cached(
                        "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirements)",
                        [],
                        OPERATION,
                        |row| row.get::<_, bool>(0),
                    )?
                {
                    return Err(mismatch().into());
                }
                // The pinned log may have been compacted since removal.
                // The marker, not absence or the live prefix, proves replay.
                authority.require_effect(self)?;
                return Ok(PeeringReceiptRemoval::ExactReplay);
            }
            let report = self
                .validate_peering_retirement(
                    query.source.reporting_node_id(),
                    topology,
                    query.source,
                    query.successor.cluster_epoch(),
                    deadline,
                    fence,
                )?
                .report;
            if report.pg != query.pg
                || report.source != query.source
                || report.successor != query.successor
                || PgMetadataProof::from_carriers(
                    report.state.applied_log_index,
                    report.state.applied_log_hash,
                    report.state.state_digest,
                ) != query.prefix
            {
                return Err(mismatch().into());
            }
            let mut delete = self
                .conn
                .prepare_cached(
                    "DELETE FROM metadata_command_peering_retirements WHERE singleton = 0",
                )
                .map_err(|error| StoreError::Db {
                    context: OPERATION,
                    source: error.into(),
                })?;
            authority.require_effect(self)?;
            if self.execute_cached(
                "INSERT INTO metadata_command_peering_retirement_removals
                 (singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                  source_sha256, destination_epoch, successor_checksum, successor_sha256, applied_proof)
                 SELECT singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                        source_sha256, destination_epoch, successor_checksum, successor_sha256, applied_proof
                 FROM metadata_command_peering_retirements WHERE singleton = 0",
                [], OPERATION,
            )? != 1 {
                return Err(mismatch().into());
            }
            authority.require_effect(self)?;
            if delete.execute([]).map_err(|error| StoreError::Db {
                context: OPERATION,
                source: error.into(),
            })? != 1
            {
                return Err(mismatch().into());
            }
            authority.require_effect(self)?;
            Ok(PeeringReceiptRemoval::Removed)
        })();
        match result {
            Ok(result) => {
                transaction.commit(OPERATION)?;
                authority.require_effect(self)?;
                Ok(result)
            }
            Err(error) => {
                transaction.rollback()?;
                Err(error)
            }
        }
    }

    /// Discover only node-local post-retirement work. No log history is
    /// consulted here: it may have compacted after the receipt was removed.
    pub(in crate::node_runtime) fn discover_peering_retirement_work(
        &self,
        reporter: NodeId,
        access_epoch: ClusterEpoch,
        deadline: Instant,
    ) -> Result<
        Option<crate::node_runtime::server::PeeringRetirementWork>,
        CompletePendingInspectionError,
    > {
        use crate::node_runtime::server::PeeringRetirementWork;
        use crate::storage_rpc::decode_metadata_command_state_response;
        const OP: &str = "discover local Peering retirement work";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch { operation: OP };
        let require_live = || {
            if Instant::now() < deadline {
                Ok(())
            } else {
                Err(StoreError::OperationDeadlineExceeded { context: OP })
            }
        };
        require_live()?;
        let snapshot = self.command_build_snapshot()?;
        let work = (|| -> Result<_, CompletePendingInspectionError> {
            let db = |source: rusqlite::Error| StoreError::Db {
                context: OP,
                source: source.into(),
            };
            let mut statement = self.conn.prepare_cached(
                "SELECT 0, singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                        source_sha256, destination_epoch, successor_checksum, successor_sha256,
                        applied_proof, NULL
                   FROM metadata_command_peering_retirements
                 UNION ALL
                 SELECT 1, singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                        source_sha256, destination_epoch, successor_checksum, successor_sha256,
                        applied_proof, prune_command_sha256
                   FROM metadata_command_peering_retirement_removals
                 LIMIT 2",
            ).map_err(db)?;
            let mut rows = statement.query([]).map_err(db)?;
            let Some(row) = rows.next().map_err(db)? else {
                return Ok(None);
            };
            let removal = row.get::<_, bool>(0).map_err(db)?;
            let singleton = row.get::<_, i64>(1).map_err(db)?;
            let pg = PgId::new(row.get(2).map_err(db)?);
            let node = NodeId::new(row.get(3).map_err(db)?);
            let source_epoch = ClusterEpoch::new(row.get(4).map_err(db)?).ok_or_else(mismatch)?;
            let source_index = NonZeroU64::new(row.get(5).map_err(db)?).ok_or_else(mismatch)?;
            let source_crc = row.get::<_, i64>(6).map_err(db)? as u64;
            let source_sha: [u8; 32] = row
                .get::<_, Vec<u8>>(7)
                .map_err(db)?
                .try_into()
                .map_err(|_| mismatch())?;
            let destination = ClusterEpoch::new(row.get(8).map_err(db)?).ok_or_else(mismatch)?;
            let successor_crc = row.get::<_, i64>(9).map_err(db)? as u64;
            let successor_sha: [u8; 32] = row
                .get::<_, Vec<u8>>(10)
                .map_err(db)?
                .try_into()
                .map_err(|_| mismatch())?;
            let proof =
                decode_metadata_command_state_response(&row.get::<_, Vec<u8>>(11).map_err(db)?)?
                    .state;
            let prune = row
                .get::<_, Option<Vec<u8>>>(12)
                .map_err(db)?
                .map(|bytes| bytes.try_into().map_err(|_| mismatch()))
                .transpose()?;
            if rows.next().map_err(db)?.is_some()
                || singleton != 0
                || pg.get() != self.pg_id()
                || node != reporter
                || source_epoch >= destination
                || destination > access_epoch
                || proof.cluster_epoch != destination
                || proof.applied_log_index != 1
                || proof.applied_log_hash
                    != metadata_command_log_hash(
                        destination,
                        pg,
                        MetadataCommandLogIndex::new(1).expect("successor index"),
                        0,
                        successor_crc,
                    )
            {
                return Err(mismatch().into());
            }
            let query = PeeringRetirementReceiptQuery {
                pg,
                source: PendingMetadataCommandRecovery::new(
                    node,
                    PendingMetadataCommandObservation::new(
                        source_epoch,
                        source_index,
                        source_crc,
                        source_sha,
                    ),
                ),
                successor: PendingMetadataCommandObservation::new(
                    destination,
                    NonZeroU64::MIN,
                    successor_crc,
                    successor_sha,
                ),
                prefix: PgMetadataProof::from_carriers(
                    proof.applied_log_index,
                    proof.applied_log_hash,
                    proof.state_digest,
                ),
            };
            let work = match (removal, prune) {
                (false, None) => PeeringRetirementWork::RetirementReceipt(query),
                (true, None) => PeeringRetirementWork::RemovalMarker(query),
                (true, Some(digest)) => PeeringRetirementWork::DeletionReceipt(query, digest),
                (false, Some(_)) => return Err(mismatch().into()),
            };
            Ok(Some(work))
        })();
        snapshot.finish()?;
        require_live()?;
        work
    }

    pub(in crate::node_runtime) fn inspect_peering_receipt_removal(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: Option<[u8; 32]>,
    ) -> Result<PeeringReceiptRemovalProof, CompletePendingInspectionError> {
        let snapshot = self.command_build_snapshot()?;
        if query.pg.get() != self.pg_id
            || !self
                .peering_receipt_removal_marker(query)?
                .is_some_and(|marker| {
                    marker.matches_receipt
                        && marker.prune_command_sha256.as_deref()
                            == prune_sha256.as_ref().map(<[u8; 32]>::as_slice)
                })
            || self.query_row_cached(
                "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirements)",
                [],
                "inspect removed Peering receipt for conflicting live evidence",
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "inspect exact durable Peering receipt removal",
            }
            .into());
        }
        snapshot.finish()?;
        Ok(PeeringReceiptRemovalProof(query, prune_sha256))
    }

    fn peering_receipt_removal_matches(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> Result<Option<bool>, StoreError> {
        Ok(self
            .peering_receipt_removal_marker(query)?
            .map(|marker| marker.matches_receipt && marker.prune_command_sha256.is_none()))
    }

    fn peering_receipt_removal_marker(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> Result<Option<RemovalMarker>, StoreError> {
        use crate::storage_rpc::{
            encode_metadata_command_state_response, StorageRpcMetadataCommandStateResponse,
        };
        let source = query.source.pending();
        let proof =
            encode_metadata_command_state_response(&StorageRpcMetadataCommandStateResponse {
                state: MetadataCommandReplicaState {
                    cluster_epoch: query.successor.cluster_epoch(),
                    applied_log_index: query.prefix.applied_log_index,
                    applied_log_hash: query.prefix.applied_log_hash,
                    state_digest: query.prefix.state_digest,
                },
            });
        self.query_row_cached_optional(
            "SELECT pg_id = ?1 AND source_node = ?2 AND source_epoch = ?3 AND source_index = ?4
             AND source_checksum = ?5 AND source_sha256 = ?6 AND destination_epoch = ?7
             AND successor_checksum = ?8 AND successor_sha256 = ?9 AND applied_proof = ?10,
             prune_command_sha256
             FROM metadata_command_peering_retirement_removals WHERE singleton = 0",
            params![
                query.pg.get(),
                query.source.reporting_node_id().as_u32(),
                source.cluster_epoch().get() as i64,
                source.log_index() as i64,
                source.command_checksum() as i64,
                source.command_sha256().as_slice(),
                query.successor.cluster_epoch().get() as i64,
                query.successor.command_checksum() as i64,
                query.successor.command_sha256().as_slice(),
                proof
            ],
            "match durable Peering receipt removal",
            |row| {
                Ok(RemovalMarker {
                    matches_receipt: row.get(0)?,
                    prune_command_sha256: row.get(1)?,
                })
            },
        )
    }

    pub(in crate::node_runtime) fn complete_peering_marker_deletion(
        &self,
        authority: &crate::node_runtime::server::PeeringMarkerDeletionAuthority<'_>,
    ) -> Result<crate::node_runtime::server::PeeringMarkerDeletion, CompletePendingInspectionError>
    {
        use super::super::metadata_transaction::MetadataTransaction;
        use crate::node_runtime::server::PeeringMarkerDeletion;
        const OPERATION: &str = "complete authorized Peering removal marker deletion";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        let (query, digest) = authority.require_effect(self)?;
        let transaction = MetadataTransaction::begin_outer(self, OPERATION)?;
        let result = (|| -> Result<PeeringMarkerDeletion, CompletePendingInspectionError> {
            let marker = self
                .peering_receipt_removal_marker(query)?
                .filter(|marker| marker.matches_receipt)
                .ok_or_else(mismatch)?;
            if self.query_row_cached(
                "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirements)",
                [],
                OPERATION,
                |row| row.get::<_, bool>(0),
            )? {
                return Err(mismatch().into());
            }
            if let Some(stored) = marker.prune_command_sha256 {
                if stored != digest {
                    return Err(mismatch().into());
                }
                authority.require_effect(self)?;
                return Ok(PeeringMarkerDeletion::ExactReplay);
            }
            let mut statement = self
                .conn
                .prepare_cached(
                    "UPDATE metadata_command_peering_retirement_removals
                 SET prune_command_sha256 = ?1
                 WHERE singleton = 0 AND prune_command_sha256 IS NULL",
                )
                .map_err(|source| StoreError::Db {
                    context: OPERATION,
                    source: source.into(),
                })?;
            authority.require_effect(self)?;
            if statement
                .execute([digest.as_slice()])
                .map_err(|source| StoreError::Db {
                    context: OPERATION,
                    source: source.into(),
                })?
                != 1
            {
                return Err(mismatch().into());
            }
            authority.require_effect(self)?;
            Ok(PeeringMarkerDeletion::Deleted)
        })();
        match result {
            Ok(PeeringMarkerDeletion::Deleted) => {
                transaction.commit(OPERATION)?;
            }
            _ => transaction.rollback()?,
        }
        if result.is_ok() {
            authority.require_effect(self)?;
        }
        result
    }

    pub(in crate::node_runtime) fn clear_peering_marker_completion(
        &self,
        authority: &crate::node_runtime::server::PeeringMarkerCompletionClearAuthority<'_>,
    ) -> Result<
        crate::node_runtime::server::PeeringMarkerCompletionClear,
        CompletePendingInspectionError,
    > {
        use super::super::metadata_transaction::MetadataTransaction;
        use crate::node_runtime::server::PeeringMarkerCompletionClear;
        const OPERATION: &str = "clear durable Peering marker completion receipt";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        let (query, digest) = authority.require_effect(self)?;
        let transaction = MetadataTransaction::begin_outer(self, OPERATION)?;
        let result =
            (|| -> Result<PeeringMarkerCompletionClear, CompletePendingInspectionError> {
                if self.query_row_cached(
                    "SELECT EXISTS(SELECT 1 FROM metadata_command_peering_retirements)",
                    [],
                    OPERATION,
                    |row| row.get::<_, bool>(0),
                )? {
                    return Err(mismatch().into());
                }
                let Some(marker) = self.peering_receipt_removal_marker(query)? else {
                    return Ok(PeeringMarkerCompletionClear::AlreadyAbsent);
                };
                if !marker.matches_receipt
                    || marker.prune_command_sha256.as_deref() != Some(digest.as_slice())
                {
                    return Err(mismatch().into());
                }
                let mut statement = self
                    .conn
                    .prepare_cached(
                        "DELETE FROM metadata_command_peering_retirement_removals
                 WHERE singleton = 0 AND prune_command_sha256 = ?1",
                    )
                    .map_err(|source| StoreError::Db {
                        context: OPERATION,
                        source: source.into(),
                    })?;
                authority.require_effect(self)?;
                if statement
                    .execute([digest.as_slice()])
                    .map_err(|source| StoreError::Db {
                        context: OPERATION,
                        source: source.into(),
                    })?
                    != 1
                    || self.peering_receipt_removal_marker(query)?.is_some()
                {
                    return Err(mismatch().into());
                }
                authority.require_effect(self)?;
                Ok(PeeringMarkerCompletionClear::Cleared)
            })();
        match result {
            Ok(PeeringMarkerCompletionClear::Cleared) => transaction.commit(OPERATION)?,
            _ => transaction.rollback()?,
        }
        if result.is_ok() {
            authority.require_effect(self)?;
        }
        result
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_peering_receipt_removal_matches(
        &self,
        query: PeeringRetirementReceiptQuery,
    ) -> Result<Option<bool>, StoreError> {
        self.peering_receipt_removal_matches(query)
    }

    fn require_peering_old_state(
        &self,
        id: MetadataCommandId,
        hash: u64,
        digest: u64,
        work: &PrefixValidationWork,
    ) -> Result<(), StoreError> {
        work.check()?;
        let boundary = params![
            id.cluster_epoch().get() as i64,
            self.pg_id,
            id.log_index().get() as i64
        ];
        if self.query_row_cached(
            "SELECT EXISTS(SELECT 1 FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index > ?3)
                 OR EXISTS(SELECT 1 FROM metadata_command_terminal_receipts WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index > ?3)
                 OR EXISTS(SELECT 1 FROM metadata_command_checkpoints WHERE cluster_epoch = ?1 AND pg_id = ?2 AND applied_log_index > ?3)",
            boundary, "verify historical Peering source is the terminal tip", |row| row.get::<_, bool>(0),
        )? {
            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "historical Peering evidence extends past source tip" });
        }
        let tombstone = self.query_row_cached_optional(
            "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
             WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
            params![
                id.cluster_epoch().get() as i64,
                self.pg_id,
                id.log_index().get() as i64
            ],
            "inspect Peering source tip state",
            |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
        )?;
        let exact = if let Some((pre, post)) = tombstone {
            pre == Some(digest as i64) && pre == post
        } else {
            self.metadata_command_checkpoint_candidates_with_work(
                id.cluster_epoch(),
                id.log_index().get(),
                1,
                Some(work),
            )?
            .first()
            .is_some_and(|checkpoint| {
                checkpoint.applied_log_index == id.log_index().get()
                    && checkpoint.applied_log_hash.value() == hash
                    && checkpoint.state_digest.value() == digest
            })
        };
        if !exact {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "match Peering historical state digest",
            });
        }
        work.check()
    }

    fn require_no_peering_restart_pending(
        &self,
        work: &PrefixValidationWork,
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
                    "inspect retired Peering slot and indexes",
                    |_| Ok(()),
                )?
                .is_some()
            {
                return Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "retired Peering slot still has pending evidence",
                });
            }
        }
        work.check()
    }

    /// A local startup inspection with no foreground admission contract. A
    /// caller cannot treat its scalar observation as permission to mutate.
    pub(in crate::node_runtime) fn inspect_peering_abandonment_restart(
        &self,
        node: NodeId,
        topology: &PgTopology,
        report: PendingMetadataCommandRecovery,
        destination: ClusterEpoch,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<PeeringAbandonmentRestart, CompletePendingInspectionError> {
        self.inspect_peering_restart(
            Inspection {
                node,
                topology,
                source: report,
                destination,
                deadline,
                fence,
            },
            |_, _, _, _| Ok(()),
        )
        .map(|(observation, _)| observation)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn capture_peering_finalizer_proof(
        &self,
        topology: &PgTopology,
        selected: PeeringAbandonmentSuccessorReport,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<BucketWriteReservationProof, CompletePendingInspectionError> {
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "capture exact Applied Peering finalizer proof",
        };
        let (_, proof) = self.inspect_peering_restart(
            Inspection {
                node: selected.source().reporting_node_id(),
                topology,
                source: selected.source(),
                destination: selected.successor().cluster_epoch(),
                deadline,
                fence,
            },
            |observed, context, _, work| {
                if observed != selected || observed.phase() != PeeringSuccessorPhase::Applied {
                    return Err(mismatch());
                }
                let proof = context.peering_finalizer_proof()?.clone();
                work.check()?;
                Ok(proof)
            },
        )?;
        proof.ok_or_else(|| mismatch().into())
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn capture_peering_successor_probes(
        &self,
        topology: &PgTopology,
        selected: PeeringAbandonmentSuccessorReport,
        deadline: Instant,
        fence: AdmittedRouteEffectFence,
    ) -> Result<PeeringSuccessorProbeMaterial, CompletePendingInspectionError> {
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "capture exact durable Peering replica probe material",
        };
        let (_, material) = self.inspect_peering_restart(
            Inspection {
                node: selected.source().reporting_node_id(),
                topology,
                source: selected.source(),
                destination: selected.successor().cluster_epoch(),
                deadline,
                fence,
            },
            |observed, context, encoded, work| {
                if observed != selected {
                    return Err(mismatch());
                }
                let source = context
                    .peering_replica_source(observed.source().pending())
                    .map_err(|_| mismatch())?;
                let source = source.encode_command().map_err(|_| mismatch())?;
                let id = source.id();
                let node = observed.source().reporting_node_id().as_u32();
                let identity = TerminalCommandIdentity::complete(&source);
                let conflict = || identity.conflict(node, self.pg_id);
                let Some((true, _, hash)) = self.validated_historical_terminal_metadata_command(
                    node,
                    &identity,
                    Some(work),
                )?
                else {
                    return Err(conflict());
                };
                if hash == 0 {
                    return Err(conflict());
                }
                let digest = if observed.phase() == PeeringSuccessorPhase::Applied {
                    let link = self.query_row_cached_optional(
                        "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
                         WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1",
                        params![
                            observed.successor().cluster_epoch().get() as i64,
                            self.pg_id
                        ],
                        "inspect Peering successor pre-reset state",
                        |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
                    )?;
                    let Some((Some(pre), Some(post))) = link else {
                        return Err(conflict());
                    };
                    if post as u64 != observed.prefix().state_digest().value() {
                        return Err(conflict());
                    }
                    PgMetadataProof::current(id.log_index().get(), hash, pre as u64).state_digest()
                } else {
                    observed.prefix().state_digest()
                };
                let tombstone = self.query_row_cached_optional(
                    "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
                     WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
                    params![
                        id.cluster_epoch().get() as i64,
                        self.pg_id,
                        id.log_index().get() as i64
                    ],
                    "inspect Peering source tip state for probe",
                    |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
                )?;
                if let Some((pre, post)) = tombstone {
                    if pre != Some(digest.value() as i64) || pre != post {
                        return Err(conflict());
                    }
                } else {
                    // Receipts bind bytes and log links, not the state
                    // digest. A pruned row needs an exact-tip checkpoint.
                    let checkpoints = self.metadata_command_checkpoint_candidates_with_work(
                        id.cluster_epoch(),
                        id.log_index().get(),
                        1,
                        Some(work),
                    )?;
                    if !checkpoints.first().is_some_and(|checkpoint| {
                        checkpoint.applied_log_index == id.log_index().get()
                            && checkpoint.applied_log_hash.value() == hash
                            && checkpoint.state_digest == digest
                    }) {
                        return Err(conflict());
                    }
                }
                work.check()?;
                let old_prefix = MetadataCommandReplicaState {
                    cluster_epoch: id.cluster_epoch(),
                    applied_log_index: id.log_index().get(),
                    applied_log_hash: PgMetadataProof::current(
                        id.log_index().get(),
                        hash,
                        digest.value(),
                    )
                    .applied_log_hash(),
                    state_digest: digest,
                };
                Ok(PeeringSuccessorProbeMaterial {
                    report: observed,
                    old_prefix,
                    successor: encoded.bytes().to_vec(),
                    bucket: source.scope_bucket().clone(),
                })
            },
        )?;
        material.ok_or_else(|| mismatch().into())
    }

    fn inspect_peering_restart<T>(
        &self,
        inspection: Inspection<'_>,
        capture: impl FnOnce(
            PeeringAbandonmentSuccessorReport,
            &ContextualCommand,
            &payload_staging::EncodedContextualCommand<'_>,
            &PrefixValidationWork,
        ) -> Result<T, StoreError>,
    ) -> Result<(PeeringAbandonmentRestart, Option<T>), CompletePendingInspectionError> {
        let work = PrefixValidationWork::new(inspection.deadline, inspection.fence);
        let snapshot = self.command_build_snapshot()?;
        let result = self.inspect_peering_restart_in_transaction(inspection, capture);
        snapshot.finish()?;
        work.check()?;
        result
    }

    fn inspect_peering_restart_in_transaction<T>(
        &self,
        inspection: Inspection<'_>,
        capture: impl FnOnce(
            PeeringAbandonmentSuccessorReport,
            &ContextualCommand,
            &payload_staging::EncodedContextualCommand<'_>,
            &PrefixValidationWork,
        ) -> Result<T, StoreError>,
    ) -> Result<(PeeringAbandonmentRestart, Option<T>), CompletePendingInspectionError> {
        let Inspection {
            node,
            topology,
            source: report,
            destination,
            deadline,
            fence,
        } = inspection;
        use MetadataCommandStartupDisposition as Terminal;
        use PeeringAbandonmentRestart as Recovery;
        let original = report.pending();
        let mismatch = || {
            StoreError::RouteCapabilitySubjectMismatch {
            operation: "Peering abandonment restart requires the original reporting primary and a later destination",
        }
        };
        if node != report.reporting_node_id()
            || destination <= original.cluster_epoch()
            || !topology.contains_pg(PgId::new(self.pg_id))
        {
            return Err(mismatch().into());
        }
        let node_id = node.as_u32();
        fence.require_valid_for(destination)?;
        let mut work = PrefixValidationWork::new(deadline, fence);
        work.check()?;
        let slot_len = self.query_row_cached_optional(
            "SELECT length(command_bytes) + COALESCE(length(CAST(scope_bucket AS BLOB)), 0)
             FROM metadata_command_pending_slot WHERE singleton = 0",
            [],
            "size Peering abandonment restart pending command",
            |row| row.get::<_, usize>(0),
        )?;
        let mut captured = None;
        let result = if let Some(slot_len) = slot_len {
            work.row(slot_len)?;
            let prefix = self.metadata_command_replica_state()?;
            if prefix.cluster_epoch != original.cluster_epoch()
                && prefix.cluster_epoch != destination
            {
                return Err(mismatch().into());
            }
            // Pending index and custody validation can walk the source's
            // historical terminal chain, not just the current prefix. Bound
            // both possible terminal catalogues before either is decoded.
            self.charge_peering_restart_terminal_evidence(original.cluster_epoch(), &mut work)?;
            if prefix.cluster_epoch == destination {
                self.charge_peering_restart_terminal_evidence(destination, &mut work)?;
            }
            // This also bounds reading the canonical custody tables before
            // the ordinary pending validator can materialize an owner.
            self.validate_complete_prefix_storage(node_id, topology, &prefix, Some(&mut work))?;
            let custody_error = |error: payload_staging::ContextError| match error {
                payload_staging::ContextError::Abandonment(
                    payload_staging::AbandonmentError::Store(error),
                ) => error,
                other => StoreError::ShardScavengerScanIncomplete {
                    context: "inspect Peering abandonment restart custody",
                    errors: other.to_string(),
                },
            };
            let retained = self
                .inspect_pending_checked(
                    node_id,
                    topology,
                    Some(&work),
                    |context| {
                        work.check()?;
                        let id = context.id();
                        if id.cluster_epoch() != prefix.cluster_epoch {
                            return Err(mismatch());
                        }
                        if id.cluster_epoch() == destination && id.log_index().get() == 1 {
                            // Check the nested source before pending index validation
                            // can load the history selected by that source.
                            context
                                .require_peering_restart_source(original)
                                .map_err(custody_error)
                        } else if id.cluster_epoch() == original.cluster_epoch()
                            && id.log_index().get() == original.log_index()
                            && context.is_reported_upload_part_finalization()
                        {
                            Ok(())
                        } else {
                            Err(mismatch())
                        }
                    },
                    |_| (),
                )?
                .ok_or_else(mismatch)?;
            work.check()?;
            let observed = retained.observation;
            let id = observed.id;
            let conflict = || StoreError::MetadataCommandLogConflict {
                node_id,
                pg_id: self.pg_id,
                cluster_epoch: id.cluster_epoch(),
                log_index: id.log_index().get(),
            };
            let encoded = retained.context.encode_command().map_err(|_| conflict())?;
            let identity = PendingMetadataCommandObservation::new(
                id.cluster_epoch(),
                NonZeroU64::new(id.log_index().get()).expect("stored nonzero index"),
                encoded.checksum_crc64(),
                encoded.command_sha256(),
            );
            if identity == original {
                retained.require_abandoned_source_tip(self, node_id)?;
                Recovery::OriginalSourcePending
            } else {
                if id.cluster_epoch() != destination
                    || id.log_index().get() != 1
                    || prefix.cluster_epoch != destination
                {
                    return Err(conflict().into());
                }
                let phase = match (observed.terminal, observed.publication_started) {
                    (Terminal::Absent, started)
                        if prefix.applied_log_index == 0
                            && prefix.applied_log_hash.value() == 0 =>
                    {
                        if started {
                            PeeringSuccessorPhase::PublicationStarted
                        } else {
                            PeeringSuccessorPhase::Installed
                        }
                    }
                    (
                        Terminal::Applied {
                            log_hash,
                            previous_log_hash: 0,
                        },
                        true,
                    ) if prefix.applied_log_index == 1
                        && prefix.applied_log_hash.value() == log_hash =>
                    {
                        PeeringSuccessorPhase::Applied
                    }
                    _ => return Err(conflict().into()),
                };
                work.check()?;
                retained
                    .context
                    .require_peering_restart_custody(
                        self,
                        node_id,
                        phase == PeeringSuccessorPhase::Applied,
                        &work,
                    )
                    .map_err(custody_error)?;
                let successor = PeeringAbandonmentSuccessorReport {
                    pg: PgId::new(self.pg_id),
                    source: report,
                    successor: identity,
                    prefix: PgMetadataProof::from_carriers(
                        prefix.applied_log_index,
                        prefix.applied_log_hash,
                        prefix.state_digest,
                    ),
                    phase,
                };
                captured = Some(capture(successor, &retained.context, &encoded, &work)?);
                Recovery::Successor(successor)
            }
        } else {
            for table in [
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
                        "inspect Peering abandonment restart orphaned indexes",
                        |_| Ok(()),
                    )?
                    .is_some()
                {
                    return Err(mismatch().into());
                }
            }
            Recovery::NoPendingEvidence
        };
        work.check()?;
        Ok((result, captured))
    }

    // These are secondary verification passes through the same read snapshot.
    // Charge a conservative superset of each historical verifier's possible
    // inputs by indexed epoch/PG scan, fetching lengths, never the blobs.
    pub(in crate::node_runtime::pg_store::command_log) fn charge_peering_restart_terminal_evidence(
        &self,
        epoch: ClusterEpoch,
        work: &mut PrefixValidationWork,
    ) -> Result<(), StoreError> {
        const CONTEXT: &str = "size Peering abandonment restart terminal evidence";
        let database = |source: rusqlite::Error| StoreError::Db {
            context: CONTEXT,
            source: source.into(),
        };
        for (sql, command_position) in [
            (
                "SELECT length(command_bytes) FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2",
                true,
            ),
            (
                "SELECT length(command_sha256) FROM metadata_command_terminal_receipts WHERE cluster_epoch = ?1 AND pg_id = ?2",
                true,
            ),
            (
                "SELECT length(checkpoint_bytes) FROM metadata_command_checkpoints WHERE cluster_epoch = ?1 AND pg_id = ?2",
                false,
            ),
        ] {
            work.check()?;
            let mut statement = self.conn.prepare_cached(sql).map_err(database)?;
            let mut rows = statement
                .query(params![epoch.get() as i64, self.pg_id])
                .map_err(database)?;
            while let Some(row) = rows.next().map_err(database)? {
                let bytes = row.get::<_, usize>(0).map_err(database)?;
                if command_position {
                    work.entry(bytes)?;
                } else {
                    work.row(bytes)?;
                }
            }
        }
        Ok(())
    }
}
