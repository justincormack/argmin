// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

struct Observation {
    bucket: BucketName,
    key: ObjectKey,
    command: Mutex<Option<MetadataCommandEnvelope>>,
}
static OBSERVATIONS: OnceLock<Mutex<HashMap<usize, std::sync::Weak<Observation>>>> =
    OnceLock::new();

/// Captures only an actual installed command, never a caller-provided envelope.
pub(crate) struct ObservedPendingPut {
    cluster: Arc<StorageCluster>,
    scope: usize,
    observation: Arc<Observation>,
}
impl Drop for ObservedPendingPut {
    fn drop(&mut self) {
        let removed = OBSERVATIONS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.scope);
        drop(removed);
    }
}
impl ObservedPendingPut {
    pub(crate) fn new(cluster: Arc<StorageCluster>, bucket: BucketName, key: ObjectKey) -> Self {
        let scope = cluster.metadata_command_apply_test_hook_scope_id();
        let observation = Arc::new(Observation {
            bucket,
            key,
            command: Mutex::new(None),
        });
        let previous = OBSERVATIONS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(scope, Arc::downgrade(&observation));
        assert!(
            previous.and_then(|p| p.upgrade()).is_none(),
            "duplicate pending PUT observation"
        );
        Self {
            cluster,
            scope,
            observation,
        }
    }
    fn command(&self) -> Result<MetadataCommandEnvelope, ObjectPgActionError> {
        self.observation
            .command
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| ObjectPgActionError::InvalidRequest {
                reason: "no actual pending PUT observed".to_string(),
            })
    }
    pub(crate) fn durable_work_retained(&self) -> Result<bool, ObjectPgActionError> {
        let command = self.command()?;
        let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
            unreachable!()
        };
        let pg_id = command.id().pg_id();
        if self
            .cluster
            .pending_metadata_command_for_bucket(pg_id, &commit.object.bucket)?
            .as_ref()
            != Some(&command)
        {
            return Ok(false);
        }
        let snapshot = crate::test_support::TestObjectPayloadSnapshot::new(
            commit.segments.clone(),
            commit.object.encryption.payload_codec(),
            Some(commit.object.generation_id),
        );
        if !self
            .cluster
            .test_object_payload_snapshot_is_fully_present(&snapshot)?
        {
            return Ok(false);
        }
        for node in self
            .cluster
            .local_map
            .metadata_pg_acting_nodes(self.cluster.operation_epoch(), pg_id)?
        {
            let pg = node.test_node().get_pg(pg_id.get())?;
            crate::traits::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &commit.object.bucket,
                &commit.object.key,
                &commit.generation_reservation_id,
            )?;
        }
        let bucket_pg = self
            .cluster
            .bucket_metadata_pg(&commit.object.bucket)
            .pg_id();
        // Bucket write leases live on the bucket PG primary, unlike the
        // replicated object-generation reservation above.
        let node = self
            .cluster
            .local_map
            .metadata_pg_primary_node(self.cluster.operation_epoch(), bucket_pg)?;
        let pg = node.test_node().get_pg(bucket_pg.get())?;
        Ok(
            crate::traits::PgMetadataStore::durable_bucket_write_reservations(
                &*pg,
                &commit.object.bucket,
            )?
            .iter()
            .any(|reservation| {
                reservation.reservation_id == commit.bucket_write_reservation.reservation_id
            }),
        )
    }
    pub(crate) fn settle(self) -> Result<(), TestPutSettlementError> {
        let command = self.command().map_err(TestPutSettlementError::storage)?;
        settle_observed_put(&self.cluster, &command)
    }
}

// A test observation identifies the PUT to settle. Only the static primary's
// current durable envelope can authorize recovery, even for a held terminal PUT.
pub(super) fn settle_observed_put(
    cluster: &StorageCluster,
    observed: &MetadataCommandEnvelope,
) -> Result<(), TestPutSettlementError> {
    let pending = cluster
        .pending_metadata_command_for_bucket_with_route_mode(
            observed.id().pg_id(),
            observed.payload().bucket_name(),
            MetadataCommandRouteMode::Recovery,
            cluster.operation_epoch(),
        )
        .map_err(|error| TestPutSettlementError::storage(error.into()))?
        .ok_or(TestPutSettlementError::NoPendingCommand)?;
    if &pending != observed {
        return Err(TestPutSettlementError::PendingCommandChanged);
    }
    recover_matching_put(cluster, &pending).map_err(TestPutSettlementError::storage)
}

fn recover_matching_put(
    cluster: &StorageCluster,
    pending: &MetadataCommandEnvelope,
) -> Result<(), ObjectPgActionError> {
    let MetadataCommandPayload::CommitDirectPutObject(commit) = pending.payload() else {
        unreachable!()
    };
    let pg_id = pending.id().pg_id();
    if !matches!(
        cluster.drain_pending_metadata_command_with_static_recovery_route(pg_id, pending)?,
        PendingMetadataCommandOutcome::Applied
    ) {
        return Err(ObjectPgActionError::InvalidRequest {
            reason: "observed pending PUT did not settle".to_string(),
        });
    }
    if cluster
        .pending_metadata_command_for_bucket(pg_id, &commit.object.bucket)?
        .is_some()
    {
        return Err(ObjectPgActionError::InvalidRequest {
            reason: "settled PUT retained its pending slot".to_string(),
        });
    }
    for node in cluster
        .local_map
        .metadata_pg_acting_nodes(cluster.operation_epoch(), pg_id)?
    {
        let pg = node.test_node().get_pg(pg_id.get())?;
        match crate::traits::PgMetadataStore::get_object_generation_reservation(
            &*pg,
            &commit.object.bucket,
            &commit.object.key,
            &commit.generation_reservation_id,
        ) {
            Err(MetadataError::ObjectGenerationReservationNotFound { .. }) => {}
            Ok(_) => {
                return Err(ObjectPgActionError::InvalidRequest {
                    reason: "settled PUT retained its generation reservation".to_string(),
                })
            }
            Err(error) => return Err(error.into()),
        }
    }
    let bucket_pg = cluster.bucket_metadata_pg(&commit.object.bucket).pg_id();
    let primary = cluster
        .local_map
        .metadata_pg_primary_node(cluster.operation_epoch(), bucket_pg)?;
    let pg = primary.test_node().get_pg(bucket_pg.get())?;
    if crate::traits::PgMetadataStore::durable_bucket_write_reservations(
        &*pg,
        &commit.object.bucket,
    )?
    .iter()
    .any(|reservation| reservation.reservation_id == commit.bucket_write_reservation.reservation_id)
    {
        return Err(ObjectPgActionError::InvalidRequest {
            reason: "settled PUT retained its bucket reservation".to_string(),
        });
    }
    Ok(())
}

pub(in crate::cluster) fn observe_pending_put(
    cluster: &StorageCluster,
    command: &MetadataCommandEnvelope,
) {
    let observation = OBSERVATIONS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&cluster.metadata_command_apply_test_hook_scope_id())
        .and_then(std::sync::Weak::upgrade);
    let Some(observation) = observation else {
        return;
    };
    let MetadataCommandPayload::CommitDirectPutObject(commit) = command.payload() else {
        return;
    };
    if commit.object.bucket != observation.bucket || commit.object.key != observation.key {
        return;
    }
    let mut stored = observation
        .command
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if stored.is_none() {
        *stored = Some(command.clone());
    }
}
