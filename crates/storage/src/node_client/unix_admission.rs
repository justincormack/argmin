// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use placement::NodeId;

use super::ObjectPayloadLeaseKind as LeaseKind;
use crate::storage_rpc::StorageRpcMessageKind;

#[path = "unix_metadata_metrics.rs"]
mod metadata_metrics;
#[path = "unix_admission_metrics.rs"]
mod metrics;
pub(crate) use metadata_metrics::MetadataSessionTimer;
pub(crate) use metrics::register;
pub use metrics::write_storage_rpc_admission_metrics;
use metrics::{Constraint, Timing, CLASSES};

pub(crate) const UNIX_STORAGE_NODE_DEFAULT_RPC_ADMISSION_LIMIT: usize = 1024;
pub(crate) const UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT: usize = 8;
pub(crate) const UNIX_STORAGE_NODE_DEFAULT_RPC_ADMISSION_WAIT_TIMEOUT: Duration =
    Duration::from_millis(250);
pub(crate) const UNIX_STORAGE_NODE_DEFAULT_RPC_CONTROL_ADMISSION_WAIT_TIMEOUT: Duration =
    Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnixStorageNodeRpcAdmissionSettings {
    pub(crate) limit: usize,
    pub(crate) wait_timeout: Duration,
    pub(crate) control_wait_timeout: Duration,
}

impl UnixStorageNodeRpcAdmissionSettings {
    pub(crate) const DEFAULT: Self = Self {
        limit: UNIX_STORAGE_NODE_DEFAULT_RPC_ADMISSION_LIMIT,
        wait_timeout: UNIX_STORAGE_NODE_DEFAULT_RPC_ADMISSION_WAIT_TIMEOUT,
        control_wait_timeout: UNIX_STORAGE_NODE_DEFAULT_RPC_CONTROL_ADMISSION_WAIT_TIMEOUT,
    };

    pub(crate) const fn limit(self) -> usize {
        self.limit
    }

    pub(crate) const fn wait_timeout(self) -> Duration {
        self.wait_timeout
    }

    pub(crate) const fn control_wait_timeout(self) -> Duration {
        self.control_wait_timeout
    }
}

pub(crate) struct UnixStorageNodeRpcAdmission {
    pub(crate) limit: usize,
    object_payload_lease_limit: usize,
    object_payload_broad_admission_limit: usize,
    non_reserved_limit: usize,
    completion_limit: usize,
    pending_envelope_limit: usize,
    read_limit: usize,
    list_limit: usize,
    start_write_limit: usize,
    start_write_floor: usize,
    wait_timeout: Duration,
    control_wait_timeout: Duration,
    active: Mutex<UnixStorageNodeRpcAdmissionActive>,
    capacity_available: Condvar,
}

pub(crate) struct UnixStorageNodeRpcAdmissionPermit {
    admission: Arc<UnixStorageNodeRpcAdmission>,
    pub(crate) class: UnixStorageNodeRpcAdmissionClass,
    pending_envelope: bool,
    observed_active: bool,
    acquired_at: Instant,
}

pub(crate) struct UnixStorageNodeObjectPayloadLeaseAdmissionPermit {
    kind: LeaseKind,
    acquired_at: Instant,
    admission: Arc<UnixStorageNodeRpcAdmission>,
}

pub(crate) enum UnixStorageNodeObjectPayloadLeaseAdmissionAcquire {
    Acquired(UnixStorageNodeObjectPayloadLeaseAdmissionPermit),
    TimedOut,
}

pub(crate) enum UnixStorageNodeRpcAdmissionAcquire {
    Acquired {
        permit: UnixStorageNodeRpcAdmissionPermit,
        wait_us: u128,
    },
    TimedOut {
        wait_us: u128,
    },
}

pub(crate) type UnixStorageNodeRpcAdmissionClass = observability::StorageRpcAdmissionClass;

#[derive(Default, Clone, Copy)]
struct LeaseState {
    active: usize,
    timing: Timing,
}

#[derive(Default, Clone, Copy)]
struct UnixStorageNodeRpcAdmissionActive {
    timing: [Timing; CLASSES.len()],
    metadata: metadata_metrics::MetadataTiming,
    total_sessions: usize,
    leases: [LeaseState; 2],
    completion: usize,
    pending_envelope: usize,
    progress: usize,
    start_write: usize,
    read: usize,
    list: usize,
}

impl UnixStorageNodeRpcAdmissionActive {
    fn object_payload_leases(&self) -> usize {
        self.leases.iter().map(|lease| lease.active).sum()
    }

    fn non_reserved(&self) -> usize {
        self.object_payload_leases() + self.progress + self.start_write + self.read + self.list
    }

    fn acquire(&mut self, class: UnixStorageNodeRpcAdmissionClass, pending_envelope: bool) {
        self.total_sessions += 1;
        match class {
            UnixStorageNodeRpcAdmissionClass::Control => {}
            UnixStorageNodeRpcAdmissionClass::Completion => {
                self.completion += 1;
                if pending_envelope {
                    self.pending_envelope += 1;
                }
            }
            UnixStorageNodeRpcAdmissionClass::Progress => self.progress += 1,
            UnixStorageNodeRpcAdmissionClass::StartWrite => self.start_write += 1,
            UnixStorageNodeRpcAdmissionClass::Read => self.read += 1,
            UnixStorageNodeRpcAdmissionClass::List => self.list += 1,
        }
    }

    fn release(&mut self, class: UnixStorageNodeRpcAdmissionClass, pending_envelope: bool) {
        self.total_sessions = self
            .total_sessions
            .checked_sub(1)
            .expect("Unix storage-node RPC admission release without acquire");
        match class {
            UnixStorageNodeRpcAdmissionClass::Control => {}
            UnixStorageNodeRpcAdmissionClass::Completion => {
                self.completion = self
                    .completion
                    .checked_sub(1)
                    .expect("Unix storage-node completion RPC admission release without acquire");
                if pending_envelope {
                    self.pending_envelope = self.pending_envelope.checked_sub(1).expect(
                        "Unix storage-node pending-envelope RPC admission release without acquire",
                    );
                }
            }
            UnixStorageNodeRpcAdmissionClass::Progress => {
                self.progress = self
                    .progress
                    .checked_sub(1)
                    .expect("Unix storage-node progress RPC admission release without acquire");
            }
            UnixStorageNodeRpcAdmissionClass::StartWrite => {
                self.start_write = self
                    .start_write
                    .checked_sub(1)
                    .expect("Unix storage-node start-write RPC admission release without acquire");
            }
            UnixStorageNodeRpcAdmissionClass::Read => {
                self.read = self
                    .read
                    .checked_sub(1)
                    .expect("Unix storage-node read RPC admission release without acquire");
            }
            UnixStorageNodeRpcAdmissionClass::List => {
                self.list = self
                    .list
                    .checked_sub(1)
                    .expect("Unix storage-node list RPC admission release without acquire");
            }
        }
    }
}

type UnixStorageNodeRpcAdmissionKey = (u32, PathBuf);
type UnixStorageNodeRpcAdmissionRegistry =
    Mutex<BTreeMap<UnixStorageNodeRpcAdmissionKey, Weak<UnixStorageNodeRpcAdmission>>>;

impl UnixStorageNodeRpcAdmission {
    #[cfg(test)]
    pub(crate) fn new(limit: usize) -> Self {
        Self::new_with_settings(UnixStorageNodeRpcAdmissionSettings {
            limit,
            ..UnixStorageNodeRpcAdmissionSettings::DEFAULT
        })
    }

    pub(crate) fn new_with_settings(settings: UnixStorageNodeRpcAdmissionSettings) -> Self {
        let limit = settings.limit();
        assert!(
            limit > 0,
            "Unix storage-node RPC admission limit must be > 0"
        );
        let reserved_control = (limit / 4).clamp(1, 4).min(limit);
        let shared_limit = limit.saturating_sub(reserved_control).max(1).min(limit);
        let list_limit = (shared_limit / 2).max(1).min(shared_limit);
        let start_write_floor = (limit / 8).clamp(1, 4).min(shared_limit);
        let completion_limit = limit.saturating_sub(start_write_floor).max(1);
        let pending_envelope_limit = (completion_limit / 2).max(1);
        let object_payload_lease_limit = shared_limit.saturating_sub(1).max(1);
        Self {
            limit,
            object_payload_lease_limit,
            object_payload_broad_admission_limit: object_payload_lease_limit
                .saturating_sub(1)
                .max(1),
            non_reserved_limit: shared_limit,
            completion_limit,
            pending_envelope_limit,
            read_limit: shared_limit,
            list_limit,
            start_write_limit: shared_limit,
            start_write_floor,
            wait_timeout: settings.wait_timeout(),
            control_wait_timeout: settings.control_wait_timeout(),
            active: Mutex::new(UnixStorageNodeRpcAdmissionActive::default()),
            capacity_available: Condvar::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn try_acquire_for_test(
        self: &Arc<Self>,
    ) -> Option<UnixStorageNodeRpcAdmissionPermit> {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if self
            .blocked_by(&active, UnixStorageNodeRpcAdmissionClass::Control, false)
            .is_some()
        {
            return None;
        }
        active.acquire(UnixStorageNodeRpcAdmissionClass::Control, false);
        active.timing[UnixStorageNodeRpcAdmissionClass::Control as usize].admitted += 1;
        observability::storage_rpc_admission_class_acquired(
            UnixStorageNodeRpcAdmissionClass::Control,
        );
        Some(UnixStorageNodeRpcAdmissionPermit {
            admission: Arc::clone(self),
            class: UnixStorageNodeRpcAdmissionClass::Control,
            pending_envelope: false,
            observed_active: true,
            acquired_at: Instant::now(),
        })
    }

    #[cfg(test)]
    pub(crate) fn active_session_count_for_test(&self) -> usize {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .total_sessions
    }

    #[cfg(test)]
    fn acquire(
        self: &Arc<Self>,
        class: UnixStorageNodeRpcAdmissionClass,
    ) -> UnixStorageNodeRpcAdmissionAcquire {
        self.acquire_with_pending_envelope(class, false)
    }

    #[cfg(test)]
    pub(crate) fn acquire_with_kind(
        self: &Arc<Self>,
        class: UnixStorageNodeRpcAdmissionClass,
        kind: StorageRpcMessageKind,
    ) -> UnixStorageNodeRpcAdmissionAcquire {
        let deadline = Instant::now() + self.wait_timeout_for_class(class);
        self.acquire_with_pending_envelope_until(
            class,
            kind == StorageRpcMessageKind::MetadataCommandPendingEnvelope,
            deadline,
        )
    }

    pub(crate) fn acquire_with_kind_until(
        self: &Arc<Self>,
        class: UnixStorageNodeRpcAdmissionClass,
        kind: StorageRpcMessageKind,
        deadline: Instant,
    ) -> UnixStorageNodeRpcAdmissionAcquire {
        self.acquire_with_pending_envelope_until(
            class,
            kind == StorageRpcMessageKind::MetadataCommandPendingEnvelope,
            deadline,
        )
    }

    #[cfg(test)]
    fn acquire_with_pending_envelope(
        self: &Arc<Self>,
        class: UnixStorageNodeRpcAdmissionClass,
        pending_envelope: bool,
    ) -> UnixStorageNodeRpcAdmissionAcquire {
        let deadline = Instant::now() + self.wait_timeout_for_class(class);
        self.acquire_with_pending_envelope_until(class, pending_envelope, deadline)
    }

    fn acquire_with_pending_envelope_until(
        self: &Arc<Self>,
        class: UnixStorageNodeRpcAdmissionClass,
        pending_envelope: bool,
        deadline: Instant,
    ) -> UnixStorageNodeRpcAdmissionAcquire {
        let started_at = Instant::now();
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let mut first_block = None;
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            let Some(constraint) = self.blocked_by(&active, class, pending_envelope) else {
                let acquired_at = Instant::now();
                if acquired_at >= deadline {
                    break;
                }
                active.acquire(class, pending_envelope);
                active.timing[class as usize]
                    .admit(acquired_at - started_at, first_block.is_some());
                observability::storage_rpc_admission_class_acquired(class);
                return UnixStorageNodeRpcAdmissionAcquire::Acquired {
                    permit: UnixStorageNodeRpcAdmissionPermit {
                        admission: Arc::clone(self),
                        class,
                        pending_envelope,
                        observed_active: true,
                        acquired_at,
                    },
                    wait_us: if first_block.is_some() {
                        started_at.elapsed().as_micros()
                    } else {
                        0
                    },
                };
            };
            first_block.get_or_insert(constraint);
            active.timing[class as usize].waiting += 1;
            let (next_active, wait_result) = self
                .capacity_available
                .wait_timeout(active, remaining)
                .unwrap_or_else(|e| e.into_inner());
            active = next_active;
            active.timing[class as usize].waiting -= 1;
            if wait_result.timed_out()
                && self.blocked_by(&active, class, pending_envelope).is_some()
            {
                break;
            }
        }
        let elapsed = started_at.elapsed();
        active.timing[class as usize].timeout(first_block, elapsed);
        UnixStorageNodeRpcAdmissionAcquire::TimedOut {
            wait_us: elapsed.as_micros(),
        }
    }

    pub(crate) fn acquire_object_payload_lease(
        self: &Arc<Self>,
        kind: LeaseKind,
    ) -> UnixStorageNodeObjectPayloadLeaseAdmissionAcquire {
        let started_at = Instant::now();
        let deadline = started_at + self.wait_timeout;
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let mut first_block = None;
        while let Some(constraint) = self.lease_blocked_by(&active, kind) {
            first_block.get_or_insert(constraint);
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            active.leases[kind as usize].timing.waiting += 1;
            let (next_active, wait_result) = self
                .capacity_available
                .wait_timeout(active, remaining)
                .unwrap_or_else(|e| e.into_inner());
            active = next_active;
            active.leases[kind as usize].timing.waiting -= 1;
            if wait_result.timed_out() {
                break;
            }
        }
        // Lease admission accepts capacity available on the final wakeup.
        if self.lease_blocked_by(&active, kind).is_some() {
            active.leases[kind as usize]
                .timing
                .timeout(first_block, started_at.elapsed());
            return UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut;
        }
        let acquired_at = Instant::now();
        active.total_sessions += 1;
        let lease = &mut active.leases[kind as usize];
        lease.active += 1;
        lease
            .timing
            .admit(acquired_at - started_at, first_block.is_some());
        UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::Acquired(
            UnixStorageNodeObjectPayloadLeaseAdmissionPermit {
                admission: Arc::clone(self),
                kind,
                acquired_at,
            },
        )
    }

    fn lease_limit(&self, kind: LeaseKind) -> usize {
        match kind {
            LeaseKind::BroadSnapshot => self.object_payload_broad_admission_limit,
            LeaseKind::ShardLocations => self.object_payload_lease_limit,
        }
    }

    fn lease_blocked_by(
        &self,
        active: &UnixStorageNodeRpcAdmissionActive,
        kind: LeaseKind,
    ) -> Option<Constraint> {
        if active.total_sessions >= self.limit {
            Some(Constraint::Total)
        } else if active.non_reserved() >= self.non_reserved_limit {
            Some(Constraint::Shared)
        } else if active.object_payload_leases() >= self.lease_limit(kind) {
            // Both thresholds apply to the combined lease count.
            Some(Constraint::Class)
        } else {
            None
        }
    }

    // Preserve admission precedence so a timeout records the first gate
    // that forced a wait, even if another gate becomes binding later.
    fn blocked_by(
        &self,
        active: &UnixStorageNodeRpcAdmissionActive,
        class: UnixStorageNodeRpcAdmissionClass,
        pending_envelope: bool,
    ) -> Option<Constraint> {
        use UnixStorageNodeRpcAdmissionClass as Class;
        if active.total_sessions >= self.limit {
            return Some(Constraint::Total);
        }
        match class {
            Class::Control => None,
            Class::Completion if active.completion >= self.completion_limit => {
                Some(Constraint::Class)
            }
            Class::Completion
                if pending_envelope && active.pending_envelope >= self.pending_envelope_limit =>
            {
                Some(Constraint::PendingEnvelope)
            }
            Class::Completion => None,
            _ if active.non_reserved() >= self.non_reserved_limit => Some(Constraint::Shared),
            Class::StartWrite if active.start_write >= self.current_start_write_limit(active) => {
                Some(Constraint::Class)
            }
            Class::Read if active.read >= self.read_limit => Some(Constraint::Class),
            Class::List if active.list >= self.list_limit => Some(Constraint::Class),
            Class::StartWrite | Class::Read | Class::List | Class::Progress => None,
        }
    }

    fn current_start_write_limit(&self, active: &UnixStorageNodeRpcAdmissionActive) -> usize {
        let completion_pressure = active.completion + active.progress;
        self.start_write_limit
            .saturating_sub(completion_pressure)
            .max(self.start_write_floor)
            .min(self.start_write_limit)
    }

    pub(crate) fn wait_timeout_for_class(
        &self,
        class: UnixStorageNodeRpcAdmissionClass,
    ) -> Duration {
        match class {
            UnixStorageNodeRpcAdmissionClass::Control
            | UnixStorageNodeRpcAdmissionClass::Completion
            | UnixStorageNodeRpcAdmissionClass::Progress => self.control_wait_timeout,
            UnixStorageNodeRpcAdmissionClass::StartWrite
            | UnixStorageNodeRpcAdmissionClass::Read
            | UnixStorageNodeRpcAdmissionClass::List => self.wait_timeout,
        }
    }
}

impl Drop for UnixStorageNodeRpcAdmissionPermit {
    fn drop(&mut self) {
        let mut active = self
            .admission
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        active.release(self.class, self.pending_envelope);
        active.timing[self.class as usize].finish(self.acquired_at.elapsed());
        self.admission.capacity_available.notify_all();
        if self.observed_active {
            observability::storage_rpc_admission_class_released(self.class);
            self.observed_active = false;
        }
    }
}

impl Drop for UnixStorageNodeObjectPayloadLeaseAdmissionPermit {
    fn drop(&mut self) {
        let mut active = self
            .admission
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        active.total_sessions = active
            .total_sessions
            .checked_sub(1)
            .expect("Unix storage-node object-payload lease session release without acquire");
        let lease = &mut active.leases[self.kind as usize];
        lease.active = lease
            .active
            .checked_sub(1)
            .expect("Unix storage-node object-payload lease admission release without acquire");
        lease.timing.finish(self.acquired_at.elapsed());
        self.admission.capacity_available.notify_all();
    }
}

pub(crate) fn shared_unix_storage_node_rpc_admission(
    node_id: NodeId,
    socket_path: &Path,
    limit: usize,
) -> Arc<UnixStorageNodeRpcAdmission> {
    shared_unix_storage_node_rpc_admission_with_settings(
        node_id,
        socket_path,
        UnixStorageNodeRpcAdmissionSettings {
            limit,
            ..UnixStorageNodeRpcAdmissionSettings::DEFAULT
        },
    )
}

pub(crate) fn shared_unix_storage_node_rpc_admission_with_settings(
    node_id: NodeId,
    socket_path: &Path,
    settings: UnixStorageNodeRpcAdmissionSettings,
) -> Arc<UnixStorageNodeRpcAdmission> {
    static ADMISSIONS: OnceLock<UnixStorageNodeRpcAdmissionRegistry> = OnceLock::new();

    let key = (node_id.as_u32(), socket_path.to_path_buf());
    let mut admissions = ADMISSIONS
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(admission) = admissions.get(&key).and_then(Weak::upgrade) {
        return admission;
    }
    let admission = Arc::new(UnixStorageNodeRpcAdmission::new_with_settings(settings));
    admissions.insert(key, Arc::downgrade(&admission));
    admission
}
pub(crate) fn storage_rpc_admission_class(
    kind: StorageRpcMessageKind,
) -> UnixStorageNodeRpcAdmissionClass {
    match kind {
        StorageRpcMessageKind::Health => UnixStorageNodeRpcAdmissionClass::Control,

        StorageRpcMessageKind::ShardRead
        | StorageRpcMessageKind::ShardHistoricalRead
        | StorageRpcMessageKind::ShardHistoricalReadRange
        | StorageRpcMessageKind::ShardReadRange
        | StorageRpcMessageKind::RetainedReadHandlesAcquire
        | StorageRpcMessageKind::ReadHandlesAcquire
        | StorageRpcMessageKind::BucketDeleteReplicaHead
        | StorageRpcMessageKind::BucketHeadRaw
        | StorageRpcMessageKind::BucketHeadInfo
        | StorageRpcMessageKind::BucketSnapshotLoad
        | StorageRpcMessageKind::BucketExecutionGenerations
        | StorageRpcMessageKind::BucketFastPathIdentities
        | StorageRpcMessageKind::BucketSubresourceGet
        | StorageRpcMessageKind::ObjectReadAuthSubjectLoad
        | StorageRpcMessageKind::ObjectReadSnapshotLoad => UnixStorageNodeRpcAdmissionClass::Read,

        StorageRpcMessageKind::ShardScavengerListFiles
        | StorageRpcMessageKind::BucketWriteReservationsList
        | StorageRpcMessageKind::LifecycleSweepBucketsList
        | StorageRpcMessageKind::ObjectAbortingMultipartUploadBucketsList
        | StorageRpcMessageKind::ObjectLifecycleVersionListLoad
        | StorageRpcMessageKind::ObjectListPage
        | StorageRpcMessageKind::ObjectVersionListPage
        | StorageRpcMessageKind::ObjectMultipartUploadListPage
        | StorageRpcMessageKind::BucketList
        | StorageRpcMessageKind::ObjectMultipartPartsList
        | StorageRpcMessageKind::ObjectMultipartInProgressUploadForListingLoad
        | StorageRpcMessageKind::ObjectStreamUploadsList
        | StorageRpcMessageKind::ObjectStreamUploadsPgList
        | StorageRpcMessageKind::ShardScavengerShardRows
        | StorageRpcMessageKind::ShardScavengerPayloadReferences
        | StorageRpcMessageKind::PlacedSegmentBackfillReferencePage
        | StorageRpcMessageKind::ShardScavengerReferencePage
        | StorageRpcMessageKind::ShardScavengerReferenceMatch
        | StorageRpcMessageKind::ShardScavengerObservations
        | StorageRpcMessageKind::PlacedSegmentShardRepairs
        | StorageRpcMessageKind::PlacedSegmentShardBackfills
        | StorageRpcMessageKind::PlacedSegmentShardBackfillCount
        | StorageRpcMessageKind::PlacedSegmentShardBackfillExists => {
            UnixStorageNodeRpcAdmissionClass::List
        }

        StorageRpcMessageKind::BucketCreateCommandBuild
        | StorageRpcMessageKind::ObjectGenerationNext
        | StorageRpcMessageKind::ObjectGenerationReservation
        | StorageRpcMessageKind::ObjectGenerationReserveCommandBuild
        | StorageRpcMessageKind::ObjectStreamAppendCommandBuild
        | StorageRpcMessageKind::ObjectVersionNext
        | StorageRpcMessageKind::BucketWriteReservationAcquire
        | StorageRpcMessageKind::MetadataCommandNextId
        | StorageRpcMessageKind::ObjectMetadataPutCommandBuild
        | StorageRpcMessageKind::ObjectDeleteSpecificCommandBuild
        | StorageRpcMessageKind::ObjectDeleteCurrentCommandBuild
        | StorageRpcMessageKind::ObjectInsertDeleteMarkerCommandBuild
        | StorageRpcMessageKind::ObjectStreamUploadCommandBuild
        | StorageRpcMessageKind::ObjectMultipartUploadCommandBuild => {
            UnixStorageNodeRpcAdmissionClass::StartWrite
        }

        StorageRpcMessageKind::ShardWrite
        | StorageRpcMessageKind::ShardRepairWrite
        | StorageRpcMessageKind::ShardAckRecord
        | StorageRpcMessageKind::ShardAckValidate
        | StorageRpcMessageKind::ShardAckLoad
        | StorageRpcMessageKind::ShardAckHistoricalLoad
        | StorageRpcMessageKind::PlacedSegmentShardRepairRecord
        | StorageRpcMessageKind::PlacedSegmentShardRepairClaimAcquire
        | StorageRpcMessageKind::PlacedSegmentShardRepairClaimComplete
        | StorageRpcMessageKind::PlacedSegmentShardRepairClaimError
        | StorageRpcMessageKind::PlacedSegmentShardRepairResolve
        | StorageRpcMessageKind::PlacedSegmentShardBackfillRecord
        | StorageRpcMessageKind::PlacedSegmentShardBackfillClaimAcquire
        | StorageRpcMessageKind::PlacedSegmentShardBackfillClaimComplete
        | StorageRpcMessageKind::PlacedSegmentShardBackfillClaimError
        | StorageRpcMessageKind::PlacedSegmentShardBackfillResolve
        | StorageRpcMessageKind::BucketWriteReservationValidate
        | StorageRpcMessageKind::BucketWriteReservationHeartbeat
        | StorageRpcMessageKind::ObjectMetadataPutSnapshotLoad
        | StorageRpcMessageKind::ObjectDeleteCurrentSnapshotLoad
        | StorageRpcMessageKind::ObjectDeleteSpecificSnapshotLoad
        | StorageRpcMessageKind::ObjectStreamUploadMatch
        | StorageRpcMessageKind::ObjectMultipartUploadMatch
        | StorageRpcMessageKind::ObjectStreamUploadSessionLoad
        | StorageRpcMessageKind::ObjectStreamUploadRetainedAbortPrepare
        | StorageRpcMessageKind::ObjectStreamUploadSegmentsLoad
        | StorageRpcMessageKind::ObjectStreamSegmentAppendPrepare
        | StorageRpcMessageKind::ObjectMultipartUploadLoad
        | StorageRpcMessageKind::ObjectMultipartInProgressUploadLoad
        | StorageRpcMessageKind::ObjectMultipartManagementLookup
        | StorageRpcMessageKind::BucketMetadataControlPendingMatch
        | StorageRpcMessageKind::LifecycleSweepRoots
        | StorageRpcMessageKind::LifecycleSweepClaimAcquire
        | StorageRpcMessageKind::LifecycleSweepClaimHeartbeat
        | StorageRpcMessageKind::ObjectPayloadReclaimExists
        | StorageRpcMessageKind::ObjectBucketPayloadReclaimRoot
        | StorageRpcMessageKind::ObjectPayloadReclaimRoot
        | StorageRpcMessageKind::ObjectPayloadReclaimLoad
        | StorageRpcMessageKind::ObjectPayloadReclaimClaimAcquire
        | StorageRpcMessageKind::ObjectPayloadReclaimClaimGet
        | StorageRpcMessageKind::ClusterMapHistoryReferenceSummary
        | StorageRpcMessageKind::ShardScavengerObservationRecord
        | StorageRpcMessageKind::ShardScavengerObservationResolve => {
            UnixStorageNodeRpcAdmissionClass::Progress
        }

        StorageRpcMessageKind::MetadataCommand
        | StorageRpcMessageKind::MetadataCommandReplicaState
        | StorageRpcMessageKind::MetadataCommandAcceptance
        | StorageRpcMessageKind::MetadataCommandAbandonAcceptance
        | StorageRpcMessageKind::MetadataCommandPendingSlotInsert
        | StorageRpcMessageKind::MetadataCommandPendingSlotRemove
        | StorageRpcMessageKind::MetadataCommandMaxLogIndex
        | StorageRpcMessageKind::MetadataCommandPendingEnvelope
        | StorageRpcMessageKind::MetadataCommandPublicationStart
        | StorageRpcMessageKind::MetadataCommandValidateReplayState
        | StorageRpcMessageKind::MetadataCommandValidateReplayStatePreservingPending
        | StorageRpcMessageKind::MetadataCommandReplicaStateCanInitialize
        | StorageRpcMessageKind::MetadataCommandTransferStateAdopt
        | StorageRpcMessageKind::MetadataCommandTransferEmptyStateInitialize
        | StorageRpcMessageKind::MetadataCommandTransferMatchingStateInitialize
        | StorageRpcMessageKind::MetadataCommandTransferCheckpointBaseInstall
        | StorageRpcMessageKind::MetadataCommandCheckpointExport
        | StorageRpcMessageKind::MetadataCommandCheckpointCandidates
        | StorageRpcMessageKind::MetadataCommandCheckpointRecordCurrent
        | StorageRpcMessageKind::MetadataCommandLogCompact
        | StorageRpcMessageKind::MetadataCommandAppliedLogHashes
        | StorageRpcMessageKind::MetadataCommandRetainedLogHashes
        | StorageRpcMessageKind::MetadataCommandRetainedLogEntries
        | StorageRpcMessageKind::MetadataCommandMatchingAppliedLog
        | StorageRpcMessageKind::MetadataCommandPendingMatch
        | StorageRpcMessageKind::MetadataCommandAbandoned
        | StorageRpcMessageKind::MetadataCommandRecordAbandoned
        | StorageRpcMessageKind::MetadataCommandPendingSlotReplace
        | StorageRpcMessageKind::MetadataCommandRecoveryPendingSlotReplace
        | StorageRpcMessageKind::MetadataCommandBucketControlPendingSlotInsert
        | StorageRpcMessageKind::MetadataCommandApplyAndRecord
        | StorageRpcMessageKind::MetadataCommandRetainedAbortApply
        | StorageRpcMessageKind::MetadataCommandRetainedAbortFinish
        | StorageRpcMessageKind::MetadataCommandRecoveryApplyAndRecord
        | StorageRpcMessageKind::MetadataCommandRecoveryRecordAbandoned
        | StorageRpcMessageKind::MetadataCommandPeeringReplayApplyAndRecord
        | StorageRpcMessageKind::MetadataCommandPgLockAcquire
        | StorageRpcMessageKind::MetadataCommandPgLockRelease
        | StorageRpcMessageKind::ReadHandlesRelease
        | StorageRpcMessageKind::ObjectPayloadLeaseControl
        | StorageRpcMessageKind::ClaimHeartbeat
        | StorageRpcMessageKind::ClaimRelease
        | StorageRpcMessageKind::ProofRelease
        | StorageRpcMessageKind::ShardDelete
        | StorageRpcMessageKind::ShardAckDelete
        | StorageRpcMessageKind::BucketWriteReservationRelease
        | StorageRpcMessageKind::DirectPutCommitSnapshotLoad
        | StorageRpcMessageKind::DirectPutCommitCommandBuild
        | StorageRpcMessageKind::MultipartCompletionBarrierCommandBuild
        | StorageRpcMessageKind::ObjectStreamPutFinalizeSnapshotLoad
        | StorageRpcMessageKind::ObjectStreamPutCommitCommandBuild
        | StorageRpcMessageKind::ObjectStreamPartFinalizeSnapshotLoad
        | StorageRpcMessageKind::ObjectStreamPartCommitCommandBuild
        | StorageRpcMessageKind::ObjectMultipartCompleteCommandBuild
        | StorageRpcMessageKind::ObjectMultipartAbortCommandBuild
        | StorageRpcMessageKind::ObjectMultipartAuthorizedAbortCommandBuild
        | StorageRpcMessageKind::ObjectPayloadReclaimCommandBuild
        | StorageRpcMessageKind::ObjectMultipartCompletionStaleSourceLoad
        | StorageRpcMessageKind::ObjectMultipartAbortCleanupLoad
        | StorageRpcMessageKind::ObjectMultipartCompletionSnapshotLoad
        | StorageRpcMessageKind::ObjectMultipartCompletionPreflightLoad
        | StorageRpcMessageKind::ObjectStreamUploadBucketWriteReservationUpdate
        | StorageRpcMessageKind::BucketWriteDrainBegin
        | StorageRpcMessageKind::BucketWriteDrainClear
        | StorageRpcMessageKind::BucketWriteDrainClearExpired
        | StorageRpcMessageKind::BucketWriteDrainGet
        | StorageRpcMessageKind::BucketWriteDrainHeartbeat
        | StorageRpcMessageKind::BucketDeleteAttemptOutcomeRecord
        | StorageRpcMessageKind::BucketDeleteAttemptOutcomeGet
        | StorageRpcMessageKind::BucketDeleteFinalizeRoots
        | StorageRpcMessageKind::BucketDeleteBeginRoots
        | StorageRpcMessageKind::BucketDeleteFinalizeClaimGet
        | StorageRpcMessageKind::BucketDeleteFinalizeClaimAcquire
        | StorageRpcMessageKind::BucketDeleteFinalizeClaimRelease
        | StorageRpcMessageKind::BucketMarkDeletingCommandBuild
        | StorageRpcMessageKind::BucketWriteDrainExists
        | StorageRpcMessageKind::ObjectPayloadReclaimClaimRelease
        | StorageRpcMessageKind::LifecycleSweepClaimError
        | StorageRpcMessageKind::LifecycleSweepClaimRelease => {
            UnixStorageNodeRpcAdmissionClass::Completion
        }

        StorageRpcMessageKind::BucketMetadataControlCommandBuild => {
            UnixStorageNodeRpcAdmissionClass::StartWrite
        }
    }
}

pub(crate) fn listing_probe_admission_class(limit: u32) -> UnixStorageNodeRpcAdmissionClass {
    if limit <= 1 {
        UnixStorageNodeRpcAdmissionClass::Completion
    } else {
        UnixStorageNodeRpcAdmissionClass::List
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn test_admission(
        limit: usize,
        wait_timeout: Duration,
        control_wait_timeout: Duration,
    ) -> UnixStorageNodeRpcAdmission {
        UnixStorageNodeRpcAdmission::new_with_settings(UnixStorageNodeRpcAdmissionSettings {
            limit,
            wait_timeout,
            control_wait_timeout,
        })
    }

    #[test]
    fn unix_storage_node_rpc_admission_waits_for_released_capacity() {
        let admission = Arc::new(test_admission(
            1,
            Duration::from_secs(10),
            Duration::from_secs(10),
        ));
        let held = admission.try_acquire_for_test().unwrap();
        let worker = Arc::clone(&admission);
        let class = UnixStorageNodeRpcAdmissionClass::Control;
        let join = thread::spawn(move || worker.acquire(class));

        // Wait for a real waiter rather than a thread about to call acquire.
        let deadline = Instant::now() + Duration::from_secs(5);
        while admission.active.lock().unwrap().timing[class as usize].waiting == 0 {
            assert!(Instant::now() < deadline, "waiter did not register");
            thread::yield_now();
        }
        drop(held);
        let UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } = join.join().unwrap()
        else {
            panic!("admission timed out after capacity was released");
        };
        drop(permit);
        let t = admission.active.lock().unwrap().timing[class as usize];
        assert_eq!((t.waiting, t.waited, t.admitted, t.finished), (0, 1, 2, 2));
    }

    #[test]
    fn unix_storage_node_rpc_admission_times_out_under_sustained_overload() {
        let admission = Arc::new(test_admission(
            1,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let _held = admission.try_acquire_for_test().unwrap();

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::Control),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));
    }

    #[test]
    fn unix_storage_node_rpc_admission_rejects_expired_available_capacity() {
        let admission = Arc::new(test_admission(
            1,
            Duration::from_secs(1),
            Duration::from_secs(1),
        ));

        assert!(matches!(
            admission.acquire_with_kind_until(
                UnixStorageNodeRpcAdmissionClass::Control,
                StorageRpcMessageKind::Health,
                Instant::now(),
            ),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));
        assert_eq!(
            admission
                .active
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .total_sessions,
            0
        );
    }

    #[test]
    fn unix_storage_node_rpc_admission_splits_read_from_list_work() {
        let admission = Arc::new(test_admission(
            4,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let held_list = match admission.acquire(UnixStorageNodeRpcAdmissionClass::List) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("first list admission unexpectedly timed out")
            }
        };

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::List),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let read = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Read) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("read admission should not wait behind list cap")
            }
        };

        drop(read);
        drop(held_list);
    }

    #[test]
    fn unix_storage_node_rpc_admission_minimum_supports_nested_read_and_mixed_work() {
        let admission = Arc::new(test_admission(
            UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let held_read_handle = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Read) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should allow a held read-handle session")
            }
        };
        let shard_read = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Read) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should allow shard read while handle is held")
            }
        };
        let list = match admission.acquire(UnixStorageNodeRpcAdmissionClass::List) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should leave room for list work")
            }
        };
        let progress = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should leave room for progress work")
            }
        };
        let start_write = match admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should leave a start-write floor")
            }
        };
        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should preserve completion capacity")
            }
        };
        let control = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Control) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("minimum admission limit should preserve control capacity")
            }
        };

        drop(control);
        drop(completion);
        drop(start_write);
        drop(progress);
        drop(list);
        drop(shard_read);
        drop(held_read_handle);
    }

    #[test]
    fn object_payload_lease_saturation_preserves_minimum_rpc_admission_capacity() {
        let admission = Arc::new(test_admission(
            UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let mut broad_leases = Vec::new();
        for _ in 0..admission.object_payload_broad_admission_limit {
            let lease = match admission.acquire_object_payload_lease(LeaseKind::BroadSnapshot) {
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::Acquired(permit) => permit,
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut => {
                    panic!("broad object-payload lease admission timed out before its cap")
                }
            };
            broad_leases.push(lease);
            assert!(
                admission.active_session_count_for_test()
                    <= UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT
            );
        }
        assert!(matches!(
            admission.acquire_object_payload_lease(LeaseKind::BroadSnapshot),
            UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut
        ));

        let mut narrow_leases = Vec::new();
        while let Some(broad_lease) = broad_leases.pop() {
            let narrow_lease =
                match admission.acquire_object_payload_lease(LeaseKind::ShardLocations) {
                    UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::Acquired(permit) => permit,
                    UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut => {
                        panic!("broad lease must retain capacity for its shard-lease successor")
                    }
                };
            assert!(
                admission.active_session_count_for_test()
                    <= UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT
            );
            drop(broad_lease);
            narrow_leases.push(narrow_lease);
            assert!(matches!(
                admission.acquire_object_payload_lease(LeaseKind::BroadSnapshot),
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut
            ));
            assert!(
                admission.active_session_count_for_test()
                    <= UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT
            );
        }

        let final_narrow_lease =
            match admission.acquire_object_payload_lease(LeaseKind::ShardLocations) {
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::Acquired(permit) => permit,
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut => {
                    panic!("lease pool should admit a final direct narrow lease")
                }
            };
        narrow_leases.push(final_narrow_lease);
        assert!(matches!(
            admission.acquire_object_payload_lease(LeaseKind::ShardLocations),
            UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut
        ));

        let read_handle = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Read) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("narrow leases must retain capacity for read-handle handoff")
            }
        };
        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("lease and read-handle saturation must preserve completion capacity")
            }
        };
        let control = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Control) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("lease and read-handle saturation must preserve control capacity")
            }
        };

        assert_eq!(
            admission.active_session_count_for_test(),
            UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT
        );
        assert!(admission.try_acquire_for_test().is_none());

        drop(control);
        drop(completion);
        drop(read_handle);
        drop(narrow_leases);
        assert_eq!(admission.active_session_count_for_test(), 0);
    }

    #[test]
    fn direct_narrow_lease_saturation_preserves_read_handle_transition_capacity() {
        let admission = Arc::new(test_admission(
            UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let mut narrow_leases = Vec::new();
        for _ in 0..admission.object_payload_lease_limit {
            let lease = match admission.acquire_object_payload_lease(LeaseKind::ShardLocations) {
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::Acquired(permit) => permit,
                UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut => {
                    panic!("direct narrow lease admission timed out before its child cap")
                }
            };
            narrow_leases.push(lease);
        }
        assert!(matches!(
            admission.acquire_object_payload_lease(LeaseKind::ShardLocations),
            UnixStorageNodeObjectPayloadLeaseAdmissionAcquire::TimedOut
        ));

        let read_handle = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Read) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("direct narrow-lease saturation must preserve read-handle capacity")
            }
        };
        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("narrow-lease saturation must preserve completion capacity")
            }
        };
        let control = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Control) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("narrow-lease saturation must preserve control capacity")
            }
        };

        assert_eq!(
            admission.active_session_count_for_test(),
            UNIX_STORAGE_NODE_MIN_RPC_ADMISSION_LIMIT
        );
        assert!(admission.try_acquire_for_test().is_none());

        drop(control);
        drop(completion);
        drop(read_handle);
        drop(narrow_leases);
        assert_eq!(admission.active_session_count_for_test(), 0);
    }

    #[test]
    fn unix_storage_node_rpc_admission_biases_completion_over_new_starts() {
        let admission = Arc::new(test_admission(
            4,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let held_progress_a = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("first progress admission unexpectedly timed out")
            }
        };
        let held_progress_b = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("second progress admission unexpectedly timed out")
            }
        };
        let held_start = match admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("start-write floor admission unexpectedly timed out")
            }
        };

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("completion admission should use remaining capacity")
            }
        };

        drop(completion);
        drop(held_start);
        drop(held_progress_b);
        drop(held_progress_a);
    }

    #[test]
    fn unix_storage_node_rpc_admission_completion_progresses_when_start_write_is_saturated() {
        let admission = Arc::new(test_admission(
            4,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let held_progress_a = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("first progress admission unexpectedly timed out")
            }
        };
        let held_progress_b = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("second progress admission unexpectedly timed out")
            }
        };
        let held_start = match admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("start-write floor admission unexpectedly timed out")
            }
        };

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("completion helper admission should not wait behind start-write saturation")
            }
        };

        drop(completion);
        drop(held_start);
        drop(held_progress_b);
        drop(held_progress_a);
    }

    #[test]
    fn unix_storage_node_rpc_admission_completion_cannot_exhaust_start_write_floor() {
        let admission = Arc::new(test_admission(
            32,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let mut completions = Vec::new();
        for _ in 0..28 {
            let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
                UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
                UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                    panic!("completion admission unexpectedly timed out before its cap")
                }
            };
            completions.push(completion);
        }

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let start_write = match admission.acquire(UnixStorageNodeRpcAdmissionClass::StartWrite) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("completion saturation should preserve the start-write floor")
            }
        };

        drop(start_write);
        drop(completions);
    }

    #[test]
    fn unix_storage_node_rpc_admission_pending_envelopes_cannot_exhaust_completion() {
        let admission = Arc::new(test_admission(
            32,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let mut pending_envelopes = Vec::new();
        for _ in 0..14 {
            let pending_envelope = match admission.acquire_with_kind(
                UnixStorageNodeRpcAdmissionClass::Completion,
                StorageRpcMessageKind::MetadataCommandPendingEnvelope,
            ) {
                UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
                UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                    panic!("pending-envelope admission unexpectedly timed out before its cap")
                }
            };
            pending_envelopes.push(pending_envelope);
        }

        assert!(matches!(
            admission.acquire_with_kind(
                UnixStorageNodeRpcAdmissionClass::Completion,
                StorageRpcMessageKind::MetadataCommandPendingEnvelope,
            ),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let release = match admission.acquire_with_kind(
            UnixStorageNodeRpcAdmissionClass::Completion,
            StorageRpcMessageKind::BucketWriteReservationRelease,
        ) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("pending-envelope saturation should preserve completion capacity")
            }
        };

        drop(release);
        drop(pending_envelopes);
    }

    #[test]
    fn unix_storage_node_rpc_admission_progress_cannot_consume_completion_reserve() {
        let admission = Arc::new(test_admission(
            4,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
        let held_progress_a = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("first progress admission unexpectedly timed out")
            }
        };
        let held_progress_b = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("second progress admission unexpectedly timed out")
            }
        };
        let held_progress_c = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("third progress admission unexpectedly timed out")
            }
        };

        assert!(matches!(
            admission.acquire(UnixStorageNodeRpcAdmissionClass::Progress),
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. }
        ));

        let completion = match admission.acquire(UnixStorageNodeRpcAdmissionClass::Completion) {
            UnixStorageNodeRpcAdmissionAcquire::Acquired { permit, .. } => permit,
            UnixStorageNodeRpcAdmissionAcquire::TimedOut { .. } => {
                panic!("completion admission should use reserved capacity")
            }
        };

        drop(completion);
        drop(held_progress_c);
        drop(held_progress_b);
        drop(held_progress_a);
    }

    #[test]
    fn shard_write_uses_progress_admission_class() {
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::ShardWrite),
            UnixStorageNodeRpcAdmissionClass::Progress
        );
    }

    #[test]
    fn listing_probe_admission_class_reserves_single_row_emptiness_probes() {
        assert_eq!(
            listing_probe_admission_class(1),
            UnixStorageNodeRpcAdmissionClass::Completion
        );
        assert_eq!(
            listing_probe_admission_class(2),
            UnixStorageNodeRpcAdmissionClass::List
        );
    }

    #[test]
    fn metadata_command_critical_section_uses_completion_admission_class() {
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::MetadataCommandPgLockAcquire),
            UnixStorageNodeRpcAdmissionClass::Completion
        );
    }

    #[test]
    fn direct_put_commit_rpcs_use_completion_admission_class() {
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::DirectPutCommitSnapshotLoad),
            UnixStorageNodeRpcAdmissionClass::Completion
        );
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::DirectPutCommitCommandBuild),
            UnixStorageNodeRpcAdmissionClass::Completion
        );
    }

    #[test]
    fn ordinary_object_mutation_command_builds_do_not_use_control_reserve() {
        for kind in [
            StorageRpcMessageKind::ObjectMetadataPutCommandBuild,
            StorageRpcMessageKind::ObjectDeleteCurrentCommandBuild,
            StorageRpcMessageKind::ObjectDeleteSpecificCommandBuild,
            StorageRpcMessageKind::ObjectInsertDeleteMarkerCommandBuild,
        ] {
            assert_eq!(
                storage_rpc_admission_class(kind),
                UnixStorageNodeRpcAdmissionClass::StartWrite
            );
        }
    }

    #[test]
    fn context_sensitive_helper_rpcs_default_to_start_write_admission_class() {
        for kind in [
            StorageRpcMessageKind::ObjectVersionNext,
            StorageRpcMessageKind::BucketWriteReservationAcquire,
            StorageRpcMessageKind::MetadataCommandNextId,
        ] {
            assert_eq!(
                storage_rpc_admission_class(kind),
                UnixStorageNodeRpcAdmissionClass::StartWrite
            );
        }
    }

    #[test]
    fn read_support_rpcs_use_read_admission_class() {
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::ObjectReadAuthSubjectLoad),
            UnixStorageNodeRpcAdmissionClass::Read
        );
        assert_eq!(
            storage_rpc_admission_class(StorageRpcMessageKind::ObjectReadSnapshotLoad),
            UnixStorageNodeRpcAdmissionClass::Read
        );
    }

    #[test]
    fn multipart_listing_support_uses_list_admission_class() {
        assert_eq!(
            storage_rpc_admission_class(
                StorageRpcMessageKind::ObjectMultipartInProgressUploadForListingLoad
            ),
            UnixStorageNodeRpcAdmissionClass::List
        );
    }
}
