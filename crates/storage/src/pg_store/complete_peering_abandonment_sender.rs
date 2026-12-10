// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The candidate sender holds the original exact all-member abandonment
//! history and the separate Peering nomination. Confirmations are read
//! observations, not authorization to install or to release anything.
use super::*;
use crate::control_plane::{ClusterControlSnapshot, PeeringAbandonmentDestination};
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::storage_rpc::StorageRpcOperationDeadline;
use crate::types::AdmittedRouteEffectFence;
use std::time::Duration;

struct PeerRead<'a> {
    client: &'a UnixStorageNodeClient,
    confirmed: bool,
}

#[must_use = "keep the exact source, nomination and confirmation history together"]
pub(in crate::node_runtime::pg_store) struct NominatedPartPreflight<'route, 'authority> {
    source: CompleteAbandonmentHandoff<'route>,
    nomination: &'authority PeeringAbandonmentDestination<'authority>,
    peers: Vec<PeerRead<'route>>,
    prefix: MetadataCommandReplicaState,
    cutoff: StorageRpcOperationDeadline,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

fn mismatch(operation: &'static str) -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch { operation }
}

impl<'route> CompleteAbandonmentHandoff<'route> {
    pub(in crate::node_runtime::pg_store) fn nominate_part_preflight<'authority>(
        self,
        nomination: &'authority PeeringAbandonmentDestination<'authority>,
    ) -> Result<NominatedPartPreflight<'route, 'authority>, (Box<Self>, StoreError)> {
        let prepare = || {
            let fanout = &self.owner.owner;
            fanout.require_authority()?;
            let route = &fanout.route;
            let id = self.id();
            let now = crate::clock::current_time_millis();
            let (report, tip, epoch, valid_until) = nomination
                .require_source_member(route.primary(), id.pg_id(), now)
                .map_err(|_| mismatch("Peering abandonment nomination source"))?;
            let pending = report.pending();
            if report.reporting_node_id() != route.primary()
                || pending.cluster_epoch() != id.cluster_epoch()
                || pending.log_index() != id.log_index().get()
            {
                return Err(mismatch("Peering abandonment nomination report"));
            }
            route.require_command(id, pending.command_checksum(), pending.command_sha256())?;
            let PublicationSource::Inspected(evidence) = &fanout.sender.source else {
                return Err(mismatch(
                    "Peering abandonment requires inspected finalizer custody",
                ));
            };
            if !evidence.pending.as_ref().is_some_and(|(context, started)| {
                !started && context.is_reported_upload_part_finalization()
            }) {
                return Err(mismatch(
                    "Peering abandonment requires the exact unstarted finalizer",
                ));
            }
            let prefix = MetadataCommandReplicaState {
                cluster_epoch: id.cluster_epoch(),
                applied_log_index: tip.applied_log_index(),
                applied_log_hash: tip.applied_log_hash(),
                state_digest: tip.state_digest(),
            };
            let captured = fanout.captured_deadline();
            let cutoff = StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: captured.portable.portable_wall_valid_until_ms.min(
                    valid_until.saturating_sub(
                        crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS,
                    ),
                ),
            };
            let fence = AdmittedRouteEffectFence::bind_portable(
                epoch,
                valid_until,
                cutoff.portable_wall_valid_until_ms,
            );
            let start = Instant::now();
            let deadline = start
                .checked_add(Duration::from_millis(
                    fence
                        .deadline()
                        .expect("bounded nomination")
                        .local_valid_until_monotonic_ms()
                        .saturating_sub(crate::clock::monotonic_time_millis()),
                ))
                .unwrap_or(start)
                .min(captured.local);
            let request = fanout
                .sender
                .source
                .request(route.primary())
                .map_err(|_| mismatch("Peering abandonment source encoding"))?;
            route.require_command(
                request.id(),
                request.checksum_crc64(),
                request.command_sha256(),
            )?;
            let mut peers = Vec::new();
            for client in route.peering_abandonment_clients(nomination)? {
                nomination
                    .require_source_member(client.node_id(), id.pg_id(), now)
                    .map_err(|_| mismatch("Peering abandonment nominated cohort member"))?;
                peers.push(PeerRead {
                    client,
                    confirmed: false,
                });
            }
            fence.require_valid_for(epoch)?;
            if Instant::now() >= deadline {
                return Err(StoreError::OperationDeadlineExceeded {
                    context: "prepare nominated Peering abandonment inspection",
                });
            }
            Ok((peers, prefix, cutoff, deadline, fence))
        };
        match prepare() {
            Ok((peers, prefix, cutoff, deadline, fence)) => Ok(NominatedPartPreflight {
                source: self,
                nomination,
                peers,
                prefix,
                cutoff,
                deadline,
                fence,
            }),
            Err(error) => Err((Box::new(self), error)),
        }
    }
}

impl NominatedPartPreflight<'_, '_> {
    fn require_live(&self) -> Result<(), StoreError> {
        self.source.require_valid()?;
        self.fence.require_valid_for(self.fence.cluster_epoch())?;
        if Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "nominated Peering abandonment inspection",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn inspect_all(
        &mut self,
        current: &ClusterControlSnapshot,
    ) -> Result<(), StoreError> {
        self.require_live()?;
        self.nomination
            .require_current(current, crate::clock::current_time_millis())
            .map_err(|_| mismatch("Peering abandonment destination changed before inspection"))?;
        for index in 0..self.peers.len() {
            self.require_live()?;
            let read = &self.peers[index];
            if !read.confirmed {
                // Regenerate only one member's bound bytes at a time. Both
                // the underlying command and the encoded cutoff are fixed.
                let payload = self
                    .source
                    .owner
                    .owner
                    .sender
                    .source
                    .request(read.client.node_id())
                    .and_then(|request| {
                        request.encode_peering_abandonment_read(
                            self.fence.cluster_epoch(),
                            self.prefix,
                            self.cutoff,
                        )
                    })
                    .map_err(|_| mismatch("Peering abandonment inspection encoding"))?;
                self.require_live()?;
                read.client
                    .inspect_peering_abandonment_until(payload, self.deadline)?;
                self.require_live()?;
                self.peers[index].confirmed = true;
            }
        }
        Ok(())
    }
}
