// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One storage-owned capture algorithm; both adapters retain actual admission.
//! The private trait cannot be implemented or replaced by a caller callback.
use super::*;
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::node_runtime::pg_store::CompleteSettledPrefixError;
use crate::node_runtime::server::RemoteStreamIntroductionAuthority;

pub(super) struct Core {
    pub(super) context: ContextualCommand,
    pub(super) fence: AdmittedRouteEffectFence,
    pub(super) deadline: Instant,
    pub(super) cutoff: StorageRpcOperationDeadline,
}
trait Authority {
    fn require_store(&self, pg: &PgStore) -> Result<(), StoreError>;
    fn environment(&self) -> Result<Environment<'_>, StoreError>;
}
struct Environment<'a> {
    topology: &'a crate::PgTopology,
    placement: PayloadPlacementInput<'a>,
    node: crate::NodeId,
    pg: crate::PgId,
    epoch: crate::ClusterEpoch,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}
impl Authority for StreamIntroductionAuthority<'_, '_, '_> {
    fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        StreamIntroductionAuthority::require_store(self, pg)
    }
    fn environment(&self) -> Result<Environment<'_>, StoreError> {
        let s = self.section();
        Ok(Environment {
            topology: s.runtime()?.pg_topology(),
            placement: s.staging_placement()?,
            node: s.node_id(),
            pg: s.pg_id(),
            epoch: s.epoch(),
            fence: s.staging_capture_fence()?,
            deadline: s.deadline(),
        })
    }
}
impl Authority for RemoteStreamIntroductionAuthority<'_> {
    fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        self.require_capture(pg)
    }
    fn environment(&self) -> Result<Environment<'_>, StoreError> {
        let r = self.route();
        Ok(Environment {
            topology: self.topology(),
            placement: self.placement(),
            node: r.node,
            pg: r.pg,
            epoch: r.epoch,
            fence: self.fence(),
            deadline: self.deadline(),
        })
    }
}
impl Core {
    pub(super) fn require_valid(
        &self,
        epoch: crate::ClusterEpoch,
    ) -> Result<(), StreamIntroductionError> {
        self.fence.require_valid_for(epoch)?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction capture cutoff",
            }
            .into());
        }
        Ok(())
    }
    pub(super) fn embedded(
        authority: &StreamIntroductionAuthority<'_, '_, '_>,
        pg: &PgStore,
        request: &CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &BucketWriteReservationProof,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<Self, StreamIntroductionError> {
        Self::capture(
            authority,
            pg,
            request,
            precondition,
            cleanup_after,
            proof,
            #[cfg(test)]
            hook,
        )
    }
    pub(super) fn remote(
        authority: &RemoteStreamIntroductionAuthority<'_>,
        pg: &PgStore,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<
        (
            Self,
            crate::storage_rpc::complete_stream_introduction::Request,
            Option<crate::storage_rpc::complete_stream_introduction_decision::Snapshot>,
        ),
        StreamIntroductionError,
    > {
        use crate::node_runtime::server::StreamIntroductionCaptureRequest;
        use crate::storage_rpc::{
            complete_stream_introduction as wire, complete_stream_introduction_decision as decision,
        };
        let (r, facts) = match authority.request() {
            StreamIntroductionCaptureRequest::Exact(request) => (request.clone(), None),
            StreamIntroductionCaptureRequest::Decision(request) => {
                authority.require_capture(pg)?;
                if authority
                    .topology()
                    .object_pg_for(&request.logical.bucket, &request.logical.key)
                    != request.route.pg.get()
                {
                    return Err(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "stream introduction decision object PG",
                    }
                    .into());
                }
                let inspect = || {
                    pg.inspect_complete_settled_prefix(
                        request.route.node.as_u32(),
                        request.route.epoch,
                        authority.topology(),
                    )
                };
                let read = match inspect() {
                    Err(CompleteSettledPrefixError::ValidationRequired) => {
                        // A decision RPC is an explicit, admitted reinspection.
                        // Noncanonical writes (including shard acknowledgements)
                        // can leave the prefix cold even after exact retirement.
                        // Keep validation read-only and within the original
                        // receiver-local fence and portable request cutoff.
                        authority.require_capture(pg)?;
                        pg.validate_complete_direct_reinspection_prefix(
                            request.route.node,
                            request.route.epoch,
                            authority.topology(),
                            authority.deadline(),
                            authority.fence(),
                        )
                        .map_err(StagingWindowConfirmationError::from)?;
                        authority.require_capture(pg)?;
                        inspect()
                    }
                    result => result,
                }
                .map_err(StagingWindowConfirmationError::from)?;
                let facts = (|| -> Result<decision::Snapshot, StreamIntroductionError> {
                    match &request.logical.target {
                        StreamUploadTarget::PutObject => match pg
                            .get_object_meta(&request.logical.bucket, &request.logical.key)
                        {
                            Ok(object) => Ok(decision::Snapshot::PutObject(Some(object))),
                            Err(MetadataError::ObjectNotFound) => {
                                Ok(decision::Snapshot::PutObject(None))
                            }
                            Err(error) => Err(error.into()),
                        },
                        StreamUploadTarget::UploadPart { upload_id, .. } => {
                            let upload = pg.get_multipart_upload(upload_id)?;
                            if upload.bucket != request.logical.bucket
                                || upload.key != request.logical.key
                                || upload.state != UploadState::InProgress
                            {
                                return Err(MetadataError::NoSuchUpload {
                                    upload_id: upload_id.to_string(),
                                }
                                .into());
                            }
                            Ok(decision::Snapshot::UploadPart(upload))
                        }
                    }
                })();
                read.finish()
                    .map_err(StagingWindowConfirmationError::from)?;
                authority.require_capture(pg)?;
                let facts = facts?;
                let logical = wire::Request {
                    route: request.route,
                    logical: request.logical.clone(),
                    cleanup_after: request.cleanup_after,
                    proof: request.proof.clone(),
                    precondition: facts.precondition(),
                };
                (logical, Some(facts))
            }
        };
        let precondition = match &r.precondition {
            crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition::PutObjectNoCurrentCheck {} =>
                CreateStreamUploadPrecondition::PutObjectNoCurrentCheck {},
            crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition::PutObject { expected_current } =>
                CreateStreamUploadPrecondition::PutObject { expected_current: expected_current.as_ref() },
            crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition::UploadPart { expected_upload } =>
                CreateStreamUploadPrecondition::UploadPart { expected_upload },
        };
        let core = Self::capture(
            authority,
            pg,
            &r.logical,
            &precondition,
            r.cleanup_after,
            &r.proof,
            #[cfg(test)]
            hook,
        )?;
        Ok((core, r, facts))
    }
    fn capture(
        authority: &impl Authority,
        pg: &PgStore,
        request: &CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &BucketWriteReservationProof,
        #[cfg(test)] mut hook: impl FnMut(&'static str),
    ) -> Result<Self, StreamIntroductionError> {
        let invalid = |why: &str| {
            StreamIntroductionError::Confirmation(StagingWindowConfirmationError::Window(
                why.into(),
            ))
        };
        authority.require_store(pg)?;
        let env = authority.environment()?;
        let topology = env.topology;
        let fence = env.fence;
        let operation = match request.target {
            StreamUploadTarget::PutObject => PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
            StreamUploadTarget::UploadPart { .. } => {
                UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            }
        };
        if topology.object_pg_for(&request.bucket, &request.key) != env.pg.get()
            || !proof.matches_exact_mutation_subject(
                env.epoch,
                &request.bucket,
                operation,
                Some(request.key.as_str()),
            )
        {
            return Err(invalid("stream introduction scoped subject/proof"));
        }
        pg.require_live_allocation_lifetime()?;
        let snapshot = pg
            .inspect_complete_settled_prefix(env.node.as_u32(), env.epoch, topology)
            .map_err(StagingWindowConfirmationError::from)?;
        match (&request.target, precondition) {
            (
                StreamUploadTarget::PutObject,
                CreateStreamUploadPrecondition::PutObject { expected_current },
            ) => {
                let current = match pg.get_object_meta(&request.bucket, &request.key) {
                    Ok(current) => Some(current),
                    Err(MetadataError::ObjectNotFound) => None,
                    Err(error) => return Err(error.into()),
                };
                if current.as_ref() != *expected_current {
                    return Err(ObjectPgActionError::StaleObjectReadSubject.into());
                }
            }
            (
                StreamUploadTarget::PutObject,
                CreateStreamUploadPrecondition::PutObjectNoCurrentCheck {},
            ) => {}
            (
                StreamUploadTarget::UploadPart { upload_id, .. },
                CreateStreamUploadPrecondition::UploadPart { expected_upload },
            ) => {
                let upload = pg.get_multipart_upload(upload_id)?;
                if upload.bucket != request.bucket
                    || upload.key != request.key
                    || upload.state != UploadState::InProgress
                    || &upload != *expected_upload
                {
                    return Err(MetadataError::NoSuchUpload {
                        upload_id: upload_id.to_string(),
                    }
                    .into());
                }
            }
            _ => {
                return Err(ObjectPgActionError::InvalidRequest {
                    reason: "create stream upload precondition does not match target".into(),
                }
                .into())
            }
        }
        let generation = pg.next_generation_id(&request.bucket, &request.key)?;
        let index = pg
            .max_metadata_command_log_index(env.epoch)?
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or_else(|| invalid("stream introduction command index exhausted"))?;
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(env.epoch, env.pg, index),
            MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline_and_issuer(
                    request.clone(), generation, crate::clock::current_time_millis(), cleanup_after,
                    proof.clone(), pg.stream_allocation_issuer(env.node)?,
                ))));
        #[cfg(test)]
        hook("before capture");
        authority.require_store(pg)?;
        let candidate = capture::StagingCapture {
            topology,
            placement: env.placement,
            effect_fence: fence,
        }
        .introduction_candidate(pg, env.node, command, proof)
        .map_err(|error| invalid(&error.to_string()))?;
        let cutoff_ms = candidate
            .introduction_cutoff_ms()
            .map_err(|error| invalid(&error.to_string()))?;
        let cutoff = StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: cutoff_ms,
        };
        #[cfg(test)]
        hook("after window capture");
        let fence = fence.intersect(AdmittedRouteEffectFence::bind_portable(
            env.epoch, cutoff_ms, cutoff_ms,
        ))?;
        let deadline = env.deadline.min(cutoff.local_deadline());
        let context = ContextualCommand::from_described(candidate);
        context
            .observe_pending_inventory_in_open_transaction(pg, topology)
            .map_err(|error| invalid(&error.to_string()))?;
        snapshot
            .finish()
            .map_err(StagingWindowConfirmationError::from)?;
        #[cfg(test)]
        hook("after snapshot");
        authority.require_store(pg)?;
        pg.require_live_allocation_lifetime()?;
        let result = Self {
            context,
            fence,
            deadline,
            cutoff,
        };
        result.require_valid(env.epoch)?;
        Ok(result)
    }
}
