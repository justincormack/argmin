// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One combined read/preparation RPC, with validation before request custody.
//! Keep the reply's invalidation guard armed across decoding, the logical
//! callback and all deadline checks; rejection/unwind cannot leave a reusable
//! session with an inaccessible receiver preparation.
use super::*;
use crate::node_runtime::pg_store::{StreamIntroductionError, StreamIntroductionRequestSnapshot};
use crate::storage_rpc::complete_stream_introduction_decision as decision_wire;

impl<'a> CompleteFanoutRoute<'a> {
    pub(in crate::node_runtime) fn prepare_stream_introduction_decision_if<T, E>(
        &'a self,
        client: &'a UnixStorageNodeClient,
        session: &'a UnixStorageNodeMetadataCommandSession,
        inputs: (&CreateStreamUploadReq, Option<u64>),
        proof: &BucketWriteReservationProof,
        deadline: Instant,
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<Result<(RemoteStreamIntroductionPreparation<'a>, T), E>, StreamIntroductionError>
    {
        self.prepare_stream_introduction_decision_bounded(
            client,
            session,
            inputs,
            (proof, None),
            (
                deadline,
                StorageRpcOperationDeadline::from_instant(deadline),
            ),
            decide,
        )
    }

    pub(in crate::node_runtime::pg_store::payload_staging::stream_introduction) fn prepare_stream_introduction_decision_bounded<
        T,
        E,
    >(
        &'a self,
        client: &'a UnixStorageNodeClient,
        session: &'a UnixStorageNodeMetadataCommandSession,
        inputs: (&CreateStreamUploadReq, Option<u64>),
        (proof, authorized_upload): (
            &BucketWriteReservationProof,
            Option<&crate::MultipartUploadRecord>,
        ),
        (deadline, cutoff): (Instant, StorageRpcOperationDeadline),
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<Result<(RemoteStreamIntroductionPreparation<'a>, T), E>, StreamIntroductionError>
    {
        let (logical, cleanup_after) = inputs;
        let deadline = self.window_confirmation_deadline(client, deadline)?;
        if self.topology().object_pg_for(&logical.bucket, &logical.key) != self.pg_id().get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction decision admitted object PG",
            }
            .into());
        }
        let (deadline, cutoff) = self.intersect_deadline(
            deadline,
            StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: cutoff.portable_wall_valid_until_ms.min(
                    StorageRpcOperationDeadline::from_instant(deadline)
                        .portable_wall_valid_until_ms,
                ),
            },
        );
        let deadline = deadline.min(cutoff.local_deadline());
        let input = decision_wire::Request {
            route: complete_settled_prefix::Request {
                node: self.primary(),
                epoch: self.epoch(),
                pg: self.pg_id(),
                topology: complete_settled_prefix::topology_digest(self.topology()),
                deadline: cutoff,
            },
            logical: logical.clone(),
            cleanup_after,
            proof: proof.clone(),
        };
        let invalid = |e: String| StagingWindowConfirmationError::Window(e);
        let encoded = decision_wire::encode_request(&input).map_err(|e| invalid(e.to_string()))?;
        let identity = session.identity();
        let held = session.borrow_complete_primary(client, self.pg_id(), self.epoch(), deadline)?;
        self.require_valid()?;
        let reply = held.prepare_stream_introduction_decision(&encoded)?;
        let decoded = encoded
            .decode_response(reply.bytes())
            .map_err(|e| invalid(e.to_string()))?;
        crate::cluster::StreamIntroductionScope::require_authorized_upload(
            authorized_upload,
            match &decoded.snapshot {
                decision_wire::Snapshot::UploadPart(upload) => Some(upload),
                decision_wire::Snapshot::PutObject(_) => None,
            },
        )?;
        let request = wire::Request {
            route: input.route,
            logical: input.logical,
            cleanup_after,
            proof: input.proof,
            precondition: decoded.snapshot.precondition(),
        };
        let context = ContextualCommand::decode_command(
            decoded.prepared.command.command,
            decoded.prepared.command.checksum,
            self.topology(),
        )
        .map_err(|e| invalid(e.to_string()))?;
        let first_append = context
            .capture_remote_first_append(
                request,
                decoded.prepared.cutoff.portable_wall_valid_until_ms,
            )
            .map_err(|e| invalid(e.to_string()))?;
        let canonical = context
            .encode_command()
            .map_err(|e| invalid(e.to_string()))?;
        if canonical.bytes() != decoded.prepared.command.command
            || canonical.command_sha256() != decoded.prepared.command_sha256
        {
            return Err(invalid("noncanonical stream introduction decision reply".into()).into());
        }
        let recovery = RemoteIntroductionRecoveryIdentity {
            id: context.id(),
            sha256: decoded.prepared.command_sha256,
            proof: proof.clone(),
        };
        drop(canonical);
        let cutoff = decoded.prepared.cutoff;
        let deadline = deadline.min(cutoff.local_deadline());
        self.window_confirmation_deadline(client, deadline)?;
        let view = match &decoded.snapshot {
            decision_wire::Snapshot::PutObject(current) => {
                StreamIntroductionRequestSnapshot::PutObject {
                    current: current.as_ref(),
                }
            }
            decision_wire::Snapshot::UploadPart(upload) => {
                let StreamUploadTarget::UploadPart { part_number, .. } = logical.target else {
                    return Err(invalid("stream introduction decision target".into()).into());
                };
                StreamIntroductionRequestSnapshot::UploadPart {
                    upload,
                    part_number,
                }
            }
        };
        // Logical validation must not do IO or reenter the held session. The
        // receiver no longer holds its PG mutex/SQLite snapshot here.
        let value = match decide(view) {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        };
        let response = decoded.preparation_response.to_vec();
        let request = decoded.preparation;
        self.window_confirmation_deadline(client, deadline)?;
        session.require_identity(&identity)?;
        AdmittedRouteEffectFence::bind_portable(
            self.epoch(),
            cutoff.portable_wall_valid_until_ms,
            cutoff.portable_wall_valid_until_ms,
        )
        .require_valid_for(self.epoch())?;
        drop(reply.finish_validation()?);
        Ok(Ok((
            RemoteStreamIntroductionPreparation {
                submission: context.into_submission(),
                binding: RemoteStreamIntroductionBinding {
                    route: self,
                    client,
                    session,
                    identity,
                    request,
                    response,
                    deadline,
                    cutoff,
                    first_append,
                    recovery,
                },
            },
            value,
        )))
    }
}
