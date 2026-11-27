// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installation rederives session, owner and snapshot bindings in the slot's
//! transaction. Only a receiver preparation (or exact durable slot) authenticates
//! the generated command, including its timestamp; reassembly alone cannot.
use super::*;
use crate::node_runtime::pg_store::command_log::PendingInstallationTransaction;
use crate::storage_rpc::complete_stream_part_install as install;

#[cfg(test)]
type PreflightHook = Box<dyn FnOnce(&PgStore)>;
#[cfg(test)]
thread_local! {
    static AFTER_PREFLIGHT: std::cell::RefCell<Option<PreflightHook>> = const { std::cell::RefCell::new(None) };
}

pub(in crate::node_runtime::pg_store) struct RemoteStreamPartInstallation<'a, 'wire> {
    preparation: &'a RemoteStreamPartPreparationQuery<'wire>,
    authority: &'a RemoteStreamPartSnapshotAuthority<'a, 'wire>,
    bytes: &'a [u8],
    context: &'a ContextualCommand,
    encoded: &'a super::super::carrier::EncodedContextualCommand<'a>,
}

impl RemoteStreamPartInstallation<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn require_context(
        &self,
        transaction: &PendingInstallationTransaction<'_>,
        node: u32,
        topology: &PgTopology,
        context: &ContextualCommand,
    ) -> Result<(), crate::StoreError> {
        let pg = transaction.store();
        transaction.require_store(pg)?;
        if !std::ptr::eq(context, self.context) {
            return Err(crate::StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream UploadPart installation exact decoded command",
            });
        }
        let preparation = self.preparation;
        let query = preparation.snapshot_query();
        self.authority.require_installation(pg, query, self.bytes)?;
        if !self
            .authority
            .matches_prepared_command(preparation.bytes, self.encoded.command_sha256())
            && !transaction.contains_exact_complete_command(node, self.encoded)?
        {
            return Err(crate::StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "remote stream UploadPart installation lacks receiver-minted preparation",
            });
        }
        let validate = || -> Result<(), Error> {
            let route = query.route();
            let Input::Ordinary(command) = &context.input else {
                return Err(Error::Window(
                    "stream UploadPart terminal ordinary context".into(),
                ));
            };
            let MetadataCommandPayload::CommitStreamPart(commit) = command.payload() else {
                return Err(Error::Window("stream UploadPart terminal payload".into()));
            };
            let max = pg.max_metadata_command_log_index(route.epoch)?;
            let state = pg.metadata_command_replica_state()?;
            if node != route.node.as_u32()
                || topology != query.topology()
                || context.topology != *topology
                || command.id().pg_id() != route.pg
                || command.id().cluster_epoch() != route.epoch
                || Some(command.id().log_index().get()) != max.checked_add(1)
                || state != query.prefix()
                || state.cluster_epoch != route.epoch
                || state.applied_log_index != max
            {
                return Err(Error::Window(
                    "stream UploadPart terminal route/index/prefix".into(),
                ));
            }
            let window = query.installation_window(transaction, self.authority, self.bytes)?;
            let snapshot =
                window.stream_part_finalize_snapshot(pg, route.node, query.expected())?;
            if wire::snapshot_digest(&snapshot).map_err(|e| Error::Window(e.to_string()))?
                != preparation.request.snapshot_sha256
            {
                return Err(Error::Window(
                    "stream UploadPart terminal snapshot changed".into(),
                ));
            }
            let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                snapshot.auth_snapshot.session.target
            else {
                return Err(Error::Window("stream UploadPart terminal target".into()));
            };
            let input = crate::StreamPartFinalizeInput {
                upload_id: &snapshot.auth_snapshot.upload.upload_id,
                session_id: &snapshot.auth_snapshot.session.session_id,
                part_number,
                total_size: preparation.request.total_size,
                payload_crc64: preparation.request.payload_crc64,
            };
            let mut expected = window.stream_part_terminal_command(
                &snapshot,
                &input,
                preparation.request.checksum.as_ref(),
                &preparation.request.proof,
                route.epoch,
            )?;
            // Equality below validates the reloaded state, not timestamp origin.
            // The retained receiver identity (or exact durable slot) above is
            // what authenticates the storage-generated timestamp.
            expected.part.last_modified = commit.part.last_modified;
            if **commit != expected {
                return Err(Error::Window(
                    "stream UploadPart terminal command changed".into(),
                ));
            }
            Ok(())
        };
        validate().map_err(|_| crate::StoreError::RouteCapabilitySubjectMismatch {
            operation: "remote stream UploadPart installation retained preparation",
        })?;
        context.require_stream_part_terminal_installation(pg)
    }
}

impl RemoteStreamPartPreparationQuery<'_> {
    #[cfg(test)]
    pub(in crate::node_runtime) fn test_after_install_preflight(
        hook: impl FnOnce(&PgStore) + 'static,
    ) {
        AFTER_PREFLIGHT.with(|slot| assert!(slot.borrow_mut().replace(Box::new(hook)).is_none()));
    }
    pub(in crate::node_runtime) fn install_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
        bytes: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let (deadline, fence) = authority.require_installation(pg, self.snapshot_query(), bytes)?;
        let request = install::decode_request(bytes).map_err(|e| Error::Window(e.to_string()))?;
        if request.preparation != self.bytes {
            return Err(Error::Window(
                "stream UploadPart installation preparation identity".into(),
            ));
        }
        let context = ContextualCommand::decode_command(
            request.command.command,
            request.command.checksum,
            self.snapshot.topology(),
        )
        .map_err(|e| Error::Window(e.to_string()))?;
        let encoded = context
            .encode_command()
            .map_err(|e| Error::Window(e.to_string()))?;
        // Bounded preflight owns its read snapshot. All mutable command inputs
        // are reloaded again by the opaque proof inside the slot transaction.
        self.snapshot.validated_window(pg, authority)?;
        #[cfg(test)]
        if let Some(hook) = AFTER_PREFLIGHT.with(|slot| slot.borrow_mut().take()) {
            hook(pg);
        }
        let proof = RemoteStreamPartInstallation {
            preparation: self,
            authority,
            bytes,
            context: &context,
            encoded: &encoded,
        };
        pg.try_insert_complete_pending_with_direct_proof(
            self.snapshot.route().node.as_u32(),
            &encoded,
            self.snapshot.topology(),
            fence,
            Some(deadline),
            Some(super::super::DirectInstallationCheck::RemoteStreamPart(
                &proof,
            )),
        )
        .map_err(|e| Error::Store(e.into_source()))?;
        install::confirmation(bytes).map_err(|e| Error::Window(e.to_string()))
    }
}
