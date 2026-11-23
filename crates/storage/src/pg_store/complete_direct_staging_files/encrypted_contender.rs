// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Capture one exact contender without detaching this request's encrypted
//! payload, original deadline or accounting.
use super::*;
use crate::node_runtime::engine::EmbeddedPublicationAuthority;
use crate::node_runtime::pg_store::{
    CompletePendingEvidence, CompletePendingRequest, CompletePublicationRequest, PgStore,
};

#[path = "encrypted_contender_drain.rs"]
mod drain;
pub(super) use drain::DirectContenderDrainFailure;

#[must_use]
pub(in crate::node_runtime) struct DirectContenderInspection<'route> {
    payload: AcknowledgedEncryptedDirectPayload<'route>,
    contender: CompletePendingEvidence,
}

impl<'route> AcknowledgedEncryptedDirectPayload<'route> {
    fn require_contender_capture(&self) -> Result<(), Error> {
        if self.reinspect_prefix {
            return Err(Error::Window(
                "direct PUT must reinspect the winner before another contender".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn inspect_contender_remote(
        mut self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<DirectContenderInspection<'route>, StagingFileHandoffFailure<Self>> {
        let result = (|| {
            self.require_contender_capture()?;
            self.work.begin_attempt()?;
            let permit = DirectStagingPreparation {
                custody: &self.custody,
            };
            permit.require_valid()?;
            let expected = self.custody.preparation_session.as_ref().ok_or_else(|| {
                Error::Window("direct contender has no bound primary session".into())
            })?;
            session.require_identity(expected)?;
            let writer = self.custody.writer();
            writer
                .window
                .terminal
                .owner
                .require_primary(client, session)?;
            let mut held = session.borrow_complete_primary(
                client,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                self.work.bounds().0,
            )?;
            held.inspect_direct_contender(client, &permit)
        })();
        match result {
            Ok(contender) => Ok(DirectContenderInspection {
                payload: self,
                contender,
            }),
            Err(error) => Err(StagingFileHandoffFailure::new(self, error)),
        }
    }

    pub(in crate::node_runtime) fn inspect_contender_embedded(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<DirectContenderInspection<'route>, StagingFileHandoffFailure<Self>> {
        if let Err(error) = self.require_contender_capture() {
            return Err(StagingFileHandoffFailure::new(self, error));
        }
        if let Err(error) = self.work.begin_attempt() {
            return Err(StagingFileHandoffFailure::new(self, error.into()));
        }
        let permit = DirectStagingPreparation {
            custody: &self.custody,
        };
        match section.inspect_direct_contender(&permit) {
            Ok(contender) => Ok(DirectContenderInspection {
                payload: self,
                contender,
            }),
            Err(error) => Err(StagingFileHandoffFailure::new(self, error)),
        }
    }
}

impl<'route> DirectContenderInspection<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_attempts(&self) -> usize {
        self.payload.work.test_attempts()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_contender_bytes(&self) -> Option<Vec<u8>> {
        self.contender
            .context()
            .map(|context| context.encode_command().unwrap().bytes().to_vec())
    }

    pub(in crate::node_runtime) fn contender_id(&self) -> Option<MetadataCommandId> {
        self.contender.id()
    }

    pub(in crate::node_runtime) fn publication_started(&self) -> bool {
        self.contender.publication_started()
    }

    /// Clear is an observation, not installation authority. Snapshot inspection,
    /// request validation and installation still recheck the admitted section.
    /// A present contender cannot be discarded through this transition.
    pub(in crate::node_runtime) fn into_clear_payload(
        self,
    ) -> Result<AcknowledgedEncryptedDirectPayload<'route>, StagingFileHandoffFailure<Self>> {
        if self.contender.id().is_some() {
            return Err(StagingFileHandoffFailure::new(
                self,
                Error::Window("direct PUT retains an undrained contender".into()),
            ));
        }
        Ok(self.payload)
    }
}

impl DirectStagingPreparation<'_, '_> {
    pub(in crate::node_runtime) fn contender_scope(
        &self,
    ) -> Result<CompletePendingRequest<'_>, Error> {
        self.require_valid()?;
        let writer = self.custody.writer();
        CompletePendingRequest::new(
            self.custody.id().pg_id(),
            self.custody.id().cluster_epoch(),
            writer.window.terminal.owner.route.topology(),
        )
        .map_err(|e| Error::Window(e.to_string()))
    }

    pub(in crate::node_runtime) fn require_remote_contender(
        &self,
        client: &UnixStorageNodeClient,
        held: &mut crate::node_client::CompletePrimarySessionBorrow<'_>,
        pending: &CompletePendingEvidence,
    ) -> Result<(), Error> {
        self.require_remote_session(held)?;
        if pending.id() == Some(self.custody.id()) {
            return Err(Error::Window(
                "direct introduction slot was not retired".into(),
            ));
        }
        if pending.id().is_none() {
            // The generic pending query filters historical epochs. Prove actual
            // absence under the SAME held section, not absence in that filter.
            // This also validates our exact live window, but mints no new grant
            // and deliberately does not replace the captured prefix/authority.
            let writer = self.custody.writer();
            let route = &writer.window.terminal.owner.route;
            let descriptor = writer.window.read.file_descriptor(route.topology())?;
            let Custody::Remote(remote) = &self.custody.custody else {
                return Err(Error::Window(
                    "remote contender requires remote physical custody".into(),
                ));
            };
            held.inspect_window_primary(
                crate::storage_rpc::complete_window_primary::Request {
                    route: crate::storage_rpc::complete_settled_prefix::Request {
                        node: client.node_id(),
                        pg: self.custody.id().pg_id(),
                        epoch: route.epoch(),
                        topology: crate::storage_rpc::complete_settled_prefix::topology_digest(
                            route.topology(),
                        ),
                        deadline: remote.cutoff,
                    },
                    descriptor: &descriptor,
                },
                route.nodes().filter(|node| *node != route.primary()).min(),
            )?;
        }
        self.require_remote_session(held)
    }

    pub(in crate::node_runtime) fn capture_contender_in_store(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<CompletePendingEvidence, Error> {
        self.require_valid()?;
        authority.require_direct_preparation(self)?;
        authority.require_effect(pg, request)?;
        let original = self.publication_request()?;
        if original.id() != request.id() || original.command_sha256() != request.command_sha256() {
            return Err(Error::Window("direct contender original command".into()));
        }
        let pending = CompletePendingRequest::new(
            request.id().pg_id(),
            request.id().cluster_epoch(),
            request.topology(),
        )
        .map_err(|e| Error::Window(e.to_string()))?
        .read_current_slot(pg, request.node_id())
        .map_err(|e| Error::Window(e.to_string()))?;
        if pending.id() == Some(original.id()) {
            return Err(Error::Window(
                "direct introduction slot was not retired".into(),
            ));
        }
        self.require_valid()?;
        authority.require_direct_preparation(self)?;
        authority.require_effect(pg, request)?;
        pg.require_live_allocation_lifetime()?;
        Ok(pending)
    }
}
