// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fresh session capture can only select the admitted primary's actual store.
use super::*;
use crate::cluster::EmbeddedPublicationSection;
use crate::node_client::CreateStreamUploadPrecondition;
use crate::node_runtime::pg_store::{CapturedStreamIntroduction, StreamIntroductionError};

pub(in crate::node_runtime) struct StreamIntroductionAuthority<'store, 'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    store: &'store PgStore,
}

impl<'section, 'route> StreamIntroductionAuthority<'_, 'section, 'route> {
    pub(in crate::node_runtime) fn section(&self) -> &'section EmbeddedPublicationSection<'route> {
        self.section
    }

    pub(in crate::node_runtime) fn require_store(&self, pg: &PgStore) -> Result<(), StoreError> {
        self.section.require_effect()?;
        self.section.staging_placement()?;
        if !std::ptr::eq(pg, self.store) || pg.pg_id() != self.section.pg_id().get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction admitted primary store",
            });
        }
        Ok(())
    }
}

impl<'route> EmbeddedPublicationSection<'route> {
    pub(in crate::node_runtime) fn reinspect_stream_introduction_prefix(
        &self,
        deadline: Instant,
        cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
    ) -> Result<(), StreamIntroductionError> {
        self.require_effect()?;
        self.staging_placement()?;
        let runtime = self.runtime()?;
        let pg = runtime
            .node
            .get_pg_until(self.pg_id().get(), deadline.min(self.deadline()))?;
        crate::node_runtime::pg_store::StreamIntroductionPendingCapture::validate_reinspection(
            &StreamIntroductionAuthority {
                section: self,
                store: &pg,
            },
            &pg,
            deadline,
            cutoff,
        )
    }

    pub(in crate::node_runtime) fn inspect_stream_introduction_pending<'section>(
        &'section self,
        request: &crate::CreateStreamUploadReq,
    ) -> Result<
        crate::node_runtime::pg_store::StreamIntroductionPendingCapture<'section, 'route>,
        StreamIntroductionError,
    > {
        self.require_effect()?;
        self.staging_placement()?;
        let runtime = self.runtime()?;
        let pg = runtime
            .node
            .get_pg_until(self.pg_id().get(), self.deadline())?;
        crate::node_runtime::pg_store::StreamIntroductionPendingCapture::load(
            &StreamIntroductionAuthority {
                section: self,
                store: &pg,
            },
            &pg,
            request,
        )
    }
    pub(in crate::node_runtime) fn inspect_stream_introduction_request(
        &self,
        request: &crate::CreateStreamUploadReq,
    ) -> Result<
        crate::node_runtime::pg_store::StreamIntroductionRequestFacts,
        StreamIntroductionError,
    > {
        self.require_effect()?;
        self.staging_placement()?;
        let runtime = self.runtime()?;
        let pg = runtime
            .node
            .get_pg_until(self.pg_id().get(), self.deadline())?;
        crate::node_runtime::pg_store::StreamIntroductionRequestFacts::load(
            &StreamIntroductionAuthority {
                section: self,
                store: &pg,
            },
            &pg,
            request,
        )
    }

    pub(in crate::node_runtime) fn install_stream_introduction(
        &self,
        captured: &mut CapturedStreamIntroduction<'_, '_>,
    ) -> Result<(), StreamIntroductionError> {
        let deadline = captured.installation_deadline(self)?;
        self.require_effect()?;
        self.staging_placement()?;
        let runtime = self.runtime()?;
        let pg = runtime.node.get_pg_until(self.pg_id().get(), deadline)?;
        captured.install_in_store(
            &StreamIntroductionAuthority {
                section: self,
                store: &pg,
            },
            &pg,
        )
    }

    pub(in crate::node_runtime) fn prepare_stream_introduction<'section>(
        &'section self,
        request: &crate::CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &crate::BucketWriteReservationProof,
    ) -> Result<CapturedStreamIntroduction<'section, 'route>, StreamIntroductionError> {
        self.prepare_stream_introduction_inner(
            request,
            precondition,
            cleanup_after,
            proof,
            #[cfg(test)]
            |_| {},
        )
    }

    fn prepare_stream_introduction_inner<'section>(
        &'section self,
        request: &crate::CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &crate::BucketWriteReservationProof,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<CapturedStreamIntroduction<'section, 'route>, StreamIntroductionError> {
        self.require_effect()?;
        self.staging_placement()?;
        let runtime = self.runtime()?;
        let pg = runtime
            .node
            .get_pg_until(self.pg_id().get(), self.deadline())?;
        CapturedStreamIntroduction::capture(
            &StreamIntroductionAuthority {
                section: self,
                store: &pg,
            },
            &pg,
            request,
            precondition,
            cleanup_after,
            proof,
            #[cfg(test)]
            hook,
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_prepare_stream_introduction<'section>(
        &'section self,
        request: &crate::CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &crate::BucketWriteReservationProof,
        hook: impl FnMut(&'static str),
    ) -> Result<CapturedStreamIntroduction<'section, 'route>, StreamIntroductionError> {
        self.prepare_stream_introduction_inner(request, precondition, cleanup_after, proof, hook)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_stream_introduction_store_binding(
        &self,
        foreign: &PgStore,
    ) -> Result<(), StoreError> {
        let runtime = self.runtime()?;
        let pg = runtime
            .node
            .get_pg_until(self.pg_id().get(), self.deadline())?;
        StreamIntroductionAuthority {
            section: self,
            store: &pg,
        }
        .require_store(foreign)
    }
}
