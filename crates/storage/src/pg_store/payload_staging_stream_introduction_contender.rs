// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only capture of one pending command while a fresh introduction waits.
//! There is no publication, abandonment, release or retirement entry here yet.
//! Exact pending evidence stays private beside the original section and the
//! exclusive borrow of the unaccepted request scope.
use super::*;
use crate::node_runtime::pg_store::{CompletePendingEvidence, CompletePendingRequest};

#[path = "payload_staging_stream_introduction_contender_drain.rs"]
mod drain;
pub(super) use drain::IntroductionContenderDrainError;

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionPendingCapture<'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    pending: CompletePendingEvidence,
}

impl<'section, 'route> StreamIntroductionPendingCapture<'section, 'route> {
    pub(in crate::node_runtime) fn validate_reinspection(
        authority: &StreamIntroductionAuthority<'_, '_, '_>,
        pg: &PgStore,
        deadline: Instant,
        cutoff: StorageRpcOperationDeadline,
    ) -> Result<(), StreamIntroductionError> {
        authority.require_store(pg)?;
        let section = authority.section();
        let deadline = deadline.min(section.deadline());
        let fence =
            section
                .staging_capture_fence()?
                .intersect(AdmittedRouteEffectFence::bind_portable(
                    section.epoch(),
                    cutoff.portable_wall_valid_until_ms,
                    cutoff.portable_wall_valid_until_ms,
                ))?;
        pg.validate_complete_direct_reinspection_prefix(
            section.node_id(),
            section.epoch(),
            section.runtime()?.pg_topology(),
            deadline,
            fence,
        )
        .map_err(StagingWindowConfirmationError::from)?;
        authority.require_store(pg)?;
        Ok(())
    }

    pub(in crate::node_runtime) fn load(
        authority: &StreamIntroductionAuthority<'_, 'section, 'route>,
        pg: &PgStore,
        request: &CreateStreamUploadReq,
    ) -> Result<Self, StreamIntroductionError> {
        authority.require_store(pg)?;
        let section = authority.section();
        let topology = section.runtime()?.pg_topology();
        if topology.object_pg_for(&request.bucket, &request.key) != section.pg_id().get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction contender object PG",
            }
            .into());
        }
        // Unlike decision preparation, a contender probe must not require an
        // empty slot/settled prefix. The shared inspector validates complete
        // bytes, scope, side indexes and terminal evidence in one read snapshot.
        let pending = CompletePendingRequest::new(section.pg_id(), section.epoch(), topology)
            .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))?
            .read_current_slot(pg, section.node_id())?;
        authority.require_store(pg)?;
        pg.require_live_allocation_lifetime()?;
        Ok(Self { section, pending })
    }
}

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionContender<
    'request,
    'admission,
    'section,
    'route,
> {
    scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    captured: StreamIntroductionPendingCapture<'section, 'route>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionContenderFailure<
    'request,
    'admission,
    'section,
    'route,
> {
    owner: Box<StreamIntroductionContender<'request, 'admission, 'section, 'route>>,
    error: StreamIntroductionError,
}

/// Empty-slot observation is not permission to publish or skip logical checks.
#[must_use]
pub(in crate::node_runtime) struct StreamIntroductionReady<'request, 'admission, 'section, 'route> {
    scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    section: &'section EmbeddedPublicationSection<'route>,
}

impl<'route> EmbeddedPublicationSection<'route> {
    pub(in crate::node_runtime) fn inspect_request_stream_introduction_contender<
        'request,
        'admission,
        'section,
    >(
        &'section self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'admission>,
    ) -> Result<
        StreamIntroductionContender<'request, 'admission, 'section, 'route>,
        StreamIntroductionError,
    > {
        let captured = {
            scope.require_contender_capture()?;
            scope.begin_contender_attempt()?;
            let (request, _, _) = scope.introduction_subject(self)?;
            self.inspect_stream_introduction_pending(request)?
        };
        Ok(StreamIntroductionContender { scope, captured })
    }
}

impl<'request, 'admission, 'section, 'route>
    StreamIntroductionContender<'request, 'admission, 'section, 'route>
{
    pub(in crate::node_runtime) fn id(&self) -> Option<MetadataCommandId> {
        self.captured.pending.id()
    }
    pub(in crate::node_runtime) fn publication_started(&self) -> bool {
        self.captured.pending.publication_started()
    }
    pub(in crate::node_runtime) fn into_clear_request(
        self,
    ) -> Result<
        StreamIntroductionReady<'request, 'admission, 'section, 'route>,
        StreamIntroductionContenderFailure<'request, 'admission, 'section, 'route>,
    > {
        let result = (|| {
            self.scope.introduction_subject(self.captured.section)?;
            self.captured.section.require_effect()?;
            if self.id().is_some() {
                return Err(StreamIntroductionError::Installation(
                    "stream introduction retains an undrained contender".into(),
                ));
            }
            Ok(())
        })();
        match result {
            Ok(()) => Ok(StreamIntroductionReady {
                scope: self.scope,
                section: self.captured.section,
            }),
            Err(error) => Err(StreamIntroductionContenderFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bytes(&self) -> Option<Vec<u8>> {
        self.captured
            .pending
            .context()
            .map(|context| context.encode_command().unwrap().bytes().to_vec())
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_deadline(&self) -> Instant {
        self.captured.section.deadline()
    }
}

impl<'request, 'admission, 'section, 'route>
    StreamIntroductionContenderFailure<'request, 'admission, 'section, 'route>
{
    pub(in crate::node_runtime) fn error(&self) -> &StreamIntroductionError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_contender(
        self,
    ) -> StreamIntroductionContender<'request, 'admission, 'section, 'route> {
        *self.owner
    }
}

impl<'request, 'section, 'route> StreamIntroductionReady<'request, '_, 'section, 'route> {
    pub(in crate::node_runtime) fn prepare_if<T, E>(
        self,
        cleanup_after: Option<u64>,
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<
        Result<(RequestStreamIntroduction<'request, 'section, 'route>, T), E>,
        StreamIntroductionError,
    > {
        // The empty observation is never reused as a snapshot. An intervening
        // slot or changed object/upload must be seen by the existing decision
        // boundary before command construction or request-custody claim.
        self.scope.begin_contender_attempt()?;
        self.section
            .prepare_request_stream_introduction_if(self.scope, cleanup_after, decide)
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_contender_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <StreamIntroductionPendingCapture<'_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionContender<'_, '_, '_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionContenderFailure<'_, '_, '_, '_> as NotClone<_>>::check;
        let _ = <StreamIntroductionReady<'_, '_, '_, '_> as NotClone<_>>::check;
    }
}
