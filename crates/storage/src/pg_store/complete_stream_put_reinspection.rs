// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Reinspect only unaccepted work. No old command, snapshot, physical authority
//! or caller-selected comparison evidence escapes the consuming handoff.
use super::*;

#[path = "complete_stream_put_contender.rs"]
mod contender;
pub(in crate::node_runtime::pg_store) use contender::{
    RemoteStreamPutRequest, RemoteStreamPutRequestFailure, RemoteStreamPutRequestStep,
};

#[must_use]
pub(in crate::node_runtime) struct StreamPutReinspection<'route> {
    snapshot: PreparedStreamPutSnapshot<'route>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPutReinspectionFailure<'route> {
    owner: Box<StreamPutReinspection<'route>>,
    error: Error,
}

impl<'route> StreamPutTerminalSubmission<'route> {
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<StreamPutReinspection<'route>, Box<Self>> {
        if self.installation() != StreamPutTerminalInstallationObservation::NoAcceptanceObserved {
            return Err(Box::new(self));
        }
        // Only an authoritatively unaccepted command may be discarded. The
        // original complete predecessor/window and session comparison remain.
        Ok(StreamPutReinspection {
            snapshot: self.prepared.custody,
        })
    }
}

impl<'route> PreparedStreamPutSnapshot<'route> {
    pub(in crate::node_runtime) fn into_reinspection(self) -> StreamPutReinspection<'route> {
        StreamPutReinspection { snapshot: self }
    }
}

impl<'route> StreamPutReinspection<'route> {
    pub(in crate::node_runtime) fn reinspect_remote(
        mut self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<PreparedStreamPutSnapshot<'route>, StreamPutReinspectionFailure<'route>> {
        let captured = (|| {
            let custody = &mut self.snapshot.custody;
            custody.require_valid()?;
            custody.terminal.owner.require_primary(client, session)?;
            custody.read.reinspect_stream_prefix_remote(
                &custody.terminal.owner.route,
                client,
                session,
            )?;
            let old = &self.snapshot.captured.snapshot;
            let expected = ExpectedStreamAppendState::PutObject {
                session: old.session.clone(),
                generation_id: old.generation_id,
            };
            let mut held = session.borrow_complete_primary(
                client,
                custody.id().pg_id(),
                custody.id().cluster_epoch(),
                custody.read.deadline(),
            )?;
            held.prepare_stream_put_snapshot(
                client,
                &StreamPutSnapshotPreparation {
                    custody,
                    expected: &expected,
                },
            )
        })();
        match captured {
            Ok(captured) => {
                self.snapshot.captured = captured;
                Ok(self.snapshot)
            }
            Err(error) => Err(StreamPutReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }

    pub(in crate::node_runtime) fn reinspect_embedded(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<PreparedStreamPutSnapshot<'route>, StreamPutReinspectionFailure<'route>> {
        let captured = (|| {
            require_section(&self.snapshot, section)?;
            // Reconfirm only the settled-prefix observation. This validates
            // primary/witness and the same owner/window without changing its
            // descriptor, session, generation, physical grant or either cutoff.
            let custody = &mut self.snapshot.custody;
            custody.read.reinspect_prefix_embedded(
                section,
                custody.terminal.owner.route.topology(),
                custody.read.deadline(),
            )?;
            let old = &self.snapshot.captured.snapshot;
            let expected = ExpectedStreamAppendState::PutObject {
                session: old.session.clone(),
                generation_id: old.generation_id,
            };
            // Loading fresh logical facts must still match the entire original
            // session, not whatever session happens to occupy that ID now.
            section.prepare_stream_put_snapshot(&StreamPutSnapshotPreparation {
                custody: &self.snapshot.custody,
                expected: &expected,
            })
        })();
        match captured {
            Ok(captured) => {
                self.snapshot.captured = captured;
                Ok(self.snapshot)
            }
            Err(error) => Err(StreamPutReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl<'route> StreamPutReinspectionFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<PreparedStreamPutSnapshot<'route>, Self> {
        self.owner.reinspect_embedded(section)
    }
    pub(in crate::node_runtime) fn retry_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<PreparedStreamPutSnapshot<'route>, Self> {
        self.owner.reinspect_remote(client, session)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reinspection_evidence(
        &self,
    ) -> (
        crate::metadata_command::MetadataCommandReplicaState,
        Vec<u8>,
        Instant,
        u64,
    ) {
        self.owner.snapshot.test_reinspection_evidence()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        self.owner.snapshot.test_binding_state()
    }
}
