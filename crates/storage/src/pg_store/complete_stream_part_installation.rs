// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installation and the reservation release decision advance together. No
//! unwind reset, detached submission, publication or response-success entry.
use super::*;
use crate::types::AdmittedRouteEffectFence;
use std::cell::Cell;

#[path = "complete_stream_part_installation_remote.rs"]
mod remote;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::node_runtime) enum StreamPartTerminalInstallationObservation {
    #[default]
    NoAcceptanceObserved,
    Unconfirmed,
    Installed,
}
use StreamPartTerminalInstallationObservation as Observation;

/// Cluster code can inspect the release decision, but cannot rewrite it.
#[derive(Default)]
pub(crate) struct StreamPartRequestCustody {
    observation: Cell<Observation>,
}

impl StreamPartRequestCustody {
    pub(crate) fn may_release(&self) -> bool {
        self.observation.get() == Observation::NoAcceptanceObserved
    }
    fn begin(&self) -> InstallationAttempt<'_> {
        let previous = self.observation.get();
        if previous != Observation::Installed {
            self.observation.set(Observation::Unconfirmed);
        }
        InstallationAttempt {
            custody: self,
            previous,
        }
    }
}

struct InstallationAttempt<'a> {
    custody: &'a StreamPartRequestCustody,
    previous: Observation,
}
impl InstallationAttempt<'_> {
    fn finish(self, observed: Observation) {
        self.custody
            .observation
            .set(match (self.previous, observed) {
                (Observation::Installed, _) | (_, Observation::Installed) => Observation::Installed,
                (Observation::Unconfirmed, _) | (_, Observation::Unconfirmed) => {
                    Observation::Unconfirmed
                }
                _ => Observation::NoAcceptanceObserved,
            });
    }
}

impl RequestStreamPartTerminal<'_, '_> {
    pub(in crate::node_runtime) fn installation(&self) -> Observation {
        self.binding.custody().observation.get()
    }
    pub(in crate::node_runtime) fn install_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        self.binding.require_valid()?;
        require_section(&self.terminal.custody, section)?;
        let owner = &self.terminal.custody.custody.terminal.owner;
        let request = owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))?;
        // Mark BEFORE entering the effect-capable boundary. Panic cannot leave
        // frontend-owned release authority, even before SQL reports an outcome.
        let attempt = self.binding.custody().begin();
        let result = section.install_stream_part_terminal(
            &request,
            StreamPartTerminalInstallation {
                custody: &self.terminal.custody,
                captured: &mut self.terminal.command,
                reservation_fence: self.binding.fence(),
            },
        );
        attempt.finish(self.terminal.command.installation());
        result
    }
}

pub(in crate::node_runtime) struct StreamPartTerminalInstallation<'a, 'route> {
    custody: &'a PreparedStreamPartSnapshot<'route>,
    captured: &'a mut CapturedStreamPartTerminal,
    reservation_fence: AdmittedRouteEffectFence,
}

pub(in crate::node_runtime) struct StreamPartTerminalInstallationProof<'a, 'route> {
    custody: &'a PreparedStreamPartSnapshot<'route>,
    id: MetadataCommandId,
    digest: [u8; 32],
    reservation_fence: AdmittedRouteEffectFence,
    remote_preparation: Option<[u8; 32]>,
}

pub(super) fn require_section(
    custody: &PreparedStreamPartSnapshot<'_>,
    section: &EmbeddedPublicationSection<'_>,
) -> Result<(), Error> {
    custody.custody.require_valid()?;
    custody
        .custody
        .terminal
        .owner
        .route
        .require_embedded_section(section)?;
    Ok(())
}

impl StreamPartTerminalInstallation<'_, '_> {
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.custody.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        require_section(self.custody, section)?;
        self.reservation_fence
            .require_valid_for(self.captured.id().cluster_epoch())?;
        Ok(())
    }
    pub(in crate::node_runtime) fn execute_in_store(
        self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<(), Error> {
        let proof = StreamPartTerminalInstallationProof {
            custody: self.custody,
            id: self.captured.id(),
            digest: self.captured.digest()?,
            reservation_fence: self.reservation_fence,
            remote_preparation: None,
        };
        self.captured
            .install_in_store(&proof, pg, authority, request)
    }
}

impl StreamPartTerminalInstallationProof<'_, '_> {
    pub(in crate::node_runtime) fn require_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), Error> {
        require_section(self.custody, section)?;
        self.reservation_fence
            .require_valid_for(self.id.cluster_epoch())?;
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_identity(
        &self,
        id: MetadataCommandId,
        digest: [u8; 32],
    ) -> Result<(), Error> {
        if self.id != id || self.digest != digest {
            return Err(Error::Window(
                "stream UploadPart installation exact command identity".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_captured(
        &self,
        captured: &CapturedStreamPartTerminal,
        request: &CompletePublicationRequest<'_>,
    ) -> Result<AdmittedRouteEffectFence, Error> {
        self.require_identity(captured.id(), captured.digest()?)?;
        let owner = &self.custody.custody.terminal.owner;
        let original = owner
            .sender
            .source
            .request(owner.route.primary())
            .map_err(|e| Error::Window(e.to_string()))?;
        if original.id() != request.id()
            || original.command_sha256() != request.command_sha256()
            || original.node_id() != request.node_id()
            || original.topology() != request.topology()
        {
            return Err(Error::Window(
                "stream UploadPart installation original source identity".into(),
            ));
        }
        Ok(self
            .custody
            .custody
            .read
            .file_effect_fence()?
            .intersect(self.reservation_fence)?)
    }
    pub(in crate::node_runtime::pg_store) fn require_snapshot(
        &self,
        pg: &PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
    ) -> Result<(), Error> {
        self.custody
            .custody
            .read
            .require_stream_part_terminal_snapshot(
                pg,
                node,
                topology,
                &self.custody.captured.snapshot,
            )
    }
}
