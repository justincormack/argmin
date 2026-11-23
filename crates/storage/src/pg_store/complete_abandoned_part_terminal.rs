// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming, no-effect handoff of the original source/cleanup pair after every
//! admitted member confirms cleanup application. No reconstruction as an ordinary
//! sender, source extraction or cleanup-on-Drop. Closed finalizer release and
//! slot retirement borrow this owner and retain their independent histories.

use super::*;
use crate::node_client::MetadataCommandSessionIdentity;
use crate::node_runtime::clients::{UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession};
use crate::node_runtime::pg_store::payload_staging::TerminalWorkObservation;
use crate::BucketSnapshotLoadError;

#[cfg(test)]
thread_local! {
    static INTERRUPT_BEFORE_RELEASE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[must_use = "retain the source and cleanup until their admitted terminal protocol completes"]
pub(in crate::node_runtime) struct AbandonedPartTerminalHandoff<'route> {
    owner: PreparedAbandonedPart<'route>,
    work: TerminalWorkObservation,
    retained_finalizer_reservation: TerminalReservationObservation,
    retirement: TerminalSlotRetirementObservation,
    remote_retirement_session: Option<MetadataCommandSessionIdentity>,
}

/// Only the all-member terminal holder, after exact finalizer release, can lend
/// this permit. Its request and mutable history cannot outlive the owning pair.
pub(in crate::node_runtime::pg_store) struct AbandonedPartRetirement<'a> {
    route: &'a CompleteFanoutRoute<'a>,
    request: CompletePublicationRequest<'a>,
    cutoff: CapturedPublicationDeadline,
    observation: &'a mut TerminalSlotRetirementObservation,
}

impl<'a> AbandonedPartRetirement<'a> {
    pub(in crate::node_runtime::pg_store) fn into_parts(
        self,
    ) -> (
        &'a CompleteFanoutRoute<'a>,
        CompletePublicationRequest<'a>,
        (Instant, crate::storage_rpc::StorageRpcOperationDeadline),
        &'a mut TerminalSlotRetirementObservation,
    ) {
        (
            self.route,
            self.request,
            (self.cutoff.local, self.cutoff.portable),
            self.observation,
        )
    }
}

/// Borrowed only inside the terminal owner's closed release operation. Neither
/// the complete context nor the mutable observation can escape separately.
pub(in crate::node_runtime) struct AbandonedPartFinalizerRelease<'a> {
    route: &'a CompleteFanoutRoute<'a>,
    cleanup: &'a ContextualCommand,
    cutoff: CapturedPublicationDeadline,
    observation: &'a mut TerminalReservationObservation,
}

#[must_use = "failed handoff retains both commands and every previous observation"]
pub(in crate::node_runtime) struct AbandonedPartTerminalFailure<'route> {
    owner: Box<PreparedAbandonedPart<'route>>,
    error: FanoutError,
}

impl<'route> PreparedAbandonedPart<'route> {
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> Result<AbandonedPartTerminalHandoff<'route>, AbandonedPartTerminalFailure<'route>> {
        if let Err(error) = self.require_terminal_handoff() {
            return Err(AbandonedPartTerminalFailure {
                owner: Box::new(self),
                error,
            });
        }
        let work = self.candidate.cleanup.terminal_work();
        // Move the complete pair. In particular, do not derive a new sender
        // from the cleanup and discard the original finalizer/deadline/history.
        Ok(AbandonedPartTerminalHandoff {
            owner: self,
            work,
            retained_finalizer_reservation: TerminalReservationObservation::NoAttemptObserved,
            retirement: TerminalSlotRetirementObservation::NoAttemptObserved,
            remote_retirement_session: None,
        })
    }

    fn require_terminal_handoff(&self) -> Result<(), FanoutError> {
        self.require_valid()?;
        if self.installation != AbandonedPartInstallationObservation::Installed {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part terminal handoff requires confirmed installation",
            }
            .into());
        }
        if self.publication != PublicationObservation::MarkerConfirmed {
            return Err(ApplicationAttemptError::PublicationNotConfirmed.into());
        }
        let route = &self.owner.owner.owner.route;
        let required = route.nodes().count();
        let confirmed = route
            .nodes()
            .filter(|node| self.cleanup_application(*node) == ApplicationObservation::Applied)
            .count();
        if confirmed != required {
            return Err(FanoutError::Incomplete {
                confirmed,
                required,
            });
        }
        Ok(())
    }
}

impl<'route> AbandonedPartTerminalFailure<'route> {
    pub(super) fn into_parts(self) -> (PreparedAbandonedPart<'route>, FanoutError) {
        (*self.owner, self.error)
    }
    pub(in crate::node_runtime) fn error(&self) -> &FanoutError {
        &self.error
    }

    pub(in crate::node_runtime) fn into_prepared(self) -> PreparedAbandonedPart<'route> {
        *self.owner
    }
}

impl AbandonedPartTerminalHandoff<'_> {
    /// Only the remote preparation holder retains this opaque binding. Keep its
    /// exact session borrowed through the cross-PG release result and preserve
    /// the receiver-shortened clocks at the actual reservation effect boundary.
    pub(super) fn release_remote_bound(
        &mut self,
        binding: &super::remote_sender::Binding<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        let _held = binding.borrow_primary(&self.owner.owner)?;
        self.release_with_cutoff(binding.cutoff())
    }

    pub(super) fn retire_remote_bound(
        &mut self,
        binding: &super::remote_sender::Binding<'_>,
    ) -> Result<(), CompleteRetirementSendError> {
        let not_sent = CompleteRetirementSendError::NotSent;
        let mut held = binding
            .borrow_primary(&self.owner.owner)
            .map_err(not_sent)?;
        if self.retained_finalizer_reservation != TerminalReservationObservation::Released {
            return Err(not_sent(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part retirement requires confirmed finalizer release",
            }));
        }
        if self.retirement == TerminalSlotRetirementObservation::Retired {
            return Ok(());
        }
        let permit = super::publication::AbandonedPartPublication {
            source: &self.owner.owner,
            candidate: &self.owner.candidate,
            installation: &self.owner.installation,
        };
        let request = CompletePublicationRequest::abandoned_part_cleanup_request(&permit)
            .map_err(not_sent)?;
        CompletePublicationSender::retire_abandoned_part_remote(
            AbandonedPartRetirement {
                route: &self.owner.owner.owner.owner.route,
                request,
                cutoff: binding.cutoff(),
                observation: &mut self.retirement,
            },
            &mut held,
        )
    }

    /// Bind the first admitted retirement session, then retain that identity
    /// through uncertain replies. Preparation remains a separate gated path;
    /// this method neither opens nor replaces a connection.
    pub(in crate::node_runtime) fn retire_remote(
        &mut self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), CompleteRetirementSendError> {
        let not_sent = CompleteRetirementSendError::NotSent;
        self.require_valid().map_err(not_sent)?;
        if self.retained_finalizer_reservation != TerminalReservationObservation::Released {
            return Err(not_sent(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part retirement requires confirmed finalizer release",
            }));
        }
        let fanout = &self.owner.owner.owner.owner;
        fanout.require_primary(primary, session).map_err(not_sent)?;
        if let Some(identity) = &self.remote_retirement_session {
            session.require_identity(identity).map_err(not_sent)?;
        }
        let mut held = session
            .borrow_complete_primary(
                primary,
                self.cleanup_id().pg_id(),
                self.cleanup_id().cluster_epoch(),
                fanout.work_deadline(),
            )
            .map_err(not_sent)?;
        if self.retirement == TerminalSlotRetirementObservation::Retired {
            return Ok(());
        }
        self.remote_retirement_session
            .get_or_insert_with(|| session.identity());
        let permit = super::publication::AbandonedPartPublication {
            source: &self.owner.owner,
            candidate: &self.owner.candidate,
            installation: &self.owner.installation,
        };
        let request = CompletePublicationRequest::abandoned_part_cleanup_request(&permit)
            .map_err(not_sent)?;
        CompletePublicationSender::retire_abandoned_part_remote(
            AbandonedPartRetirement {
                route: &fanout.route,
                request,
                cutoff: fanout.captured_deadline(),
                observation: &mut self.retirement,
            },
            &mut held,
        )
    }

    pub(in crate::node_runtime) fn slot_retirement_observation(
        &self,
    ) -> TerminalSlotRetirementObservation {
        self.retirement
    }

    pub(in crate::node_runtime) fn retire_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.retire_embedded_inner(
            section,
            #[cfg(test)]
            |_| Ok(()),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retire_embedded_with_hook(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.retire_embedded_inner(section, hook)
    }

    fn retire_embedded_inner(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_valid()
            .map_err(CompleteRetirementSendError::NotSent)?;
        if self.retained_finalizer_reservation != TerminalReservationObservation::Released {
            return Err(CompleteRetirementSendError::NotSent(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "abandoned part retirement requires confirmed finalizer release",
                },
            ));
        }
        let permit = super::publication::AbandonedPartPublication {
            source: &self.owner.owner,
            candidate: &self.owner.candidate,
            installation: &self.owner.installation,
        };
        permit
            .require_embedded_section(section)
            .map_err(CompleteRetirementSendError::NotSent)?;
        if self.retirement == TerminalSlotRetirementObservation::Retired {
            return Ok(());
        }
        let fanout = &self.owner.owner.owner.owner;
        let request = CompletePublicationRequest::abandoned_part_cleanup_request(&permit)
            .map_err(CompleteRetirementSendError::NotSent)?;
        CompletePublicationSender::retire_abandoned_part(
            AbandonedPartRetirement {
                route: &fanout.route,
                request,
                cutoff: fanout.captured_deadline(),
                observation: &mut self.retirement,
            },
            section,
            #[cfg(test)]
            hook,
        )
    }

    /// Fresh local diagnostics only; never sufficient to authorize retirement.
    pub(in crate::node_runtime) fn inspect_retained_custody(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        crate::node_runtime::pg_store::AbandonedPartCustodyObservation,
        crate::node_runtime::pg_store::AbandonedPartCustodyError,
    > {
        self.require_valid()?;
        self.owner.inspect_cleanup_custody(section)
    }

    pub(in crate::node_runtime) fn retained_finalizer_reservation_observation(
        &self,
    ) -> TerminalReservationObservation {
        self.retained_finalizer_reservation
    }

    pub(in crate::node_runtime) fn release_retained_finalizer_reservation(
        &mut self,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.release_with_cutoff(self.owner.owner.owner.owner.captured_deadline())
    }

    fn release_with_cutoff(
        &mut self,
        cutoff: CapturedPublicationDeadline,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.require_valid()?;
        if self.retained_finalizer_reservation == TerminalReservationObservation::Released {
            return Ok(());
        }
        let fanout = &self.owner.owner.owner.owner;
        TerminalReservationAuthority::release_abandoned_part_finalizer(
            AbandonedPartFinalizerRelease {
                route: &fanout.route,
                cleanup: &self.owner.candidate.cleanup,
                cutoff,
                observation: &mut self.retained_finalizer_reservation,
            },
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_interrupt_retained_finalizer_release(
        &mut self,
    ) -> Result<(), BucketSnapshotLoadError> {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                INTERRUPT_BEFORE_RELEASE.with(|flag| flag.set(self.0));
            }
        }
        let _reset = Reset(INTERRUPT_BEFORE_RELEASE.with(|flag| flag.replace(true)));
        self.release_retained_finalizer_reservation()
    }

    pub(in crate::node_runtime) fn source_id(&self) -> MetadataCommandId {
        self.owner.source_id()
    }

    pub(in crate::node_runtime) fn cleanup_id(&self) -> MetadataCommandId {
        self.owner.cleanup_id()
    }

    /// Diagnostic obligations, never evidence of release, deletion or retirement.
    pub(in crate::node_runtime) fn work(&self) -> TerminalWorkObservation {
        self.work
    }

    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), StoreError> {
        self.owner.require_valid()
    }

    pub(in crate::node_runtime) fn cleanup_application(
        &self,
        node: NodeId,
    ) -> ApplicationObservation {
        self.owner.cleanup_application(node)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn assert_custody_for_test(
        &self,
        source: &ContextualCommand,
        cleanup: &ContextualCommand,
        topology: &crate::PgTopology,
        original: Option<ContextSubmissionObservation>,
    ) {
        self.owner
            .assert_contexts_for_test(source, cleanup, topology);
        assert_eq!(self.owner.installation_observation(), original);
        assert_eq!(
            self.owner.cleanup_installation(),
            AbandonedPartInstallationObservation::Installed
        );
        assert_eq!(
            self.owner.cleanup_publication(),
            PublicationObservation::MarkerConfirmed
        );
    }
}

impl<'a> AbandonedPartFinalizerRelease<'a> {
    pub(in crate::node_runtime::pg_store) fn route(&self) -> &'a CompleteFanoutRoute<'a> {
        self.route
    }

    pub(in crate::node_runtime::pg_store) fn cutoff(
        &self,
    ) -> (
        std::time::Instant,
        crate::storage_rpc::StorageRpcOperationDeadline,
    ) {
        (self.cutoff.local, self.cutoff.portable)
    }

    pub(in crate::node_runtime::pg_store) fn identity(
        &self,
    ) -> Result<(MetadataCommandId, [u8; 32]), StoreError> {
        let encoded = self.cleanup.encode_command().map_err(|_| {
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "encode abandoned part terminal release context",
            }
        })?;
        Ok((encoded.id(), encoded.command_sha256()))
    }

    pub(in crate::node_runtime::pg_store) fn release(
        self,
        authority: TerminalReservationAuthority<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        authority.require_context(self.cleanup)?;
        *self.observation = TerminalReservationObservation::Unconfirmed;
        #[cfg(test)]
        if INTERRUPT_BEFORE_RELEASE.with(|flag| flag.replace(false)) {
            panic!("interrupt abandoned part release after recording uncertainty");
        }
        self.cleanup.release_terminal_reservation(authority)?;
        *self.observation = TerminalReservationObservation::Released;
        Ok(())
    }
}
