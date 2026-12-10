// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

// Compile the actual handoff; unrelated dependencies are stubs.
#![allow(dead_code, unused_imports)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)] pub struct PgTopology;
#[derive(Clone, Copy, PartialEq, Eq, Debug)] pub struct ClusterEpoch;
#[derive(Clone, Copy, PartialEq, Eq, Debug)] pub struct PgId;
pub struct BucketSnapshotLoadError;
mod storage_rpc {
    use super::*;
    #[derive(Clone, Copy)] pub struct StorageRpcOperationDeadline { pub portable_wall_valid_until_ms: u64 }
    impl StorageRpcOperationDeadline { pub fn local_deadline(self) -> std::time::Instant { std::time::Instant::now() } }
    pub mod complete_abandoned_part_prepare {
        use super::*;
        pub struct EncodedRequest;
        pub struct Request<'a> { pub source: &'a [u8] }
        pub struct Command<'a> { pub command: &'a [u8], pub checksum: u64 }
        pub struct Response<'a> { pub command: Command<'a>, pub command_sha256: [u8;32], pub prefix: metadata_command::MetadataCommandReplicaState, pub cutoff: StorageRpcOperationDeadline }
        impl EncodedRequest { pub fn bytes(&self) -> &[u8] { &[] } pub fn decode_response<'a>(&self, _: &'a [u8]) -> Result<Response<'a>, ()> { unimplemented!() } }
        pub fn decode_request(_: &[u8]) -> Result<Request<'_>, ()> { unimplemented!() }
    }
    pub mod complete_abandoned_part_install {
        pub struct Request<'a> { pub preparation: &'a [u8], pub response: &'a [u8] }
        pub fn encode_request(_: Request<'_>) -> Result<Vec<u8>, ()> { unimplemented!() }
        pub fn require_confirmation(_: &[u8], _: &[u8]) -> Result<(), ()> { Ok(()) }
    }
}
mod types {
    pub struct AdmittedRouteEffectFence;
    pub struct Deadline;
    impl Deadline { pub fn local_valid_until_monotonic_ms(self) -> u64 { 0 } }
    impl AdmittedRouteEffectFence {
        pub fn bind_portable(_: crate::ClusterEpoch, _: u64, _: u64) -> Self { Self }
        pub fn require_valid_for(&self, _: crate::ClusterEpoch) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        pub fn deadline(&self) -> Option<Deadline> { Some(Deadline) }
        pub fn cluster_epoch(&self) -> crate::ClusterEpoch { crate::ClusterEpoch }
    }
}
mod clock {
    pub fn current_time_millis() -> u64 { 0 }
    pub fn monotonic_time_millis() -> u64 { 0 }
}
mod control_plane_lease { pub const CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS: u64 = 0; }
mod control_plane {
    use super::*;
    use crate::node_runtime::pg_store::NodeId;
    pub struct ClusterControlSnapshot;
    pub struct PeeringAbandonmentDestination<'a>(&'a ());
    pub struct Report;
    pub struct Pending;
    pub struct Tip;
    impl Report {
        pub fn reporting_node_id(&self) -> NodeId { NodeId }
        pub fn pending(&self) -> Pending { Pending }
    }
    impl Pending {
        pub fn cluster_epoch(&self) -> ClusterEpoch { ClusterEpoch }
        pub fn log_index(&self) -> u64 { 1 }
        pub fn command_checksum(&self) -> u64 { 0 }
        pub fn command_sha256(&self) -> [u8; 32] { [0; 32] }
    }
    impl Tip {
        pub fn applied_log_index(&self) -> u64 { 1 }
        pub fn applied_log_hash(&self) -> u64 { 0 }
        pub fn state_digest(&self) -> u64 { 0 }
    }
    impl PeeringAbandonmentDestination<'_> {
        pub fn require_source_member(&self, _: NodeId, _: PgId, _: u64) -> Result<(Report, Tip, ClusterEpoch, u64), ()> { unimplemented!() }
        pub fn require_current(&self, _: &ClusterControlSnapshot, _: u64) -> Result<(), ()> { unimplemented!() }
    }
}
mod node_client {
    pub use crate::node_runtime::clients::{UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession};
    pub struct MetadataCommandSessionIdentity;
    pub struct CompletePrimarySessionBorrow<'a>(&'a ());
    pub struct Reply;
    impl Reply {
        pub fn bytes(&self) -> &[u8] { &[] }
        pub fn finish_validation(self) -> Result<Vec<u8>, crate::node_runtime::pg_store::StoreError> { Ok(Vec::new()) }
    }
    impl CompletePrimarySessionBorrow<'_> {
        pub fn release_until(self) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        pub fn require_identity(&self, _: &MetadataCommandSessionIdentity) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        pub fn prepare_abandoned_part(self, _: &crate::storage_rpc::complete_abandoned_part_prepare::EncodedRequest) -> Result<Reply, crate::node_runtime::pg_store::StoreError> { Ok(Reply) }
    }
}
impl From<node_runtime::pg_store::StoreError> for BucketSnapshotLoadError {
    fn from(_: node_runtime::pg_store::StoreError) -> Self { Self }
}
pub mod metadata_command {
    use super::*;
    #[derive(Clone, Copy, PartialEq, Eq, Debug)] pub struct MetadataCommandId;
    impl MetadataCommandId {
        pub fn log_index(self) -> MetadataCommandLogIndex { MetadataCommandLogIndex }
        pub fn pg_id(self) -> PgId { PgId }
        pub fn cluster_epoch(self) -> ClusterEpoch { ClusterEpoch }
        pub fn new(_: ClusterEpoch, _: PgId, _: MetadataCommandLogIndex) -> Self { Self }
    }
    pub struct MetadataCommandLogIndex;
    impl MetadataCommandLogIndex {
        pub fn new(_: u64) -> Option<Self> { Some(Self) }
        pub fn get(self) -> u64 { 1 }
    }
    #[derive(Clone, Copy)] pub struct MetadataCommandReplicaState { pub cluster_epoch: ClusterEpoch, pub applied_log_index: u64, pub applied_log_hash: u64, pub state_digest: u64 }
}
mod cluster {
    use super::*;
    use node_runtime::pg_store::*;
    pub use node_runtime::pg_store::Route as CompleteFanoutRoute;
    pub struct EmbeddedPublicationSection<'a>(&'a ());
    pub struct EmbeddedApplicationTarget;
    impl EmbeddedPublicationSection<'_> {
        pub fn application_target(&self, _: NodeId) -> Result<EmbeddedApplicationTarget, StoreError> { Ok(EmbeddedApplicationTarget) }
    }
    impl EmbeddedApplicationTarget {
        pub fn apply_complete_command(&self, _: &CompleteApplicationRequest<'_>) -> Result<metadata_command::MetadataCommandReplicaState, CompleteApplicationError> { unimplemented!() }
    }
}
mod node_runtime {
    pub mod clients {
        use super::pg_store::NodeId;
        impl crate::node_client::CompletePrimarySessionBorrow<'_> {
            pub(in crate::node_runtime) fn send_complete_publication(&mut self, _: crate::node_runtime::pg_store::CompletePublicationAttempt<'_>) -> Result<(), crate::node_runtime::pg_store::CompletePublicationSendError> { Ok(()) }
            pub(in crate::node_runtime) fn install_abandoned_part(&mut self, _: crate::node_runtime::pg_store::RemotePartInstallationAttempt<'_>) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        }
        pub struct UnixStorageNodeClient;
        impl UnixStorageNodeClient {
            pub fn node_id(&self) -> NodeId { NodeId }
            pub fn inspect_peering_abandonment_until(&self, _: Vec<u8>, _: std::time::Instant) -> Result<(), super::pg_store::StoreError> { Ok(()) }
        }
        pub struct UnixStorageNodeMetadataCommandSession;
        impl UnixStorageNodeMetadataCommandSession {
            pub fn require_origin(&self, _: &UnixStorageNodeClient) -> Result<(), super::pg_store::StoreError> { Ok(()) }
            pub fn identity(&self) -> crate::node_client::MetadataCommandSessionIdentity { crate::node_client::MetadataCommandSessionIdentity }
            pub fn require_identity(&self, _: &crate::node_client::MetadataCommandSessionIdentity) -> Result<(), super::pg_store::StoreError> { Ok(()) }
            pub fn borrow_complete_primary(&self, _: &UnixStorageNodeClient, _: crate::PgId, _: crate::ClusterEpoch, _: std::time::Instant) -> Result<crate::node_client::CompletePrimarySessionBorrow<'_>, super::pg_store::StoreError> { unimplemented!() }
        }
    }
    pub mod engine {
        use super::pg_store::*;
        pub struct EmbeddedPublicationAuthority<'a>(&'a ());
        impl EmbeddedPublicationAuthority<'_> {
            pub fn require_abandoned_part_publication(&self, _: &AbandonedPartPublication<'_, '_>) -> Result<(), StoreError> { Ok(()) }
            pub fn require_abandoned_part_installation(&self, _: &AbandonedPartInstallation<'_, '_>) -> Result<(), StoreError> { Ok(()) }
            pub fn require_abandoned_part_preparation(&self, _: &AbandonedPartPreparation<'_, '_>) -> Result<(), StoreError> { Ok(()) }
            pub fn require_effect(&self, _: &PgStore, _: &CompletePublicationRequest<'_>) -> Result<(), StoreError> { Ok(()) }
        }
    }
    pub mod pg_store {
        use crate::*;
        use crate::node_runtime::engine;
        use std::time::Instant;
        use metadata_command::{MetadataCommandId, MetadataCommandReplicaState};
        use payload_staging::ContextualCommand;
        impl cluster::EmbeddedPublicationSection<'_> {
            pub(in crate::node_runtime) fn inspect_abandoned_part_custody(&self, _: &AbandonedPartPublication<'_, '_>, _: std::time::Instant) -> Result<AbandonedPartCustodyObservation, AbandonedPartCustodyError> { unimplemented!() }
            pub(in crate::node_runtime) fn publish_abandoned_part_cleanup(&self, _: &AbandonedPartPublication<'_, '_>, _: std::time::Instant) -> Result<(), CompletePublicationError> { Ok(()) }
            pub(in crate::node_runtime) fn install_abandoned_part_cleanup(&self, _: &CompletePublicationRequest<'_>, _: AbandonedPartInstallation<'_, '_>, _: std::time::Instant) -> Result<(), CompletePublicationError> { Ok(()) }
            pub(in crate::node_runtime) fn prepare_abandoned_part_cleanup<'a>(&self, _: &CompletePublicationRequest<'_>, _: &'a AbandonedPartPreparation<'_, '_>, _: std::time::Instant) -> Result<PreparedAbandonedPartBorrow<'a>, AbandonedPartPreparationError> { unimplemented!() }
        }
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)] pub struct NodeId;
        impl NodeId { pub fn as_u32(self) -> u32 { 0 } }
        #[derive(Debug)] pub enum StoreError { RouteCapabilitySubjectMismatch { operation: &'static str }, OperationDeadlineExceeded { context: &'static str } }
        impl std::fmt::Display for StoreError {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
        }
        impl std::error::Error for StoreError {}
        pub struct CompletePublicationError;
        pub struct CompletePublicationSendError;
        pub struct PublicationAttemptError;
        impl From<CompletePublicationSendError> for PublicationAttemptError { fn from(_: CompletePublicationSendError) -> Self { Self } }
        impl From<PublicationAttemptError> for FanoutError { fn from(_: PublicationAttemptError) -> Self { Self::Publication } }
        pub struct CompletePublicationAttempt<'a>(&'a ());
        impl CompletePublicationAttempt<'_> { fn new<'a>(_: &'a CompletePublicationTransport<'a>, _: &'a mut PublicationObservation) -> CompletePublicationAttempt<'a> { unimplemented!() } }
        pub enum CompleteRetirementSendError { NotSent(StoreError) }
        #[derive(Clone, Copy, PartialEq, Eq)] pub enum TerminalSlotRetirementObservation { NoAttemptObserved, Unconfirmed, Retired }
        pub struct CompletePublicationSender;
        impl CompletePublicationSender {
            fn retire_abandoned_part_remote(_: handoff::AbandonedPartRetirement<'_>, _: &mut crate::node_client::CompletePrimarySessionBorrow<'_>) -> Result<(), CompleteRetirementSendError> { Ok(()) }
            fn retire_abandoned_part(_: handoff::AbandonedPartRetirement<'_>, _: &cluster::EmbeddedPublicationSection<'_>) -> Result<(), CompleteRetirementSendError> { Ok(()) }
        }
        pub struct AbandonedPartCustodyObservation;
        pub struct AbandonedPartCustodyError;
        impl From<StoreError> for AbandonedPartCustodyError { fn from(_: StoreError) -> Self { Self } }
        pub struct CompleteApplicationError;
        #[derive(Clone, Copy, PartialEq, Eq)] pub enum ApplicationObservation { NoAttemptObserved, Unconfirmed, Applied }
        pub struct CompleteApplicationSendError;
        pub enum ApplicationAttemptError { PublicationNotConfirmed, Embedded(CompleteApplicationError), Remote(CompleteApplicationSendError) }
        pub enum FanoutError { Publication, Scope(StoreError), Application(ApplicationAttemptError), WitnessNotConfirmed, PrimaryNotConfirmed, Incomplete { confirmed: usize, required: usize } }
        impl From<StoreError> for FanoutError { fn from(e: StoreError) -> Self { Self::Scope(e) } }
        impl From<ApplicationAttemptError> for FanoutError { fn from(e: ApplicationAttemptError) -> Self { Self::Application(e) } }
        #[derive(Clone, Copy, PartialEq, Eq)] pub enum PublicationObservation { NoAttemptObserved, Unconfirmed, MarkerConfirmed }
        impl From<StoreError> for CompletePublicationError { fn from(_: StoreError) -> Self { Self } }
        pub enum AbandonmentHandoffError { Scope(StoreError), Incomplete { confirmed: usize, required: usize } }
        impl From<StoreError> for AbandonmentHandoffError {
            fn from(e: StoreError) -> Self { Self::Scope(e) }
        }
        #[derive(PartialEq, Eq)] pub enum UnstartedAbandonmentObservation { PrimaryTombstoneConfirmed }
        #[derive(PartialEq, Eq)] pub enum ReplicaAbandonmentObservation { TombstoneConfirmed }
        pub struct Route<'a>(&'a ());
        impl<'a> Route<'a> {
            fn require_command(&self, _: MetadataCommandId, _: u64, _: [u8; 32]) -> Result<(), StoreError> { Ok(()) }
            fn peering_abandonment_clients(&self, _: &crate::control_plane::PeeringAbandonmentDestination<'_>) -> Result<impl Iterator<Item = &'a crate::node_runtime::clients::UnixStorageNodeClient>, StoreError> { Ok(std::iter::empty()) }
            fn embedded_replica_target_in_session(&self, _: &crate::node_runtime::clients::UnixStorageNodeClient, _: &crate::node_runtime::clients::UnixStorageNodeMetadataCommandSession, _: &crate::node_client::MetadataCommandSessionIdentity, _: NodeId, _: Instant) -> Result<cluster::EmbeddedApplicationTarget, StoreError> { unimplemented!() }
            fn nodes(&self) -> impl Iterator<Item = NodeId> { [NodeId].into_iter() }
            fn primary(&self) -> NodeId { NodeId }
            fn is_historical(&self) -> bool { false }
            fn is_request_current(&self) -> bool { true }
            fn is_reported_current(&self) -> bool { false }
            fn require_embedded_section(&self, _: &cluster::EmbeddedPublicationSection<'_>) -> Result<(), StoreError> { Ok(()) }
            fn require_client(&self, _: &crate::node_runtime::clients::UnixStorageNodeClient) -> Result<(), StoreError> { Ok(()) }
        }
        pub struct InspectedEvidence { pending: Option<(ContextualCommand, bool)> }
        pub enum PublicationSource { Inspected(InspectedEvidence), Other }
        impl PublicationSource { fn request(&self, _: NodeId) -> Result<CompletePublicationRequest<'_>, StoreError> { unimplemented!() } }
        pub struct Sender { source: PublicationSource }
        type CompleteFanoutRoute<'a> = Route<'a>;
        #[derive(Clone, Copy)] pub struct CapturedPublicationDeadline { local: std::time::Instant, portable: storage_rpc::StorageRpcOperationDeadline }
        #[derive(Clone, Copy, PartialEq, Eq)] pub enum TerminalReservationObservation { NoAttemptObserved, Unconfirmed, Released }
        pub struct TerminalReservationAuthority<'a>(&'a ());
        impl TerminalReservationAuthority<'_> {
            fn release_abandoned_part_finalizer(_: handoff::AbandonedPartFinalizerRelease<'_>) -> Result<(), BucketSnapshotLoadError> { Ok(()) }
            fn require_context(&self, _: &ContextualCommand) -> Result<(), StoreError> { Ok(()) }
        }
        pub struct Fanout<'a> { route: Route<'a>, sender: Sender }
        impl Fanout<'_> {
            fn require_primary(&self, _: &crate::node_runtime::clients::UnixStorageNodeClient, _: &crate::node_runtime::clients::UnixStorageNodeMetadataCommandSession) -> Result<(), StoreError> { Ok(()) }
            fn require_authority(&self) -> Result<(), StoreError> { Ok(()) }
            fn id(&self) -> MetadataCommandId { MetadataCommandId }
            fn work_deadline(&self) -> std::time::Instant { std::time::Instant::now() }
            fn captured_deadline(&self) -> CapturedPublicationDeadline { unimplemented!() }
            fn witness(&self) -> Option<NodeId> { None }
        }
        pub struct CompleteUnstartedAbandonment<'a> { owner: Fanout<'a>, observation: UnstartedAbandonmentObservation }
        impl CompleteUnstartedAbandonment<'_> {
            fn open_primary_session(&self, _: &crate::node_runtime::clients::UnixStorageNodeClient, _: Instant) -> Result<crate::node_runtime::clients::UnixStorageNodeMetadataCommandSession, StoreError> { unimplemented!() }
            fn replica_observation(&self, _: NodeId) -> ReplicaAbandonmentObservation { ReplicaAbandonmentObservation::TombstoneConfirmed }
        }
        #[path = "OWNER_PATH"] mod handoff;
        pub(in crate::node_runtime) use handoff::{AbandonedPartInstallation, AbandonedPartInstallationObservation, AbandonedPartPublication};
        pub(in crate::node_runtime) use handoff::{RemotePreparedAbandonedPart, RemotePartInstallationAttempt};
        pub(in crate::node_runtime) use handoff::{RemotePartTerminalHandoff, RemotePartTerminalFailure};
        pub(in crate::node_runtime) use handoff::{AbandonedPartTerminalHandoff, AbandonedPartTerminalFailure};
        use handoff::AbandonedPartFinalizerRelease;
        use handoff::AbandonedPartRetirement;
        pub(in crate::node_runtime) use handoff::{CompleteAbandonmentHandoff, AbandonmentHandoffFailure, AbandonedPartPreparation, AbandonedPartPreparationError, PreparedAbandonedPart, PreparedAbandonedPartBorrow, AbandonedPartPreparationFailure};
        pub struct CompletePublicationRequest<'a>(&'a ());
        pub struct CompletePublicationTransport<'a>(&'a ());
        impl CompletePublicationTransport<'_> {
            pub fn send_application_held(&self, _: &mut crate::node_client::CompletePrimarySessionBorrow<'_>, _: &mut ApplicationObservation) -> Result<MetadataCommandReplicaState, CompleteApplicationSendError> { unimplemented!() }
            pub fn send_application_in_fanout(&self, _: &Route<'_>, _: &crate::node_runtime::clients::UnixStorageNodeClient, _: &mut ApplicationObservation) -> Result<MetadataCommandReplicaState, CompleteApplicationSendError> { unimplemented!() }
        }
        pub struct CompleteApplicationRequest<'a>(&'a ());
        impl<'a> CompleteApplicationRequest<'a> {
            pub fn from_publication_transport(_: &'a CompletePublicationTransport<'a>) -> Self { unimplemented!() }
        }
        impl CompletePublicationRequest<'_> {
            pub fn checksum_crc64(&self) -> u64 { 0 }
            pub fn encode_peering_abandonment_read(&self, _: ClusterEpoch, _: MetadataCommandReplicaState, _: storage_rpc::StorageRpcOperationDeadline) -> Result<Vec<u8>, StoreError> { unimplemented!() }
            pub fn prepare_transport_with_upper_bound(&self, _: Instant, _: storage_rpc::StorageRpcOperationDeadline) -> CompletePublicationTransport<'_> { unimplemented!() }
            pub fn encode_part_preparation(&self, _: storage_rpc::StorageRpcOperationDeadline) -> Result<storage_rpc::complete_abandoned_part_prepare::EncodedRequest, ()> { unimplemented!() }
            pub fn abandoned_part_cleanup_request<'a>(_: &'a AbandonedPartPublication<'_, '_>) -> Result<CompletePublicationRequest<'a>, StoreError> { unimplemented!() }
            pub fn abandoned_part_member_request<'a>(_: &'a AbandonedPartPublication<'_, '_>, _: NodeId) -> Result<CompletePublicationRequest<'a>, StoreError> { unimplemented!() }
            pub fn prepare_transport(&self, _: std::time::Instant) -> CompletePublicationTransport<'_> { unimplemented!() }
            pub fn require_abandoned_part_binding(&self, _: &AbandonedPartPublication<'_, '_>) -> Result<(), StoreError> { Ok(()) }
            pub fn start_embedded(&self, _: &PgStore, _: &engine::EmbeddedPublicationAuthority<'_>) -> Result<(), CompletePublicationError> { Ok(()) }
            pub fn install_abandoned_part(&self, _: &PgStore, _: &engine::EmbeddedPublicationAuthority<'_>, _: &AbandonedPartInstallation<'_, '_>) -> Result<(), CompletePublicationError> { Ok(()) }
            pub fn node_id(&self) -> NodeId { NodeId }
            pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
            pub fn command_sha256(&self) -> [u8; 32] { [0; 32] }
            pub fn topology(&self) -> &PgTopology { &PgTopology }
        }
        pub struct Retained { context: ContextualCommand }
        impl Retained {
            fn require_abandoned_source_tip(&self, _: &PgStore, _: u32) -> Result<MetadataCommandReplicaState, StoreError> { unimplemented!() }
        }
        pub struct Snapshot;
        impl Snapshot { pub fn finish(self) -> Result<(), StoreError> { Ok(()) } }
        pub struct PgStore;
        impl PgStore {
            fn command_build_snapshot(&self) -> Result<Snapshot, StoreError> { Ok(Snapshot) }
            fn load_complete_pending_in_open_transaction(&self, _: u32, _: &PgTopology) -> Result<Option<Retained>, StoreError> { unimplemented!() }
            fn metadata_command_replica_state(&self) -> Result<MetadataCommandReplicaState, StoreError> { unimplemented!() }
        }
        pub mod payload_staging {
            use super::*;
            #[derive(Debug)] pub enum ContextError { Encoding(&'static str), ReissuePosition }
            impl From<StoreError> for ContextError { fn from(_: StoreError) -> Self { Self::ReissuePosition } }
            impl std::fmt::Display for ContextError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "error") } }
            impl std::error::Error for ContextError {}
            pub struct ContextualCommand;
            #[derive(Clone, Copy)] pub struct TerminalWorkObservation;
            impl ContextualCommand {
                pub fn is_reported_upload_part_finalization(&self) -> bool { true }
                pub fn decode_command(_: &[u8], _: u64, _: &PgTopology) -> Result<Self, ()> { Ok(Self) }
                pub fn require_part_cleanup_source(&self, _: &[u8]) -> Result<(), ContextError> { Ok(()) }
                pub fn inspect_abandoned_part_custody(&self, _: &PgStore, _: u32) -> Result<AbandonedPartCustodyObservation, AbandonedPartCustodyError> { unimplemented!() }
                pub fn release_terminal_reservation(&self, _: TerminalReservationAuthority<'_>) -> Result<(), BucketSnapshotLoadError> { Ok(()) }
                pub fn terminal_work(&self) -> TerminalWorkObservation { TerminalWorkObservation }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn encode_command(&self) -> Result<EncodedContextualCommand<'_>, StoreError> { Ok(EncodedContextualCommand(self)) }
            }
            pub struct EncodedContextualCommand<'a>(&'a ContextualCommand);
            impl EncodedContextualCommand<'_> {
                pub fn bytes(&self) -> &[u8] { &[] }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn command_sha256(&self) -> [u8; 32] { [0; 32] }
                pub fn topology(&self) -> &PgTopology { &PgTopology }
                pub fn capture_admitted_part_cleanup(&self, _: &AbandonedPartPreparation<'_, '_>, _: &PgStore, _: u32, _: MetadataCommandId) -> Result<ContextualCommand, ContextError> { Ok(ContextualCommand) }
            }
        }
        mod sibling {
            use super::*;
            fn probe<'a>(owner: CompleteUnstartedAbandonment<'a>, complete: CompleteAbandonmentHandoff<'a>, failure: AbandonmentHandoffFailure<'a>, mut prepared: PreparedAbandonedPart<'a>, failed: AbandonedPartPreparationFailure<'a>, mut terminal: AbandonedPartTerminalHandoff<'a>, terminal_failure: AbandonedPartTerminalFailure<'a>, section: &cluster::EmbeddedPublicationSection<'_>, replica: &crate::node_runtime::clients::UnixStorageNodeClient, session: &crate::node_runtime::clients::UnixStorageNodeMetadataCommandSession, mut remote: RemotePreparedAbandonedPart<'_, 'a>) {
                let nomination: &'a crate::control_plane::PeeringAbandonmentDestination<'a> = stub();
                let current: &crate::control_plane::ClusterControlSnapshot = stub();
                PROBE
            }
            fn stub<T>() -> T { unimplemented!() }
        }
    }
}
