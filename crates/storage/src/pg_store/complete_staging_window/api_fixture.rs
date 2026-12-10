// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0
#![allow(dead_code, unused_imports)]
extern crate self as checksum;
pub mod crc64 { pub fn checksum(_: &[u8]) -> u64 { 0 } pub fn combine(_: u64, _: u64, _: u64) -> u64 { 0 } }
pub struct StreamUploadPartStorageSnapshot { pub auth_snapshot: StreamUploadPartSnapshot, pub part_generation_id: u64 }
pub struct StreamUploadPartSnapshot { pub staging_segments: Vec<StreamUploadSegmentRecord>, pub upload: MultipartUploadRecord, pub session: StreamUploadRecord }
#[derive(Clone)] pub struct MultipartUploadRecord { pub checksum: Option<()>, pub encryption: ObjectEncryption }
#[derive(Clone)] pub struct StreamPartFinalizeSnapshot { pub upload_checksum: Option<()>, pub managed_encryption: Option<()>, pub staged_size: u64, pub staged_payload_crc64: u64 }
pub struct PreparedStreamPartCommit<T> { pub value: T, pub last_modified: u64, pub checksum: Option<ChecksumBytes> }
pub struct StreamPartFinalizeInput<'a> { pub upload_id: &'a String, pub session_id: &'a String, pub part_number: u32, pub total_size: u64, pub payload_crc64: u64 }
impl StreamPartFinalizeInput<'_> { pub fn fixture() -> Self { unimplemented!() } }
#[derive(Clone)] pub struct ChecksumBytes;
pub use types::CommittedObjectEncryption;
pub type GenerationId = u64;
pub type SessionId = String;
pub type BucketName = String;
pub type ObjectKey = String;
pub struct StorageClusterRouteAdmission;
#[derive(Debug)] pub struct StoreFailure;
pub struct ActiveMultipartObjectRoute;
impl ActiveMultipartObjectRoute {
    fn with_stream_part_finalization_scope_under<T>(&self, _: &StreamPartFinalizeInput<'_>, _: types::AdmittedRouteEffectFence, _: impl FnOnce(&mut cluster::StreamPartFinalizationScope<'_, '_>) -> T) -> Result<cluster::StreamPartScopeExit<T>, cluster::StreamPartScopeEntryFailure> { unimplemented!() }
}
impl StorageClusterRouteAdmission {
    fn active_multipart_object_route(&self, _: &String, _: &String) -> Result<ActiveMultipartObjectRoute, StoreFailure> { unimplemented!() }
    pub fn complete_fanout_route(&self, _: u32, _: u64) -> Result<node_runtime::pg_store::Route, node_runtime::pg_store::StoreError> { unimplemented!() }
}
#[derive(Clone)] pub struct DirectPutCommitSnapshot;
pub struct StreamPutFinalizeStorageSnapshot { pub existing_etag: Option<String>, pub session: StreamUploadRecord, pub generation_id: u64 }
#[derive(Clone)] pub struct StreamPutCommitInput { pub encryption: ObjectEncryption }
pub struct ObjectEncryptionSubject;
impl ObjectEncryptionSubject { pub fn standard_object(_: u64, _: &String, _: &String, _: u64, _: &ObjectEncryption) -> Self { Self } }
pub struct SegmentEncryptionSubject(ObjectEncryptionSubject);
pub struct StreamSegmentEncryptionContext<'a>(&'a ObjectEncryption);
impl SegmentEncryptionSubject {
    pub fn standard_object(subject: ObjectEncryptionSubject, _: u32, _: u64) -> Self { Self(subject) }
    pub fn object_subject(&self) -> &ObjectEncryptionSubject { &self.0 }
    pub fn logical_plaintext_len(&self) -> u64 { 4 }
}
#[derive(Clone)] pub struct DirectPutCommitStorageSnapshot { pub auth_snapshot: DirectPutCommitSnapshot }
mod node_runtime {
    pub mod client_facade { pub use crate::node_client::ParkedPutAbortTransport; }
    pub mod payload_placement { #[derive(Clone, Copy)] pub struct PayloadPlacementInput<'a>(pub &'a ()); }
    pub mod engine {
        use super::pg_store::*;
        pub struct LocalNodeRuntime;
        impl LocalNodeRuntime {
            pub fn persist_staging_acknowledgements(&self, _: &StagingAcknowledgementBatch<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn write_stream_staging_file(&self, _: &StreamStagingFileWriter<'_>, _: u8, _: &[u8]) -> Result<crate::WriteAck, StagingWindowConfirmationError> { unimplemented!() }
            pub fn pg_topology(&self) -> &() { &() }
            pub fn write_direct_staging_file(&self, _: &DirectStagingFileWriter<'_>, _: u8, _: u64, _: &[u8]) -> Result<crate::WriteAck, StagingWindowConfirmationError> { unimplemented!() }
        }
        pub struct EmbeddedPublicationAuthority<'a>(pub &'a ());
        pub struct EmbeddedStagingAckAuthority<'a, 'b, 'c>(pub &'a &'b &'c ());
        impl EmbeddedStagingAckAuthority<'_, '_, '_> {
            pub fn require(&self, _: &StagingAcknowledgementBatch<'_, '_>, _: &PgStore) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
        }
        impl EmbeddedPublicationAuthority<'_> {
            pub fn require_stream_part_terminal(&self, _: &StreamPartTerminalPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_stream_part_snapshot(&self, _: &StreamPartSnapshotPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_stream_put_terminal(&self, _: &StreamPutTerminalPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_stream_put_snapshot(&self, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn direct_reinspection_bounds(&self, _: &DirectStagingPreparation<'_, '_>) -> Result<(std::time::Instant, crate::types::AdmittedRouteEffectFence), StagingWindowConfirmationError> { unimplemented!() }
            pub fn require_direct_terminal(&self, _: &DirectTerminalPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_direct_preparation(&self, _: &DirectStagingPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_stream_append_preparation(&self, _: &StreamAppendPreparation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_stream_window_allocation(&self, _: &StreamWindowAllocationPermit<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_effect(&self, _: &PgStore, _: &CompletePublicationRequest<'_>) -> Result<(), StoreError> { Ok(()) }
        }
    }
    pub mod pg_store {
        use std::time::Instant;
        pub use payload_staging::CapturedStreamPartTerminal;
        type NodeId = u32;
        type MetadataCommandReplicaState = ();
        #[derive(PartialEq)] pub enum PublicationObservation { NoAttemptObserved, Unconfirmed, MarkerConfirmed }
        #[derive(Clone, Copy, PartialEq)] pub enum ApplicationObservation { NoAttemptObserved, Unconfirmed, Applied }
        #[derive(Debug)] pub struct FanoutError;
        impl std::fmt::Display for FanoutError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("fanout error") } }
        impl std::error::Error for FanoutError {}
        impl FanoutError { fn remote_send_error(&self) -> Option<&StoreError> { None } }
        impl From<StoreError> for FanoutError { fn from(_: StoreError) -> Self { Self } }
        impl From<StagingWindowConfirmationError> for FanoutError { fn from(_: StagingWindowConfirmationError) -> Self { Self } }
        fn require_cohort_application_order(_: &Route, _: &Sender, _: u32) -> Result<(), FanoutError> { Ok(()) }
        fn require_cohort_completion(_: &Route, _: &Sender) -> Result<(), FanoutError> { Ok(()) }
        fn terminal_work_for_handoff(_: &Route, _: &Sender) -> Result<(TerminalWorkObservation, payload_staging::TerminalSlotWork), FanoutError> { Ok((TerminalWorkObservation { retained_finalization_proof: false }, payload_staging::TerminalSlotWork::Quiescent)) }
        #[derive(Clone, Copy, Debug, PartialEq)] pub struct MetadataCommandId;
        impl MetadataCommandId { pub fn pg_id(&self) -> u32 { 0 } pub fn cluster_epoch(&self) -> u64 { 1 } }
        pub struct PgStore;
        pub struct CompletePendingEvidence { pending: Option<(Context, bool)>, publication_deadline: PublicationDeadline }
        impl CompletePendingEvidence {
            pub fn into_publication_sender_with_cutoff(self, _: NodeId, deadline: Instant, _: Portable) -> CompletePublicationSender { self.into_publication_sender(0, deadline) }
            pub fn require_exact_unstarted_command(&self, _: &()) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn id(&self) -> Option<MetadataCommandId> { None }
            pub fn publication_started(&self) -> bool { false }
            pub fn into_publication_sender(self, node_id: NodeId, _: Instant) -> CompletePublicationSender { Sender { source: PublicationSource::Inspected(self), node_id, applications: Default::default() } }
        }
        pub struct CompletePendingRequest<'a>(&'a ());
        impl<'a> CompletePendingRequest<'a> {
            pub fn decode_response(&self, _: &[u8]) -> Result<CompletePendingEvidence, String> { unimplemented!() }
            pub fn new(_: u32, _: u64, topology: &'a ()) -> Result<Self, String> { Ok(Self(topology)) }
            pub fn read_current_slot(&self, _: &PgStore, _: u32) -> Result<CompletePendingEvidence, String> { unimplemented!() }
        }
        pub struct Snapshot;
        impl Snapshot { pub fn finish(self) -> Result<(), String> { Ok(()) } }
        impl PgStore {
            pub(in crate::node_runtime::pg_store) fn validate_complete_direct_reinspection_prefix(&self, _: NodeId, _: u64, _: &(), _: Instant, _: crate::types::AdmittedRouteEffectFence) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn command_build_snapshot(&self) -> Result<Snapshot, String> { Ok(Snapshot) }
            pub fn require_live_allocation_lifetime(&self) -> Result<(), StoreError> { Ok(()) }
        }
        impl PgStore { pub fn register_written_shards_batch_exact_with_effect_fence(&self, _: &[(&crate::ShardKey, crate::WriteAck)], _: crate::types::AdmittedRouteEffectFence) -> Result<(), StoreError> { Ok(()) } }
        pub struct CompletePublicationRequest<'a>(&'a ());
        impl CompletePublicationRequest<'_> {
            pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
            pub fn command_sha256(&self) -> [u8;32] { [0;32] }
            pub fn node_id(&self) -> u32 { 0 }
            pub fn topology(&self) -> &() { &() }
        }
        #[derive(Debug)]
        pub enum StoreError {
            OperationDeadlineExceeded { context: &'static str },
            RouteCapabilitySubjectMismatch { operation: &'static str },
        }
        pub enum PendingMetadataCommandSlotInsertError { Definitive(StoreError), MayHaveApplied(StoreError) }
        impl StoreError { fn permits_exact_metadata_command_retry(&self) -> bool { false } }
        #[derive(Debug)] pub enum StagingWindowConfirmationError { Store(StoreError), Window(String) }
        impl std::fmt::Display for StagingWindowConfirmationError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") } }
        impl std::error::Error for StagingWindowConfirmationError {}
        impl From<StoreError> for StagingWindowConfirmationError { fn from(_: StoreError) -> Self { Self::Window(String::new()) } }
        pub struct StagingWindowConfirmationObservation;
        pub struct StreamIntroductionRequestSnapshot<'a>(&'a ());
        pub struct StagingWindowInspectionDescription;
        impl StagingWindowInspectionDescription {
            pub fn decode(_: &[u8]) -> Result<Self, StagingWindowConfirmationError> { Ok(Self) }
            pub fn request(&self, _: &()) -> Result<&Self, StagingWindowConfirmationError> { Ok(self) }
            pub fn require_allocated_segment(&self, _: &crate::PrepareStreamUploadSegmentAppendReq, _: &crate::StreamUploadSegmentRecord) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
        }
        pub mod payload_staging {
            use super::*;
            pub struct EmptyUploadPartParkFailure<'a>(&'a ());
            impl EmptyUploadPartParkFailure<'_> {
                pub fn into_unconfirmed_release_parts(self) -> Result<(MetadataCommandId, (crate::BucketName, crate::ObjectKey, crate::SessionId), StagingWindowConfirmationError), Self> { unimplemented!() }
            }
            pub struct AuthorizedRemoteUploadPartIngress<'a, 'b, 'c>(std::marker::PhantomData<(&'a (), &'b (), &'c ())>);
            pub struct RemoteIntroductionRunError<'a, 'b, 'c, F, T>(std::marker::PhantomData<(&'a (), &'b (), &'c (), F, T)>);
            impl<'admission> AuthorizedRemoteUploadPartIngress<'_, 'admission, '_> {
                pub fn run<'run, F, T, E>(&'run mut self, _: F) -> Result<Result<(RemoteStreamIntroductionWindow<'run>, T), E>, RemoteIntroductionRunError<'run, 'admission, 'run, F, T>>
                where F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E> {
                    unimplemented!()
                }
            }
            pub struct ReleasedEmptyUploadPart<'a>(&'a ());
            impl<'a> ReleasedEmptyUploadPart<'a> {
                pub fn into_parts(self) -> (super::window::ConfirmedStagingWindow<'a>, crate::types::ExpectedStreamAppendState, crate::node_client::CompletePrimaryReleaseReceipt) { unimplemented!() }
            }
            pub struct RemoteStreamIntroductionWindow<'a>(&'a ());
            pub struct RemoteFirstStreamSegmentFailure<'a, E>(&'a (), E);
            pub type ClosedFirstSegmentRejection<E> = (E, ());
            pub struct AttemptedFirstSegment<'a>(&'a ());
            impl AttemptedFirstSegment<'_> {
                pub fn into_recovery_parts(self) -> (MetadataCommandId, (crate::BucketName, crate::ObjectKey, crate::SessionId), Option<[u8; 32]>, Vec<u8>, StagingWindowConfirmationError) { unimplemented!() }
            }
            impl<'a, E> RemoteFirstStreamSegmentFailure<'a, E> {
                pub fn close_before_allocation(self) -> Result<ClosedFirstSegmentRejection<E>, Box<AttemptedFirstSegment<'a>>> { unimplemented!() }
            }
            pub struct RemoteFirstStreamFileHandoffFailure<'a>(&'a ());
            impl<'a> RemoteFirstStreamFileHandoffFailure<'a> {
                pub fn into_recovery_parts(self) -> (super::window::StreamStagingFileFailure<'a>, Vec<u8>) { unimplemented!() }
            }
            pub struct PreparedRemoteFirstStreamSegment<'a>(&'a ());
            impl<'a> RemoteStreamIntroductionWindow<'a> {
                pub fn fixture() -> Self { unimplemented!() }
                pub fn id(&self) -> MetadataCommandId { unimplemented!() }
                pub fn put_promotion_session(&self) -> Option<&crate::SessionId> { unimplemented!() }
                pub fn upload_part_promotion_session(&self) -> Option<&crate::SessionId> { unimplemented!() }
                pub fn introduced_session_id(&self) -> &crate::SessionId { unimplemented!() }
                pub fn introduced_subject(&self) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) { unimplemented!() }
                pub fn park_empty_upload_part(self) -> Result<super::window::ParkedEmptyUploadPart, EmptyUploadPartParkFailure<'a>> { unimplemented!() }
                pub fn release_canceled_promotion(&self) -> Result<(), StagingWindowConfirmationError> { unimplemented!() }
                pub fn prepare_and_allocate_first_segment<E>(self, _: u64, _: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>) -> Result<PreparedRemoteFirstStreamSegment<'a>, RemoteFirstStreamSegmentFailure<'a, E>> { unimplemented!() }
            }
            impl<'a> PreparedRemoteFirstStreamSegment<'a> {
                pub fn into_file_dispatch(self) -> Result<super::window::RemoteBoundStreamFileDispatch<'a>, RemoteFirstStreamFileHandoffFailure<'a>> { unimplemented!() }
            }
            #[derive(PartialEq)] pub enum TerminalSlotWork { Quiescent, UploadPartCreation, DirectPutPublication, StreamPutPublication, ReservationOnly, ObjectDeletion, FirstPartPublication, PartReplacementPublication, StreamAbort, MultipartAbort, MultipartCompletion, AbandonedPart, Gated }
            pub struct DirectIntroductionWindowScope<'a, 'section, 'route>(std::marker::PhantomData<(&'a (), &'section (), &'route ())>);
            pub struct RemoteIntroductionWindowScope<'a, 'route>(std::marker::PhantomData<(&'a (), &'route ())>);
            impl<'a, 'route> RemoteIntroductionWindowScope<'a, 'route> {
                pub(in crate::node_runtime::pg_store) fn into_parts(self) -> (&'a CompletePublicationSender, &'a Route, &'a UnixStorageNodeClient, &'a UnixStorageNodeMetadataCommandSession, Instant) { unimplemented!() }
            }
            pub struct DirectIntroductionFileScope<'section, 'route>(std::marker::PhantomData<(&'section (), &'route ())>);
            pub struct RemoteIntroductionFileScope<'route>(std::marker::PhantomData<&'route ()>);
            impl<'route> RemoteIntroductionFileScope<'route> {
                pub(in crate::node_runtime::pg_store) fn into_parts(self) -> (Route, CompletePublicationSender, CapturedWindowRead, &'route UnixStorageNodeClient, &'route UnixStorageNodeMetadataCommandSession) { unimplemented!() }
            }
            impl<'section, 'route> DirectIntroductionFileScope<'section, 'route> {
                pub(in crate::node_runtime::pg_store) fn into_parts(self) -> (Route, CompletePublicationSender, CapturedWindowRead, &'section EmbeddedPublicationSection<'route>, Result<(), StagingWindowConfirmationError>) { unimplemented!() }
            }
            impl<'a, 'section, 'route> DirectIntroductionWindowScope<'a, 'section, 'route> {
                pub(in crate::node_runtime::pg_store) fn into_parts(self) -> (&'a CompletePublicationSender, &'section EmbeddedPublicationSection<'route>, Instant) { unimplemented!() }
            }
            pub struct CapturedDirectTerminal;
            pub struct CapturedStreamPutTerminal;
            pub struct CapturedStreamPartTerminal;
            impl CapturedStreamPartTerminal {
                pub fn remote_preparation_digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn install_remote(&mut self, _: &StreamPartTerminalInstallationProof<'_, '_>, _: &mut CompletePrimarySessionBorrow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn into_publication_sender(self, _: u32, _: &CapturedWindowRead) -> CompletePublicationSender { unimplemented!() }
                pub fn digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn installation(&self) -> StreamPartTerminalInstallationObservation { unimplemented!() }
                pub fn install_in_store(&mut self, _: &StreamPartTerminalInstallationProof<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn capture(_: &StreamPartTerminalPreparation<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<Self, StagingWindowConfirmationError> { unimplemented!() }
            }
            impl CapturedStreamPutTerminal {
                pub fn remote_preparation_digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn install_remote(&mut self, _: &StreamPutTerminalInstallationProof<'_, '_>, _: &mut CompletePrimarySessionBorrow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn into_publication_sender(self, _: u32, _: &CapturedWindowRead) -> CompletePublicationSender { unimplemented!() }
                pub fn installation(&self) -> StreamPutTerminalInstallationObservation { unimplemented!() }
                pub fn digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn install_in_store(&mut self, _: &StreamPutTerminalInstallationProof<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn capture(_: &StreamPutTerminalPreparation<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<Self, StagingWindowConfirmationError> { unimplemented!() }
            }
            impl CapturedDirectTerminal {
                pub fn remote_preparation_digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn install_remote(&mut self, _: &DirectTerminalInstallationProof<'_, '_>, _: &mut CompletePrimarySessionBorrow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn into_publication_sender(self, _: u32, _: Instant) -> CompletePublicationSender { unimplemented!() }
                pub fn digest(&self) -> Result<[u8; 32], StagingWindowConfirmationError> { Ok([0; 32]) }
                pub fn installation(&self) -> DirectTerminalInstallationObservation { DirectTerminalInstallationObservation::NoAcceptanceObserved }
                pub fn install_in_store(&mut self, _: &DirectTerminalInstallationProof<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn capture(_: &DirectTerminalPreparation<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<Self, StagingWindowConfirmationError> { unimplemented!() }
            }
            pub struct DirectStagingManifest;
            impl DirectStagingManifest { pub fn crc64(&self) -> u64 { 0 } }
            pub struct ContextualCommand;
            impl ContextualCommand { pub fn id(&self) -> MetadataCommandId { unimplemented!() } }
            pub struct CapturedStreamAppend;
            impl CapturedStreamAppend {
                pub fn install_remote(&mut self, _: &StreamAppendInstallationProof<'_, '_>, _: &mut CompletePrimarySessionBorrow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn into_publication_sender(self, _: u32, _: Instant) -> CompletePublicationSender { unimplemented!() }
                pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
                pub fn digest(&self) -> Result<[u8;32], StagingWindowConfirmationError> { Ok([0;32]) }
                pub fn installation(&self) -> StreamAppendInstallationObservation { StreamAppendInstallationObservation::NoAcceptanceObserved }
                pub fn install_in_store(&mut self, _: &StreamAppendInstallationProof<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            }
            pub fn capture_acknowledged_append(_: &StreamAppendPreparation<'_, '_>, _: &PgStore, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>, _: super::super::payload_placement::PayloadPlacementInput<'_>) -> Result<CapturedStreamAppend, StagingWindowConfirmationError> { unimplemented!() }
            pub struct CapturedWindowRead;
            pub struct StagingAcknowledgementRecords { pub pg: crate::PgId, pub primary: crate::NodeId, pub epoch: crate::ClusterEpoch, pub rows: Vec<(crate::ShardKey, crate::WriteAck)> }
            impl CapturedWindowRead {
                pub fn capture_parked_put_abort_reply(&self, _: &(), _: &crate::types::ExpectedStreamAppendState, _: ()) -> Result<ContextualCommand, StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_stream_part_terminal_response(&self, _: &(), _: &crate::StreamUploadPartStorageSnapshot, _: &crate::StreamPartFinalizeInput<'_>, _: Option<&crate::ChecksumBytes>, _: &crate::metadata_command::BucketWriteReservationProof, _: (MetadataCommandId, &crate::metadata_command::CommitStreamPartCommand)) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn stream_part_terminal_command(&self, _: &PgStore, _: &CompletePublicationRequest<'_>, _: &crate::StreamUploadPartStorageSnapshot, _: &crate::StreamPartFinalizeInput<'_>, _: Option<&crate::ChecksumBytes>, _: &crate::metadata_command::BucketWriteReservationProof) -> Result<crate::metadata_command::CommitStreamPartCommand, StagingWindowConfirmationError> { unimplemented!() }
                pub fn stream_part_finalize_snapshot(&self, _: &PgStore, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::StreamUploadPartStorageSnapshot, StagingWindowConfirmationError> { unimplemented!() }
                pub fn into_remote_session_identity(self) -> Option<crate::node_client::MetadataCommandSessionIdentity> { None }
                pub fn stream_embedded_replica_target(&self, _: &Route, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: u32) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_stream_put_terminal_response(&self, _: &(), _: &crate::StreamPutFinalizeStorageSnapshot, _: &crate::StreamPutCommitInput, _: MetadataCommandId, _: &crate::metadata_command::CommitDirectPutObjectCommand) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn stream_put_snapshot_request(&self, _: u32, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::storage_rpc::complete_stream_put_snapshot::EncodedRequest, StagingWindowConfirmationError> { unimplemented!() }
                pub fn stream_part_snapshot_request(&self, _: u32, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::storage_rpc::complete_stream_part_snapshot::EncodedRequest, StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_stream_part_contender_owner(&self, _: &PgStore, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_stream_put_contender_owner(&self, _: &PgStore, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn publication_cutoff(&self) -> crate::storage_rpc::StorageRpcOperationDeadline { unimplemented!() }
                pub fn require_stream_put_terminal_snapshot(&self, _: &PgStore, _: u32, _: &(), _: &crate::StreamPutFinalizeStorageSnapshot) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_stream_part_terminal_snapshot(&self, _: &PgStore, _: u32, _: &(), _: &crate::StreamUploadPartStorageSnapshot) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn stream_put_terminal_command(&self, _: &PgStore, _: &CompletePublicationRequest<'_>, _: &crate::StreamPutFinalizeStorageSnapshot, _: &crate::StreamPutCommitInput) -> Result<crate::metadata_command::CommitDirectPutObjectCommand, StagingWindowConfirmationError> { unimplemented!() }
                pub fn stream_put_finalize_snapshot(&self, _: &PgStore, _: u32, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::StreamPutFinalizeStorageSnapshot, StagingWindowConfirmationError> { unimplemented!() }
                pub fn reinspect_direct_prefix_remote(&mut self, _: &Route, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: &crate::node_client::MetadataCommandSessionIdentity, _: Instant, _: crate::storage_rpc::StorageRpcOperationDeadline) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn reinspect_prefix_embedded(&mut self, _: &EmbeddedPublicationSection<'_>, _: &(), _: Instant) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn direct_encoding_geometry(&self, _: &(), _: u64) -> Result<([u8;16], crate::GenerationId, crate::EcShape), StagingWindowConfirmationError> { unimplemented!() }
                pub fn direct_ciphertext_size(&self, _: &(), _: u64) -> Result<u64, StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_direct_terminal_response(&self, _: &(), _: &DirectStagingManifest, _: &crate::StreamPutCommitInput, _: &crate::DirectPutCommitStorageSnapshot, _: &crate::metadata_command::CommitDirectPutObjectCommand) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_direct_snapshot_response(&self, _: &(), _: &UnixStorageNodeClient, _: &crate::DirectPutCommitStorageSnapshot) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_direct_terminal_snapshot(&self, _: &PgStore, _: u32, _: &(), _: &crate::DirectPutCommitStorageSnapshot) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn direct_encryption_subject(&self, _: &(), _: &crate::ObjectEncryption) -> Result<crate::ObjectEncryptionSubject, StagingWindowConfirmationError> { unimplemented!() }
                pub fn direct_terminal_command(&self, _: &PgStore, _: &CompletePublicationRequest<'_>, _: &DirectStagingManifest, _: &crate::StreamPutCommitInput, _: &crate::DirectPutCommitStorageSnapshot) -> Result<crate::metadata_command::CommitDirectPutObjectCommand, StagingWindowConfirmationError> { unimplemented!() }
                pub fn direct_manifest(&self, _: &(), _: u64, _: u64, _: &std::collections::BTreeMap<u8, crate::WriteAck>) -> Result<DirectStagingManifest, StagingWindowConfirmationError> { unimplemented!() }
                pub fn direct_commit_snapshot(&self, _: &PgStore, _: u32, _: &()) -> Result<crate::DirectPutCommitStorageSnapshot, StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_append_response(&self, _: &ContextualCommand, _: &crate::metadata_command::AppendStreamSegmentCommand, _: &(), _: super::super::payload_placement::PayloadPlacementInput<'_>, _: u64) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn file_descriptor(&self, _: &()) -> Result<Vec<u8>, StagingWindowConfirmationError> { Ok(Vec::new()) }
                pub fn require_remote_session(&self, _: &CompletePrimarySessionBorrow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn reconfirm_parked_append<'a>(&mut self, _: &crate::node_client::CompletePrimaryReleaseReceipt, _: &Route, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: (Instant, crate::storage_rpc::StorageRpcOperationDeadline), _: impl FnOnce() -> Result<CompletePublicationRequest<'a>, StagingWindowConfirmationError>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn reinspect_stream_prefix_remote(&mut self, _: &Route, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn inspect_direct_files_remote(&self, _: &mut CompletePrimarySessionBorrow<'_>, _: u32, _: u32, _: &()) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn acknowledgement_batch(&self, _: &(), _: u64, _: &std::collections::BTreeMap<u8, crate::WriteAck>) -> Result<StagingAcknowledgementRecords, StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_stream_files(&self, _: &PgStore, _: u32, _: &(), _: &crate::StreamUploadSegmentRecord, _: &crate::types::ExpectedStreamAppendState) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn stream_file_location(&self, _: &(), _: super::super::payload_placement::PayloadPlacementInput<'_>, _: &crate::StreamUploadSegmentRecord, _: u8, _: usize) -> Result<(crate::cluster::ShardLocation, crate::ShardKey), StagingWindowConfirmationError> { unimplemented!() }
                pub fn stream_acknowledgement_route(&self, _: &(), _: &crate::StreamUploadSegmentRecord) -> Result<(crate::PgId, crate::NodeId), StagingWindowConfirmationError> { unimplemented!() }
                pub fn require_direct_files(&self, _: &PgStore, _: u32, _: &()) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn file_effect_fence(&self) -> Result<crate::types::AdmittedRouteEffectFence, StagingWindowConfirmationError> { Ok(crate::types::AdmittedRouteEffectFence) }
                pub fn direct_file_location(&self, _: &(), _: super::super::payload_placement::PayloadPlacementInput<'_>, _: u8, _: u64, _: usize) -> Result<(crate::cluster::ShardLocation, crate::ShardKey), StagingWindowConfirmationError> { unimplemented!() }
                pub fn deadline(&self) -> Instant { Instant::now() }
                pub fn effect_fence(&self) -> crate::types::AdmittedRouteEffectFence { crate::types::AdmittedRouteEffectFence }
                pub fn require_store_prefix(&self, _: &PgStore, _: u32, _: &()) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn require_valid(&self) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
                pub fn stream_put_eof_expected(&self, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::types::ExpectedStreamAppendState, StagingWindowConfirmationError> { unimplemented!() }
                pub fn stream_part_eof_expected(&self, _: &(), _: &crate::types::ExpectedStreamAppendState) -> Result<crate::types::ExpectedStreamAppendState, StagingWindowConfirmationError> { unimplemented!() }
                pub fn observation(&self) -> &StagingWindowConfirmationObservation { &StagingWindowConfirmationObservation }
            }
            pub fn prepare_confirmed_stream_window(_: &PgStore, _: super::super::payload_placement::PayloadPlacementInput<'_>, _: &StreamWindowAllocationPermit<'_, '_>, _: &super::super::engine::EmbeddedPublicationAuthority<'_>, _: &CompletePublicationRequest<'_>) -> Result<crate::StreamUploadSegmentRecord, StagingWindowConfirmationError> { unimplemented!() }
        }
        pub struct EmbeddedPublicationSection<'a>(&'a ());
        impl EmbeddedPublicationSection<'_> {
            pub fn install_stream_part_terminal(&self, _: &CompletePublicationRequest<'_>, _: StreamPartTerminalInstallation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn install_stream_put_terminal(&self, _: &CompletePublicationRequest<'_>, _: StreamPutTerminalInstallation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
        }
        impl EmbeddedPublicationSection<'_> { pub fn prepare_stream_put_terminal(&self, _: &StreamPutTerminalPreparation<'_, '_>) -> Result<payload_staging::CapturedStreamPutTerminal, StagingWindowConfirmationError> { unimplemented!() } }
        impl EmbeddedPublicationSection<'_> {
            pub fn prepare_stream_part_terminal(&self, _: &StreamPartTerminalPreparation<'_, '_>) -> Result<CapturedStreamPartTerminal, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_put_snapshot(&self, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<StreamPutStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_part_snapshot(&self, _: &StreamPartSnapshotPreparation<'_, '_>) -> Result<StreamPartStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
        }
        impl EmbeddedPublicationSection<'_> { pub fn deadline(&self) -> Instant { Instant::now() } }
        impl EmbeddedPublicationSection<'_> {
            pub fn introduction_identity(&self) -> crate::cluster::EmbeddedPublicationSectionIdentity { unimplemented!() }
            pub fn install_direct_terminal(&self, _: &CompletePublicationRequest<'_>, _: DirectTerminalInstallation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn prepare_direct_terminal(&self, _: &DirectTerminalPreparation<'_, '_>) -> Result<payload_staging::CapturedDirectTerminal, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_direct_contender(&self, _: &DirectStagingPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_stream_part_contender(&self, _: &StreamPartSnapshotPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_stream_put_contender(&self, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_acknowledged_direct_payload(&self, _: &DirectStagingPreparation<'_, '_>) -> Result<DirectStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
            pub fn application_target(&self, _: u32) -> Result<(), StoreError> { Ok(()) }
            pub fn install_acknowledged_stream_append(&self, _: &CompletePublicationRequest<'_>, _: StreamAppendInstallation<'_, '_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn prepare_acknowledged_stream_append(&self, _: &StreamAppendPreparation<'_, '_>) -> Result<payload_staging::CapturedStreamAppend, StagingWindowConfirmationError> { unimplemented!() }
            pub fn require_stream_file_window(&self, _: &AllocatedStreamWindow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn require_direct_file_window(&self, _: &ConfirmedStagingWindow<'_>) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn runtime(&self) -> Result<&crate::node::LocalNodeRuntime, StoreError> { unimplemented!() }
            pub fn require_effect(&self) -> Result<(), StoreError> { Ok(()) }
            pub fn node_id(&self) -> u32 { 0 }
        }
        impl EmbeddedPublicationSection<'_> { pub fn allocate_confirmed_stream_window(&self, _: &StreamWindowAllocationPermit<'_, '_>) -> Result<crate::StreamUploadSegmentRecord, StagingWindowConfirmationError> { unimplemented!() } }
        pub struct UnixStorageNodeClient;
        impl UnixStorageNodeClient {
            pub fn open_complete_fanout_primary(&self, _: &Route, _: Instant) -> Result<UnixStorageNodeMetadataCommandSession, StoreError> { unimplemented!() }
            pub fn node_id(&self) -> u32 { 0 }
            pub fn send_staging_acknowledgements(&self, _: &RemoteStagingAcknowledgementAttempt<'_, '_>) -> Result<(), StagingWindowConfirmationError> { unimplemented!() }
            pub fn send_direct_staging_file(&self, _: &RemoteDirectFileAttempt<'_, '_>) -> Result<crate::WriteAck, StagingWindowConfirmationError> { unimplemented!() }
            pub fn send_stream_staging_file(&self, _: &RemoteStreamFileAttempt<'_, '_>) -> Result<crate::WriteAck, StagingWindowConfirmationError> { unimplemented!() }
        }
        pub struct UnixStorageNodeMetadataCommandSession;
        pub struct MetadataCommandSessionIdentity;
        pub struct CompletePrimaryReleaseReceipt;
        pub struct CompletePrimarySessionBorrow<'a>(&'a ());
        impl CompletePrimarySessionBorrow<'_> {
            pub fn inspect_stream_introduction_pending(&mut self, _: &UnixStorageNodeClient, _: &CompletePendingRequest<'_>, _: crate::storage_rpc::StorageRpcOperationDeadline) -> Result<CompletePendingEvidence, StoreError> { unimplemented!() }
            pub fn bind_parked_put_abort(&self, _: &UnixStorageNodeClient, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<crate::node_client::ParkedPutAbortTransport, StagingWindowConfirmationError> { unimplemented!() }
            pub fn install_parked_put_abort(&mut self, _: &crate::node_client::ParkedPutAbortTransport) -> Result<Vec<u8>, PendingMetadataCommandSlotInsertError> { unimplemented!() }
            pub fn inspect_stream_put_contender(&mut self, _: &UnixStorageNodeClient, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_stream_part_contender(&mut self, _: &UnixStorageNodeClient, _: &StreamPartSnapshotPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_put_terminal(self, _: &UnixStorageNodeClient, _: &StreamPutTerminalPreparation<'_, '_>) -> Result<payload_staging::CapturedStreamPutTerminal, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_put_snapshot(&mut self, _: &UnixStorageNodeClient, _: &StreamPutSnapshotPreparation<'_, '_>) -> Result<StreamPutStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_part_snapshot(&mut self, _: &UnixStorageNodeClient, _: &StreamPartSnapshotPreparation<'_, '_>) -> Result<StreamPartStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_stream_part_terminal(self, _: &UnixStorageNodeClient, _: &RemoteStreamPartPreparation<'_, '_>) -> Result<CapturedStreamPartTerminal, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_direct_contender(&mut self, _: &UnixStorageNodeClient, _: &DirectStagingPreparation<'_, '_>) -> Result<CompletePendingEvidence, StagingWindowConfirmationError> { unimplemented!() }
            pub fn inspect_window_primary(&mut self, _: crate::storage_rpc::complete_window_primary::Request<'_>, _: Option<NodeId>) -> Result<(), StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_direct_terminal(&mut self, _: &UnixStorageNodeClient, _: &DirectTerminalPreparation<'_, '_>) -> Result<payload_staging::CapturedDirectTerminal, StagingWindowConfirmationError> { unimplemented!() }
            pub fn prepare_direct_snapshot(&mut self, _: &UnixStorageNodeClient, _: &DirectStagingPreparation<'_, '_>) -> Result<DirectStagingSnapshot, StagingWindowConfirmationError> { unimplemented!() }
            pub fn require_identity(&self, _: &MetadataCommandSessionIdentity) -> Result<(), StoreError> { Ok(()) }
            pub fn prepare_stream_append(&mut self, _: &StreamAppendPreparation<'_, '_>) -> Result<payload_staging::CapturedStreamAppend, StagingWindowConfirmationError> { unimplemented!() }
            pub fn release_until(self) -> Result<(), StoreError> { Ok(()) }
            pub fn release_with_receipt(self) -> Result<CompletePrimaryReleaseReceipt, StoreError> { Ok(CompletePrimaryReleaseReceipt) }
            pub fn inspect_stream_file_primary(&mut self, _: &[u8]) -> Result<(), StoreError> { Ok(()) }
        }
        impl UnixStorageNodeMetadataCommandSession {
            pub fn require_identity(&self, _: &MetadataCommandSessionIdentity) -> Result<(), StoreError> { Ok(()) }
            pub fn require_origin(&self, _: &UnixStorageNodeClient) -> Result<(), StoreError> { Ok(()) }
            pub fn identity(&self) -> MetadataCommandSessionIdentity { MetadataCommandSessionIdentity }
            pub fn borrow_complete_primary(&self, _: &UnixStorageNodeClient, _: u32, _: u64, _: Instant) -> Result<CompletePrimarySessionBorrow<'_>, StoreError> { unimplemented!() }
            pub fn send_stream_allocation(&self, _: &UnixStorageNodeClient, _: RemoteStreamAllocationAttempt<'_, '_>) -> Result<crate::StreamUploadSegmentRecord, StagingWindowConfirmationError> { unimplemented!() }
        }
        pub struct Route;
        pub struct Encoder;
        impl Encoder {
            pub fn encode<E: From<StoreError>>(&self, _: &[u8;16], _: crate::GenerationId, _: &[u8], _: crate::EcShape, _: impl FnOnce(&[(crate::ShardKey, &[u8])]) -> Result<Vec<(crate::ShardKey, crate::WriteAck)>, E>) -> Result<(), E> { unimplemented!() }
        }
        impl Route {
            pub fn retain_current(&self) -> Result<Self, StoreError> { Ok(Self) }
            pub fn is_request_current(&self) -> bool { true }
            pub fn begin_direct_put_terminal_work(&self, _: Instant, _: crate::storage_rpc::StorageRpcOperationDeadline) -> crate::cluster::DirectPutTerminalWork { unimplemented!() }
            pub fn staging_payload_encoder(&self) -> Result<Encoder, StoreError> { Ok(Encoder) }
            pub fn embedded_replica_target_in_session(&self, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: &MetadataCommandSessionIdentity, _: u32, _: Instant) -> Result<(), StoreError> { Ok(()) }
            pub fn require_client(&self, _: &UnixStorageNodeClient) -> Result<(), StoreError> { Ok(()) }
            pub fn require_complete_replica_clients(&self, _: &[&UnixStorageNodeClient]) -> Result<(), StoreError> { Ok(()) }
            pub fn staging_remote_ack_client(&self, _: crate::PgId, _: crate::NodeId) -> Result<&'static UnixStorageNodeClient, StoreError> { unimplemented!() }
            pub fn remote_append_primary_client(&self) -> Result<&'static UnixStorageNodeClient, StoreError> { unimplemented!() }
            pub fn parked_append_identity(&self) -> crate::cluster::ParkedAppendRouteIdentity { unimplemented!() }
            pub fn remote_append_member_client(&self, _: crate::NodeId) -> Result<&'static UnixStorageNodeClient, StoreError> { unimplemented!() }
            pub fn staging_remote_file_client(&self, _: &crate::cluster::ShardLocation) -> Result<&'static UnixStorageNodeClient, StoreError> { unimplemented!() }
            pub fn require_staging_ack_client(&self, _: crate::PgId, _: crate::NodeId, _: &UnixStorageNodeClient) -> Result<(), StoreError> { Ok(()) }
            pub fn require_staging_file_client(&self, _: &crate::cluster::ShardLocation, _: &UnixStorageNodeClient) -> Result<(), StoreError> { Ok(()) }
            pub fn embedded_staging_ack_runtime(&self, _: crate::PgId, _: crate::NodeId, _: crate::ClusterEpoch) -> Result<&crate::node::LocalNodeRuntime, StoreError> { unimplemented!() }
            pub fn epoch(&self) -> u64 { 1 }
            pub fn topology(&self) -> &() { &() }
            pub fn staging_file_placement(&self) -> Result<(super::payload_placement::PayloadPlacementInput<'_>, crate::types::AdmittedRouteEffectFence), StoreError> { unimplemented!() }
            pub fn embedded_staging_file_runtime(&self, _: &crate::cluster::ShardLocation) -> Result<&crate::node::LocalNodeRuntime, StoreError> { unimplemented!() }
            pub fn primary(&self) -> u32 { 0 }
            pub fn nodes(&self) -> impl Iterator<Item = u32> { [0, 1, 2].into_iter() }
            pub fn require_embedded_section(&self, _: &EmbeddedPublicationSection<'_>) -> Result<(), StoreError> { Ok(()) }
            pub fn window_confirmation_deadline(&self, _: &UnixStorageNodeClient, d: Instant) -> Result<Instant, StoreError> { Ok(d) }
            pub fn intersect_deadline(&self, d: Instant, p: Portable) -> (Instant, Portable) { (d, p) }
            pub fn is_historical(&self) -> bool { false }
        }
        pub struct Context;
        trait Quiescence { fn is_quiescent(&self) -> bool; }
        impl Quiescence for () { fn is_quiescent(&self) -> bool { true } }
        impl Context {
            pub fn terminal_work(&self) -> TerminalWorkObservation { TerminalWorkObservation { retained_finalization_proof: false } }
            pub fn terminal_slot_work(&self) -> payload_staging::TerminalSlotWork { payload_staging::TerminalSlotWork::Quiescent }
            pub fn terminal_releases_reservation(&self, _: &crate::metadata_command::BucketWriteReservationProof) -> bool { false }
            pub fn encode_stream_allocation(&self, _: u32, _: &payload_staging::CapturedWindowRead, _: &crate::PrepareStreamUploadSegmentAppendReq, _: &crate::types::ExpectedStreamAppendState) -> Result<Vec<u8>, StagingWindowConfirmationError> { unimplemented!() }
            pub fn require_stream_allocation_window(&self, _: &PgStore, _: &crate::PrepareStreamUploadSegmentAppendReq) -> Result<(), StagingWindowConfirmationError> { Ok(()) }
            pub fn capture_window_read_embedded(&self, _: &EmbeddedPublicationSection<'_>, _: Instant) -> Result<payload_staging::CapturedWindowRead, StagingWindowConfirmationError> { unimplemented!() }
            pub fn capture_reinspected_window_read_embedded(&self, _: &EmbeddedPublicationSection<'_>, _: Instant) -> Result<payload_staging::CapturedWindowRead, StagingWindowConfirmationError> { unimplemented!() }
            pub fn capture_window_read_remote(&self, _: &Route, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: Instant) -> Result<payload_staging::CapturedWindowRead, StagingWindowConfirmationError> { unimplemented!() }
        }
        type Inspected = CompletePendingEvidence;
        pub enum PublicationSource { Inspected(Inspected), Submitted { evidence: Context, deadline: PublicationDeadline } }
        impl PublicationSource { pub fn request(&self, _: u32) -> Result<CompletePublicationRequest<'_>, String> { unimplemented!() } }
        pub struct Sender { source: PublicationSource, node_id: NodeId, applications: std::collections::BTreeMap<NodeId, ApplicationObservation> }
        type CompletePublicationSender = Sender;
        impl Sender {
            pub fn operation_bounds(&self) -> (Instant, Portable) { unimplemented!() }
            pub fn try_bind_fanout(self, route: Route) -> Result<Owner, Box<(Self, Route, StoreError)>> { Ok(Owner { route, sender: self }) }
            pub fn require_cohort_subject(&self, _: &Route) -> Result<(), StoreError> { Ok(()) }
            pub fn apply_embedded_in_cohort(&mut self, _: &Route, _: &EmbeddedPublicationSection<'_>, _: NodeId, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_remote_replica_in_cohort(&mut self, _: &Route, _: &UnixStorageNodeClient, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn id(&self) -> Option<MetadataCommandId> { Some(MetadataCommandId) }
            pub fn observation(&self) -> PublicationObservation { PublicationObservation::NoAttemptObserved }
            pub fn application_observation(&self, _: u32) -> ApplicationObservation { ApplicationObservation::NoAttemptObserved }
            pub fn send_embedded(&mut self, _: &EmbeddedPublicationSection<'_>, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn send_remote_held(&mut self, _: &mut crate::node_client::CompletePrimarySessionBorrow<'_>, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_remote_held(&mut self, _: &mut crate::node_client::CompletePrimarySessionBorrow<'_>, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_remote_in_fanout(&mut self, _: &UnixStorageNodeClient, _: &Route, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_embedded(&mut self, _: &(), _: Instant) -> Result<(), FanoutError> { Ok(()) }
        }
        pub struct Owner { route: Route, sender: Sender }
        type CompleteFanoutSender<'a> = Owner;
        pub struct PublicationDeadline(std::sync::OnceLock<Cutoff>);
        pub struct Cutoff { local: Instant, portable: Portable }
        type Portable = crate::storage_rpc::StorageRpcOperationDeadline;
        type CapturedPublicationDeadline = Cutoff;
        impl Owner {
            pub fn publication_observation(&self) -> PublicationObservation { unimplemented!() }
            pub fn publish(&mut self, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn application_observation(&self, _: u32) -> ApplicationObservation { unimplemented!() }
            pub fn apply_primary(&mut self, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_replica(&mut self, _: &UnixStorageNodeClient, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn into_terminal(self) -> Result<CompleteTerminalHandoff<'static>, TerminalHandoffFailure> { unimplemented!() }
            pub fn publish_embedded(&mut self, _: &EmbeddedPublicationSection<'_>, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn apply_embedded(&mut self, _: &EmbeddedPublicationSection<'_>, _: u32, _: Instant) -> Result<(), FanoutError> { Ok(()) }
            pub fn open_primary_session(&self, _: &UnixStorageNodeClient, _: Instant) -> Result<UnixStorageNodeMetadataCommandSession, StoreError> { unimplemented!() }
            pub fn work_deadline(&self) -> Instant { Instant::now() }
            pub fn captured_deadline(&self) -> Cutoff { Cutoff { local: Instant::now(), portable: Portable { portable_wall_valid_until_ms: 0 } } }
            pub fn require_primary(&self, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession) -> Result<(), StoreError> { Ok(()) }
        }
        #[derive(Clone, Copy, PartialEq)] pub enum TerminalSlotRetirementObservation { Retired }
        #[derive(Debug)] pub enum CompleteRetirementSendError { NotSent(StoreError), Unconfirmed(StoreError) }
        impl std::fmt::Display for CompleteRetirementSendError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("retirement error") } }
        impl std::error::Error for CompleteRetirementSendError {}
        impl std::fmt::Display for StoreError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") } }
        impl std::error::Error for StoreError {}
        pub struct CompleteTerminalHandoff<'a> { owner: Owner, retirement: TerminalSlotRetirementObservation, lifetime: &'a () }
        pub struct TerminalHandoffFailure;
        impl TerminalHandoffFailure { pub fn into_parts(self) -> (Box<Owner>, FanoutError) { unimplemented!() } }
        struct ParkedAppendTerminalEvidence;
        impl ParkedAppendTerminalEvidence {
            fn captured_deadline(&self) -> Cutoff { unimplemented!() }
            fn anchor_request(&self) -> Result<CompletePublicationRequest<'_>, StagingWindowConfirmationError> { unimplemented!() }
            fn into_resumed_terminal(self, _: Route) -> CompleteTerminalHandoff<'static> { unimplemented!() }
        }
        pub struct TerminalWorkObservation { pub retained_finalization_proof: bool }
        #[derive(Clone, Copy, PartialEq, Eq)]
        pub enum TerminalReservationObservation { NotRequired, NoAttemptObserved, Unconfirmed, Released }
        impl<'a> CompleteTerminalHandoff<'a> {
            fn into_parked_append_terminal(self) -> ParkedAppendTerminalEvidence { ParkedAppendTerminalEvidence }
            pub fn stream_part_outcome(&self) -> Result<crate::FinalizeStreamPartOutcome<()>, StoreError> { unimplemented!() }
            pub fn stream_put_outcome(&self) -> Result<crate::FinalizeStreamPutOutcome<()>, StoreError> { unimplemented!() }
            pub fn direct_put_outcome(&self) -> Result<crate::FinalizeDirectPutObjectOutcome, StoreError> { Ok(crate::FinalizeDirectPutObjectOutcome) }
            pub fn work(&self) -> TerminalWorkObservation { TerminalWorkObservation { retained_finalization_proof: false } }
            pub fn retained_finalizer_reservation_observation(&self) -> TerminalReservationObservation { TerminalReservationObservation::NotRequired }
            pub fn release_retained_finalizer_reservation(&mut self) -> Result<(), crate::BucketSnapshotLoadError> { Ok(()) }
            pub fn reservation_observation(&self) -> TerminalReservationObservation { TerminalReservationObservation::NotRequired }
            pub fn release_reservation(&mut self) -> Result<(), crate::BucketSnapshotLoadError> { Ok(()) }
            pub fn application_observation(&self, _: u32) -> ApplicationObservation { ApplicationObservation::Applied }
            pub fn slot_retirement_observation(&self) -> TerminalSlotRetirementObservation { TerminalSlotRetirementObservation::Retired }
            pub fn retire_embedded(&mut self, _: &EmbeddedPublicationSection<'_>, _: Instant) -> Result<(), CompleteRetirementSendError> { Ok(()) }
            pub fn retire_remote(&mut self, _: &UnixStorageNodeClient, _: &UnixStorageNodeMetadataCommandSession, _: Instant) -> Result<(), CompleteRetirementSendError> { Ok(()) }
            pub fn retire_remote_held(&mut self, _: &mut crate::node_client::CompletePrimarySessionBorrow<'_>, _: Instant) -> Result<(), CompleteRetirementSendError> { Ok(()) }
            fn from_confirmed_owner(owner: CompleteFanoutSender<'a>, _: TerminalWorkObservation, _: payload_staging::TerminalSlotWork) -> Self { Self { owner, retirement: TerminalSlotRetirementObservation::Retired, lifetime: &() } }
            pub fn id(&self) -> MetadataCommandId { MetadataCommandId }
            pub fn require_valid(&self) -> Result<(), StoreError> { Ok(()) }
        }
        #[path = "OWNER_PATH"] mod window;
        pub(in crate::node_runtime) use window::{StreamPutSnapshotPreparation, StreamPutStagingSnapshot, StreamPutTerminalPreparation};
        pub(in crate::node_runtime) use window::{StreamPartSnapshotPreparation, StreamPartStagingSnapshot, StreamPartTerminalPreparation, RemoteStreamPartPreparation};
        pub(crate) use window::StreamPartRequestCustody;
        pub(in crate::node_runtime) use window::{StreamPartTerminalInstallation, StreamPartTerminalInstallationProof, StreamPartTerminalInstallationObservation};
        pub(in crate::node_runtime) use window::{StreamPutTerminalInstallation, StreamPutTerminalInstallationProof, StreamPutTerminalInstallationObservation};
        pub(in crate::node_runtime) use window::{DirectStagingPreparation, DirectStagingSnapshot, DirectTerminalPreparation, DirectTerminalInstallation, DirectTerminalInstallationObservation, DirectTerminalInstallationProof};
        pub(in crate::node_runtime) use window::{StreamAppendInstallation, StreamAppendInstallationProof, StreamAppendInstallationObservation, StreamAppendPreparation, RemoteStagingAcknowledgementAttempt, StagingAcknowledgementBatch, StreamStagingFileWriter, DirectStagingFileWriter, RemoteDirectFileAttempt, RemoteStreamFileAttempt, RemoteStreamAllocationAttempt, AllocatedStreamWindow, StreamWindowAllocationFailure, StreamWindowAllocationPermit, ConfirmedStagingWindow, StagingWindowHandoffFailure};
        mod sibling {
            use super::*;
            /* PROBES_BEGIN */
            fn probe<'a>(terminal: CompleteTerminalHandoff<'a>, confirmed: ConfirmedStagingWindow<'a>, failure: StagingWindowHandoffFailure<'a>, section: &EmbeddedPublicationSection<'_>, owned_section: EmbeddedPublicationSection<'_>, client: &UnixStorageNodeClient, session: &UnixStorageNodeMetadataCommandSession, allocated: AllocatedStreamWindow<'a>, allocation_failure: StreamWindowAllocationFailure<'a>, request: &crate::PrepareStreamUploadSegmentAppendReq, expected: &crate::types::ExpectedStreamAppendState, prepared_intro: window::DirectIntroductionFilePreparation<'a>, scope: &mut crate::cluster::StreamPartFinalizationScope<'_, '_>) {
                PROBE
            }
            /* PROBES_END */
        }
    }
}
mod clock { pub fn current_time_millis() -> u64 { 0 } pub fn monotonic_time_millis() -> u64 { 0 } }
mod node_client {
    pub use crate::node_runtime::pg_store::{CompletePrimaryReleaseReceipt, CompletePrimarySessionBorrow, MetadataCommandSessionIdentity};
    pub struct ParkedPutAbortTransport;
    impl ParkedPutAbortTransport { pub fn decode_response(&self, _: &[u8]) -> Result<(), String> { unimplemented!() } }
}
pub struct PrepareStreamUploadSegmentAppendReq { pub session_id: String, pub segment_index: u32, pub size: u64, pub segment_crc64: u64, pub payload_crc64: u64 }
#[derive(Clone, PartialEq, Eq)] pub struct StreamUploadSegmentRecord { pub session_id: String, pub segment_index: u32, pub size: u64, pub segment_crc64: u64, pub payload_crc64: u64, pub data_pg_id: u32, pub ec_k: u8, pub ec_m: u8, pub segment_okh: [u8;16], pub segment_vid: u64, pub shard_integrity: Option<()> }
#[derive(Clone)] pub struct ObjectEncryption;
pub struct FinalizeDirectPutObjectOutcome;
pub struct FinalizeStreamPutOutcome<T> { pub value: T, pub version_id: (), pub encryption: ObjectEncryption, pub live_tags: (), pub live_size: u64, pub live_last_modified: u64, pub stale_generation_id: Option<u64> }
pub struct FinalizeStreamPartOutcome<T> { pub value: T, pub last_modified: u64 }
impl ObjectEncryption { pub fn segment_stored_size(&self, _: u64) -> Option<u64> { Some(20) } }
impl ObjectEncryption { pub fn managed_encryption_algorithm(&self) -> Option<()> { None } }
pub struct EcShape { pub k: u8, pub m: u8 }
#[derive(Clone, PartialEq)] pub enum StreamUploadTarget { PutObject, UploadPart { upload_id: String, part_number: u32 } }
#[derive(Clone)] pub struct StreamUploadRecord { pub bucket: String, pub key: String, pub session_id: String, pub target: StreamUploadTarget, pub encryption: ObjectEncryption, pub bucket_incarnation_generation: u64 }
mod metadata_command { #[derive(Clone)] pub struct BucketWriteReservationProof; pub struct CommitStreamPartCommand; pub struct CommitDirectPutObjectCommand; pub struct AppendStreamSegmentCommand { pub bucket: String, pub key: String, pub target: crate::StreamUploadTarget, pub segment: crate::StreamUploadSegmentRecord } }
pub struct BucketWriteReservationRecord;
impl metadata_command::BucketWriteReservationProof {
    fn matches_record(&self, _: &BucketWriteReservationRecord) -> bool { true }
}
pub type NodeId = u32;
#[derive(Debug)] pub enum BucketSnapshotLoadError { Store(node_runtime::pg_store::StoreError) }
impl std::fmt::Display for BucketSnapshotLoadError { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("bucket snapshot error") } }
impl std::error::Error for BucketSnapshotLoadError {}
impl From<node_runtime::pg_store::StoreError> for BucketSnapshotLoadError { fn from(error: node_runtime::pg_store::StoreError) -> Self { Self::Store(error) } }
pub type PgTopology = ();
pub type PgId = u32;
pub type ClusterEpoch = u64;
mod storage_rpc {
    pub mod complete_stream_part_prepare {
        pub struct EncodedRequest;
        impl EncodedRequest { pub fn bytes(&self) -> &[u8] { &[] } }
        pub struct Request<'a> { pub snapshot_request: &'a [u8], pub snapshot_sha256: [u8;32], pub total_size: u64, pub payload_crc64: u64, pub checksum: Option<crate::ChecksumBytes>, pub proof: crate::metadata_command::BucketWriteReservationProof }
        pub fn snapshot_digest(_: &crate::StreamUploadPartStorageSnapshot) -> Result<[u8;32],String> { unimplemented!() }
        pub fn encode_request(_: &Request<'_>) -> Result<EncodedRequest,String> { unimplemented!() }
    }
    pub mod complete_stream_put_contender {
        pub fn decode_response<'a>(_: &[u8], _: &'a [u8]) -> Result<&'a [u8], String> { unimplemented!() }
    }
    pub mod complete_stream_part_contender {
        pub fn decode_response<'a>(_: &[u8], _: &'a [u8]) -> Result<&'a [u8], String> { unimplemented!() }
    }
    pub mod complete_stream_put_prepare {
        pub struct EncodedRequest;
        pub struct Request<'a> { pub snapshot_request: &'a [u8], pub snapshot_sha256: [u8;32], pub commit: crate::StreamPutCommitInput }
        pub fn snapshot_digest(_: &crate::StreamPutFinalizeStorageSnapshot) -> Result<[u8;32], String> { unimplemented!() }
        pub fn encode_request(_: &Request<'_>) -> Result<EncodedRequest, String> { unimplemented!() }
    }
    pub mod complete_stream_part_snapshot {
        pub struct EncodedRequest;
        impl EncodedRequest {
            pub fn bytes(&self) -> &[u8] { &[] }
            pub fn decode_response(&self, _: &[u8]) -> Result<crate::StreamUploadPartStorageSnapshot, String> { unimplemented!() }
        }
    }
    pub mod complete_stream_put_snapshot {
        pub struct EncodedRequest;
        impl EncodedRequest {
            pub fn bytes(&self) -> &[u8] { &[] }
            pub fn decode_response(&self, _: &[u8]) -> Result<crate::StreamPutFinalizeStorageSnapshot, String> { unimplemented!() }
        }
    }
    pub mod complete_window_primary {
        pub struct Request<'a> { pub route: super::complete_settled_prefix::Request, pub descriptor: &'a [u8] }
    }
    pub struct StorageRpcDirectPutCommitSnapshotResponse { pub snapshot: crate::DirectPutCommitStorageSnapshot }
    pub fn encode_direct_put_commit_snapshot_response(_: &StorageRpcDirectPutCommitSnapshotResponse) -> Vec<u8> { Vec::new() }
    pub mod complete_direct_prepare {
        pub struct EncodedRequest;
        pub struct Request<'a> { pub snapshot_request: &'a [u8], pub snapshot_sha256: [u8;32], pub segment_crc64: u64, pub provisional: crate::ObjectEncryption, pub commit: crate::StreamPutCommitInput }
        pub fn encode_request(_: &Request<'_>) -> Result<EncodedRequest, String> { unimplemented!() }
    }
    pub fn decode_direct_put_commit_snapshot_response(_: &[u8]) -> Result<StorageRpcDirectPutCommitSnapshotResponse, String> { unimplemented!() }
    pub mod complete_direct_snapshot {
        pub struct EncodedRequest;
        pub fn encode_request(_: &super::complete_staging_ack::Request<'_>) -> Result<EncodedRequest, String> { Ok(EncodedRequest) }
        impl EncodedRequest {
            pub fn bytes(&self) -> &[u8] { &[] }
            pub fn decode_response<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], String> { Ok(bytes) }
        }
    }
    pub mod complete_stream_append_prepare {
        pub struct EncodedRequest;
        pub fn encode_request(_: &super::complete_staging_ack::Request<'_>) -> Result<EncodedRequest, String> { Ok(EncodedRequest) }
    }
    pub mod complete_staging_ack {
        pub use super::complete_staging_file::Provenance;
        pub struct Receipt { pub shard_index: u8, pub ack: crate::WriteAck }
        pub struct Request<'a> { pub receiver: super::complete_settled_prefix::Request, pub provenance: Provenance<'a>, pub receipts: Vec<Receipt> }
        pub struct EncodedRequest;
        pub fn encode_request(_: &Request<'_>) -> Result<EncodedRequest, String> { Ok(EncodedRequest) }
        impl EncodedRequest {
            pub fn bytes(&self) -> &[u8] { &[] }
            pub fn decode_response(&self, _: &[u8]) -> Result<(), String> { Ok(()) }
        }
    }
    pub mod complete_settled_prefix {
        pub struct Request { pub node: u32, pub pg: u32, pub epoch: u64, pub topology: [u8;32], pub deadline: super::StorageRpcOperationDeadline }
        pub fn topology_digest(_: &()) -> [u8;32] { [0;32] }
    }
    pub mod complete_staging_file {
        pub enum Provenance<'a> { Direct { descriptor: &'a [u8], logical_size: u64 }, Stream { inspection: &'a [u8] } }
        pub struct Request<'a> { pub receiver: super::complete_settled_prefix::Request, pub provenance: Provenance<'a>, pub shard_index: u8, pub bytes: &'a [u8] }
        pub struct EncodedRequest;
        pub fn encode_request(_: Request<'_>) -> Result<EncodedRequest, String> { Ok(EncodedRequest) }
        impl EncodedRequest {
            pub fn digest(&self) -> [u8;32] { [0;32] }
            pub fn bytes(&self) -> &[u8] { &[] }
            pub fn decode_response(&self, _: &[u8]) -> Result<crate::WriteAck, String> { Ok(crate::WriteAck) }
        }
    }
    pub mod complete_stream_file_primary {
        pub fn encode_request(_: &[u8], _: &crate::StreamUploadSegmentRecord) -> Result<Vec<u8>, String> { unimplemented!() }
    }
    #[derive(Clone, Copy)] pub struct StorageRpcOperationDeadline { pub portable_wall_valid_until_ms: u64 }
    impl StorageRpcOperationDeadline {
        pub fn from_instant(_: std::time::Instant) -> Self { Self { portable_wall_valid_until_ms: 0 } }
        pub fn local_deadline(self) -> std::time::Instant { std::time::Instant::now() }
    }
    pub mod complete_stream_allocation {
    pub struct Window<'a> { pub descriptor: &'a [u8] }
    pub struct Preparation { pub request: crate::PrepareStreamUploadSegmentAppendReq }
    pub struct Request<'a> { pub window: Window<'a>, pub preparation: Preparation }
    pub fn digest(_: &[u8]) -> [u8;32] { [0;32] }
    pub fn decode_request(_: &[u8]) -> Result<Request<'_>, String> { unimplemented!() }
    pub fn decode_response(_: &[u8], _: [u8;32]) -> Result<crate::StreamUploadSegmentRecord, String> { unimplemented!() }
} }
mod types {
    pub struct CommittedObjectEncryption;
    impl CommittedObjectEncryption {
        pub fn matches(&self, _: &crate::ObjectEncryptionSubject, _: &crate::ObjectEncryption) -> bool { true }
        pub fn encryption(&self) -> &crate::ObjectEncryption { &crate::ObjectEncryption }
    }
    #[derive(Clone)] pub enum ExpectedStreamAppendState { PutObject { session: crate::StreamUploadRecord, generation_id: u64 }, UploadPart { session: crate::StreamUploadRecord, upload: Box<crate::MultipartUploadRecord>, part_generation_id: u64 } }
    impl ExpectedStreamAppendState {
        pub fn session(&self) -> &crate::StreamUploadRecord { unimplemented!() }
        pub fn with_segment_encryption_context<R>(&self, _: u32, _: u64, _: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> R) -> Option<R> { unimplemented!() }
    }
    pub struct SegmentShardIntegrityWitness;
    impl SegmentShardIntegrityWitness {
        pub fn durable_record(&self) {}
        pub fn from_ordered_shard_acks(_: u32, _: crate::EcShape, _: &[u8;16], _: u64, _: u64, _: u64, _: &[(&crate::ShardKey, crate::WriteAck)]) -> Result<Self, String> { unimplemented!() }
    }
    #[derive(Clone, Copy)] pub struct AdmittedRouteEffectFence;
    impl AdmittedRouteEffectFence {
        pub fn bounded(_: u64, _: u64, _: u64) -> Self { Self }
        pub fn cluster_epoch(&self) -> u64 { 1 }
        pub fn deadline(&self) -> Option<Self> { Some(Self) }
        pub fn portable_wall_valid_until_ms(&self) -> u64 { 1 }
        pub fn authority_valid_until_ms(&self) -> u64 { 1 }
        pub fn intersect(self, _: Self) -> Result<Self, crate::node_runtime::pg_store::StoreError> { Ok(self) }
        pub fn bind_portable(_: u64, _: u64, _: u64) -> Self { Self }
        pub fn constrain_forwarded_cutoff(self, _: u64, _: u64) -> Result<Self, crate::node_runtime::pg_store::StoreError> { Ok(self) }
        pub fn require_valid_for(self, _: u64) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
    }
}
#[derive(Clone, Copy, PartialEq)] pub struct WriteAck;
#[derive(Clone)] pub struct ShardKey;
mod cluster {
    pub enum StreamPartScopeExit<T> { Finished(T), ReleaseUnconfirmed(T, Box<UnconfirmedStreamPartRelease>) }
    pub struct StreamPartScopeEntryFailure;
    pub struct BucketReservationAcquireAttempt;
    impl BucketReservationAcquireAttempt {
        pub fn matches_record(&self, _: crate::PgId, _: &crate::BucketWriteReservationRecord) -> bool { true }
    }
    pub enum StreamPartAcquisitionOutcome {
        NotAcquired(super::BucketSnapshotLoadError),
        Unconfirmed { attempt: Box<BucketReservationAcquireAttempt>, error: super::BucketSnapshotLoadError },
    }
    impl StreamPartScopeEntryFailure {
        pub fn into_acquisition_outcome(self) -> StreamPartAcquisitionOutcome { unimplemented!() }
    }
    pub struct UnconfirmedStreamPartRelease;
    impl UnconfirmedStreamPartRelease {
        pub fn into_error(self: Box<Self>) -> super::BucketSnapshotLoadError { unimplemented!() }
        pub fn error(&self) -> &super::BucketSnapshotLoadError { unimplemented!() }
        pub fn reconcile(self: Box<Self>) -> Result<(), Box<Self>> { unimplemented!() }
    }
    pub type CompleteFanoutRoute<'a> = crate::node_runtime::pg_store::Route;
    pub struct ParkedAppendRouteIdentity;
    impl ParkedAppendRouteIdentity {
        pub fn require_admission(&self, _: &crate::StorageClusterRouteAdmission) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
    }
    pub struct StreamPartFinalizationScope<'a, 'b>(pub &'a &'b ());
    pub struct StreamPartFinalizationBinding<'a>(&'a mut crate::metadata_command::BucketWriteReservationProof);
    impl StreamPartFinalizationBinding<'_> {
        pub fn require_remote_subject(&self, _: &crate::node_runtime::pg_store::Route, _: &crate::StreamUploadRecord) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        pub fn custody(&self) -> &crate::node_runtime::pg_store::StreamPartRequestCustody { unimplemented!() }
        pub fn fence(&self) -> crate::types::AdmittedRouteEffectFence { crate::types::AdmittedRouteEffectFence }
        pub fn proof(&self) -> &crate::metadata_command::BucketWriteReservationProof { self.0 }
        pub fn require_valid(&self) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
    }
    impl StreamPartFinalizationScope<'_, '_> {
        pub fn bind_remote(&mut self, _: &crate::node_runtime::pg_store::Route, _: &crate::StreamPartFinalizeInput<'_>) -> Result<StreamPartFinalizationBinding<'_>, crate::node_runtime::pg_store::StoreError> { unimplemented!() }
        pub fn bind(&mut self, _: &crate::node_runtime::pg_store::EmbeddedPublicationSection<'_>, _: &crate::StreamPartFinalizeInput<'_>) -> Result<StreamPartFinalizationBinding<'_>, crate::node_runtime::pg_store::StoreError> { unimplemented!() }
    }
    pub struct DirectPutTerminalWork;
    impl DirectPutTerminalWork {
        pub fn bounds(&self) -> (std::time::Instant, crate::storage_rpc::StorageRpcOperationDeadline) { unimplemented!() }
        pub fn require_deadline(&self) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
        pub fn begin_attempt(&mut self) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
    }
    pub struct EmbeddedPublicationSectionIdentity(());
    impl EmbeddedPublicationSectionIdentity {
        pub fn require_section(&self, _: &crate::node_runtime::pg_store::EmbeddedPublicationSection<'_>) -> Result<(), crate::node_runtime::pg_store::StoreError> { Ok(()) }
    }
    pub struct ShardLocation; impl ShardLocation { pub fn node_id(&self) -> u32 { 0 } }
}
mod node {
    pub use crate::node_runtime::engine::LocalNodeRuntime;
}
