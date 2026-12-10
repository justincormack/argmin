// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Isolated authenticated storage for the retained UploadPart request canary.

use super::*;
use crate::control_plane_auth::{
    ControlPlaneAuthPrincipal, ControlPlaneScopedCredential, ControlPlaneScopedCredentialInput,
    ControlPlaneScopedCredentialStore,
};
use crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND;
use crate::node_client::LocalUnixStorageNodeClientAdmissionSettings;
use crate::node_runtime::pg_store::{
    ApplicationObservation, BufferedAppendRecovery, PublicationObservation, RemotePartEofStopped,
    StoppedRemoteIntroduction, StreamIntroductionInstallation, TerminalReservationObservation,
    TerminalSlotRetirementObservation,
};
use crate::storage_rpc_auth::{
    FrontendStorageRpcClientCapability, StorageNodeStorageRpcClientCapability,
};
use crate::storage_rpc_transport::StorageRpcClientEndpoint;
use crate::{
    BucketName, ObjectEncryption, ObjectEncryptionKeyBinding, ObjectKey, OwnerIdentity,
    StorageCluster, StorageClusterRouteHandle, StorageClusterRuntimeMapHandle, UploadId,
};
use std::os::unix::fs::DirBuilderExt;
use std::sync::atomic::{AtomicBool, Ordering};

const FIXTURE_EC: EcShape = EcShape { k: 2, m: 1 };

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntroductionReply {
    Install,
    PublicationMarker,
    Apply(NodeId),
    Release(NodeId),
    Retirement(NodeId),
    FirstAppendInstall(NodeId),
    FirstAppendPublication(NodeId),
    FirstAppendApply(NodeId),
    FirstAppendRetirement(NodeId),
    PartEofInstall(NodeId),
    PartEofPublication { primary: NodeId, index: u64 },
    PartEofApply { node: NodeId, index: u64 },
    PartEofRelease(NodeId),
    PartEofRetirement { node: NodeId, index: u64 },
    PartEofSectionRelease { node: NodeId, index: u64 },
}

#[derive(Clone, Copy)]
pub(in crate::node_runtime) enum FixturePendingSlotState {
    Unmarked,
    Marked,
    Applied,
}

#[derive(Clone, Copy)]
enum FixturePartApply {
    NotApplied,
    Through(NodeId),
    All { primary_slot_retired: bool },
}

enum FixtureStreamedPartCheck<'a> {
    Standard,
    LostEofSectionReply,
    EmptyCrc32c,
    StoppedEof {
        session: &'a crate::SessionId,
        stopped: &'a RemotePartEofStopped,
        primary_slot_applied: bool,
    },
}

#[derive(Default, PartialEq, Eq)]
enum IntroductionReplyFaultState {
    #[default]
    Idle,
    Armed(IntroductionReply, std::num::NonZeroU8),
    AwaitingEofSectionRelease {
        node: NodeId,
        request_id: u64,
        index: u64,
    },
    Dropped(IntroductionReply),
    ObservedEofSectionReleaseLoss,
    UnexpectedRepeat,
}

#[derive(Default)]
pub(super) struct IntroductionReplyFault {
    state: Mutex<IntroductionReplyFaultState>,
    release: Mutex<
        Option<(
            StorageRpcProofReleaseRequest,
            crate::BucketWriteReservationRecord,
        )>,
    >,
    eof_release_request: Mutex<Option<(NodeId, u64)>>,
    retirement: Mutex<Option<(MetadataCommandId, [u8; 32])>>,
    lost_payload_marker: Mutex<Option<crate::storage_rpc::complete_publication::Confirmation>>,
    lost_payload_apply: Mutex<Option<crate::storage_rpc::complete_application::Confirmation>>,
    append_ack_loss: Mutex<Option<AppendAckLoss>>,
}

#[derive(Default)]
struct AppendAckLoss {
    lost_segment_index: usize,
    replies_to_drop: usize,
    allocations: usize,
    file_replies: usize,
    append_installs: usize,
    publication_markers: usize,
    replica_applications: usize,
    slot_retirements: usize,
    ack_replies: Vec<Vec<u8>>,
    tail_reply_boundary: Option<TailReplyBoundary>,
    tail_reply_dropped: bool,
    dispatched_after_tail_reply_loss: bool,
    tail_marker: Option<crate::storage_rpc::complete_publication::Confirmation>,
    tail_witness_apply: Option<Arc<crate::storage_rpc::complete_application::Confirmation>>,
    tail_primary_apply: Option<Arc<crate::storage_rpc::complete_application::Confirmation>>,
    tail_retirement_applications: Vec<Arc<crate::storage_rpc::complete_application::Confirmation>>,
    tail_witness_replies: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TailReplyBoundary {
    Installation,
    PublicationMarker,
    WitnessApply(NodeId),
    PrimaryApply { witness: NodeId, primary: NodeId },
    Retirement(NodeId),
}

impl TailReplyBoundary {
    fn pending_state(self) -> Option<FixturePendingSlotState> {
        match self {
            Self::Installation => Some(FixturePendingSlotState::Unmarked),
            Self::PublicationMarker | Self::WitnessApply(_) => {
                Some(FixturePendingSlotState::Marked)
            }
            Self::PrimaryApply { .. } => Some(FixturePendingSlotState::Applied),
            Self::Retirement(_) => None,
        }
    }
}

impl AppendAckLoss {
    fn tail_reply_unconfirmed(&self, boundary: TailReplyBoundary) -> bool {
        let retiring = matches!(boundary, TailReplyBoundary::Retirement(_));
        self.tail_reply_boundary == Some(boundary)
            && self.tail_reply_dropped
            && !self.dispatched_after_tail_reply_loss
            && self.allocations == 2
            && self.file_replies == 2 * usize::from(FIXTURE_EC.k + FIXTURE_EC.m)
            && self.append_installs == 2
            && self.publication_markers
                == 2 + usize::from(boundary != TailReplyBoundary::Installation)
            && self.replica_applications
                == 6 + usize::from(matches!(boundary, TailReplyBoundary::PrimaryApply { .. }))
                    + 3 * usize::from(retiring)
            && self.tail_retirement_applications.len() == 3 * usize::from(retiring)
            && self.tail_primary_apply.is_some()
                == matches!(boundary, TailReplyBoundary::PrimaryApply { .. })
            && self.tail_witness_replies
                == if matches!(boundary, TailReplyBoundary::WitnessApply(_)) {
                    3
                } else {
                    0
                }
            && self.slot_retirements == 2 + usize::from(retiring)
            && matches!(self.ack_replies.as_slice(), [first, tail] if first != tail)
    }

    fn append_exhausted(&self, index: usize) -> bool {
        let exact_replies = match (index, self.ack_replies.as_slice()) {
            (0, [a, b, c]) => a == b && b == c,
            (1, [first, a, b, c]) => first != a && a == b && b == c,
            _ => false,
        };
        self.replies_to_drop == 3
            && self.lost_segment_index == index
            && self.allocations == index + 1
            && self.file_replies == (index + 1) * usize::from(FIXTURE_EC.k + FIXTURE_EC.m)
            && self.append_installs == index
            && self.publication_markers == index + 1
            && self.replica_applications == (index + 1) * 3
            && self.slot_retirements == index + 1
            && exact_replies
    }

    fn observe(&mut self, node: NodeId, response: &StorageRpcFrame) -> bool {
        use StorageRpcMessageKind as Kind;
        if let Some(TailReplyBoundary::PrimaryApply { witness, primary }) = self.tail_reply_boundary
        {
            if self.publication_markers == 3
                && response.kind == Kind::MetadataCommandApplyAndRecord
                && !self.tail_reply_dropped
            {
                let confirmation = Self::decode_tail_apply(node, response);
                match self.replica_applications {
                    6 => {
                        assert_eq!(node, witness);
                        assert!(self
                            .tail_witness_apply
                            .replace(Arc::new(confirmation))
                            .is_none());
                        self.replica_applications += 1;
                        return false;
                    }
                    7 => {
                        assert_eq!(node, primary);
                        let observed = self
                            .tail_witness_apply
                            .as_ref()
                            .expect("witness applied before primary");
                        assert_eq!(
                            (confirmation.id, confirmation.command_sha256),
                            (observed.id, observed.command_sha256)
                        );
                        assert!(self
                            .tail_primary_apply
                            .replace(Arc::new(confirmation))
                            .is_none());
                        self.tail_reply_dropped = true;
                        return true;
                    }
                    _ => panic!("unexpected application count before tail primary reply loss"),
                }
            }
        }
        if self.tail_reply_boundary == Some(TailReplyBoundary::WitnessApply(node))
            && self.publication_markers == 3
            && response.kind == Kind::MetadataCommandApplyAndRecord
            && self.tail_witness_replies < 3
        {
            let confirmation = Self::decode_tail_apply(node, response);
            if let Some(first) = self.tail_witness_apply.as_deref() {
                assert_eq!(first, &confirmation);
            } else {
                self.tail_witness_apply = Some(Arc::new(confirmation));
            }
            self.tail_witness_replies += 1;
            self.tail_reply_dropped = true;
            return true;
        }
        if self.tail_reply_dropped
            && matches!(
                response.kind,
                Kind::StagingStreamAppendPrepare
                    | Kind::StagingStreamAppendInstall
                    | Kind::MetadataCommandPublicationStart
                    | Kind::MetadataCommandApplyAndRecord
                    | Kind::MetadataCommandPendingSlotRemove
                    | Kind::StagingStreamPartSnapshot
                    | Kind::StagingStreamPartPrepare
                    | Kind::StagingStreamPartInstall
                    | Kind::ObjectStreamSegmentAppendPrepare
                    | Kind::StagingShardWrite
                    | Kind::StagingShardAckRecord
            )
        {
            self.dispatched_after_tail_reply_loss = true;
            return false;
        }
        if self.replies_to_drop == 3
            && self.ack_replies.len() > self.lost_segment_index
            && matches!(
                response.kind,
                Kind::StagingStreamAppendPrepare
                    | Kind::StagingStreamPartSnapshot
                    | Kind::StagingStreamPartPrepare
                    | Kind::StagingStreamPartInstall
            )
        {
            panic!(
                "no append or EOF command may be prepared after the selected ACK stays unconfirmed"
            );
        }
        match response.kind {
            Kind::ObjectStreamSegmentAppendPrepare
            | Kind::StagingShardWrite
            | Kind::StagingStreamAppendInstall
            | Kind::MetadataCommandPublicationStart
            | Kind::MetadataCommandApplyAndRecord
            | Kind::MetadataCommandPendingSlotRemove
            | Kind::StagingShardAckRecord => {}
            _ => return false,
        }
        let payload = crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            .expect("decode fixture append response")
            .expect("fixture append RPC must succeed before injecting reply loss");
        match response.kind {
            Kind::ObjectStreamSegmentAppendPrepare if payload.starts_with(b"SALR") => {
                self.allocations += 1;
            }
            Kind::StagingShardWrite => self.file_replies += 1,
            Kind::StagingStreamAppendInstall => {
                self.append_installs += 1;
                if self.tail_reply_boundary == Some(TailReplyBoundary::Installation)
                    && self.append_installs == 2
                {
                    self.tail_reply_dropped = true;
                    return true;
                }
            }
            Kind::MetadataCommandPublicationStart => {
                self.publication_markers += 1;
                if self.tail_reply_boundary == Some(TailReplyBoundary::PublicationMarker)
                    && self.publication_markers == 3
                {
                    let confirmation =
                        crate::storage_rpc::complete_publication::decode_confirmation(&payload)
                            .expect("decode successful tail publication marker");
                    assert_eq!(confirmation.id.log_index().get(), 3);
                    self.tail_marker = Some(confirmation);
                    self.tail_reply_dropped = true;
                    return true;
                }
            }
            Kind::MetadataCommandApplyAndRecord => {
                self.replica_applications += 1;
                if matches!(
                    self.tail_reply_boundary,
                    Some(TailReplyBoundary::Retirement(_))
                ) && self.publication_markers == 3
                {
                    let confirmation = Self::decode_tail_apply(node, response);
                    assert!(self
                        .tail_retirement_applications
                        .iter()
                        .all(|prior| prior.node_id != node
                            && prior.id == confirmation.id
                            && prior.command_sha256 == confirmation.command_sha256));
                    self.tail_retirement_applications
                        .push(Arc::new(confirmation));
                }
            }
            Kind::MetadataCommandPendingSlotRemove => {
                self.slot_retirements += 1;
                if self.tail_reply_boundary == Some(TailReplyBoundary::Retirement(node))
                    && self.slot_retirements == 3
                {
                    assert_eq!(self.tail_retirement_applications.len(), 3);
                    let applied = self
                        .tail_retirement_applications
                        .iter()
                        .find(|applied| applied.node_id == node)
                        .expect("primary applied exact tail before retirement");
                    crate::storage_rpc::complete_retirement::decode_confirmation_for(
                        &payload,
                        node,
                        applied.id,
                        applied.command_sha256,
                    )
                    .expect("retirement confirms exact applied tail");
                    self.tail_reply_dropped = true;
                    return true;
                }
            }
            Kind::StagingShardAckRecord => {
                let reply_index = self.ack_replies.len();
                assert!(
                    self.replies_to_drop != 3 || reply_index < self.lost_segment_index + 3,
                    "ACK retry budget exhausted"
                );
                let segment_index = reply_index
                    - reply_index
                        .saturating_sub(self.lost_segment_index)
                        .min(self.replies_to_drop);
                assert!(segment_index < 2, "unexpected extra acknowledgement");
                let prior_commands = segment_index + 1; // Introduction plus any earlier append.
                assert_eq!(self.allocations, segment_index + 1);
                assert_eq!(
                    self.file_replies,
                    (segment_index + 1) * usize::from(FIXTURE_EC.k + FIXTURE_EC.m)
                );
                assert_eq!(self.append_installs, segment_index);
                assert_eq!(self.publication_markers, prior_commands);
                assert_eq!(self.replica_applications, prior_commands * 3);
                assert_eq!(self.slot_retirements, prior_commands);
                self.ack_replies.push(payload);
                return (self.lost_segment_index..self.lost_segment_index + self.replies_to_drop)
                    .contains(&reply_index);
            }
            _ => {}
        }
        false
    }

    fn decode_tail_apply(
        node: NodeId,
        response: &StorageRpcFrame,
    ) -> crate::storage_rpc::complete_application::Confirmation {
        let payload = crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            .expect("decode tail apply response")
            .expect("tail application or exact replay must succeed");
        let confirmation = crate::storage_rpc::complete_application::decode_confirmation(&payload)
            .expect("decode exact tail application confirmation");
        assert_eq!(confirmation.node_id, node);
        assert_eq!(confirmation.id.log_index().get(), 3);
        assert_eq!(confirmation.state.applied_log_index, 3);
        confirmation
    }
}

impl IntroductionReplyFault {
    pub(super) fn observe_retirement(
        &self,
        pg: &PgStore,
        request: &crate::node_runtime::pg_store::CompleteRetirementRequest<'_>,
    ) {
        if request.id().log_index().get() == 3
            && self
                .append_ack_loss
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|fault| {
                    fault.tail_reply_boundary
                        == Some(TailReplyBoundary::Retirement(request.node_id()))
                })
        {
            assert!(pg
                .matches_fixture_retirement_slot(request)
                .expect("inspect exact applied tail immediately before retirement"));
            assert!(self
                .retirement
                .lock()
                .unwrap()
                .replace((request.id(), request.command_sha256()))
                .is_none());
            return;
        }
        let index = request.id().log_index().get();
        let stage = match index {
            1 => IntroductionReply::Retirement(request.node_id()),
            2 => IntroductionReply::FirstAppendRetirement(request.node_id()),
            3 | 4 => IntroductionReply::PartEofRetirement {
                node: request.node_id(),
                index,
            },
            _ => return,
        };
        if !matches!(*self.state.lock().unwrap(), IntroductionReplyFaultState::Armed(expected, _)
            if expected == stage
                || (matches!(stage, IntroductionReply::PartEofRetirement { .. })
                    && expected == (IntroductionReply::PartEofSectionRelease { node: request.node_id(), index })))
        {
            return;
        }
        if matches!(stage, IntroductionReply::Retirement(_)) {
            assert!(
                self.release.lock().unwrap().is_some(),
                "creation proof release must precede retirement"
            );
        }
        if matches!(stage, IntroductionReply::PartEofRetirement { .. }) {
            let release = self.release.lock().unwrap();
            let (request, _) = release
                .as_ref()
                .expect("EOF proof release must precede retirement");
            assert!(pg
                .durable_bucket_write_reservations(&request.proof.bucket)
                .expect("inspect finalization proof immediately before retirement")
                .is_empty());
        }
        assert!(
            pg.matches_fixture_retirement_slot(request)
                .expect("inspect fixture slot before retirement"),
            "retirement must remove the exact marked, applied slot, not merely confirm absence",
        );
        assert!(self
            .retirement
            .lock()
            .unwrap()
            .replace((request.id(), request.command_sha256()))
            .is_none());
    }

    pub(super) fn observe_release(
        &self,
        node: &SharedStorageNode,
        request: &StorageRpcProofReleaseRequest,
        request_id: u64,
    ) {
        let is_finalization =
            request.proof.operation_kind == UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND;
        let stage = if is_finalization {
            IntroductionReply::PartEofRelease(request.node_id)
        } else {
            IntroductionReply::Release(request.node_id)
        };
        let retirement_case = match *self.state.lock().unwrap() {
            IntroductionReplyFaultState::Armed(expected, _) if expected == stage => false,
            IntroductionReplyFaultState::Armed(IntroductionReply::Retirement(node), _)
                if !is_finalization && node == request.node_id =>
            {
                true
            }
            IntroductionReplyFaultState::Armed(
                IntroductionReply::PartEofRetirement { node, .. }
                | IntroductionReply::PartEofSectionRelease { node, .. },
                _,
            ) if is_finalization && node == request.node_id => true,
            IntroductionReplyFaultState::Dropped(expected) if expected == stage => false,
            _ => return,
        };
        let pg = node
            .get_pg(request.pg_id.get())
            .expect("open fixture release PG");
        let rows = pg
            .durable_bucket_write_reservations(&request.proof.bucket)
            .expect("read fixture proof before release");
        let mut evidence = self.release.lock().unwrap();
        if let Some((first, _)) = evidence.as_ref() {
            assert!(
                !retirement_case,
                "retirement case must release the proof only once"
            );
            assert!(
                first == request,
                "retry must reuse the exact proof, route and wire cutoff"
            );
            assert!(
                rows.is_empty(),
                "the first release must have removed the proof"
            );
        } else {
            let [record] = rows.as_slice() else {
                panic!("initial release must have one durable proof");
            };
            assert!(request.proof.matches_record(record));
            assert!(
                request.operation_deadline.is_some(),
                "release needs the original finite cutoff"
            );
            *evidence = Some((request.clone(), record.clone()));
        }
        if is_finalization && !retirement_case {
            assert!(self
                .eof_release_request
                .lock()
                .unwrap()
                .replace((request.node_id, request_id))
                .is_none());
        }
    }

    pub(super) fn drop_response(&self, node: NodeId, response: &StorageRpcFrame) -> bool {
        if self
            .append_ack_loss
            .lock()
            .unwrap()
            .as_mut()
            .is_some_and(|fault| fault.observe(node, response))
        {
            return true;
        }
        {
            use IntroductionReplyFaultState as Fault;
            let mut fault = self.state.lock().unwrap();
            if let Fault::AwaitingEofSectionRelease {
                node: primary,
                request_id: retirement_request_id,
                index,
            } = *fault
            {
                assert_eq!(
                    (node, response.kind, Some(response.request_id)),
                    (
                        primary,
                        StorageRpcMessageKind::MetadataCommandPgLockRelease,
                        retirement_request_id.checked_add(1),
                    ),
                    "the next RPC must release the original EOF section"
                );
                let payload =
                    crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
                        .expect("decode EOF section release response")
                        .expect("the server must successfully release the EOF section");
                assert!(
                    payload.is_empty(),
                    "section release acknowledgement must be empty"
                );
                *fault = Fault::Dropped(IntroductionReply::PartEofSectionRelease { node, index });
                return true;
            }
            if matches!(
                *fault,
                Fault::Dropped(IntroductionReply::PartEofSectionRelease { .. })
                    | Fault::ObservedEofSectionReleaseLoss
            ) {
                *fault = Fault::UnexpectedRepeat;
                return false;
            }
        }
        let mut stage = match response.kind {
            StorageRpcMessageKind::StagingStreamIntroductionInstall => IntroductionReply::Install,
            StorageRpcMessageKind::MetadataCommandPublicationStart => {
                IntroductionReply::PublicationMarker
            }
            StorageRpcMessageKind::MetadataCommandApplyAndRecord => IntroductionReply::Apply(node),
            StorageRpcMessageKind::ProofRelease => IntroductionReply::Release(node),
            StorageRpcMessageKind::StagingStreamAppendInstall => {
                IntroductionReply::FirstAppendInstall(node)
            }
            StorageRpcMessageKind::StagingStreamPartInstall => {
                IntroductionReply::PartEofInstall(node)
            }
            StorageRpcMessageKind::BucketWriteReservationAcquire
            | StorageRpcMessageKind::ObjectStreamSegmentAppendPrepare
            | StorageRpcMessageKind::StagingShardWrite
            | StorageRpcMessageKind::StagingShardAckRecord
            | StorageRpcMessageKind::StagingStreamAppendPrepare
            | StorageRpcMessageKind::StagingStreamPartSnapshot
            | StorageRpcMessageKind::StagingStreamPartPrepare => {
                let mut fault = self.state.lock().unwrap();
                if matches!(
                    *fault,
                    IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendRetirement(
                        _
                    )) | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofInstall(_))
                        | IntroductionReplyFaultState::Dropped(
                            IntroductionReply::PartEofPublication { .. }
                        )
                        | IntroductionReplyFaultState::Dropped(
                            IntroductionReply::PartEofRetirement { .. }
                        )
                ) {
                    *fault = IntroductionReplyFaultState::UnexpectedRepeat;
                }
                return false;
            }
            StorageRpcMessageKind::MetadataCommandPendingSlotRemove => {
                let mut fault = self.state.lock().unwrap();
                if matches!(
                    *fault,
                    IntroductionReplyFaultState::Armed(IntroductionReply::Release(_), _)
                        | IntroductionReplyFaultState::Dropped(IntroductionReply::Release(_))
                        | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofRelease(
                            _
                        ))
                ) || (matches!(
                    *fault,
                    IntroductionReplyFaultState::Armed(IntroductionReply::PartEofRelease(_), _)
                ) && self.release.lock().unwrap().is_some())
                {
                    *fault = IntroductionReplyFaultState::UnexpectedRepeat;
                }
                IntroductionReply::Retirement(node)
            }
            _ => return false,
        };
        let mut fault = self.state.lock().unwrap();
        if stage == IntroductionReply::Release(node) {
            let mut request = self.eof_release_request.lock().unwrap();
            if *request == Some((node, response.request_id)) {
                *request = None;
                stage = IntroductionReply::PartEofRelease(node);
            }
        }
        if matches!(
            *fault,
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendRetirement(_))
                | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofInstall(_))
                | IntroductionReplyFaultState::Dropped(
                    IntroductionReply::PartEofPublication { .. }
                )
                | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofRetirement { .. })
        ) {
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        if stage == IntroductionReply::Retirement(node) && self.retirement.lock().unwrap().is_some()
        {
            match *fault {
                IntroductionReplyFaultState::Armed(
                    IntroductionReply::PartEofSectionRelease {
                        node: primary,
                        index,
                    },
                    _,
                ) if primary == node => {
                    let (id, digest) = self
                        .retirement
                        .lock()
                        .unwrap()
                        .expect("observe EOF retirement");
                    let payload =
                        crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
                            .expect("decode EOF retirement response")
                            .expect("EOF retirement must succeed before section release");
                    crate::storage_rpc::complete_retirement::decode_confirmation_for(
                        &payload, node, id, digest,
                    )
                    .expect("EOF retirement must confirm the exact slot");
                    *fault = IntroductionReplyFaultState::AwaitingEofSectionRelease {
                        node,
                        request_id: response.request_id,
                        index,
                    };
                    return false;
                }
                IntroductionReplyFaultState::Armed(
                    expected @ (IntroductionReply::FirstAppendRetirement(target)
                    | IntroductionReply::PartEofRetirement { node: target, .. }),
                    _,
                ) if target == node => stage = expected,
                _ => {}
            }
        }
        if matches!(
            *fault,
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofInstall(_))
        ) && matches!(
            stage,
            IntroductionReply::PublicationMarker
                | IntroductionReply::Apply(_)
                | IntroductionReply::Release(_)
                | IntroductionReply::Retirement(_)
                | IntroductionReply::PartEofInstall(_)
        ) {
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        let payload_apply = match *fault {
            IntroductionReplyFaultState::Armed(
                expected @ IntroductionReply::FirstAppendApply(target),
                _,
            ) if target == node => Some((expected, 2)),
            IntroductionReplyFaultState::Armed(
                expected @ IntroductionReply::PartEofApply {
                    node: target,
                    index,
                },
                _,
            ) if target == node => Some((expected, index)),
            _ => None,
        };
        if let Some((expected, index)) =
            payload_apply.filter(|_| stage == IntroductionReply::Apply(node))
        {
            let Ok(Ok(payload)) =
                crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            else {
                return false;
            };
            let confirmation =
                crate::storage_rpc::complete_application::decode_confirmation(&payload)
                    .expect("fixture apply response has complete-command identity");
            assert_eq!(confirmation.node_id, node);
            if confirmation.id.log_index().get() == index {
                assert_eq!(confirmation.state.applied_log_index, index);
                let mut first = self.lost_payload_apply.lock().unwrap();
                if let Some(first) = first.as_ref() {
                    assert_eq!(
                        first, &confirmation,
                        "witness retry must confirm the same applied command"
                    );
                } else {
                    *first = Some(confirmation);
                }
                stage = expected;
            }
        }
        if (matches!(
            *fault,
            IntroductionReplyFaultState::Armed(IntroductionReply::FirstAppendApply(_), _)
                | IntroductionReplyFaultState::Armed(IntroductionReply::PartEofApply { .. }, _)
        ) && self.lost_payload_apply.lock().unwrap().is_some()
            || matches!(
                *fault,
                IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendApply(_))
                    | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofApply { .. })
            ))
            && matches!(
                stage,
                IntroductionReply::Apply(_)
                    | IntroductionReply::PublicationMarker
                    | IntroductionReply::Retirement(_)
                    | IntroductionReply::FirstAppendInstall(_)
                    | IntroductionReply::PartEofInstall(_)
                    | IntroductionReply::Release(_)
            )
        {
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        let payload_marker = match *fault {
            IntroductionReplyFaultState::Armed(
                expected @ IntroductionReply::FirstAppendPublication(target),
                _,
            ) if target == node => Some((expected, 2)),
            IntroductionReplyFaultState::Armed(
                expected @ IntroductionReply::PartEofPublication { primary, index },
                _,
            ) if primary == node => Some((expected, index)),
            _ => None,
        };
        if let Some((expected, index)) =
            payload_marker.filter(|_| stage == IntroductionReply::PublicationMarker)
        {
            let Ok(Ok(payload)) =
                crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            else {
                return false;
            };
            let confirmation =
                crate::storage_rpc::complete_publication::decode_confirmation(&payload)
                    .expect("fixture publication response has complete-command identity");
            assert_eq!(confirmation.node_id, node);
            if confirmation.id.log_index().get() == index {
                assert!(self
                    .lost_payload_marker
                    .lock()
                    .unwrap()
                    .replace(confirmation)
                    .is_none());
                stage = expected;
            }
        }
        if matches!(
            *fault,
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendInstall(_))
                | IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendPublication(
                    _
                ))
        ) && matches!(
            stage,
            IntroductionReply::PublicationMarker
                | IntroductionReply::Apply(_)
                | IntroductionReply::Retirement(_)
                | IntroductionReply::Install
                | IntroductionReply::Release(_)
        ) {
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        if matches!(
            stage,
            IntroductionReply::Install
                | IntroductionReply::Apply(_)
                | IntroductionReply::PublicationMarker
                | IntroductionReply::Release(_)
        ) && matches!(
            *fault,
            IntroductionReplyFaultState::Dropped(IntroductionReply::Retirement(_))
        ) {
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        if matches!(
            stage,
            IntroductionReply::Apply(_) | IntroductionReply::PublicationMarker
        ) && matches!(
            *fault,
            IntroductionReplyFaultState::Armed(IntroductionReply::Release(_), _)
                | IntroductionReplyFaultState::Dropped(IntroductionReply::Release(_))
                | IntroductionReplyFaultState::Armed(IntroductionReply::PartEofRelease(_), _)
                | IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofRelease(_))
        ) && self.release.lock().unwrap().is_some()
        {
            // Retrying release must not replay an already confirmed marker or apply.
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        if *fault == IntroductionReplyFaultState::Dropped(stage) {
            // A response after the configured fault budget was consumed is
            // itself evidence of an extra dispatch. Preserve it for teardown.
            *fault = IntroductionReplyFaultState::UnexpectedRepeat;
            return false;
        }
        let IntroductionReplyFaultState::Armed(expected, remaining) = *fault else {
            return false;
        };
        if expected != stage {
            return false;
        }
        let payload = crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
            .ok()
            .and_then(Result::ok)
            .expect("only a successful retained UploadPart effect may lose its reply");
        if matches!(
            stage,
            IntroductionReply::Retirement(_)
                | IntroductionReply::FirstAppendRetirement(_)
                | IntroductionReply::PartEofRetirement { .. }
        ) {
            let (id, digest) = self
                .retirement
                .lock()
                .unwrap()
                .expect("observe slot before dropping retirement reply");
            crate::storage_rpc::complete_retirement::decode_confirmation_for(
                &payload, node, id, digest,
            )
            .expect("retirement reply confirms the observed slot identity");
        }
        *fault = match std::num::NonZeroU8::new(remaining.get() - 1) {
            Some(remaining) => IntroductionReplyFaultState::Armed(stage, remaining),
            None => IntroductionReplyFaultState::Dropped(stage),
        };
        true
    }
}

// Read-only projection shared by the staged and published fixture checks.
#[derive(PartialEq, Eq)]
struct FixturePartSegment<'a> {
    index: u32,
    epoch: ClusterEpoch,
    data_pg: u32,
    ec: EcShape,
    okh: &'a [u8; 16],
    vid: crate::GenerationId,
    witness: Option<&'a crate::types::SegmentShardIntegrityRecord>,
}

impl<'a> From<&'a crate::types::MultipartPartSegmentRecord> for FixturePartSegment<'a> {
    fn from(segment: &'a crate::types::MultipartPartSegmentRecord) -> Self {
        Self {
            index: segment.segment_index,
            epoch: segment.placement_cluster_epoch,
            data_pg: segment.data_pg_id,
            ec: EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            okh: &segment.segment_okh,
            vid: segment.segment_vid,
            witness: segment.shard_integrity.as_ref(),
        }
    }
}

impl<'a> From<&'a crate::StreamUploadSegmentRecord> for FixturePartSegment<'a> {
    fn from(segment: &'a crate::StreamUploadSegmentRecord) -> Self {
        Self {
            index: segment.segment_index,
            epoch: segment.placement_cluster_epoch,
            data_pg: segment.data_pg_id,
            ec: EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            okh: &segment.segment_okh,
            vid: segment.segment_vid,
            witness: segment.shard_integrity.as_ref(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}: {1}")]
pub struct TestRetainedUploadPartCohortError(&'static str, String);

fn failure(
    context: &'static str,
    error: impl std::fmt::Display,
) -> TestRetainedUploadPartCohortError {
    TestRetainedUploadPartCohortError(context, error.to_string())
}

fn credential(
    cluster: &str,
    id: String,
    principal: ControlPlaneAuthPrincipal,
) -> Result<ControlPlaneScopedCredential, TestRetainedUploadPartCohortError> {
    let mut secret = vec![0; 32];
    argmin_crypto::random::fill(&mut secret).map_err(|error| {
        TestRetainedUploadPartCohortError("generate fixture credential", error.to_string())
    })?;
    ControlPlaneScopedCredential::new(ControlPlaneScopedCredentialInput {
        cluster_id: cluster.into(),
        credential_id: id,
        credential_version: 1,
        principal,
        secret,
    })
    .map_err(|error| failure("prepare fixture credential", error))
}

/// Owns the request test's isolated nodes. The caller owns the enclosing
/// temporary directory; only a new child directory is accepted. Keep the
/// cohort alive until all fixture requests and frontend workers have stopped.
pub struct TestRetainedUploadPartCohort {
    route: StorageClusterRouteHandle,
    stop: Arc<AtomicBool>,
    listeners: Vec<thread::JoinHandle<Result<(), StorageNodeServerError>>>,
    members: Vec<(NodeId, Arc<SharedStorageNode>)>,
    seeded_upload: Option<UploadId>,
    seeded_bucket: Option<BucketName>,
    placement: ClusterRuntimeMapSnapshot,
    intro_reply_fault: Arc<IntroductionReplyFault>,
    stopped_introduction: Mutex<Option<(crate::SessionId, Box<StoppedRemoteIntroduction>)>>,
    stopped_first_append: Mutex<Option<Box<BufferedAppendRecovery>>>,
    stopped_part_eof: Mutex<Option<(crate::SessionId, RemotePartEofStopped)>>,
}

/// One exact, storage-constructed seed shared by all of the new members.
pub(in crate::node_runtime) struct RetainedUploadPartFixtureSeed {
    bucket: crate::metadata_command::BucketRecord,
    upload: crate::types::MultipartUploadRecord,
}

impl RetainedUploadPartFixtureSeed {
    fn new(
        bucket: &BucketName,
        key: &ObjectKey,
        owner: OwnerIdentity,
        encryption: ObjectEncryption,
    ) -> Result<Self, TestRetainedUploadPartCohortError> {
        if encryption.key_binding() != ObjectEncryptionKeyBinding::ProvisionalV1 {
            return Err(failure(
                "prepare fixture upload",
                "expected provisional multipart encryption",
            ));
        }
        let now = crate::clock::current_time_millis();
        let acl_grants = s3_types::AclGrants::new(Vec::new());
        let mut bucket = crate::metadata_command::BucketRecord::from_create_config(
            &crate::CreateBucketConfig {
                name: bucket.as_str(),
                owner_principal: &owner.principal,
                owner_canonical_id: &owner.canonical_id,
                acl_grants: &acl_grants,
                public_read: false,
                public_write: false,
                versioning: s3_types::BucketVersioningState::Disabled,
                object_lock: s3_types::BucketObjectLockConfig::default(),
                ownership_controls: crate::BucketOwnershipControls {
                    object_ownership: crate::BucketObjectOwnership::BucketOwnerEnforced,
                },
            },
            now,
            1,
        )
        .map_err(|error| failure("prepare fixture bucket", error))?;
        if encryption.uses_sse_customer_headers() {
            // Without an explicit default, effective policy still blocks SSE-C.
            bucket.encryption.default_encryption = Some(crate::ManagedEncryptionAlgorithm::Aes256);
            bucket.encryption.sse_c_blocked = false;
        }
        let upload_id = bucket
            .multipart_upload_id_key
            .issue(&bucket.name, key, &owner.principal)
            .map_err(|error| failure("mint fixture upload ID", error))?;
        Ok(Self {
            upload: crate::types::MultipartUploadRecord {
                upload_id,
                bucket: bucket.name.clone(),
                key: key.clone(),
                initiated_at: now,
                state: crate::UploadState::InProgress,
                tags: None,
                metadata_blob: crate::SerializedMetadataBlob::new(Vec::new()),
                system_metadata_blob: crate::SerializedSystemMetadataBlob::new(Vec::new()),
                initiator: owner.clone(),
                owner,
                acl_grants,
                public_read: false,
                object_generation_id: crate::GenerationId::MIN,
                initiated_object_identity: None,
                object_lock: s3_types::ObjectLockState::default(),
                checksum: None,
                encryption,
            },
            bucket,
        })
    }

    pub(in crate::node_runtime) fn records(
        &self,
    ) -> (
        &crate::metadata_command::BucketRecord,
        &crate::types::MultipartUploadRecord,
    ) {
        (&self.bucket, &self.upload)
    }
}

impl TestRetainedUploadPartCohort {
    /// Lose one successful shard acknowledgement batch reply in a two-segment request.
    pub fn lose_append_ack_reply(&self, segment_index: usize) {
        assert!(segment_index < 2, "fixture expects a two-segment request");
        self.arm_append_ack_loss(segment_index, 1);
    }

    /// Lose the first acknowledgement and both exact retry replies.
    pub fn lose_first_append_ack_and_retry_replies(&self) {
        self.arm_append_ack_loss(0, 3);
    }

    /// Confirm the first append normally and lose every ACK reply for the tail.
    pub fn lose_tail_append_ack_and_retry_replies(&self) {
        self.arm_append_ack_loss(1, 3);
    }

    /// Drop the successful tail installation reply, leaving the first append alone.
    pub fn lose_tail_append_install_reply(&self) {
        self.arm_tail_append_reply_loss(TailReplyBoundary::Installation);
    }

    /// Drop the successful tail publication marker reply before any apply.
    pub fn lose_tail_append_publication_reply(&self) {
        self.arm_tail_append_reply_loss(TailReplyBoundary::PublicationMarker);
    }

    /// Drop the tail witness's apply reply and both exact retry replies.
    pub fn lose_tail_append_witness_apply_replies(&self) {
        self.arm_tail_append_reply_loss(TailReplyBoundary::WitnessApply(
            self.introduction_witness(),
        ));
    }

    /// Drop the primary's tail application reply after confirming the witness.
    pub fn lose_tail_append_primary_apply_reply(&self) {
        self.arm_tail_append_reply_loss(self.tail_primary_boundary());
    }

    fn tail_primary_boundary(&self) -> TailReplyBoundary {
        TailReplyBoundary::PrimaryApply {
            witness: self.introduction_witness(),
            primary: self.placement.pg_routes()[0].primary_node_id(),
        }
    }

    /// Drop the tail retirement reply after the primary removes the applied slot.
    pub fn lose_tail_append_retirement_reply(&self) {
        self.arm_tail_append_reply_loss(TailReplyBoundary::Retirement(
            self.placement.pg_routes()[0].primary_node_id(),
        ));
    }

    fn arm_tail_append_reply_loss(&self, boundary: TailReplyBoundary) {
        assert!(self
            .intro_reply_fault
            .append_ack_loss
            .lock()
            .unwrap()
            .replace(AppendAckLoss {
                tail_reply_boundary: Some(boundary),
                ..AppendAckLoss::default()
            })
            .is_none());
    }

    fn arm_append_ack_loss(&self, segment_index: usize, replies_to_drop: usize) {
        assert!(self
            .intro_reply_fault
            .append_ack_loss
            .lock()
            .unwrap()
            .replace(AppendAckLoss {
                lost_segment_index: segment_index,
                replies_to_drop,
                ..AppendAckLoss::default()
            })
            .is_none());
    }

    /// Start a fresh cohort. The returned route is for the retained request
    /// canary; it does not enable production candidate selection.
    pub fn start(parent: &Path) -> Result<Self, TestRetainedUploadPartCohortError> {
        Self::start_inner(parent, None)
    }

    /// Start with an in-progress upload. The caller supplies real provisional
    /// encryption from the same key provider that will serve the request.
    pub fn start_with_upload(
        parent: &Path,
        bucket: &BucketName,
        key: &ObjectKey,
        owner: OwnerIdentity,
        encryption: ObjectEncryption,
    ) -> Result<(Self, UploadId), TestRetainedUploadPartCohortError> {
        Self::start_seeded_upload(parent, bucket, key, owner, encryption, None)
    }

    /// Seed an upload with the checksum configuration used for persisted part checksums.
    pub fn start_with_checksummed_upload(
        parent: &Path,
        bucket: &BucketName,
        key: &ObjectKey,
        owner: OwnerIdentity,
        encryption: ObjectEncryption,
        checksum: checksum::MultipartChecksumConfig,
    ) -> Result<(Self, UploadId), TestRetainedUploadPartCohortError> {
        Self::start_seeded_upload(parent, bucket, key, owner, encryption, Some(checksum))
    }

    fn start_seeded_upload(
        parent: &Path,
        bucket: &BucketName,
        key: &ObjectKey,
        owner: OwnerIdentity,
        encryption: ObjectEncryption,
        checksum: Option<checksum::MultipartChecksumConfig>,
    ) -> Result<(Self, UploadId), TestRetainedUploadPartCohortError> {
        let mut seed = RetainedUploadPartFixtureSeed::new(bucket, key, owner, encryption)?;
        seed.upload.checksum = checksum;
        let cohort = Self::start_inner(parent, Some(&seed))?;
        Ok((cohort, seed.upload.upload_id))
    }

    fn start_inner(
        parent: &Path,
        seed: Option<&RetainedUploadPartFixtureSeed>,
    ) -> Result<Self, TestRetainedUploadPartCohortError> {
        const TOPOLOGY_GENERATION: u64 = 1;
        const TOPOLOGY_DIGEST: &str =
            "b37d8796cee7cb01123776be2ce2bac65652efcb9c8e5a01003f060e0d78c9da";
        let root = parent.join("retained-part");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .map_err(|error| failure("create isolated fixture directory", error))?;
        let paths = [0, 1, 2].map(|id| root.join(format!("{id}.sock")));
        let path_strings = paths
            .each_ref()
            .map(|path| path.to_str().map(str::to_owned));
        let [Some(a), Some(b), Some(c)] = path_strings else {
            return Err(TestRetainedUploadPartCohortError(
                "encode fixture socket path",
                "non-UTF-8 path".into(),
            ));
        };
        let map = ClusterRuntimeMapSnapshot::test_retained_upload_part_cohort([a, b, c]);
        let ec = FIXTURE_EC;
        let cluster_id = "retained-upload-part-fixture";
        let frontend_instance = "fixture-frontend";
        let frontend = credential(
            cluster_id,
            frontend_instance.into(),
            ControlPlaneAuthPrincipal::Frontend {
                instance_id: frontend_instance.into(),
            },
        )?;
        let frontend_auth = FrontendStorageRpcClientCapability::new(
            frontend.clone(),
            TOPOLOGY_GENERATION,
            TOPOLOGY_DIGEST,
        )
        .map_err(|error| failure("bind fixture frontend credential", error))?;
        let peers = map
            .nodes()
            .iter()
            .map(|node| {
                let id = node.node_id();
                credential(
                    cluster_id,
                    format!("fixture-node-{}", id.as_u32()),
                    ControlPlaneAuthPrincipal::StorageNodeProcess { node_id: id },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let verifier = StorageRpcServerAuthConfig::new(
            cluster_id,
            ControlPlaneScopedCredentialStore::new(
                std::iter::once(frontend)
                    .chain(peers.iter().cloned())
                    .collect(),
            )
            .map_err(|error| failure("prepare fixture verifier", error))?,
            TOPOLOGY_GENERATION,
            TOPOLOGY_DIGEST,
        )
        .map_err(|error| failure("bind fixture verifier", error))?;
        let endpoints: Vec<_> = map
            .nodes()
            .iter()
            .zip(paths)
            .map(|(node, path)| (node.node_id(), StorageRpcClientEndpoint::unix(path)))
            .collect();
        let mut servers = Vec::with_capacity(endpoints.len());
        let mut members = Vec::with_capacity(endpoints.len());
        let intro_reply_fault = Arc::new(IntroductionReplyFault::default());
        for (node, credential) in map.nodes().iter().zip(peers) {
            let id = node.node_id();
            let config = StorageNodeProcessConfig::from_runtime_map(
                id,
                root.join(format!("node-{}", id.as_u32())),
                ec,
                &map,
            )
            .map_err(|error| failure("prepare fixture node", error))?;
            let receiver = StorageNodeStorageRpcClientCapability::new(
                credential,
                TOPOLOGY_GENERATION,
                TOPOLOGY_DIGEST,
            )
            .map_err(|error| failure("bind fixture receiver credential", error))?;
            let mut server = PreparedStorageNodeServer::new(config)
                .with_rpc_auth(verifier.clone())
                .with_window_confirmation_peers(map.clone(), endpoints.clone(), receiver)
                .and_then(PreparedStorageNodeServer::bind_authenticated_complete_fixture)
                .map_err(|error| failure("start authenticated fixture node", error))?;
            server.retained_part_intro_reply_fault = Some(Arc::clone(&intro_reply_fault));
            if let Some(seed) = seed {
                let pg = server
                    ._node
                    .get_pg(0)
                    .map_err(|error| failure("open fixture genesis", error))?;
                pg.seed_retained_upload_part_fixture(
                    seed,
                    crate::node_runtime::pg_store::PgStoreRecoveryContext::for_node(id),
                    server._node.pg_topology(),
                )
                .map_err(|error| failure("seed fixture genesis", error))?;
            }
            members.push((id, Arc::clone(&server._node)));
            servers.push(server);
        }
        let cluster = StorageCluster::from_runtime_map_with_unix_storage_node_client_admission_settings_and_frontend_auth(
            map.nodes()[0].node_id(), &map, ec,
            LocalUnixStorageNodeClientAdmissionSettings::DEFAULT, frontend_auth,
        ).map_err(|error| failure("open fixture frontend", error))?;
        let route = StorageClusterRuntimeMapHandle::new(cluster)
            .map_err(|error| failure("admit fixture frontend", error))?
            .route_handle();
        let mut cohort = Self {
            route,
            stop: Arc::new(AtomicBool::new(false)),
            listeners: Vec::new(),
            members,
            seeded_upload: seed.map(|seed| seed.upload.upload_id.clone()),
            seeded_bucket: seed.map(|seed| seed.upload.bucket.clone()),
            placement: map,
            intro_reply_fault,
            stopped_introduction: Mutex::new(None),
            stopped_first_append: Mutex::new(None),
            stopped_part_eof: Mutex::new(None),
        };
        for server in servers {
            let stop = Arc::clone(&cohort.stop);
            let thread = thread::Builder::new()
                .name("retained-part-fixture".into())
                .spawn(move || server.test_serve_candidate_until_stop(&stop, true))
                .map_err(|error| failure("spawn fixture listener", error))?;
            cohort.listeners.push(thread);
        }
        Ok(cohort)
    }

    pub fn route_handle(&self) -> &StorageClusterRouteHandle {
        &self.route
    }

    /// Drop the next successful retained introduction installation reply
    /// after the primary commits its slot. Only this isolated cohort is armed.
    pub fn lose_next_introduction_install_reply(&self) {
        self.arm_introduction_reply_loss(IntroductionReply::Install, 1);
    }

    /// Drop the next successful marker reply after the primary durably
    /// starts introduction publication, before the sender can apply it.
    pub fn lose_next_introduction_publication_marker_reply(&self) {
        self.arm_introduction_reply_loss(IntroductionReply::PublicationMarker, 1);
    }

    /// Lose the successful witness reply on the first apply and both bounded
    /// replays. The primary and other replica are never faulted.
    pub fn lose_introduction_witness_apply_replies(&self) {
        self.arm_introduction_reply_loss(IntroductionReply::Apply(self.introduction_witness()), 3);
    }

    /// Lose the successful apply reply on the original primary connection.
    /// The witness still returns its reply normally.
    pub fn lose_introduction_primary_apply_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::Apply(self.placement.pg_routes()[0].primary_node_id()),
            1,
        );
    }

    /// Lose the creation-proof release reply and both bounded retry replies.
    /// The fixture's sole PG owns both the introduction and the bucket proof.
    pub fn lose_introduction_creation_release_replies(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::Release(self.placement.pg_routes()[0].primary_node_id()),
            3,
        );
    }

    /// Lose the successful slot-retirement reply on the original primary connection.
    pub fn lose_introduction_retirement_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::Retirement(self.placement.pg_routes()[0].primary_node_id()),
            1,
        );
    }

    /// Lose the first append's reply after the exact command is installed on the primary.
    pub fn lose_first_append_install_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::FirstAppendInstall(self.placement.pg_routes()[0].primary_node_id()),
            1,
        );
    }

    /// Lose the first append's marker reply, not the earlier introduction marker.
    pub fn lose_first_append_publication_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::FirstAppendPublication(
                self.placement.pg_routes()[0].primary_node_id(),
            ),
            1,
        );
    }

    /// Lose the witness's success reply and both bounded exact retry replies.
    pub fn lose_first_append_witness_apply_replies(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::FirstAppendApply(self.introduction_witness()),
            3,
        );
    }

    /// Lose one successful first-append apply reply on the held primary section.
    pub fn lose_first_append_primary_apply_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::FirstAppendApply(self.placement.pg_routes()[0].primary_node_id()),
            1,
        );
    }

    /// Drop the retirement reply for command two, leaving introduction intact.
    pub fn lose_first_append_retirement_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::FirstAppendRetirement(
                self.placement.pg_routes()[0].primary_node_id(),
            ),
            1,
        );
    }

    /// Drop the successful terminal UploadPart installation reply.
    pub fn lose_part_eof_install_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofInstall(self.placement.pg_routes()[0].primary_node_id()),
            1,
        );
    }

    /// Drop the terminal marker reply, leaving the introduction and append markers alone.
    pub fn lose_part_eof_publication_reply(&self) {
        self.arm_introduction_reply_loss(self.part_eof_publication(3), 1);
    }

    /// Drop the terminal marker reply after both segment appends have completed.
    pub fn lose_two_segment_eof_publication_reply(&self) {
        self.arm_introduction_reply_loss(self.part_eof_publication(4), 1);
    }

    fn part_eof_publication(&self, index: u64) -> IntroductionReply {
        IntroductionReply::PartEofPublication {
            primary: self.placement.pg_routes()[0].primary_node_id(),
            index,
        }
    }

    /// Drop the terminal witness's successful apply reply and both exact retries.
    pub fn lose_part_eof_witness_apply_replies(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofApply {
                node: self.introduction_witness(),
                index: 3,
            },
            3,
        );
    }

    /// Drop the witness's terminal apply reply and both retries after two appends.
    pub fn lose_two_segment_eof_witness_apply_replies(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofApply {
                node: self.introduction_witness(),
                index: 4,
            },
            3,
        );
    }

    /// Lose the single successful terminal apply reply on the held primary connection.
    pub fn lose_part_eof_primary_apply_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofApply {
                node: self.placement.pg_routes()[0].primary_node_id(),
                index: 3,
            },
            1,
        );
    }

    /// Lose the terminal primary apply reply after two appends.
    pub fn lose_two_segment_eof_primary_apply_reply(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofApply {
                node: self.placement.pg_routes()[0].primary_node_id(),
                index: 4,
            },
            1,
        );
    }

    /// Lose the finalization proof release reply and both exact retry replies.
    pub fn lose_part_eof_release_replies(&self) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofRelease(self.placement.pg_routes()[0].primary_node_id()),
            3,
        );
    }

    /// Drop the successful retirement reply for the EOF slot on the held primary section.
    pub fn lose_part_eof_retirement_reply(&self) {
        self.arm_introduction_reply_loss(self.part_eof_retirement(3), 1);
    }

    /// Drop the successful retirement reply after two appends.
    pub fn lose_two_segment_eof_retirement_reply(&self) {
        self.arm_introduction_reply_loss(self.part_eof_retirement(4), 1);
    }

    fn part_eof_retirement(&self, index: u64) -> IntroductionReply {
        IntroductionReply::PartEofRetirement {
            node: self.placement.pg_routes()[0].primary_node_id(),
            index,
        }
    }

    /// Drop only the EOF section's acknowledgement after confirmed retirement.
    pub fn lose_part_eof_section_release_reply(&self) {
        self.arm_eof_section_release_reply_loss(3);
    }

    /// Drop the section release confirmation after two-segment EOF retirement.
    pub fn lose_two_segment_eof_section_release_reply(&self) {
        self.arm_eof_section_release_reply_loss(4);
    }

    fn arm_eof_section_release_reply_loss(&self, index: u64) {
        self.arm_introduction_reply_loss(
            IntroductionReply::PartEofSectionRelease {
                node: self.placement.pg_routes()[0].primary_node_id(),
                index,
            },
            1,
        );
    }

    pub(in crate::node_runtime) fn observe_part_eof_section_release_error(
        &self,
        error: &StoreError,
    ) {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let mut state = self.intro_reply_fault.state.lock().unwrap();
        assert!(
            matches!(*state, IntroductionReplyFaultState::Dropped(
                IntroductionReply::PartEofSectionRelease { node, .. }) if node == primary),
            "unexpected EOF section release failure: {error}"
        );
        assert!(
            matches!(error, StoreError::StorageRpc { node_id, failure, .. }
            if *node_id == primary.as_u32() && failure.wire_code()
                == crate::storage_rpc::StorageRpcWireErrorCode::TransportClosed)
        );
        *state = IntroductionReplyFaultState::ObservedEofSectionReleaseLoss;
    }

    pub(in crate::node_runtime) fn retain_unconfirmed_part_eof(
        &self,
        session: crate::SessionId,
        stopped: RemotePartEofStopped,
    ) -> TestRetainedUploadPartCohortError {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let reason = match *self.intro_reply_fault.state.lock().unwrap() {
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofInstall(node))
                if node == primary =>
            {
                assert!(stopped.fixture_stopped_during_installation());
                "installation unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofPublication {
                primary: node,
                index,
            }) if node == primary => {
                assert_eq!(stopped.id().log_index().get(), index);
                assert!(stopped.fixture_unconfirmed_marker_without_apply());
                assert!(self
                    .intro_reply_fault
                    .lost_payload_marker
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|reply| stopped.matches_command(reply.id, reply.command_sha256)));
                "publication marker unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofApply {
                node,
                index,
            }) if node == self.introduction_witness() || node == primary => {
                assert_eq!(stopped.id().log_index().get(), index);
                let witness = self.introduction_witness();
                let reason = if node == witness {
                    assert!(stopped.fixture_witness_apply_unconfirmed(witness));
                    "witness apply unconfirmed"
                } else {
                    assert!(stopped.fixture_primary_apply_unconfirmed(witness, primary));
                    "primary apply unconfirmed"
                };
                assert!(self
                    .intro_reply_fault
                    .lost_payload_apply
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|reply| stopped.matches_command(reply.id, reply.command_sha256)));
                reason
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofRelease(node))
                if node == primary =>
            {
                assert!(stopped.fixture_release_unconfirmed());
                assert!(self
                    .intro_reply_fault
                    .release
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|(_, proof)| stopped.matches_reservation(proof)));
                "finalization proof release unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::PartEofRetirement {
                node,
                index,
            }) if node == primary => {
                assert_eq!(stopped.id().log_index().get(), index);
                assert!(stopped.fixture_retirement_unconfirmed());
                assert!(self
                    .intro_reply_fault
                    .release
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|(_, proof)| stopped.matches_reservation(proof)));
                assert!(self
                    .intro_reply_fault
                    .retirement
                    .lock()
                    .unwrap()
                    .is_some_and(|(id, digest)| stopped.matches_command(id, digest)));
                "terminal slot retirement unconfirmed"
            }
            _ => panic!("unexpected EOF stop: {stopped:?}"),
        };
        assert!(self
            .stopped_part_eof
            .lock()
            .unwrap()
            .replace((session, stopped))
            .is_none());
        failure("stop retained UploadPart EOF", reason)
    }

    pub(in crate::node_runtime) fn retain_unconfirmed_first_append(
        &self,
        session: &crate::SessionId,
        recovery: Box<BufferedAppendRecovery>,
    ) -> TestRetainedUploadPartCohortError {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let reason = match *self.intro_reply_fault.state.lock().unwrap() {
            IntroductionReplyFaultState::Idle
                if self
                    .intro_reply_fault
                    .append_ack_loss
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|fault| fault.append_exhausted(0)) =>
            {
                assert!(recovery.fixture_exhausted_staging().is_some());
                "shard acknowledgement unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendInstall(node))
                if node == primary =>
            {
                assert!(recovery.fixture_installation_unconfirmed());
                "installation unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendPublication(
                node,
            )) if node == primary => {
                assert!(recovery.fixture_publication_marker_unconfirmed());
                assert!(self
                    .intro_reply_fault
                    .lost_payload_marker
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|reply| recovery.matches_command(reply.id, reply.command_sha256)));
                "publication marker unconfirmed"
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendApply(node))
                if node == self.introduction_witness() || node == primary =>
            {
                let witness = self.introduction_witness();
                let reason = if node == witness {
                    assert!(recovery.fixture_witness_apply_unconfirmed(witness));
                    "witness apply unconfirmed"
                } else {
                    assert!(recovery.fixture_primary_apply_unconfirmed(witness, primary));
                    "primary apply unconfirmed"
                };
                assert!(self
                    .intro_reply_fault
                    .lost_payload_apply
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|reply| recovery.matches_command(reply.id, reply.command_sha256)));
                reason
            }
            IntroductionReplyFaultState::Dropped(IntroductionReply::FirstAppendRetirement(
                node,
            )) if node == primary => {
                assert_eq!(
                    recovery.retirement(),
                    Some(TerminalSlotRetirementObservation::Unconfirmed)
                );
                assert!(self
                    .intro_reply_fault
                    .retirement
                    .lock()
                    .unwrap()
                    .is_some_and(|(id, digest)| recovery.matches_command(id, digest)));
                "slot retirement unconfirmed"
            }
            _ => panic!("unexpected first append stop: {:?}", recovery.error()),
        };
        assert_eq!(recovery.subject().2, session);
        assert!(self
            .stopped_first_append
            .lock()
            .unwrap()
            .replace(recovery)
            .is_none());
        failure("stop retained UploadPart first append", reason)
    }

    pub(in crate::node_runtime) fn retain_stopped_successor(
        &self,
        session: &crate::SessionId,
        segment_index: u32,
        recovery: Box<BufferedAppendRecovery>,
    ) -> TestRetainedUploadPartCohortError {
        assert_eq!(segment_index, 1);
        assert_eq!(recovery.subject().2, session);
        let reason = match self
            .intro_reply_fault
            .append_ack_loss
            .lock()
            .unwrap()
            .as_ref()
        {
            Some(fault) if fault.append_exhausted(1) => {
                let (_, segment, _) = recovery
                    .fixture_exhausted_staging()
                    .expect("tail acknowledgement must stop in staging");
                assert_eq!(segment.segment_index, segment_index);
                "shard acknowledgement unconfirmed"
            }
            Some(fault) if fault.tail_reply_unconfirmed(TailReplyBoundary::Installation) => {
                assert!(recovery
                    .fixture_unconfirmed_installation_id()
                    .is_some_and(|id| id.log_index().get() == 3));
                "installation unconfirmed"
            }
            Some(fault) if fault.tail_reply_unconfirmed(TailReplyBoundary::PublicationMarker) => {
                assert!(recovery.fixture_publication_marker_unconfirmed());
                assert!(fault
                    .tail_marker
                    .as_ref()
                    .is_some_and(|marker| marker.node_id
                        == self.placement.pg_routes()[0].primary_node_id()
                        && recovery.matches_command(marker.id, marker.command_sha256)));
                "publication marker unconfirmed"
            }
            Some(fault)
                if fault.tail_reply_unconfirmed(TailReplyBoundary::WitnessApply(
                    self.introduction_witness(),
                )) =>
            {
                assert!(recovery.fixture_witness_apply_unconfirmed(self.introduction_witness()));
                assert!(fault.tail_witness_apply.as_ref().is_some_and(
                    |applied| recovery.matches_command(applied.id, applied.command_sha256)
                ));
                "tail witness apply unconfirmed"
            }
            Some(fault) if fault.tail_reply_unconfirmed(self.tail_primary_boundary()) => {
                let primary = self.placement.pg_routes()[0].primary_node_id();
                assert!(recovery
                    .fixture_primary_apply_unconfirmed(self.introduction_witness(), primary));
                assert!(fault.tail_primary_apply.as_ref().is_some_and(
                    |applied| recovery.matches_command(applied.id, applied.command_sha256)
                ));
                "tail primary apply unconfirmed"
            }
            Some(fault)
                if fault.tail_reply_unconfirmed(TailReplyBoundary::Retirement(
                    self.placement.pg_routes()[0].primary_node_id(),
                )) =>
            {
                assert_eq!(
                    recovery.retirement(),
                    Some(TerminalSlotRetirementObservation::Unconfirmed)
                );
                assert!(self
                    .intro_reply_fault
                    .retirement
                    .lock()
                    .unwrap()
                    .is_some_and(|(id, digest)| recovery.matches_command(id, digest)));
                assert!(fault
                    .tail_retirement_applications
                    .iter()
                    .all(|applied| recovery.matches_command(applied.id, applied.command_sha256)));
                "tail retirement unconfirmed"
            }
            _ => panic!("unexpected successor stop: {:?}", recovery.error()),
        };
        assert!(self
            .stopped_first_append
            .lock()
            .unwrap()
            .replace(recovery)
            .is_none());
        failure("stop retained UploadPart tail append", reason)
    }

    fn introduction_witness(&self) -> NodeId {
        let route = &self.placement.pg_routes()[0];
        route
            .acting_set()
            .iter()
            .copied()
            .filter(|node| *node != route.primary_node_id())
            .min()
            .expect("fixture has a witness")
    }

    fn arm_introduction_reply_loss(&self, stage: IntroductionReply, replies: u8) {
        let mut fault = self.intro_reply_fault.state.lock().unwrap();
        assert!(*fault == IntroductionReplyFaultState::Idle);
        *fault =
            IntroductionReplyFaultState::Armed(stage, std::num::NonZeroU8::new(replies).unwrap());
    }

    pub(in crate::node_runtime) fn retain_unconfirmed_introduction(
        &self,
        session: &crate::SessionId,
        recovery: Box<StoppedRemoteIntroduction>,
    ) -> TestRetainedUploadPartCohortError {
        let stage = match *self.intro_reply_fault.state.lock().unwrap() {
            IntroductionReplyFaultState::Dropped(stage) => stage,
            _ => panic!("unexpected introduction recovery outside the armed reply loss"),
        };
        let message = match stage {
            IntroductionReply::Install => {
                assert_eq!(
                    recovery.installation(),
                    StreamIntroductionInstallation::Unconfirmed
                );
                assert_eq!(recovery.publication(), None);
                "installation unconfirmed"
            }
            IntroductionReply::PublicationMarker => {
                assert_eq!(
                    recovery.installation(),
                    StreamIntroductionInstallation::Installed
                );
                assert_eq!(
                    recovery.publication(),
                    Some(PublicationObservation::Unconfirmed)
                );
                for (member, _) in &self.members {
                    assert_eq!(
                        recovery.application(*member),
                        Some(ApplicationObservation::NoAttemptObserved)
                    );
                }
                "publication marker unconfirmed"
            }
            IntroductionReply::Apply(target) => {
                let witness = self.introduction_witness();
                if target == witness {
                    assert!(recovery.retries_exhausted());
                } else {
                    assert_eq!(target, self.placement.pg_routes()[0].primary_node_id());
                }
                assert_eq!(
                    recovery.installation(),
                    StreamIntroductionInstallation::Installed
                );
                assert_eq!(
                    recovery.publication(),
                    Some(PublicationObservation::MarkerConfirmed)
                );
                for (member, _) in &self.members {
                    assert_eq!(
                        recovery.application(*member),
                        Some(if *member == target {
                            ApplicationObservation::Unconfirmed
                        } else if *member == witness {
                            ApplicationObservation::Applied
                        } else {
                            ApplicationObservation::NoAttemptObserved
                        })
                    );
                }
                if target == witness {
                    "witness apply unconfirmed"
                } else {
                    "primary apply unconfirmed"
                }
            }
            IntroductionReply::Release(_) => {
                assert!(recovery.retries_exhausted());
                assert_eq!(
                    recovery.installation(),
                    StreamIntroductionInstallation::Installed
                );
                assert_eq!(
                    recovery.publication(),
                    Some(PublicationObservation::MarkerConfirmed)
                );
                assert_eq!(
                    recovery.terminal_progress(),
                    Some((
                        TerminalReservationObservation::Unconfirmed,
                        TerminalSlotRetirementObservation::NoAttemptObserved,
                    ))
                );
                "creation proof release unconfirmed"
            }
            IntroductionReply::Retirement(_) => {
                assert_eq!(
                    recovery.installation(),
                    StreamIntroductionInstallation::Installed
                );
                assert_eq!(
                    recovery.publication(),
                    Some(PublicationObservation::MarkerConfirmed)
                );
                assert_eq!(
                    recovery.terminal_progress(),
                    Some((
                        TerminalReservationObservation::Released,
                        TerminalSlotRetirementObservation::Unconfirmed,
                    ))
                );
                "slot retirement unconfirmed"
            }
            IntroductionReply::FirstAppendInstall(_)
            | IntroductionReply::FirstAppendPublication(_)
            | IntroductionReply::FirstAppendApply(_)
            | IntroductionReply::FirstAppendRetirement(_)
            | IntroductionReply::PartEofInstall(_)
            | IntroductionReply::PartEofPublication { .. }
            | IntroductionReply::PartEofApply { .. }
            | IntroductionReply::PartEofRelease(_)
            | IntroductionReply::PartEofRetirement { .. }
            | IntroductionReply::PartEofSectionRelease { .. } => {
                panic!("first append fault must not stop introduction")
            }
        };
        assert!(
            self.stopped_introduction
                .lock()
                .unwrap()
                .replace((session.clone(), recovery))
                .is_none(),
            "fixture must stop at the first uncertain introduction",
        );
        failure("stop retained UploadPart introduction", message)
    }

    /// Require exact stopped custody, no applied command on any member, and
    /// only the original unpublished slot and creation proof on the primary.
    /// No shard files or acknowledgement rows may have been left behind.
    pub fn finish_with_unconfirmed_introduction(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_lost_introduction_reply(part_number, IntroductionReply::Install)
    }

    /// Require the exact marked slot and creation proof, with no apply,
    /// session, part or first-body effects on any member.
    pub fn finish_with_unconfirmed_introduction_publication(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_lost_introduction_reply(part_number, IntroductionReply::PublicationMarker)
    }

    /// Confirm the witness alone applied the exact introduction and retains
    /// its empty session. The primary still owns the slot and creation proof.
    pub fn finish_with_unconfirmed_introduction_witness_apply(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let witness = self.introduction_witness();
        self.finish_with_lost_introduction_reply(part_number, IntroductionReply::Apply(witness))
    }

    /// Confirm the witness and primary applied the exact introduction while
    /// the primary still retains its marked slot and the creation proof.
    pub fn finish_with_unconfirmed_introduction_primary_apply(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_introduction_reply(part_number, IntroductionReply::Apply(primary))
    }

    /// Check that release deleted the exact creation proof while retirement
    /// and the first-body handoff remained blocked.
    pub fn finish_with_unconfirmed_introduction_creation_release(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_introduction_reply(part_number, IntroductionReply::Release(primary))
    }

    /// Require that the exact applied slot is gone while the empty sessions
    /// survive on every replica and the sender has no retirement confirmation.
    pub fn finish_with_unconfirmed_introduction_retirement(
        self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_introduction_reply(
            part_number,
            IntroductionReply::Retirement(primary),
        )
    }

    fn finish_with_lost_introduction_reply(
        mut self,
        part_number: u32,
        expected_reply: IntroductionReply,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect unconfirmed retained UploadPart";
        if *self.intro_reply_fault.state.lock().unwrap()
            != IntroductionReplyFaultState::Dropped(expected_reply)
        {
            return Err(failure(
                context,
                "expected introduction reply was not dropped",
            ));
        }
        let (session_id, recovery) = self
            .stopped_introduction
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing exact recovery evidence"))?;
        let bucket = self
            .seeded_bucket
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no bucket"))?;
        let upload = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let witness = self.introduction_witness();
        let retirement_lost = matches!(expected_reply, IntroductionReply::Retirement(_));
        let proof_removed =
            retirement_lost || matches!(expected_reply, IntroductionReply::Release(_));
        if proof_removed
            && !self
                .intro_reply_fault
                .release
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(_, record)| recovery.matches_reservation(record))
        {
            return Err(failure(
                context,
                "released creation proof differs from exact recovery evidence",
            ));
        }
        if retirement_lost
            && !self
                .intro_reply_fault
                .retirement
                .lock()
                .unwrap()
                .is_some_and(|(id, digest)| recovery.matches_command(id, digest))
        {
            return Err(failure(
                context,
                "retired slot differs from exact recovery evidence",
            ));
        }
        let primary_slot_state = match expected_reply {
            IntroductionReply::Install => FixturePendingSlotState::Unmarked,
            IntroductionReply::Apply(node) if node == primary => FixturePendingSlotState::Applied,
            IntroductionReply::Release(_) => FixturePendingSlotState::Applied,
            _ => FixturePendingSlotState::Marked,
        };
        for (member, node) in &self.members {
            let [pg_id] = node.pg_ids() else {
                return Err(failure(context, "fixture must have one PG"));
            };
            let pg = node
                .get_pg(*pg_id)
                .map_err(|error| failure(context, error))?;
            Self::require_no_physical_payload(&pg, *member, context)?;
            let sessions = pg
                .list_all_stream_uploads()
                .map_err(|error| failure(context, error))?;
            let applied = proof_removed
                || matches!(expected_reply, IntroductionReply::Apply(target)
                if *member == target || *member == witness);
            if applied {
                let [session] = sessions.as_slice() else {
                    return Err(failure(
                        context,
                        format_args!("applied member {member:?} must retain exactly one session"),
                    ));
                };
                let seeded = pg
                    .get_multipart_upload(upload)
                    .map_err(|error| failure(context, error))?;
                let target = crate::StreamUploadTarget::UploadPart {
                    upload_id: upload.clone(),
                    part_number,
                };
                if session.session_id != session_id
                    || session.bucket != *bucket
                    || session.key != seeded.key
                    || session.target != target
                    || session.encryption != seeded.encryption
                    || !pg
                        .list_stream_segments(&session_id)
                        .map_err(|error| failure(context, error))?
                        .is_empty()
                    || !pg
                        .matches_fixture_applied_introduction(
                            member.as_u32(),
                            node.pg_topology(),
                            &recovery,
                            session,
                        )
                        .map_err(|error| failure(context, error))?
                {
                    return Err(failure(
                        context,
                        format_args!(
                            "applied member {member:?} did not retain the exact empty introduction"
                        ),
                    ));
                }
            } else if !sessions.is_empty()
                || pg
                    .metadata_command_replica_state()
                    .map_err(|error| failure(context, error))?
                    .applied_log_index
                    != 0
            {
                return Err(failure(context, "unexpected applied work or session"));
            }
            match pg.get_multipart_part(upload, part_number) {
                Err(MetadataError::PartNotFound { .. }) => {}
                Err(error) => return Err(failure(context, error)),
                Ok(_) => return Err(failure(context, "unexpected published part")),
            }
            let is_primary = *member == primary;
            let matches_slot = pg
                .matches_retained_part_fixture_pending(
                    member.as_u32(),
                    node.pg_topology(),
                    bucket,
                    (is_primary && !retirement_lost)
                        .then_some((recovery.as_ref(), primary_slot_state)),
                )
                .map_err(|error| failure(context, error))?;
            let proofs = pg
                .durable_bucket_write_reservations(bucket)
                .map_err(|error| failure(context, error))?;
            match (matches_slot, is_primary, proofs.as_slice()) {
                (true, true, [proof]) if !proof_removed && recovery.matches_reservation(proof) => {}
                (true, true, []) if proof_removed => {}
                (true, false, []) => {}
                _ => {
                    return Err(failure(
                        context,
                        "pending command or reservation differs from exact recovery evidence",
                    ))
                }
            }
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn require_worker_subject(
        &self,
        admission: &crate::StorageClusterRouteAdmission,
        part: &crate::AuthorizedMultipartUploadPart,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.route
            .require_admission_valid_now(admission)
            .map_err(|error| failure("admit fixture UploadPart worker", error))?;
        if self.seeded_upload.as_ref() != Some(&part.record().upload_id) {
            return Err(failure(
                "admit fixture UploadPart worker",
                "upload is not the seeded fixture subject",
            ));
        }
        Ok(())
    }

    /// An unconfirmed first append has installed its exact pending command
    /// and staged its payload, but no replica may have applied it.
    pub fn finish_with_unconfirmed_first_append(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_first_append_reply(
            part_number,
            size,
            crc64,
            IntroductionReply::FirstAppendInstall(primary),
        )
    }

    /// ACK requests reached storage, but none of their replies were observed.
    pub fn finish_with_exhausted_first_append_ack(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_stopped_append(part_number, None, (size, crc64), None)
    }

    pub fn finish_with_exhausted_tail_ack(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_stopped_append(part_number, Some(first), tail, None)
    }

    /// Require an applied first append and the exact unpublished tail only on the primary.
    pub fn finish_with_unconfirmed_tail_install(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_stopped_append(
            part_number,
            Some(first),
            tail,
            Some(TailReplyBoundary::Installation),
        )
    }

    /// Require a marked tail slot without any replica applying it.
    pub fn finish_with_unconfirmed_tail_publication(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_stopped_append(
            part_number,
            Some(first),
            tail,
            Some(TailReplyBoundary::PublicationMarker),
        )
    }

    /// Require an exact marked tail slot and tail application only on the witness.
    pub fn finish_with_unconfirmed_tail_witness_apply(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let witness = self.introduction_witness();
        self.finish_with_stopped_append(
            part_number,
            Some(first),
            tail,
            Some(TailReplyBoundary::WitnessApply(witness)),
        )
    }

    /// Require an exact applied tail slot and tail application only on the witness and primary.
    pub fn finish_with_unconfirmed_tail_primary_apply(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let boundary = self.tail_primary_boundary();
        self.finish_with_stopped_append(part_number, Some(first), tail, Some(boundary))
    }

    /// Require the tail applied on every member and no remaining pending slot.
    pub fn finish_with_unconfirmed_tail_retirement(
        self,
        part_number: u32,
        first: (u64, u64),
        tail: (u64, u64),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_stopped_append(
            part_number,
            Some(first),
            tail,
            Some(TailReplyBoundary::Retirement(primary)),
        )
    }

    fn finish_with_stopped_append(
        mut self,
        part_number: u32,
        first: Option<(u64, u64)>,
        (size, crc64): (u64, u64),
        pending_tail: Option<TailReplyBoundary>,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect stopped append";
        let index = usize::from(first.is_some());
        if !self
            .intro_reply_fault
            .append_ack_loss
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|fault| {
                if let Some(boundary) = pending_tail {
                    fault.tail_reply_unconfirmed(boundary)
                } else {
                    fault.append_exhausted(index)
                }
            })
        {
            return Err(failure(
                context,
                "unexpected append retry or publication history",
            ));
        }
        let recovery = self
            .stopped_first_append
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing stopped append recovery evidence"))?;
        let (bucket, key, session_id) = recovery.subject();
        let upload_id = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let applications = {
            let fault = self.intro_reply_fault.append_ack_loss.lock().unwrap();
            fault.as_ref().map_or_else(Vec::new, |fault| {
                fault
                    .tail_retirement_applications
                    .iter()
                    .chain(fault.tail_witness_apply.iter())
                    .chain(fault.tail_primary_apply.iter())
                    .cloned()
                    .collect()
            })
        };
        let installed = if let Some(boundary) = pending_tail {
            let id = match boundary {
                TailReplyBoundary::Installation => recovery.fixture_unconfirmed_installation_id(),
                TailReplyBoundary::WitnessApply(_)
                | TailReplyBoundary::PrimaryApply { .. }
                | TailReplyBoundary::Retirement(_) => {
                    applications.first().map(|applied| applied.id)
                }
                TailReplyBoundary::PublicationMarker => self
                    .intro_reply_fault
                    .append_ack_loss
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|fault| fault.tail_marker.as_ref())
                    .map(|marker| marker.id),
            }
            .filter(|id| id.log_index().get() == 3)
            .ok_or_else(|| failure(context, "missing unconfirmed tail identity"))?;
            let node = self.fixture_member(primary)?;
            let pg = node
                .get_pg(id.pg_id().get())
                .map_err(|e| failure(context, e))?;
            let session = pg
                .get_stream_upload(session_id)
                .map_err(|e| failure(context, e))?;
            let segment = if let Some(state) = boundary.pending_state() {
                pg.fixture_pending_part_append(
                    primary.as_u32(),
                    node.pg_topology(),
                    &session,
                    &recovery,
                    (1, state),
                )
                .map_err(|e| failure(context, e))?
                .ok_or_else(|| failure(context, "missing exact pending tail"))?
            } else {
                let segments = pg
                    .list_stream_segments(session_id)
                    .map_err(|e| failure(context, e))?;
                let [_, tail] = segments.as_slice() else {
                    return Err(failure(context, "missing applied tail after retirement"));
                };
                tail.clone()
            };
            let anchor = MetadataCommandId::new(
                id.cluster_epoch(),
                id.pg_id(),
                MetadataCommandLogIndex::new(2).unwrap(),
            );
            Some((anchor, segment))
        } else {
            None
        };
        let (anchor, segment, ciphertext) = if let Some((anchor, segment)) = installed.as_ref() {
            (*anchor, segment, None)
        } else {
            let (anchor, segment, ciphertext) = recovery
                .fixture_exhausted_staging()
                .ok_or_else(|| failure(context, "missing exhausted staging evidence"))?;
            (anchor, segment, Some(ciphertext))
        };
        if segment.session_id != *session_id
            || segment.segment_index as usize != index
            || segment.size != size
            || segment.payload_crc64 != crc64
            || ciphertext
                .is_some_and(|bytes| segment.segment_crc64 != checksum::crc64::checksum(bytes))
            || segment.shard_integrity.is_some() != pending_tail.is_some()
        {
            return Err(failure(
                context,
                "staging evidence changed or claimed acknowledgement",
            ));
        }
        let (ack_primary, locations) = self.physical_placement(&segment.into())?;
        let shards = ciphertext
            .map(Self::fixture_stopped_append_shards)
            .transpose()?;
        let mut intro = None;
        let mut first_append = None;
        let mut first_record = None;
        for (member, node) in &self.members {
            let [pg_id] = node.pg_ids() else {
                return Err(failure(context, "fixture must have one PG"));
            };
            let pg = node.get_pg(*pg_id).map_err(|e| failure(context, e))?;
            let sessions = pg
                .list_all_stream_uploads()
                .map_err(|e| failure(context, e))?;
            let [session] = sessions.as_slice() else {
                return Err(failure(context, "expected exactly one introduced session"));
            };
            let upload = pg
                .get_multipart_upload(upload_id)
                .map_err(|e| failure(context, e))?;
            if &session.session_id != session_id
                || &session.bucket != bucket
                || &session.key != key
                || session.target
                    != (crate::StreamUploadTarget::UploadPart {
                        upload_id: upload_id.clone(),
                        part_number,
                    })
                || session.encryption != upload.encryption
                || !pg
                    .durable_bucket_write_reservations(bucket)
                    .map_err(|e| failure(context, e))?
                    .is_empty()
                || (!(pending_tail
                    .and_then(TailReplyBoundary::pending_state)
                    .is_some()
                    && *member == primary)
                    && !pg
                        .matches_retained_part_fixture_pending(
                            member.as_u32(),
                            node.pg_topology(),
                            bucket,
                            None,
                        )
                        .map_err(|e| failure(context, e))?)
            {
                return Err(failure(
                    context,
                    format_args!("unexpected session or pending state on {member:?}"),
                ));
            }
            let applied_segments = pg
                .list_stream_segments(session_id)
                .map_err(|e| failure(context, e))?;
            if let Some((first_size, first_crc)) = first {
                let applied_tail = applications
                    .iter()
                    .find(|applied| applied.node_id == *member)
                    .map(Arc::as_ref);
                let published = match (applied_tail, applied_segments.as_slice()) {
                    (None, [published]) => published,
                    (Some(_), [published, tail]) if tail == segment => published,
                    _ => {
                        return Err(failure(
                            context,
                            format_args!("unexpected append manifest on {member:?}"),
                        ))
                    }
                };
                if published.size != first_size
                    || published.payload_crc64 != first_crc
                    || first_record.get_or_insert_with(|| published.clone()) != published
                {
                    return Err(failure(
                        context,
                        "first segment changed after tail reply loss",
                    ));
                }
                let identity = pg
                    .fixture_stopped_two_segment_append_history(
                        member.as_u32(),
                        node.pg_topology(),
                        anchor,
                        session,
                        published,
                        (segment, *member == primary, applied_tail),
                    )
                    .map_err(|e| failure(context, e))?
                    .ok_or_else(|| {
                        failure(
                            context,
                            "expected exact introduction and first append before tail",
                        )
                    })?;
                if *first_append.get_or_insert(identity) != identity {
                    return Err(failure(
                        context,
                        "replicas disagree on the confirmed append prefix",
                    ));
                }
            } else if !applied_segments.is_empty() {
                return Err(failure(context, "unexpected applied segment manifest"));
            } else {
                let identity = pg
                    .fixture_applied_introduction_identity(
                        member.as_u32(),
                        node.pg_topology(),
                        session,
                        (*member == primary).then_some(segment.segment_vid),
                        None,
                    )
                    .map_err(|e| failure(context, e))?
                    .ok_or_else(|| {
                        failure(
                            context,
                            "expected only exact introduction and one primary allocation",
                        )
                    })?;
                if identity.0 != anchor || *intro.get_or_insert(identity) != identity {
                    return Err(failure(
                        context,
                        "replica introduction differs from staged anchor",
                    ));
                }
            }
            match pg.get_multipart_part(upload_id, part_number) {
                Err(MetadataError::PartNotFound { .. }) => {}
                Err(error) => return Err(failure(context, error)),
                Ok(_) => return Err(failure(context, "unexpected published part")),
            }
            let files = pg
                .list_scavenger_shard_files()
                .map_err(|e| failure(context, e))?;
            let rows = pg
                .list_shard_inventory_rows()
                .map_err(|e| failure(context, e))?;
            let expected_rows = if *member == ack_primary {
                (index + 1) * locations.len()
            } else {
                0
            };
            if !files.errors.is_empty()
                || files.files.len() != index + 1
                || rows.len() != expected_rows
            {
                return Err(failure(
                    context,
                    format_args!("unexpected physical inventory on {member:?}"),
                ));
            }
            if let Some(shards) = shards.as_ref().filter(|_| *member == ack_primary) {
                for location in &locations {
                    let index = location.shard_index().get();
                    let shard_key =
                        ShardKey::new(&segment.segment_okh, segment.segment_vid.get(), index);
                    let expected = &shards[usize::from(index)];
                    pg.validate_written_shard_ack(
                        &shard_key,
                        WriteAck {
                            stored_size: expected.len() as u64,
                            crc64: checksum::crc64::checksum(expected),
                        },
                    )
                    .map_err(|e| failure(context, e))?;
                    let bytes = self
                        .fixture_member(location.node_id())?
                        .read_shard_file(segment.data_pg_id, &shard_key)
                        .map_err(|e| failure(context, e))?;
                    if bytes != *expected {
                        return Err(failure(
                            context,
                            "durable shard differs from retained ciphertext",
                        ));
                    }
                }
            }
        }
        if let Some(first) = first_record {
            self.require_physical_segment(&(&first).into())?;
        }
        if pending_tail.is_some() {
            self.require_physical_segment(&segment.into())?;
        }
        Ok(())
    }

    fn fixture_stopped_append_shards(
        ciphertext: &[u8],
    ) -> Result<Vec<Vec<u8>>, TestRetainedUploadPartCohortError> {
        let context = "derive stopped append shards from retained ciphertext";
        let shard_size = ciphertext.len().div_ceil(usize::from(FIXTURE_EC.k));
        if shard_size == 0 {
            return Err(failure(context, "empty staged ciphertext"));
        }
        let mut shards = vec![vec![0; shard_size]; usize::from(FIXTURE_EC.k + FIXTURE_EC.m)];
        for (shard, bytes) in shards.iter_mut().zip(ciphertext.chunks(shard_size)) {
            shard[..bytes.len()].copy_from_slice(bytes);
        }
        let (data, parity) = shards.split_at_mut(usize::from(FIXTURE_EC.k));
        ec::ErasureCodec::new(ec::EcConfig::new(FIXTURE_EC.k, FIXTURE_EC.m).unwrap())
            .unwrap()
            .encode(
                &data.iter().map(Vec::as_slice).collect::<Vec<_>>(),
                &mut parity.iter_mut().map(Vec::as_mut_slice).collect::<Vec<_>>(),
            )
            .map_err(|e| failure(context, e))?;
        Ok(shards)
    }

    /// Require the exact marked first append without any replica apply.
    pub fn finish_with_unconfirmed_first_append_publication(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_first_append_reply(
            part_number,
            size,
            crc64,
            IntroductionReply::FirstAppendPublication(primary),
        )
    }

    /// Require only the witness to have durably applied the exact first append.
    pub fn finish_with_unconfirmed_first_append_witness_apply(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let witness = self.introduction_witness();
        self.finish_with_lost_first_append_reply(
            part_number,
            size,
            crc64,
            IntroductionReply::FirstAppendApply(witness),
        )
    }

    /// Require the witness and primary to have applied exactly one append,
    /// with the primary still retaining its applied, marked slot.
    pub fn finish_with_unconfirmed_first_append_primary_apply(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_first_append_reply(
            part_number,
            size,
            crc64,
            IntroductionReply::FirstAppendApply(primary),
        )
    }

    /// Require an applied append on every member with no remaining command slot.
    pub fn finish_with_unconfirmed_first_append_retirement(
        self,
        part_number: u32,
        size: u64,
        crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_first_append_reply(
            part_number,
            size,
            crc64,
            IntroductionReply::FirstAppendRetirement(primary),
        )
    }

    fn finish_with_lost_first_append_reply(
        mut self,
        part_number: u32,
        size: u64,
        crc64: u64,
        expected_reply: IntroductionReply,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect unconfirmed retained UploadPart first append";
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let witness = self.introduction_witness();
        let retirement_lost = expected_reply == IntroductionReply::FirstAppendRetirement(primary);
        let slot_state = match expected_reply {
            IntroductionReply::FirstAppendInstall(_) => FixturePendingSlotState::Unmarked,
            IntroductionReply::FirstAppendApply(node) if node == primary => {
                FixturePendingSlotState::Applied
            }
            _ => FixturePendingSlotState::Marked,
        };
        if *self.intro_reply_fault.state.lock().unwrap()
            != IntroductionReplyFaultState::Dropped(expected_reply)
        {
            return Err(failure(
                context,
                "expected only the selected first append reply loss",
            ));
        }
        let recovery = self
            .stopped_first_append
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing first append recovery evidence"))?;
        let (bucket, key, session_id) = recovery.subject();
        let upload = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let target = crate::StreamUploadTarget::UploadPart {
            upload_id: upload.clone(),
            part_number,
        };
        let mut first_identity = None;
        let mut pending_segment = None;
        let mut applied_segment = None;
        for (member, node) in &self.members {
            let [pg_id] = node.pg_ids() else {
                return Err(failure(context, "fixture must have one PG"));
            };
            let pg = node
                .get_pg(*pg_id)
                .map_err(|error| failure(context, error))?;
            let sessions = pg
                .list_all_stream_uploads()
                .map_err(|error| failure(context, error))?;
            let [session] = sessions.as_slice() else {
                return Err(failure(context, "expected exactly one introduced session"));
            };
            let seeded = pg
                .get_multipart_upload(upload)
                .map_err(|error| failure(context, error))?;
            let segments = pg
                .list_stream_segments(session_id)
                .map_err(|error| failure(context, error))?;
            let applied_here = retirement_lost
                || matches!(expected_reply, IntroductionReply::FirstAppendApply(target)
                if *member == target || *member == witness);
            let applied = match (applied_here, segments.as_slice()) {
                (false, []) => None,
                (true, [segment]) => {
                    if applied_segment.get_or_insert_with(|| segment.clone()) != segment {
                        return Err(failure(
                            context,
                            "replicas disagree on the exact first append segment",
                        ));
                    }
                    Some(segment)
                }
                _ => {
                    return Err(failure(
                        context,
                        format_args!("unexpected first append manifest on {member:?}"),
                    ))
                }
            };
            if &session.session_id != session_id
                || &session.bucket != bucket
                || &session.key != key
                || session.target != target
                || session.encryption != seeded.encryption
                || !pg
                    .durable_bucket_write_reservations(bucket)
                    .map_err(|error| failure(context, error))?
                    .is_empty()
            {
                return Err(failure(
                    context,
                    "expected only the original session and released proof",
                ));
            }
            let is_primary = *member == primary;
            let allocated_vid = if is_primary && !retirement_lost {
                let segment = pg
                    .fixture_pending_part_append(
                        member.as_u32(),
                        node.pg_topology(),
                        session,
                        &recovery,
                        (0, slot_state),
                    )
                    .map_err(|error| failure(context, error))?
                    .ok_or_else(|| failure(context, "missing exact unpublished first append"))?;
                let vid = segment.segment_vid;
                pending_segment = Some(segment);
                Some(vid)
            } else {
                if !pg
                    .matches_retained_part_fixture_pending(
                        member.as_u32(),
                        node.pg_topology(),
                        bucket,
                        None,
                    )
                    .map_err(|error| failure(context, error))?
                {
                    return Err(failure(context, "replica has an unexpected pending slot"));
                }
                applied.map(|segment| segment.segment_vid)
            };
            let identity = pg
                .fixture_applied_introduction_identity(
                    member.as_u32(),
                    node.pg_topology(),
                    session,
                    allocated_vid,
                    applied.map(|segment| (recovery.as_ref(), segment)),
                )
                .map_err(|error| failure(context, error))?
                .ok_or_else(|| {
                    failure(
                        context,
                        format_args!("unexpected applied command history on {member:?}"),
                    )
                })?;
            if *first_identity.get_or_insert(identity) != identity {
                return Err(failure(
                    context,
                    "replicas disagree on introduction identity",
                ));
            }
            match pg.get_multipart_part(upload, part_number) {
                Err(MetadataError::PartNotFound { .. }) => {}
                Err(error) => return Err(failure(context, error)),
                Ok(_) => return Err(failure(context, "unexpected published part")),
            }
            let files = pg
                .list_scavenger_shard_files()
                .map_err(|error| failure(context, error))?;
            let rows = pg
                .list_shard_inventory_rows()
                .map_err(|error| failure(context, error))?;
            let expected_rows = if is_primary {
                usize::from(FIXTURE_EC.k + FIXTURE_EC.m)
            } else {
                0
            };
            if !files.errors.is_empty() || files.files.len() != 1 || rows.len() != expected_rows {
                return Err(failure(
                    context,
                    format_args!("unexpected staged physical inventory on {member:?}"),
                ));
            }
        }
        let segment = if retirement_lost {
            applied_segment.clone()
        } else {
            pending_segment
        }
        .ok_or_else(|| failure(context, "missing exact first append segment"))?;
        if matches!(expected_reply, IntroductionReply::FirstAppendApply(_))
            && applied_segment.as_ref() != Some(&segment)
        {
            return Err(failure(
                context,
                "witness segment differs from the exact primary pending append",
            ));
        }
        if segment.size != size || segment.payload_crc64 != crc64 {
            return Err(failure(
                context,
                "first append does not match the request payload",
            ));
        }
        self.require_physical_segment(&(&segment).into())
    }

    /// Consume the isolated fixture after its frontend requests have stopped.
    /// Verify every member directly, without exposing session or command data
    /// or reopening a live store. A published-and-cleaned session would also
    /// advance the applied prefix, so empty tables alone are not sufficient.
    pub fn finish_without_stream_work(mut self) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        for (member, node) in &self.members {
            for &pg_id in node.pg_ids() {
                let pg = node
                    .get_pg(pg_id)
                    .map_err(|error| failure("inspect fixture PG", error))?;
                if !pg
                    .list_all_stream_uploads()
                    .map_err(|error| failure("inspect fixture stream sessions", error))?
                    .is_empty()
                {
                    return Err(failure(
                        "inspect fixture stream sessions",
                        "unexpected session",
                    ));
                }
                if pg
                    .pending_metadata_command_slot_any_epoch(member.as_u32())
                    .map_err(|error| failure("inspect fixture pending command", error))?
                    .is_some()
                {
                    return Err(failure(
                        "inspect fixture pending command",
                        "unexpected pending slot",
                    ));
                }
                if pg
                    .metadata_command_replica_state()
                    .map_err(|error| failure("inspect fixture applied prefix", error))?
                    .applied_log_index
                    != 0
                {
                    return Err(failure(
                        "inspect fixture applied prefix",
                        "unexpected applied command",
                    ));
                }
                Self::require_no_physical_payload(&pg, *member, "inspect fixture physical state")?;
                if let Some(upload_id) = self.seeded_upload.as_ref() {
                    let context = "inspect fixture parts";
                    let parts = pg
                        .list_multipart_parts(&crate::types::ListPartsReq {
                            upload_id: upload_id.clone(),
                            part_number_marker: None,
                            max_parts: 1,
                        })
                        .map_err(|e| failure(context, e))?;
                    if !parts.parts.is_empty() {
                        return Err(failure(context, "unexpected published part"));
                    }
                    let context = "inspect fixture reservations";
                    let upload = pg
                        .get_multipart_upload(upload_id)
                        .map_err(|e| failure(context, e))?;
                    if !pg
                        .durable_bucket_write_reservations(&upload.bucket)
                        .map_err(|e| failure(context, e))?
                        .is_empty()
                    {
                        return Err(failure(context, "unexpected reservation"));
                    }
                }
            }
        }
        Ok(())
    }

    /// Verify a stopped request retained its exact session and first append,
    /// without installing a successor command or running a legacy abort.
    pub fn finish_with_stopped_part(
        mut self,
        session: &crate::SessionId,
        part_number: u32,
        first_segment_size: u64,
        first_segment_crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        self.inspect_stopped_part(
            session,
            part_number,
            first_segment_size,
            first_segment_crc,
            None,
            FixturePartApply::NotApplied,
        )
    }

    /// After a lost EOF installation reply only the primary holds the exact
    /// unmarked terminal command and its proof. The staged part is unchanged.
    pub fn finish_with_unconfirmed_part_eof_install(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            IntroductionReply::PartEofInstall(primary),
            FixturePendingSlotState::Unmarked,
        )
    }

    /// Verify a two-segment terminal install with a lost reply and no publication.
    pub fn finish_with_unconfirmed_two_segment_eof_install(
        self,
        part_number: u32,
        expected_segments: [(u64, u64); 2],
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_unconfirmed_two_segment_eof(
            part_number,
            expected_segments,
            IntroductionReply::PartEofInstall(primary),
            FixturePendingSlotState::Unmarked,
        )
    }

    /// Verify a marked two-segment terminal slot with no replica application.
    pub fn finish_with_unconfirmed_two_segment_eof_publication(
        self,
        part_number: u32,
        expected_segments: [(u64, u64); 2],
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let expected = self.part_eof_publication(4);
        self.finish_with_unconfirmed_two_segment_eof(
            part_number,
            expected_segments,
            expected,
            FixturePendingSlotState::Marked,
        )
    }

    /// Require only the witness to publish the exact two-segment part.
    pub fn finish_with_unconfirmed_two_segment_eof_witness_apply(
        self,
        part_number: u32,
        expected_segments: [(u64, u64); 2],
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let witness = self.introduction_witness();
        self.finish_with_unconfirmed_two_segment_eof(
            part_number,
            expected_segments,
            IntroductionReply::PartEofApply {
                node: witness,
                index: 4,
            },
            FixturePendingSlotState::Marked,
        )
    }

    /// Require the witness and primary to have published the exact part.
    pub fn finish_with_unconfirmed_two_segment_eof_primary_apply(
        self,
        part_number: u32,
        expected_segments: [(u64, u64); 2],
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_unconfirmed_two_segment_eof(
            part_number,
            expected_segments,
            IntroductionReply::PartEofApply {
                node: primary,
                index: 4,
            },
            FixturePendingSlotState::Applied,
        )
    }

    /// Require publication on every member, with only the applied slot remaining.
    pub fn finish_with_unconfirmed_two_segment_eof_release(
        self,
        part_number: u32,
        segment_sizes: [u64; 2],
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_stopped_two_segment_publication(
            part_number,
            segment_sizes,
            crc,
            IntroductionReply::PartEofRelease(primary),
            true,
        )
    }

    /// Require publication on every member, with the exact slot already removed.
    pub fn finish_with_unconfirmed_two_segment_eof_retirement(
        self,
        part_number: u32,
        segment_sizes: [u64; 2],
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let expected = self.part_eof_retirement(4);
        self.finish_with_stopped_two_segment_publication(
            part_number,
            segment_sizes,
            crc,
            expected,
            false,
        )
    }

    fn finish_with_stopped_two_segment_publication(
        mut self,
        part_number: u32,
        segment_sizes: [u64; 2],
        crc: u64,
        expected: IntroductionReply,
        primary_slot_applied: bool,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect stopped two-segment terminal publication";
        if *self.intro_reply_fault.state.lock().unwrap()
            != IntroductionReplyFaultState::Dropped(expected)
        {
            return Err(failure(
                context,
                "expected only the selected terminal reply loss",
            ));
        }
        let (session, stopped) = self
            .stopped_part_eof
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing exact EOF recovery evidence"))?;
        self.inspect_streamed_part(
            part_number,
            &segment_sizes,
            crc,
            FixtureStreamedPartCheck::StoppedEof {
                session: &session,
                stopped: &stopped,
                primary_slot_applied,
            },
        )
    }

    fn finish_with_unconfirmed_two_segment_eof(
        mut self,
        part_number: u32,
        expected_segments: [(u64, u64); 2],
        expected: IntroductionReply,
        slot: FixturePendingSlotState,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect unconfirmed two-segment UploadPart EOF";
        let primary = self.placement.pg_routes()[0].primary_node_id();
        if *self.intro_reply_fault.state.lock().unwrap()
            != IntroductionReplyFaultState::Dropped(expected)
        {
            return Err(failure(
                context,
                "expected only the selected terminal reply loss",
            ));
        }
        let (session_id, stopped) = self
            .stopped_part_eof
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing exact EOF recovery evidence"))?;
        let upload_id = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let mut shared = None;
        let apply_target = match expected {
            IntroductionReply::PartEofApply { node, .. } => Some(node),
            _ => None,
        };
        let witness = self.introduction_witness();
        let applied = |member| {
            apply_target
                .is_some_and(|target| member == target || (target == primary && member == witness))
        };
        for (member, node) in &self.members {
            if applied(*member) {
                continue;
            }
            let pg = node
                .get_pg(stopped.id().pg_id().get())
                .map_err(|e| failure(context, e))?;
            let upload = pg
                .get_multipart_upload(upload_id)
                .map_err(|e| failure(context, e))?;
            let sessions = pg
                .list_all_stream_uploads()
                .map_err(|e| failure(context, e))?;
            let [session] = sessions.as_slice() else {
                return Err(failure(context, "expected exactly one live session"));
            };
            let segments = pg
                .list_stream_segments(&session_id)
                .map_err(|e| failure(context, e))?;
            let [first, tail] = segments.as_slice() else {
                return Err(failure(context, "expected both staged segments"));
            };
            if session.session_id != session_id
                || session.bucket != upload.bucket
                || session.key != upload.key
                || session.encryption != upload.encryption
                || session.state != crate::StreamUploadState::InProgress
                || session.target
                    != (crate::StreamUploadTarget::UploadPart {
                        upload_id: upload_id.clone(),
                        part_number,
                    })
                || [
                    (first.size, first.payload_crc64),
                    (tail.size, tail.payload_crc64),
                ] != expected_segments
            {
                return Err(failure(context, "staged session or segments changed"));
            }
            let prefix = pg
                .fixture_two_segment_staged_history(
                    member.as_u32(),
                    node.pg_topology(),
                    session,
                    first,
                    tail,
                    stopped.id(),
                )
                .map_err(|e| failure(context, e))?
                .ok_or_else(|| {
                    failure(
                        context,
                        "missing exact introduction and both append commands",
                    )
                })?;
            let evidence = (segments, prefix);
            if shared.get_or_insert_with(|| evidence.clone()) != &evidence {
                return Err(failure(
                    context,
                    "replicas disagree on staged metadata or history",
                ));
            }
            let proofs = pg
                .durable_bucket_write_reservations(&session.bucket)
                .map_err(|e| failure(context, e))?;
            let exact = match (*member == primary, proofs.as_slice()) {
                (true, [proof]) if stopped.matches_reservation(proof) => pg
                    .fixture_pending_part_eof(
                        member.as_u32(),
                        node.pg_topology(),
                        session,
                        &evidence.0,
                        &stopped,
                        (proof, slot),
                    ),
                (false, []) => pg.matches_retained_part_fixture_pending(
                    member.as_u32(),
                    node.pg_topology(),
                    &session.bucket,
                    None,
                ),
                _ => return Err(failure(context, "unexpected reservation custody")),
            }
            .map_err(|e| failure(context, e))?;
            if !exact {
                return Err(failure(
                    context,
                    "unexpected terminal slot or crossed manifest",
                ));
            }
            match pg.get_multipart_part(upload_id, part_number) {
                Err(MetadataError::PartNotFound { .. }) => {}
                Err(error) => return Err(failure(context, error)),
                Ok(_) => return Err(failure(context, "unexpected published part")),
            }
        }
        let (segments, prefix) =
            shared.ok_or_else(|| failure(context, "fixture has no staged member"))?;
        let mut published = None;
        for (member, node) in self.members.iter().filter(|(member, _)| applied(*member)) {
            let pg = node
                .get_pg(stopped.id().pg_id().get())
                .map_err(|e| failure(context, e))?;
            let upload = pg
                .get_multipart_upload(upload_id)
                .map_err(|e| failure(context, e))?;
            let part = pg
                .get_multipart_part(upload_id, part_number)
                .map_err(|e| failure(context, e))?;
            let manifest = pg
                .get_multipart_part_segments_for_upload_part(
                    &upload.bucket,
                    &upload.key,
                    upload_id,
                    part_number,
                )
                .map_err(|e| failure(context, e))?;
            let [(first_size, first_crc), (tail_size, tail_crc)] = expected_segments;
            let history = pg
                .test_retained_upload_part_history_digests(
                    member.as_u32(),
                    node.pg_topology(),
                    &upload,
                    &part,
                    &manifest,
                )
                .map_err(|e| failure(context, e))?;
            let state = pg
                .metadata_command_replica_state()
                .map_err(|e| failure(context, e))?;
            let matching_reply = Some(*member) != apply_target
                || self
                    .intro_reply_fault
                    .lost_payload_apply
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|reply| reply.node_id == *member && reply.state == state);
            let proofs = pg
                .durable_bucket_write_reservations(&upload.bucket)
                .map_err(|e| failure(context, e))?;
            let custody = if *member == primary {
                matches!(proofs.as_slice(), [proof] if stopped.matches_reservation(proof))
                    && pg
                        .fixture_pending_applied_part_eof(
                            member.as_u32(),
                            node.pg_topology(),
                            &upload.bucket,
                            &stopped,
                        )
                        .map_err(|e| failure(context, e))?
            } else {
                proofs.is_empty()
                    && pg
                        .matches_retained_part_fixture_pending(
                            member.as_u32(),
                            node.pg_topology(),
                            &upload.bucket,
                            None,
                        )
                        .map_err(|e| failure(context, e))?
            };
            if !matching_reply
                || !custody
                || published.get_or_insert_with(|| part.clone()) != &part
                || !pg
                    .list_all_stream_uploads()
                    .map_err(|e| failure(context, e))?
                    .is_empty()
                || !pg
                    .list_stream_segments(&session_id)
                    .map_err(|e| failure(context, e))?
                    .is_empty()
                || part.size != first_size + tail_size
                || part.payload_crc64 != checksum::crc64::combine(first_crc, tail_crc, tail_size)
                || manifest.len() != segments.len()
                || !manifest.iter().zip(&segments).all(|(published, staged)| {
                    FixturePartSegment::from(published) == FixturePartSegment::from(staged)
                        && published.size == staged.size
                        && published.segment_crc64 == staged.segment_crc64
                })
                || !matches!(history.as_deref(), Some([intro, first, tail, eof]) if
                    [*intro, *first, *tail] == prefix && stopped.matches_command(stopped.id(), *eof))
                || !pg
                    .fixture_applied_part_eof(
                        member.as_u32(),
                        node.pg_topology(),
                        &stopped,
                        &session_id,
                        &part,
                        &manifest,
                    )
                    .map_err(|e| failure(context, e))?
            {
                return Err(failure(
                    context,
                    format_args!("member {member:?} does not hold the exact published part, manifest, prefix and custody"),
                ));
            }
        }
        for segment in &segments {
            self.require_physical_segment(&segment.into())?;
        }
        Ok(())
    }

    /// Require the exact marked terminal slot and live reservation without part apply.
    pub fn finish_with_unconfirmed_part_eof_publication(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let expected = self.part_eof_publication(3);
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            expected,
            FixturePendingSlotState::Marked,
        )
    }

    /// Require only the witness to have published the terminal part.
    pub fn finish_with_unconfirmed_part_eof_witness_apply(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let witness = self.introduction_witness();
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            IntroductionReply::PartEofApply {
                node: witness,
                index: 3,
            },
            FixturePendingSlotState::Marked,
        )
    }

    /// Require exact published parts on the witness and primary, with the
    /// applied pending slot and finalization reservation still on the primary.
    pub fn finish_with_unconfirmed_part_eof_primary_apply(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            IntroductionReply::PartEofApply {
                node: primary,
                index: 3,
            },
            FixturePendingSlotState::Applied,
        )
    }

    /// Every member has published the part and the proof is gone. The primary
    /// must still hold the applied slot because release was not confirmed.
    pub fn finish_with_unconfirmed_part_eof_release(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let primary = self.placement.pg_routes()[0].primary_node_id();
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            IntroductionReply::PartEofRelease(primary),
            FixturePendingSlotState::Applied,
        )
    }

    /// Every member has published the part; the reservation and applied slot are gone.
    pub fn finish_with_unconfirmed_part_eof_retirement(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let expected = self.part_eof_retirement(3);
        self.finish_with_lost_part_eof_reply(
            part_number,
            size,
            crc,
            expected,
            FixturePendingSlotState::Applied,
        )
    }

    fn finish_with_lost_part_eof_reply(
        mut self,
        part_number: u32,
        size: u64,
        crc: u64,
        expected: IntroductionReply,
        slot: FixturePendingSlotState,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let context = "inspect unconfirmed retained UploadPart EOF";
        if *self.intro_reply_fault.state.lock().unwrap()
            != IntroductionReplyFaultState::Dropped(expected)
        {
            return Err(failure(
                context,
                "expected only the selected terminal reply loss",
            ));
        }
        let (session, stopped) = self
            .stopped_part_eof
            .get_mut()
            .unwrap()
            .take()
            .ok_or_else(|| failure(context, "missing EOF recovery evidence"))?;
        let applied = match expected {
            IntroductionReply::PartEofApply { node, .. } => FixturePartApply::Through(node),
            IntroductionReply::PartEofRelease(_) => FixturePartApply::All {
                primary_slot_retired: false,
            },
            IntroductionReply::PartEofRetirement { .. } => FixturePartApply::All {
                primary_slot_retired: true,
            },
            _ => FixturePartApply::NotApplied,
        };
        self.inspect_stopped_part(
            &session,
            part_number,
            size,
            crc,
            Some((&stopped, slot)),
            applied,
        )
    }

    fn inspect_stopped_part(
        &self,
        session: &crate::SessionId,
        part_number: u32,
        first_segment_size: u64,
        first_segment_crc: u64,
        eof: Option<(&RemotePartEofStopped, FixturePendingSlotState)>,
        applied: FixturePartApply,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let context = "inspect stopped retained UploadPart";
        let upload_id = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let target = crate::StreamUploadTarget::UploadPart {
            upload_id: upload_id.clone(),
            part_number,
        };
        let mut first_manifest = None;
        let mut published_segment = None;
        let primary = self.placement.pg_routes()[0].primary_node_id();
        let witness = self.introduction_witness();
        for (member, node) in &self.members {
            let [pg_id] = node.pg_ids() else {
                return Err(failure(context, "fixture must have one PG"));
            };
            let pg = node
                .get_pg(*pg_id)
                .map_err(|error| failure(context, error))?;
            let sessions = pg
                .list_all_stream_uploads()
                .map_err(|error| failure(context, error))?;
            let segments = pg
                .list_stream_segments(session)
                .map_err(|error| failure(context, error))?;
            let is_primary = *member == primary;
            let applied_here = match applied {
                FixturePartApply::NotApplied => false,
                FixturePartApply::Through(member_at_fault) => {
                    *member == member_at_fault || (member_at_fault == primary && *member == witness)
                }
                FixturePartApply::All { .. } => true,
            };
            if applied_here {
                let (stopped, _) = eof.expect("applied member requires EOF recovery evidence");
                let upload = pg
                    .get_multipart_upload(upload_id)
                    .map_err(|error| failure(context, error))?;
                let part = pg
                    .get_multipart_part(upload_id, part_number)
                    .map_err(|error| failure(context, error))?;
                let manifest = pg
                    .get_multipart_part_segments_for_upload_part(
                        &upload.bucket,
                        &upload.key,
                        upload_id,
                        part_number,
                    )
                    .map_err(|error| failure(context, error))?;
                let proofs = pg
                    .durable_bucket_write_reservations(&upload.bucket)
                    .map_err(|error| failure(context, error))?;
                let custody = if is_primary
                    && !matches!(
                        applied,
                        FixturePartApply::All {
                            primary_slot_retired: true
                        }
                    ) {
                    let proof_matches = match applied {
                        FixturePartApply::All { .. } => proofs.is_empty(),
                        _ => {
                            matches!(proofs.as_slice(), [proof] if stopped.matches_reservation(proof))
                        }
                    };
                    proof_matches
                        && pg
                            .fixture_pending_applied_part_eof(
                                member.as_u32(),
                                node.pg_topology(),
                                &upload.bucket,
                                stopped,
                            )
                            .map_err(|error| failure(context, error))?
                } else {
                    proofs.is_empty()
                        && pg
                            .matches_retained_part_fixture_pending(
                                member.as_u32(),
                                node.pg_topology(),
                                &upload.bucket,
                                None,
                            )
                            .map_err(|error| failure(context, error))?
                };
                if !sessions.is_empty()
                    || !segments.is_empty()
                    || part.size != first_segment_size
                    || part.payload_crc64 != first_segment_crc
                    || manifest.len() != 1
                    || !pg
                        .fixture_applied_part_eof(
                            member.as_u32(),
                            node.pg_topology(),
                            stopped,
                            session,
                            &part,
                            &manifest,
                        )
                        .map_err(|error| failure(context, error))?
                    || !custody
                {
                    return Err(failure(
                        context,
                        format_args!("member {member:?} must retain the exact applied part, manifest and expected custody"),
                    ));
                }
                if published_segment.get_or_insert_with(|| manifest[0].clone()) != &manifest[0] {
                    return Err(failure(
                        context,
                        "published manifests differ across applied members",
                    ));
                }
                continue;
            }
            let [segment] = segments.as_slice() else {
                return Err(failure(context, "expected exactly one staged segment"));
            };
            let [stored] = sessions.as_slice() else {
                return Err(failure(context, "expected one staged session"));
            };
            if stored.session_id != *session
                || stored.target != target
                || stored.state != crate::StreamUploadState::InProgress
                || segment.segment_index != 0
                || segment.size != first_segment_size
                || segment.payload_crc64 != first_segment_crc
                || pg
                    .metadata_command_replica_state()
                    .map_err(|error| failure(context, error))?
                    .applied_log_index
                    != 2
            {
                return Err(failure(
                    context,
                    "expected only the original session and first confirmed append",
                ));
            }
            match pg.get_multipart_part(upload_id, part_number) {
                Err(MetadataError::PartNotFound { .. }) => {}
                Err(error) => return Err(failure(context, error)),
                Ok(_) => return Err(failure(context, "stopped request published a part")),
            }
            let proof = pg
                .durable_bucket_write_reservations(&stored.bucket)
                .map_err(|error| failure(context, error))?;
            let owns_eof = eof.filter(|_| is_primary);
            let expected = match (owns_eof, proof.as_slice()) {
                (Some((stopped, slot)), [proof]) if stopped.matches_reservation(proof) => pg
                    .fixture_pending_part_eof(
                        member.as_u32(),
                        node.pg_topology(),
                        stored,
                        segments.as_slice(),
                        stopped,
                        (proof, slot),
                    ),
                (None, []) => pg.matches_retained_part_fixture_pending(
                    member.as_u32(),
                    node.pg_topology(),
                    &stored.bucket,
                    None,
                ),
                _ => {
                    return Err(failure(
                        context,
                        "unexpected stopped request reservation custody",
                    ))
                }
            }
            .map_err(|error| failure(context, error))?;
            if !expected {
                return Err(failure(context, "unexpected stopped request pending slot"));
            }
            if first_manifest.get_or_insert_with(|| segment.clone()) != segment {
                return Err(failure(
                    context,
                    "replicas disagree on the first staged segment",
                ));
            }
        }
        match (first_manifest.as_ref(), published_segment.as_ref()) {
            (Some(staged), Some(published))
                if FixturePartSegment::from(published) != FixturePartSegment::from(staged)
                    || published.segment_crc64 != staged.segment_crc64
                    || published.size != staged.size =>
            {
                Err(failure(
                    context,
                    "published part differs from remaining staged payload",
                ))
            }
            (Some(staged), _) => self.require_physical_segment(&staged.into()),
            (None, Some(published)) => self.require_physical_segment(&published.into()),
            (None, None) => Err(failure(context, "fixture has no member")),
        }
    }

    /// Inspect the exact retained introduction, append, and publication
    /// commands after shutdown on every member of the seeded fixture.
    pub fn finish_with_streamed_part(
        mut self,
        part_number: u32,
        segment_sizes: &[u64],
        payload_crc64: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        self.inspect_streamed_part(
            part_number,
            segment_sizes,
            payload_crc64,
            FixtureStreamedPartCheck::Standard,
        )
    }

    /// Verify the signed two-segment request resumed only the selected lost ACK.
    pub fn finish_after_append_ack_retry(
        mut self,
        part_number: u32,
        segment_sizes: [u64; 2],
        payload_crc64: u64,
        expected_segment_index: usize,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        let observation = self.intro_reply_fault.append_ack_loss.lock().unwrap();
        let Some(AppendAckLoss {
            lost_segment_index,
            replies_to_drop: 1,
            allocations: 2,
            file_replies,
            append_installs: 2,
            publication_markers: 4,
            replica_applications: 12,
            slot_retirements: 4,
            ack_replies,
            tail_reply_boundary: None,
            tail_reply_dropped: false,
            dispatched_after_tail_reply_loss: false,
            tail_marker: None,
            tail_witness_apply: None,
            tail_primary_apply: None,
            tail_retirement_applications,
            tail_witness_replies: 0,
        }) = observation.as_ref()
        else {
            return Err(failure(
                "inspect append ACK retry",
                "unexpected allocation, installation, publication, or retirement counts",
            ));
        };
        assert!(tail_retirement_applications.is_empty());
        let exact_retry = match (expected_segment_index, ack_replies.as_slice()) {
            (0, [lost, retried, tail]) => lost == retried && retried != tail,
            (1, [first, lost, retried]) => first != lost && lost == retried,
            _ => false,
        };
        if *file_replies != 2 * usize::from(FIXTURE_EC.k + FIXTURE_EC.m)
            || *lost_segment_index != expected_segment_index
            || !exact_retry
        {
            return Err(failure(
                "inspect append ACK retry",
                "expected one exact acknowledgement retry on the selected segment and no duplicate shard writes",
            ));
        }
        drop(observation);
        self.inspect_streamed_part(
            part_number,
            &segment_sizes,
            payload_crc64,
            FixtureStreamedPartCheck::Standard,
        )
    }

    /// Inspect publication, then pass the persisted ciphertext and associated
    /// data for each segment to a downstream cryptographic canary.
    pub fn finish_with_streamed_part_readback(
        mut self,
        part_number: u32,
        segment_sizes: &[u64],
        payload_crc64: u64,
        mut check: impl FnMut(crate::StreamSegmentEncryptionContext<'_>, u64, Vec<u8>),
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        self.inspect_streamed_part(
            part_number,
            segment_sizes,
            payload_crc64,
            FixtureStreamedPartCheck::Standard,
        )?;
        let context = "read persisted retained UploadPart ciphertext";
        let upload_id = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let [route] = self.placement.pg_routes() else {
            return Err(failure(context, "fixture must have one PG"));
        };
        let pg = self
            .fixture_member(route.primary_node_id())?
            .get_pg(route.pg_id().get())
            .map_err(|e| failure(context, e))?;
        let upload = pg
            .get_multipart_upload(upload_id)
            .map_err(|e| failure(context, e))?;
        let part = pg
            .get_multipart_part(upload_id, part_number)
            .map_err(|e| failure(context, e))?;
        let bucket = pg
            .head_bucket(&upload.bucket)
            .map_err(|e| failure(context, e))?;
        let segments = pg
            .get_multipart_part_segments_for_upload_part(
                &upload.bucket,
                &upload.key,
                upload_id,
                part_number,
            )
            .map_err(|e| failure(context, e))?;
        drop(pg);
        for segment in &segments {
            let (_, mut locations) = self.physical_placement(&segment.into())?;
            locations.sort_unstable_by_key(|loc| loc.shard_index().get());
            let stored_size = upload
                .encryption
                .segment_stored_size(segment.size)
                .and_then(|size| usize::try_from(size).ok())
                .ok_or_else(|| failure(context, "invalid stored segment size"))?;
            let mut ciphertext = Vec::with_capacity(stored_size);
            for loc in locations.iter().take(usize::from(segment.ec_k)) {
                let key = ShardKey::new(
                    &segment.segment_okh,
                    segment.segment_vid.get(),
                    loc.shard_index().get(),
                );
                ciphertext.extend(
                    self.fixture_member(loc.node_id())?
                        .read_shard_file(segment.data_pg_id, &key)
                        .map_err(|e| failure(context, e))?,
                );
            }
            if ciphertext.len() < stored_size {
                return Err(failure(context, "incomplete systematic shard readback"));
            }
            ciphertext.truncate(stored_size);
            if checksum::crc64::checksum(&ciphertext) != segment.segment_crc64 {
                return Err(failure(context, "stored segment CRC mismatch"));
            }
            let subject = crate::SegmentEncryptionSubject::multipart_part(
                crate::ObjectEncryptionSubject::standard_object(
                    bucket.bucket_incarnation_generation,
                    &upload.bucket,
                    &upload.key,
                    upload.object_generation_id,
                    &upload.encryption,
                ),
                upload_id,
                part_number,
                part.part_vid,
                segment.segment_index,
                segment.size,
            );
            check(
                crate::StreamSegmentEncryptionContext::multipart(
                    &upload.encryption,
                    &subject,
                    segment.segment_index,
                    (upload_id, part_number, part.part_vid),
                ),
                segment.size,
                ciphertext,
            );
        }
        Ok(())
    }

    /// Require the empty part's persisted CRC64 ETag and configured CRC32C on every replica.
    pub fn finish_with_empty_crc32c_part(
        mut self,
        part_number: u32,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        self.inspect_streamed_part(part_number, &[], 0, FixtureStreamedPartCheck::EmptyCrc32c)
    }

    /// Require confirmed publication despite the injected section release reply loss.
    pub fn finish_with_lost_part_eof_section_release_reply(
        self,
        part_number: u32,
        size: u64,
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.finish_with_lost_eof_section_release_reply(part_number, &[size], crc)
    }

    /// Require confirmed publication despite an unconfirmed EOF section release.
    pub fn finish_with_lost_eof_section_release_reply(
        mut self,
        part_number: u32,
        sizes: &[u64],
        crc: u64,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop_and_join()?;
        self.inspect_streamed_part(
            part_number,
            sizes,
            crc,
            FixtureStreamedPartCheck::LostEofSectionReply,
        )
    }

    fn inspect_streamed_part(
        &self,
        part_number: u32,
        segment_sizes: &[u64],
        payload_crc64: u64,
        check: FixtureStreamedPartCheck<'_>,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let context = "inspect retained UploadPart publication";
        let expected_terminal = if matches!(check, FixtureStreamedPartCheck::LostEofSectionReply) {
            if *self.intro_reply_fault.state.lock().unwrap()
                != IntroductionReplyFaultState::ObservedEofSectionReleaseLoss
            {
                return Err(failure(
                    context,
                    "expected only the observed EOF section release loss",
                ));
            }
            let (id, digest) = self
                .intro_reply_fault
                .retirement
                .lock()
                .unwrap()
                .ok_or_else(|| failure(context, "missing exact retirement evidence"))?;
            if id.log_index().get() != segment_sizes.len() as u64 + 2 {
                return Err(failure(
                    context,
                    "retirement belongs to another command position",
                ));
            }
            Some(digest)
        } else {
            None
        };
        let upload_id = self
            .seeded_upload
            .as_ref()
            .ok_or_else(|| failure(context, "fixture has no upload"))?;
        let size = segment_sizes
            .iter()
            .try_fold(0_u64, |sum, size| sum.checked_add(*size))
            .ok_or_else(|| failure(context, "part size overflow"))?;
        let mut first_history = None;
        let mut manifest = None;
        let mut first_part = None;
        let primary = self.placement.pg_routes()[0].primary_node_id();
        for (member, node) in &self.members {
            // The isolated cohort places the seeded upload on its sole PG.
            let [pg_id] = node.pg_ids() else {
                return Err(failure(context, "fixture must have one PG"));
            };
            let pg = node.get_pg(*pg_id).map_err(|e| failure(context, e))?;
            let upload = pg
                .get_multipart_upload(upload_id)
                .map_err(|e| failure(context, e))?;
            let part = pg
                .get_multipart_part(upload_id, part_number)
                .map_err(|e| failure(context, e))?;
            if matches!(check, FixtureStreamedPartCheck::EmptyCrc32c) {
                if part.etag_kind != crate::EtagKind::Crc64 || part.etag != [0; 8] {
                    return Err(failure(
                        context,
                        format_args!("member {member:?}: wrong persisted empty-part ETag"),
                    ));
                }
                if upload
                    .checksum
                    .map(checksum::MultipartChecksumConfig::algorithm)
                    != Some(checksum::ChecksumAlgorithm::Crc32c)
                    || part
                        .checksum
                        .as_ref()
                        .map(checksum::ChecksumBytes::as_slice)
                        != Some(&[0; 4])
                {
                    return Err(failure(
                        context,
                        format_args!("member {member:?}: wrong persisted empty-part CRC32C"),
                    ));
                }
            }
            let segments = pg
                .get_multipart_part_segments_for_upload_part(
                    &upload.bucket,
                    &upload.key,
                    upload_id,
                    part_number,
                )
                .map_err(|e| failure(context, e))?;
            if part.size != size
                || part.payload_crc64 != payload_crc64
                || first_part.get_or_insert_with(|| part.clone()) != &part
                || !segments
                    .iter()
                    .map(|segment| segment.size)
                    .eq(segment_sizes.iter().copied())
            {
                return Err(failure(
                    context,
                    "published part or manifest differs from the request",
                ));
            }
            let history = pg
                .test_retained_upload_part_history_digests(
                    member.as_u32(),
                    node.pg_topology(),
                    &upload,
                    &part,
                    &segments,
                )
                .map_err(|e| failure(context, e))?
                .ok_or_else(|| {
                    failure(
                        context,
                        "expected exactly one retained introduction, each append, and publication",
                    )
                })?;
            if first_history.get_or_insert_with(|| history.clone()) != &history {
                return Err(failure(
                    context,
                    "replicas disagree on exact retained command identity",
                ));
            }
            if expected_terminal.is_some_and(|digest| history.last() != Some(&digest)) {
                return Err(failure(
                    context,
                    "retired command differs from published part",
                ));
            }
            if manifest.get_or_insert_with(|| segments.clone()) != &segments {
                return Err(failure(context, "replicas disagree on the part manifest"));
            }
            if segment_sizes.is_empty() {
                Self::require_no_physical_payload(&pg, *member, context)?;
            }
            let pending = match check {
                FixtureStreamedPartCheck::StoppedEof {
                    stopped,
                    primary_slot_applied: true,
                    ..
                } if *member == primary => pg.fixture_pending_applied_part_eof(
                    member.as_u32(),
                    node.pg_topology(),
                    &upload.bucket,
                    stopped,
                ),
                _ => pg.matches_retained_part_fixture_pending(
                    member.as_u32(),
                    node.pg_topology(),
                    &upload.bucket,
                    None,
                ),
            }
            .map_err(|e| failure(context, e))?;
            if let FixtureStreamedPartCheck::StoppedEof {
                session, stopped, ..
            } = check
            {
                if !pg
                    .list_stream_segments(session)
                    .map_err(|e| failure(context, e))?
                    .is_empty()
                    || !pg
                        .fixture_applied_part_eof(
                            member.as_u32(),
                            node.pg_topology(),
                            stopped,
                            session,
                            &part,
                            &segments,
                        )
                        .map_err(|e| failure(context, e))?
                {
                    return Err(failure(
                        context,
                        "expected exact applied terminal command without staged rows",
                    ));
                }
            }
            if !pg
                .list_all_stream_uploads()
                .map_err(|e| failure(context, e))?
                .is_empty()
                || !pending
                || !pg
                    .durable_bucket_write_reservations(&upload.bucket)
                    .map_err(|e| failure(context, e))?
                    .is_empty()
            {
                return Err(failure(
                    context,
                    "publication left an unexpected session, pending slot, or reservation",
                ));
            }
        }
        self.require_physical_part(
            manifest
                .as_deref()
                .ok_or_else(|| failure(context, "fixture has no member"))?,
        )
    }

    fn require_no_physical_payload(
        pg: &PgStore,
        member: NodeId,
        context: &'static str,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let files = pg
            .list_scavenger_shard_files()
            .map_err(|error| failure(context, error))?;
        if !files.errors.is_empty() {
            return Err(failure(context, files.errors.join("; ")));
        }
        if !files.files.is_empty() {
            return Err(failure(
                context,
                format_args!("unexpected shard file on {member:?}"),
            ));
        }
        if !pg
            .list_shard_inventory_rows()
            .map_err(|error| failure(context, error))?
            .is_empty()
        {
            return Err(failure(
                context,
                format_args!("unexpected shard acknowledgement on {member:?}"),
            ));
        }
        Ok(())
    }

    fn physical_placement(
        &self,
        segment: &FixturePartSegment<'_>,
    ) -> Result<(NodeId, Vec<crate::cluster::ShardLocation>), TestRetainedUploadPartCohortError>
    {
        use crate::node_runtime::payload_placement::{
            place_payload_shards_for_pg_route, segment_payload_placement_key,
        };
        let context = "derive retained UploadPart shard placement";
        if segment.ec != FIXTURE_EC {
            return Err(failure(
                context,
                "segment does not use the fixture EC shape",
            ));
        }
        let pg = PgId::new(segment.data_pg);
        let route = self
            .placement
            .pg_routes()
            .iter()
            .find(|route| route.pg_id() == pg && route.cluster_epoch() == segment.epoch)
            .ok_or_else(|| failure(context, "segment does not use a fixture route"))?;
        let locations = place_payload_shards_for_pg_route(
            segment.epoch,
            crate::DataPgId::from_validated_placement(pg),
            FIXTURE_EC,
            &segment_payload_placement_key(segment.okh, segment.vid),
            route.acting_set(),
        )
        .map_err(|error| failure(context, error))?;
        Ok((route.primary_node_id(), locations))
    }

    fn fixture_member(
        &self,
        id: NodeId,
    ) -> Result<&SharedStorageNode, TestRetainedUploadPartCohortError> {
        self.members
            .iter()
            .find(|(member, _)| *member == id)
            .map(|(_, node)| node.as_ref())
            .ok_or_else(|| {
                failure(
                    "resolve retained UploadPart shard participant",
                    "node not in fixture",
                )
            })
    }

    fn require_physical_part(
        &self,
        segments: &[crate::types::MultipartPartSegmentRecord],
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        for segment in segments {
            self.require_physical_segment(&segment.into())?;
        }
        Ok(())
    }

    fn require_physical_segment(
        &self,
        segment: &FixturePartSegment<'_>,
    ) -> Result<(), TestRetainedUploadPartCohortError> {
        let (primary, locations) = self.physical_placement(segment)?;
        let integrity = segment.witness.ok_or_else(|| {
            failure(
                "inspect retained UploadPart shard integrity",
                "segment lacks a durable witness",
            )
        })?;
        let ack_pg = self
            .fixture_member(primary)?
            .get_pg(segment.data_pg)
            .map_err(|error| failure("open retained UploadPart acknowledgement store", error))?;
        for location in locations {
            let index = location.shard_index().get();
            let key = ShardKey::new(segment.okh, segment.vid.get(), index);
            let expected = integrity.expected_ack(usize::from(index)).ok_or_else(|| {
                failure(
                    "inspect retained UploadPart shard integrity",
                    "missing shard in durable witness",
                )
            })?;
            ack_pg
                .validate_written_shard_ack(&key, expected)
                .map_err(|error| failure("verify retained UploadPart acknowledgement", error))?;
            let bytes = self
                .fixture_member(location.node_id())?
                .read_shard_file(segment.data_pg, &key)
                .map_err(|error| failure("read retained UploadPart shard", error))?;
            if bytes.len() as u64 != expected.stored_size
                || checksum::crc64::checksum(&bytes) != expected.crc64
            {
                return Err(failure(
                    "verify retained UploadPart shard bytes",
                    format_args!(
                        "segment {} shard {index} differs from its durable witness",
                        segment.index
                    ),
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_pin_streamed_part_physical_evidence(&mut self, part: u32) {
        self.stop_and_join().unwrap();
        let upload_id = self.seeded_upload.as_ref().unwrap();
        let segments = {
            let pg = self.members[0].1.get_pg(0).unwrap();
            let upload = pg.get_multipart_upload(upload_id).unwrap();
            pg.get_multipart_part_segments_for_upload_part(
                &upload.bucket,
                &upload.key,
                upload_id,
                part,
            )
            .unwrap()
        };
        assert_eq!(segments.len(), 2);
        self.require_physical_part(&segments).unwrap();
        for segment in &segments {
            let (primary, locations) = self.physical_placement(&segment.into()).unwrap();
            let location = locations.last().unwrap();
            let index = location.shard_index().get();
            let key = ShardKey::new(&segment.segment_okh, segment.segment_vid.get(), index);
            let data_node = self.fixture_member(location.node_id()).unwrap();
            let pg_dir = data_node
                .data_dir()
                .join(format!("pg-{:04}", segment.data_pg_id));
            let path = PgStore::shard_path_for_shards_dir(&pg_dir.join("shards"), &key);
            let original = fs::read(&path).unwrap();
            let mut corrupted = original.clone();
            corrupted[0] ^= 1;
            fs::write(&path, corrupted).unwrap();
            let error = self.require_physical_part(&segments).unwrap_err();
            assert_eq!(error.0, "verify retained UploadPart shard bytes");
            assert!(error
                .1
                .contains(&format!("segment {} shard {index}", segment.segment_index)));
            fs::remove_file(&path).unwrap();
            assert_eq!(
                self.require_physical_part(&segments).unwrap_err().0,
                "read retained UploadPart shard"
            );
            fs::write(&path, &original).unwrap();

            let ack_node = self.fixture_member(primary).unwrap();
            let ack = segment
                .shard_integrity
                .as_ref()
                .unwrap()
                .expected_ack(usize::from(index))
                .unwrap();
            ack_node
                .get_pg(segment.data_pg_id)
                .unwrap()
                .delete_shard_record(&key)
                .unwrap();
            assert_eq!(
                self.require_physical_part(&segments).unwrap_err().0,
                "verify retained UploadPart acknowledgement"
            );
            ack_node
                .get_pg(segment.data_pg_id)
                .unwrap()
                .register_written_shard(
                    &key,
                    WriteAck {
                        crc64: ack.crc64 ^ 1,
                        ..ack
                    },
                )
                .unwrap();
            assert_eq!(
                self.require_physical_part(&segments).unwrap_err().0,
                "verify retained UploadPart acknowledgement"
            );
            ack_node
                .get_pg(segment.data_pg_id)
                .unwrap()
                .register_written_shard(&key, ack)
                .unwrap();
            self.require_physical_part(&segments).unwrap();
        }
    }

    fn stop_and_join(&mut self) -> Result<(), TestRetainedUploadPartCohortError> {
        self.stop.store(true, Ordering::Release);
        let mut result = Ok(());
        for thread in self.listeners.drain(..) {
            let joined = thread
                .join()
                .map_err(|_| failure("join fixture listener", "listener panicked"))
                .and_then(|result| result.map_err(|error| failure("stop fixture listener", error)));
            result = result.and(joined);
        }
        result
    }
}

impl Drop for TestRetainedUploadPartCohort {
    fn drop(&mut self) {
        let _ = self.stop_and_join();
    }
}

#[cfg(test)]
#[test]
fn retained_upload_part_cohort_selects_candidate_on_every_member() {
    let dir = test_util::tempdir();
    let cohort = TestRetainedUploadPartCohort::start(dir.path()).unwrap();
    let admission = cohort.route_handle().admit_current_route().unwrap();
    let route = admission
        .complete_fanout_route(PgId::new(0), ClusterEpoch::INITIAL)
        .unwrap();
    assert_eq!(route.nodes().count(), 3);
    for node in route.nodes() {
        let client = route.remote_append_member_client(node).unwrap();
        let error = client
            .rpc_request_result(
                StorageRpcMessageKind::StagingStreamIntroductionDecision,
                vec![],
            )
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, StorageRpcErrorCode::PayloadDecode);
    }
}

#[cfg(test)]
#[test]
fn retained_upload_part_cohort_outlives_heartbeat_lease() {
    let dir = test_util::tempdir();
    let cohort = TestRetainedUploadPartCohort::start(dir.path()).unwrap();
    let wall = crate::clock::current_time_millis();
    let monotonic = crate::clock::monotonic_time_millis();
    let elapsed = 2 * crate::control_plane::MAX_HEARTBEAT_LEASE_MS;
    crate::clock::with_time_and_monotonic_override(wall + elapsed, monotonic + elapsed, || {
        let admission = cohort
            .route_handle()
            .admit_current_route()
            .expect("frontend route must survive the heartbeat lease");
        admission
            .complete_fanout_route(PgId::new(0), ClusterEpoch::INITIAL)
            .unwrap();
    });
}

#[cfg(test)]
#[test]
fn retained_upload_part_cohort_worker_requires_exact_fixture_domain_and_upload() {
    let roots = [test_util::tempdir(), test_util::tempdir()];
    let bucket = BucketName::try_from("retained-fixture-bucket").unwrap();
    let key = ObjectKey::try_from("fixture-key").unwrap();
    let encryption = crate::tests::sse_s3_segment_test_fixture(b"unused", 0).encryption;
    let [(first, first_upload), (second, second_upload)] = roots.each_ref().map(|dir| {
        TestRetainedUploadPartCohort::start_with_upload(
            dir.path(),
            &bucket,
            &key,
            OwnerIdentity::from_principal("fixture-owner"),
            encryption.clone(),
        )
        .unwrap()
    });
    assert_ne!(first_upload, second_upload);
    {
        let first_admission = first.route_handle().admit_current_route().unwrap();
        let second_admission = second.route_handle().admit_current_route().unwrap();
        let authorize = |admission: &crate::StorageClusterRouteAdmission, upload: &UploadId| {
            admission
                .active_multipart_object_route(&bucket, &key)
                .unwrap()
                .load_multipart_upload_for_part(upload)
                .unwrap()
                .into_authorized_part(1)
        };
        let first_part = authorize(&first_admission, &first_upload);
        let second_part = authorize(&second_admission, &second_upload);
        let session = crate::tests::stream_session_id("crossed-worker");
        let size = std::num::NonZeroU64::new(1).unwrap();
        fn must_not_prepare(
            _: crate::StreamSegmentEncryptionContext<'_>,
        ) -> Result<(Vec<u8>, u64), ()> {
            panic!("invalid fixture subject must not reach preparation")
        }
        let crossed_domain = first
            .assert_buffered_part_started(
                &second_admission,
                first_part,
                &session,
                size,
                must_not_prepare,
            )
            .err()
            .expect("foreign admission must be rejected");
        assert_eq!(crossed_domain.0, "admit fixture UploadPart worker");
        assert_ne!(crossed_domain.1, "upload is not the seeded fixture subject");
        let crossed_upload = first
            .assert_buffered_part_started(
                &first_admission,
                second_part,
                &session,
                size,
                must_not_prepare,
            )
            .err()
            .expect("another upload must be rejected");
        assert_eq!(crossed_upload.1, "upload is not the seeded fixture subject");
    }
    first.finish_without_stream_work().unwrap();
    second.finish_without_stream_work().unwrap();
}

#[cfg(test)]
#[test]
fn retained_upload_part_unconfirmed_introduction_rejects_orphan_physical_state() {
    use std::num::NonZeroU64;

    for file_only in [true, false] {
        let dir = test_util::tempdir();
        let bucket = BucketName::try_from("retained-unconfirmed-part").unwrap();
        let key = ObjectKey::try_from("fixture-key").unwrap();
        let encryption = crate::tests::sse_s3_segment_test_fixture(b"unused", 0).encryption;
        let (mut cohort, upload) = TestRetainedUploadPartCohort::start_with_upload(
            dir.path(),
            &bucket,
            &key,
            OwnerIdentity::from_principal("fixture-owner"),
            encryption,
        )
        .unwrap();
        cohort.lose_next_introduction_install_reply();
        let admission = cohort.route_handle().admit_current_route().unwrap();
        let part = admission
            .active_multipart_object_route(&bucket, &key)
            .unwrap()
            .load_multipart_upload_for_part(&upload)
            .unwrap()
            .into_authorized_part(1);
        let stopped = cohort
            .assert_buffered_part_started(
                &admission,
                part,
                &crate::tests::stream_session_id("lost-intro"),
                NonZeroU64::new(1).unwrap(),
                |_| -> Result<(Vec<u8>, u64), ()> {
                    panic!("unconfirmed creation must not prepare the first segment")
                },
            )
            .err()
            .expect("stop on the lost installation reply");
        assert_eq!(stopped.0, "stop retained UploadPart introduction");
        drop(admission);
        cohort.stop_and_join().unwrap();

        // Put each orphan on a non-primary so the canary also pins cohort-wide
        // inspection. Each effect is independently sufficient to fail.
        let (member, node) = cohort.members.last().unwrap();
        assert_ne!(*member, cohort.placement.pg_routes()[0].primary_node_id());
        let orphan = ShardKey::new(&[0xe1; 16], 1, 0);
        let bytes = b"unexpected first-body payload";
        let expected = if file_only {
            node.write_shard_file(0, &orphan, bytes).unwrap();
            format!("unexpected shard file on {member:?}")
        } else {
            node.get_pg(0)
                .unwrap()
                .register_written_shard(
                    &orphan,
                    WriteAck {
                        stored_size: bytes.len() as u64,
                        crc64: checksum::crc64::checksum(bytes),
                    },
                )
                .unwrap();
            format!("unexpected shard acknowledgement on {member:?}")
        };
        let error = cohort.finish_with_unconfirmed_introduction(1).unwrap_err();
        assert_eq!(error.0, "inspect unconfirmed retained UploadPart");
        assert_eq!(error.1, expected);
    }
}

#[cfg(test)]
#[test]
fn retained_upload_part_cohort_rejects_session_pending_and_applied_work_on_replica() {
    use crate::metadata_command::ReserveObjectVersionCommand;

    for (case, phase, reason) in [
        (
            "session",
            "inspect fixture stream sessions",
            "unexpected session",
        ),
        (
            "pending",
            "inspect fixture pending command",
            "unexpected pending slot",
        ),
        (
            "applied",
            "inspect fixture applied prefix",
            "unexpected applied command",
        ),
    ] {
        let dir = test_util::tempdir();
        let bucket = BucketName::try_from("retained-fixture-bucket").unwrap();
        let key = ObjectKey::try_from("fixture-key").unwrap();
        let encryption = crate::tests::sse_s3_segment_test_fixture(b"unused", 0).encryption;
        let (mut cohort, upload_id) = TestRetainedUploadPartCohort::start_with_upload(
            dir.path(),
            &bucket,
            &key,
            OwnerIdentity::from_principal("fixture-owner"),
            encryption.clone(),
        )
        .unwrap();
        // Inject only into the last member, after terminating its listener.
        // The independent cases pin each check without invoking HTTP writes.
        cohort.stop_and_join().unwrap();
        {
            let (member, node) = cohort.members.last().unwrap();
            let pg = node.get_pg(0).unwrap();
            if case == "session" {
                pg.test_create_stream_upload_on_node(
                    &crate::CreateStreamUploadReq {
                        session_id: crate::tests::stream_session_id("leaked-part"),
                        bucket,
                        key,
                        target: crate::StreamUploadTarget::UploadPart {
                            upload_id,
                            part_number: 1,
                        },
                        encryption,
                    },
                    *member,
                )
                .unwrap();
            } else {
                let command = MetadataCommandEnvelope::new(
                    MetadataCommandId::new(
                        ClusterEpoch::INITIAL,
                        PgId::new(0),
                        MetadataCommandLogIndex::new(1).unwrap(),
                    ),
                    MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                        bucket.clone(),
                        key,
                        crate::VersionId::from_u64(1),
                    )),
                );
                if case == "pending" {
                    pg.try_insert_pending_metadata_command_slot(
                        member.as_u32(),
                        &command,
                        Some(&bucket),
                    )
                    .unwrap();
                } else {
                    pg.apply_metadata_command_and_record(member.as_u32(), &command)
                        .unwrap();
                }
            }
        }
        let error = cohort.finish_without_stream_work().unwrap_err();
        assert_eq!(
            (error.0, error.1.as_str()),
            (phase, reason),
            "{case}: {error}"
        );
    }
}

#[cfg(test)]
#[test]
fn retained_upload_part_cohort_provisions_same_command_free_genesis_on_every_member() {
    let dir = test_util::tempdir();
    let bucket = BucketName::try_from("retained-fixture-bucket").unwrap();
    let key = ObjectKey::new("fixture-key").unwrap();
    let owner = OwnerIdentity::from_principal("fixture-owner");
    // Use the existing crypto fixture; only its provisional metadata is seeded.
    let encryption = crate::tests::sse_s3_segment_test_fixture(b"unused", 0).encryption;
    let (cohort, upload_id) = TestRetainedUploadPartCohort::start_with_upload(
        dir.path(),
        &bucket,
        &key,
        owner.clone(),
        encryption.clone(),
    )
    .unwrap();
    let witness_prefix = {
        let admission = cohort.route_handle().admit_current_route().unwrap();
        let route = admission
            .complete_fanout_route(PgId::new(0), ClusterEpoch::INITIAL)
            .unwrap();
        route
            .window_confirmation_witness()
            .unwrap()
            .unwrap()
            .remote_prefix_until(std::time::Instant::now() + std::time::Duration::from_secs(10))
            .expect("seeded witness can serve validated genesis before any command")
    };
    drop(cohort);

    let mut first = None;
    for member in 0..3 {
        let pg = PgStore::open(
            &dir.path()
                .join(format!("retained-part/node-{member}/pg-0000")),
            0,
        )
        .unwrap();
        let bucket_row = pg.head_bucket(&bucket).unwrap();
        assert_eq!(bucket_row.owner_principal, owner.principal);
        let upload = pg.get_multipart_upload(&upload_id).unwrap();
        assert_eq!(
            (
                &upload.bucket,
                &upload.key,
                &upload.owner,
                &upload.encryption
            ),
            (&bucket, &key, &owner, &encryption)
        );
        assert_eq!(upload.state, crate::UploadState::InProgress);
        let prefix = pg.metadata_command_replica_state().unwrap();
        assert_eq!(prefix.applied_log_index, 0);
        assert_eq!(prefix, witness_prefix);
        assert!(pg
            .pending_metadata_command_slot_any_epoch(member)
            .unwrap()
            .is_none());
        assert_eq!(
            pg.metadata_command_log_stats(prefix.cluster_epoch)
                .unwrap()
                .retained_entries,
            0
        );
        if let Some(first) = &first {
            assert_eq!(
                &prefix, first,
                "replica {member} has different genesis evidence"
            );
        } else {
            first = Some(prefix);
        }
    }
}
