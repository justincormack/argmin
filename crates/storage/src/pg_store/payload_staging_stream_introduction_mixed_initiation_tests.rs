// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Reservation-only metadata contenders preserve independent waiting custody.
use super::*;
use crate::node_runtime::pg_store::payload_staging::tests::complete_publication::window_confirmation::direct_introduction::request::encryption::contender_drain::publication as direct_source;
use crate::traits::DurableBucketWriteReservationAcquire;
use crate::node_runtime::pg_store::payload_staging::tests::complete_publication::window_confirmation::direct_introduction::request::encryption::contender_drain::stream as encrypted_source;

#[path = "payload_staging_stream_introduction_mixed_finalizer_tests.rs"]
mod finalizer;
#[path = "payload_staging_stream_introduction_remote_append_tests.rs"]
mod remote_append;
#[path = "payload_staging_stream_introduction_remote_handoff_tests.rs"]
mod remote_handoff;
#[path = "payload_staging_stream_introduction_remote_reservation_tests.rs"]
mod remote_reservation;
#[path = "payload_staging_stream_introduction_remote_version_tests.rs"]
mod remote_version;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ApplyReply,
    ReleaseReply,
    BeforeRetirement,
    RetirementReply,
    Reinspection,
}

fn command(i: &RemoteInputs, key: crate::ObjectKey) -> MetadataCommandEnvelope {
    let mut proof = i.proof.clone();
    proof.reservation_id = "mixed-initiation-contender".into();
    proof.owner_token = "mixed-initiation-owner".into();
    proof.operation_kind =
        crate::metadata_command::CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND.into();
    proof.target_context = Some(key.as_str().into());
    let generation = with_pg(i, |pg| {
        pg.next_generation_id(&i.request.bucket, &key).unwrap()
    });
    MetadataCommandEnvelope::new(i.f.context.id(), MetadataCommandPayload::CreateMultipartUpload(Box::new(
        crate::metadata_command::CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
            crate::CreateMultipartUploadReq {
                upload_id: crate::tests::multipart_upload_id("mixed-initiation"), bucket: i.request.bucket.clone(), key,
                tags: None, metadata_blob: Default::default(), system_metadata_blob: Default::default(),
                initiator: crate::OwnerIdentity::from_principal("new-initiator"), owner: crate::OwnerIdentity::from_principal("new-owner"),
                acl_grants: Default::default(), public_read: false, object_lock: Default::default(), checksum: None,
                encryption: i.request.encryption.clone(),
            }, generation, None, crate::clock::current_time_millis(), proof,
        ),
    )))
}

fn metadata_update(
    i: &RemoteInputs,
    key: crate::ObjectKey,
    has_payload: bool,
) -> (
    MetadataCommandEnvelope,
    ExpectedChange,
    BucketWriteReservationProof,
) {
    let id = i.f.context.id();
    let command = if has_payload {
        let crate::StoredObject::Live(row) =
            with_pg(i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap())
        else {
            unreachable!()
        };
        let mut proof = i.proof.clone();
        proof.operation_kind =
            crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND.into();
        proof.target_context = Some(key.as_str().into());
        MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::PutObjectMetadata(Box::new(
                crate::metadata_command::PutObjectMetadataCommand::from_live_object_and_mutation(
                    row,
                    crate::metadata_command::PutObjectMetadataMutation::PutAcl {
                        acl_grants: Default::default(),
                        public_read: true,
                    },
                    proof,
                ),
            )),
        )
    } else {
        metadata_command(i, i.request.bucket.clone(), key.clone())
    };
    let MetadataCommandPayload::PutObjectMetadata(update) = command.payload() else {
        unreachable!()
    };
    let mut update = update.as_ref().clone();
    update.bucket_write_reservation.reservation_id = "mixed-metadata-contender".into();
    update.bucket_write_reservation.owner_token = "mixed-metadata-owner".into();
    let proof = update.bucket_write_reservation.clone();
    let before = with_pg(i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap());
    let after = crate::StoredObject::Live(update.object.clone());
    assert_ne!(before, after, "metadata contender must change the object");
    (
        MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::PutObjectMetadata(Box::new(update)),
        ),
        ExpectedChange::Metadata {
            before: Box::new(before),
            after: Box::new(after),
        },
        proof,
    )
}

enum ExpectedChange {
    NoObject {
        bucket: crate::BucketName,
        key: crate::ObjectKey,
    },
    MarkerDeletion {
        marker: Box<crate::StoredObject>,
        before_current: Box<crate::StoredObject>,
        after_current: Option<Box<crate::StoredObject>>,
        retained_before: Option<Box<crate::StoredObject>>,
    },
    Deletion {
        before: Box<crate::StoredObject>,
        retained_current: Option<Box<crate::StoredObject>>,
    },
    Upload(Box<crate::MultipartUploadRecord>),
    Publication {
        before: Option<Box<crate::StoredObject>>,
        after: Box<crate::StoredObject>,
    },
    Marker {
        after: Box<crate::StoredObject>,
        retained: Option<Box<crate::LiveObjectRecord>>,
        replaced: Option<Box<crate::StoredObject>>,
        write_sequence: u64,
    },
    Metadata {
        before: Box<crate::StoredObject>,
        after: Box<crate::StoredObject>,
    },
}

impl ExpectedChange {
    fn require(&self, pg: &PgStore, applied: bool) {
        match self {
            Self::Publication { before, after } => {
                let crate::StoredObject::Live(object) = after.as_ref() else {
                    unreachable!()
                };
                let current = pg.get_object_meta(&object.bucket, &object.key);
                if applied {
                    assert_eq!(&current.unwrap(), after.as_ref());
                } else if let Some(before) = before {
                    assert_eq!(&current.unwrap(), before.as_ref());
                } else {
                    assert!(matches!(current, Err(crate::MetadataError::ObjectNotFound)));
                }
            }
            Self::NoObject { bucket, key } => assert!(matches!(
                pg.get_object_meta(bucket, key),
                Err(crate::MetadataError::ObjectNotFound)
            )),
            Self::MarkerDeletion {
                marker,
                before_current,
                after_current,
                retained_before,
            } => {
                let crate::StoredObject::DeleteMarker(m) = marker.as_ref() else {
                    unreachable!()
                };
                let exact = pg.get_object_version(&m.bucket, &m.key, m.version_id);
                if applied {
                    assert!(matches!(exact, Err(crate::MetadataError::ObjectNotFound)));
                } else {
                    assert_eq!(&exact.unwrap(), marker.as_ref());
                }
                let current = pg.get_object_meta(&m.bucket, &m.key);
                let expected = if applied {
                    after_current.as_deref()
                } else {
                    Some(before_current.as_ref())
                };
                if let Some(expected) = expected {
                    assert_eq!(&current.unwrap(), expected);
                } else {
                    assert!(matches!(current, Err(crate::MetadataError::ObjectNotFound)));
                }
                if let Some(retained) = if applied {
                    after_current
                } else {
                    retained_before
                } {
                    let version = match retained.as_ref() {
                        crate::StoredObject::Live(live) => live.version_id,
                        crate::StoredObject::DeleteMarker(marker) => marker.version_id,
                    };
                    assert_eq!(
                        &pg.get_object_version(&m.bucket, &m.key, version).unwrap(),
                        retained.as_ref()
                    );
                }
            }
            Self::Deletion {
                before,
                retained_current,
            } => {
                let crate::StoredObject::Live(row) = before.as_ref() else {
                    unreachable!()
                };
                let current = pg.get_object_meta(&row.bucket, &row.key);
                let version = pg.get_object_version(&row.bucket, &row.key, row.version_id);
                if let Some(retained) = retained_current {
                    assert_eq!(&current.unwrap(), retained.as_ref());
                    let version = match retained.as_ref() {
                        crate::StoredObject::DeleteMarker(marker) => marker.version_id,
                        crate::StoredObject::Live(live) => live.version_id,
                    };
                    assert_eq!(
                        &pg.get_object_version(&row.bucket, &row.key, version)
                            .unwrap(),
                        retained.as_ref()
                    );
                } else if applied {
                    assert!(matches!(current, Err(crate::MetadataError::ObjectNotFound)));
                } else {
                    assert_eq!(&current.unwrap(), before.as_ref());
                }
                if applied {
                    assert!(matches!(version, Err(crate::MetadataError::ObjectNotFound)));
                } else {
                    assert_eq!(&version.unwrap(), before.as_ref());
                }
            }
            Self::Marker {
                after: expected,
                retained,
                replaced,
                write_sequence,
            } => {
                let crate::StoredObject::DeleteMarker(marker) = expected.as_ref() else {
                    unreachable!()
                };
                let actual = pg.get_object_meta(&marker.bucket, &marker.key);
                if applied {
                    assert_eq!(&actual.unwrap(), expected.as_ref());
                    assert_eq!(
                        &pg.get_object_version(&marker.bucket, &marker.key, marker.version_id)
                            .unwrap(),
                        expected.as_ref()
                    );
                } else if let Some(before) = replaced {
                    assert_eq!(&actual.unwrap(), before.as_ref());
                    assert_eq!(
                        &pg.get_object_version(&marker.bucket, &marker.key, marker.version_id)
                            .unwrap(),
                        before.as_ref()
                    );
                } else if let Some(before) = retained {
                    assert_eq!(
                        actual.unwrap(),
                        crate::StoredObject::Live(before.as_ref().clone())
                    );
                } else {
                    assert!(matches!(actual, Err(crate::MetadataError::ObjectNotFound)));
                }
                if let Some(before) = retained {
                    let mut retained = before.as_ref().clone();
                    if applied {
                        retained.became_noncurrent_at = Some(marker.last_modified);
                    }
                    assert_eq!(
                        pg.get_object_version(&retained.bucket, &retained.key, retained.version_id)
                            .unwrap(),
                        crate::StoredObject::Live(retained)
                    );
                }
                assert_eq!(
                    pg.next_object_write_sequence(marker.bucket.as_str(), marker.key.as_str())
                        .unwrap(),
                    write_sequence + u64::from(applied)
                );
            }
            Self::Upload(expected) => {
                let actual = pg.get_multipart_upload(&expected.upload_id);
                if applied {
                    assert_eq!(&actual.unwrap(), expected.as_ref());
                } else {
                    assert!(
                        matches!(actual, Err(crate::MetadataError::NoSuchUpload { upload_id }) if upload_id == expected.upload_id.as_str())
                    );
                }
            }
            Self::Metadata { before, after } => {
                let expected = if applied {
                    after.as_ref()
                } else {
                    before.as_ref()
                };
                let crate::StoredObject::Live(object) = expected else {
                    unreachable!()
                };
                assert_eq!(
                    &pg.get_object_meta(&object.bucket, &object.key).unwrap(),
                    expected
                );
            }
        }
    }

    fn waiting_current(&self, key: &crate::ObjectKey) -> Option<&crate::StoredObject> {
        match self {
            Self::MarkerDeletion { after_current, .. } => {
                after_current.as_deref().filter(|current| match current {
                    crate::StoredObject::Live(live) => &live.key == key,
                    crate::StoredObject::DeleteMarker(marker) => &marker.key == key,
                })
            }
            Self::Marker { after, .. } => {
                let crate::StoredObject::DeleteMarker(marker) = after.as_ref() else {
                    unreachable!()
                };
                (&marker.key == key).then_some(after)
            }
            Self::Metadata { after, .. } | Self::Publication { after, .. } => {
                let crate::StoredObject::Live(object) = after.as_ref() else {
                    unreachable!()
                };
                (&object.key == key).then_some(after)
            }
            Self::Deletion {
                retained_current, ..
            } => retained_current.as_deref().filter(|current| match current {
                crate::StoredObject::DeleteMarker(marker) => &marker.key == key,
                crate::StoredObject::Live(live) => &live.key == key,
            }),
            Self::Upload(_) | Self::NoObject { .. } => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    PutAbortEmpty,
    PutAbortPayload,
    PutAbortExact,
    Initiation,
    Metadata,
    NumberedMarker,
    NullMarker,
    NullMarkerReplacement,
    MetadataPayload,
    NumberedMarkerPayload,
    MetadataMultipart,
    NumberedMarkerMultipart,
    NullMarkerPayload,
    NullMarkerMultipart,
    CurrentStandardDeletion,
    CurrentMultipartDeletion,
    SpecificMultipartDeletion,
    SpecificMultipartBelowMarker,
    SpecificMultipartBelowLive,
    SpecificStandardDeletion,
    SpecificStandardBelowMarker,
    SpecificStandardBelowLive,
    SpecificNumberedStandard,
    SpecificNumberedStandardBelowMarker,
    SpecificNumberedStandardBelowLive,
    SpecificNumberedMultipart,
    SpecificNumberedMultipartBelowMarker,
    SpecificNumberedMultipartBelowLive,
    CurrentNumberedStandard,
    CurrentNumberedMultipart,
    RemoveNumberedMarker,
    RemoveNumberedMarkerOverStandard,
    RemoveNumberedMarkerOverMultipart,
    RemoveNumberedMarkerBelowLive,
    RemoveNumberedMarkerBelowMarker,
    RemoveNullMarker,
    RemoveNullMarkerOverStandard,
    RemoveNullMarkerOverMultipart,
    RemoveNullMarkerBelowLive,
    RemoveNullMarkerBelowMarker,
    RemoveNullMarkerWithStandardReclaim,
    RemoveNullMarkerWithMultipartReclaim,
}

enum Physical {
    CompletedFinalizer(
        Box<encrypted_source::part_payload::completion_payload::PendingCompletedFinalizer>,
    ),
    PublishedFinalizer(Box<encrypted_source::part_payload::PendingPublishedFinalizer>),
    MultipartAbort(Box<encrypted_source::part_payload::abort_payload::PendingMultipartAbort>),
    PutAbort(Box<encrypted_source::PendingStreamAbort>),
    PartAbort(Box<encrypted_source::part_payload::PendingPartAbort>),
    Completion(Box<encrypted_source::part_payload::completion_payload::PendingCompletion>),
    Direct(Box<direct_source::PendingDirectPublication>),
    Standard(Box<encrypted_source::PublishedCiphertext>),
    Multipart(Box<encrypted_source::part_payload::completion_payload::PublishedMultipart>),
    Append(Box<encrypted_source::PendingAppend>),
    Publication(Box<encrypted_source::PendingPublication>),
    PartPublication(Box<encrypted_source::part_payload::PendingPartPublication>),
}
impl Physical {
    fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        match self {
            Self::CompletedFinalizer(p) => p.seed_remote_files(f),
            Self::PublishedFinalizer(p) => p.seed_remote_files(f),
            Self::MultipartAbort(p) => p.seed_remote_files(f),
            Self::PartAbort(p) => p.seed_remote_files(f),
            Self::PutAbort(p) => p.seed_remote_files(f),
            Self::Completion(p) => p.seed_remote_files(f),
            Self::Direct(p) => p.seed_remote_files(f),
            Self::Standard(p) => p.seed_remote_files(f),
            Self::Multipart(p) => p.seed_remote_files(f),
            Self::Append(p) => p.seed_remote_files(f),
            Self::Publication(p) => p.seed_remote_files(f),
            Self::PartPublication(p) => p.seed_remote_files(f),
        }
    }
    fn require(&self, f: &fanout_mixed::Mixed) {
        match self {
            Self::CompletedFinalizer(p) => p.require(f),
            Self::PublishedFinalizer(p) => p.require(f),
            Self::MultipartAbort(p) => {
                for member in 0..5 {
                    p.require(f, member, false);
                }
            }
            Self::PutAbort(_) | Self::PartAbort(_) => {
                unreachable!("abort requires per-member application state")
            }
            Self::Standard(p) => p.require(f),
            Self::Multipart(p) => p.require(f),
            Self::Append(_) => unreachable!("append requires per-member application state"),
            Self::Completion(_)
            | Self::Direct(_)
            | Self::Publication(_)
            | Self::PartPublication(_) => {
                unreachable!("publication requires per-member application state")
            }
        }
    }
}

fn contender_key(
    bucket: &crate::BucketName,
    waiting: &crate::ObjectKey,
    pg: PgId,
    first: u32,
) -> crate::ObjectKey {
    if first == 0 {
        return waiting.clone();
    }
    (0..1000)
        .map(|n| crate::ObjectKey::new(format!("initiation-contender-{n}")).unwrap())
        .find(|key| key != waiting && topology().object_pg_for(bucket, key) == pg.get())
        .unwrap()
}

fn encrypted_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
    multipart: bool,
) -> (RemoteInputs, Physical) {
    physical_inputs(
        target,
        first,
        tls,
        if multipart {
            PhysicalSource::Multipart
        } else {
            PhysicalSource::Standard
        },
    )
}

#[derive(Clone, Copy)]
enum PhysicalSource {
    DisplacedFinalizer(usize),
    PublishedFinalizer(bool, usize),
    CompletedFinalizer(usize),
    ReclaimedFinalizer(usize),
    NoncurrentFinalizer(usize),
    EmptyFinalizerCleanup(bool),
    FinalizerCleanup(bool),
    MultipartAbort(usize),
    PartAbort(usize, bool),
    PutAbort(usize),
    Completion,
    CompletionOverwrite,
    CompletionMultipartOverwrite,
    DirectPublication,
    NumberedDirectPublication,
    DirectOverwrite,
    DirectMultipartOverwrite,
    Standard,
    NumberedStandard,
    NumberedMultipart,
    Multipart,
    PutAppend,
    PartAppend,
    StreamPublication,
    NumberedStreamPublication,
    StreamOverwrite,
    StreamMultipartOverwrite,
    PartPublication,
    EmptyPartPublication,
    PartReplacement,
    EmptyPartReplacement,
}

pub(super) fn replacement_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::PartPublication(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::PartReplacement)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Part(evidence))
}

pub(super) enum PublicationEvidence {
    Completion(Box<encrypted_source::part_payload::completion_payload::PendingCompletion>),
    Direct(Box<direct_source::PendingDirectPublication>),
    Object(Box<encrypted_source::PendingPublication>),
    Part(Box<encrypted_source::part_payload::PendingPartPublication>),
}
impl PublicationEvidence {
    pub(super) fn proof(&self) -> crate::metadata_command::BucketWriteReservationProof {
        match self {
            Self::Completion(p) => p.proof(),
            Self::Direct(p) => p.proof(),
            Self::Object(p) => p.proof(),
            Self::Part(p) => p.proof(),
        }
    }
    pub(super) fn expected(&self) -> Option<crate::StoredObject> {
        match self {
            Self::Completion(p) => Some(p.expected()),
            Self::Direct(p) => Some(p.expected()),
            Self::Object(p) => Some(p.expected()),
            Self::Part(_) => None,
        }
    }
    pub(super) fn require(&self, f: &fanout_mixed::Mixed, member: u32, applied: bool) {
        match self {
            Self::Completion(p) => p.require(f, member, applied),
            Self::Direct(p) => p.require(f, member, applied),
            Self::Object(p) => p.require(f, member, applied),
            Self::Part(p) => p.require(f, member, applied),
        }
    }
}

pub(super) fn completion_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Completion(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::Completion)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Completion(evidence))
}

pub(super) fn completion_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Completion(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::CompletionOverwrite)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Completion(evidence))
}

pub(super) fn completion_multipart_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Completion(evidence)) = physical_inputs(
        target,
        first,
        tls,
        PhysicalSource::CompletionMultipartOverwrite,
    ) else {
        unreachable!()
    };
    (i, PublicationEvidence::Completion(evidence))
}

pub(super) fn direct_publication_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Direct(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::DirectPublication)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Direct(evidence))
}

pub(super) fn direct_multipart_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Direct(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::DirectMultipartOverwrite)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Direct(evidence))
}

pub(super) fn stream_multipart_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Publication(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::StreamMultipartOverwrite)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Object(evidence))
}

pub(super) fn stream_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Publication(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::StreamOverwrite)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Object(evidence))
}

pub(super) fn direct_overwrite_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, PublicationEvidence) {
    let (i, Physical::Direct(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::DirectOverwrite)
    else {
        unreachable!()
    };
    (i, PublicationEvidence::Direct(evidence))
}

pub(super) fn terminal_publication_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
    part: bool,
) -> (RemoteInputs, PublicationEvidence) {
    if part {
        let (i, Physical::PartPublication(evidence)) =
            physical_inputs(target, first, tls, PhysicalSource::PartPublication)
        else {
            unreachable!()
        };
        (i, PublicationEvidence::Part(evidence))
    } else {
        let (i, evidence) = publication_inputs(target, first, tls);
        (i, PublicationEvidence::Object(evidence))
    }
}

pub(super) fn publication_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
) -> (RemoteInputs, Box<encrypted_source::PendingPublication>) {
    let (i, Physical::Publication(evidence)) =
        physical_inputs(target, first, tls, PhysicalSource::StreamPublication)
    else {
        unreachable!()
    };
    (i, evidence)
}

pub(super) fn append_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
    part: bool,
) -> (RemoteInputs, Box<encrypted_source::PendingAppend>) {
    let (i, Physical::Append(evidence)) = physical_inputs(
        target,
        first,
        tls,
        if part {
            PhysicalSource::PartAppend
        } else {
            PhysicalSource::PutAppend
        },
    ) else {
        unreachable!()
    };
    (i, evidence)
}

fn physical_inputs(
    target: StagingTarget,
    first: u32,
    tls: bool,
    source: PhysicalSource,
) -> (RemoteInputs, Physical) {
    physical_inputs_with_key(target, first, tls, source, first == 0)
}

fn physical_inputs_with_key(
    target: StagingTarget,
    first: u32,
    tls: bool,
    source: PhysicalSource,
    same_key: bool,
) -> (RemoteInputs, Physical) {
    physical_inputs_with_endpoints(target, [(first, tls), (first + 1, !tls)], source, same_key)
}

fn physical_inputs_with_endpoints(
    target: StagingTarget,
    endpoints: [(u32, bool); 2],
    source: PhysicalSource,
    same_key: bool,
) -> (RemoteInputs, Physical) {
    let mut i = inputs(target);
    // The pre-published stream and the waiting request are independent attempts,
    // including when their keys differ within the same PG.
    i.proof.reservation_id = "mixed-payload-waiter".into();
    i.proof.owner_token = "mixed-payload-waiter-owner".into();
    for member in 0..5 {
        let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node
            .get_pg(topology().bucket_pg_for(&i.proof.bucket))
            .unwrap();
        terminal_release::seed_pg_reservations(&pg, &i.proof, None);
    }
    let key = contender_key(
        &i.request.bucket,
        &i.request.key,
        i.f.context.id().pg_id(),
        if same_key { 0 } else { 2 },
    );
    let physical = match source {
        PhysicalSource::NoncurrentFinalizer(count) => Physical::CompletedFinalizer(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completed_finalizer(
                &mut i.f, &key, count, encrypted_source::part_payload::completion_payload::FinalizerDestination::Noncurrent,
            ),
        )),
        PhysicalSource::ReclaimedFinalizer(count) => Physical::CompletedFinalizer(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completed_finalizer(
                &mut i.f, &key, count, encrypted_source::part_payload::completion_payload::FinalizerDestination::Reclaim,
            ),
        )),
        PhysicalSource::CompletedFinalizer(count) => Physical::CompletedFinalizer(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completed_finalizer(
                &mut i.f, &key, count, encrypted_source::part_payload::completion_payload::FinalizerDestination::Current,
            ),
        )),
        PhysicalSource::DisplacedFinalizer(count) => Physical::PublishedFinalizer(Box::new(
            encrypted_source::part_payload::pending_published_finalizer(
                &mut i.f, &key, false, count, true,
            ),
        )),
        PhysicalSource::PublishedFinalizer(replacement, count) => Physical::PublishedFinalizer(
            Box::new(encrypted_source::part_payload::pending_published_finalizer(
                &mut i.f,
                &key,
                replacement,
                count,
                false,
            )),
        ),
        PhysicalSource::EmptyFinalizerCleanup(replacement) => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_finalizer_cleanup(
                &mut i.f,
                &key,
                replacement,
                0,
            ),
        )),
        PhysicalSource::FinalizerCleanup(replacement) => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_finalizer_cleanup(
                &mut i.f,
                &key,
                replacement,
                1,
            ),
        )),
        PhysicalSource::MultipartAbort(count) => Physical::MultipartAbort(Box::new(
            encrypted_source::part_payload::abort_payload::pending_multipart_abort(
                &mut i.f, &key, count,
            ),
        )),
        PhysicalSource::PartAbort(count, committed) => Physical::PartAbort(Box::new(
            encrypted_source::part_payload::pending_part_abort(&mut i.f, &key, count, committed),
        )),
        PhysicalSource::PutAbort(count) => Physical::PutAbort(Box::new(
            encrypted_source::pending_put_abort(&mut i.f, &key, count),
        )),
        PhysicalSource::StreamMultipartOverwrite => Physical::Publication(Box::new(
            encrypted_source::pending_stream_publication_over_multipart(&mut i.f, &key),
        )),
        PhysicalSource::DirectMultipartOverwrite => Physical::Direct(Box::new(
            direct_source::pending_direct_publication_over_multipart(&mut i.f, &key),
        )),
        PhysicalSource::CompletionMultipartOverwrite => Physical::Completion(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completion_over_multipart(
                &mut i.f, &key,
            ),
        )),
        PhysicalSource::CompletionOverwrite => Physical::Completion(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completion_with_overwrite(
                &mut i.f, &key, true,
            ),
        )),
        PhysicalSource::Completion => Physical::Completion(Box::new(
            encrypted_source::part_payload::completion_payload::pending_completion(&mut i.f, &key),
        )),
        PhysicalSource::DirectOverwrite => Physical::Direct(Box::new(
            direct_source::pending_direct_publication_with_overwrite(&mut i.f, &key, true),
        )),
        PhysicalSource::StreamOverwrite => Physical::Publication(Box::new(
            encrypted_source::pending_stream_publication(&mut i.f, &key, true),
        )),
        PhysicalSource::DirectPublication => Physical::Direct(Box::new(
            direct_source::pending_direct_publication(&mut i.f, &key),
        )),
        PhysicalSource::NumberedDirectPublication => Physical::Direct(Box::new(
            direct_source::pending_numbered_direct_publication(&mut i.f, &key),
        )),
        PhysicalSource::PartReplacement => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_part_publication(&mut i.f, &key, true),
        )),
        PhysicalSource::EmptyPartReplacement => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_empty_part_replacement(&mut i.f, &key),
        )),
        PhysicalSource::PartPublication => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_first_publication(&mut i.f, &key),
        )),
        PhysicalSource::EmptyPartPublication => Physical::PartPublication(Box::new(
            encrypted_source::part_payload::pending_empty_first_publication(&mut i.f, &key),
        )),
        PhysicalSource::StreamPublication => Physical::Publication(Box::new(
            encrypted_source::pending_publication(&mut i.f, &key),
        )),
        PhysicalSource::NumberedStreamPublication => Physical::Publication(Box::new(
            encrypted_source::pending_numbered_stream_publication(&mut i.f, &key),
        )),
        PhysicalSource::PutAppend => {
            Physical::Append(Box::new(encrypted_source::pending_append(&mut i.f, &key)))
        }
        PhysicalSource::PartAppend => Physical::Append(Box::new(
            encrypted_source::part_payload::pending_part_append(&mut i.f, &key),
        )),
        PhysicalSource::Multipart => Physical::Multipart(Box::new(
            encrypted_source::part_payload::completion_payload::published_multipart(&mut i.f, &key),
        )),
        PhysicalSource::NumberedMultipart => Physical::Multipart(Box::new(
            encrypted_source::part_payload::completion_payload::published_multipart_at_version(
                &mut i.f,
                &key,
                crate::VersionId::from_u64(42),
            ),
        )),
        PhysicalSource::Standard => Physical::Standard(Box::new(
            encrypted_source::published_ciphertext(&mut i.f, &key),
        )),
        PhysicalSource::NumberedStandard => {
            Physical::Standard(Box::new(encrypted_source::published_ciphertext_at_version(
                &mut i.f,
                &key,
                crate::VersionId::from_u64(42),
            )))
        }
    };
    let Inputs {
        f:
            Setup {
                _dir,
                map,
                handle,
                context,
            },
        request,
        upload,
        proof,
    } = i;
    let i = RemoteInputs {
        f: fanout_mixed::Mixed::from_settled_fixture(map, handle, context, endpoints),
        request,
        upload,
        proof,
        _dir,
    };
    physical.seed_remote_files(&i.f);
    assert_ne!(
        topology().bucket_pg_for(&i.proof.bucket),
        i.f.context.id().pg_id().get()
    );
    for remote in &i.f.remote {
        let node = i.f.node(remote.node);
        let pg = node
            .get_pg(topology().bucket_pg_for(&i.proof.bucket))
            .unwrap();
        terminal_release::seed_pg_reservations(&pg, &i.proof, None);
    }
    (i, physical)
}

fn seed_null_marker(i: &RemoteInputs, key: &crate::ObjectKey) -> Box<crate::StoredObject> {
    seed_marker(i, key, crate::VersionId::Null)
}

fn seed_marker(
    i: &RemoteInputs,
    key: &crate::ObjectKey,
    version: crate::VersionId,
) -> Box<crate::StoredObject> {
    let _clock = crate::clock::test_time_override_guard(
        crate::clock::current_time_millis().saturating_sub(1),
    );
    let request = crate::PutObjectReq::DeleteMarker(crate::PutDeleteMarkerReq {
        bucket: i.request.bucket.clone(),
        key: key.clone(),
        version_id: version,
        owner: crate::OwnerIdentity::from_principal("previous-marker-owner"),
    });
    let mut expected = None;
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        let next = pg
            .next_object_write_sequence(i.request.bucket.as_str(), key.as_str())
            .unwrap();
        pg.put_object_meta(&request).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
        let current = pg.get_object_meta(&i.request.bucket, key).unwrap();
        assert_eq!(
            current,
            pg.get_object_version(&i.request.bucket, key, version)
                .unwrap()
        );
        assert_eq!(
            pg.next_object_write_sequence(i.request.bucket.as_str(), key.as_str())
                .unwrap(),
            next + 1
        );
        if let Some(expected) = &expected {
            assert_eq!(&current, expected);
        } else {
            expected = Some(current);
        }
    }
    Box::new(expected.unwrap())
}

fn run(fault: Fault) {
    run_kind(fault, Kind::Initiation);
}

#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_preserves_custody() {
    run_kind(Fault::None, Kind::NullMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_retries_apply() {
    run_kind(Fault::ApplyReply, Kind::NullMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_reconfirms_release() {
    run_kind(Fault::ReleaseReply, Kind::NullMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::NullMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_reconfirms_retirement() {
    run_kind(Fault::RetirementReply, Kind::NullMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_displacement_retries_reinspection() {
    run_kind(Fault::Reinspection, Kind::NullMarkerPayload);
}

#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_preserves_custody() {
    run_kind(Fault::None, Kind::NullMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_retries_apply() {
    run_kind(Fault::ApplyReply, Kind::NullMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_reconfirms_release() {
    run_kind(Fault::ReleaseReply, Kind::NullMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::NullMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_reconfirms_retirement() {
    run_kind(Fault::RetirementReply, Kind::NullMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_multipart_retries_reinspection() {
    run_kind(Fault::Reinspection, Kind::NullMarkerMultipart);
}

#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_preserves_custody() {
    run_kind(Fault::None, Kind::CurrentStandardDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_retries_apply() {
    run_kind(Fault::ApplyReply, Kind::CurrentStandardDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_reconfirms_release() {
    run_kind(Fault::ReleaseReply, Kind::CurrentStandardDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::CurrentStandardDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_reconfirms_retirement() {
    run_kind(Fault::RetirementReply, Kind::CurrentStandardDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_standard_deletion_retries_reinspection() {
    run_kind(Fault::Reinspection, Kind::CurrentStandardDeletion);
}

#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_preserves_custody() {
    run_specific_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_retries_apply() {
    run_specific_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_reconfirms_release() {
    run_specific_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_retries_retirement() {
    run_specific_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_reconfirms_retirement() {
    run_specific_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_standard_deletion_retries_reinspection() {
    run_specific_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_preserves_custody() {
    run_kind(Fault::None, Kind::CurrentMultipartDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_retries_apply() {
    run_kind(Fault::ApplyReply, Kind::CurrentMultipartDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_reconfirms_release() {
    run_kind(Fault::ReleaseReply, Kind::CurrentMultipartDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::CurrentMultipartDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_reconfirms_retirement() {
    run_kind(Fault::RetirementReply, Kind::CurrentMultipartDeletion);
}
#[test]
fn staging_stream_introduction_mixed_current_multipart_deletion_retries_reinspection() {
    run_kind(Fault::Reinspection, Kind::CurrentMultipartDeletion);
}

#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_preserves_custody() {
    run_specific_multipart_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_retries_apply() {
    run_specific_multipart_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_reconfirms_release() {
    run_specific_multipart_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_retries_retirement() {
    run_specific_multipart_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_reconfirms_retirement() {
    run_specific_multipart_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_specific_multipart_deletion_retries_reinspection() {
    run_specific_multipart_deletion(Fault::Reinspection);
}

fn run_specific_multipart_deletion(fault: Fault) {
    for kind in [
        Kind::SpecificMultipartDeletion,
        Kind::SpecificMultipartBelowMarker,
        Kind::SpecificMultipartBelowLive,
    ] {
        run_kind(fault, kind);
    }
}

#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_preserves_custody() {
    run_numbered_standard_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_retries_apply() {
    run_numbered_standard_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_reconfirms_release() {
    run_numbered_standard_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_retries_retirement() {
    run_numbered_standard_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_reconfirms_retirement() {
    run_numbered_standard_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_standard_deletion_retries_reinspection() {
    run_numbered_standard_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_preserves_custody() {
    run_numbered_multipart_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_retries_apply() {
    run_numbered_multipart_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_reconfirms_release() {
    run_numbered_multipart_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_retries_retirement() {
    run_numbered_multipart_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_reconfirms_retirement() {
    run_numbered_multipart_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_multipart_deletion_retries_reinspection() {
    run_numbered_multipart_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_preserves_custody() {
    run_current_numbered_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_retries_apply() {
    run_current_numbered_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_reconfirms_release() {
    run_current_numbered_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_retries_retirement() {
    run_current_numbered_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_reconfirms_retirement() {
    run_current_numbered_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_current_numbered_deletion_retries_reinspection() {
    run_current_numbered_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_preserves_custody() {
    run_numbered_marker_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_retries_apply() {
    run_numbered_marker_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_reconfirms_release() {
    run_numbered_marker_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_retries_retirement() {
    run_numbered_marker_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_reconfirms_retirement() {
    run_numbered_marker_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_deletion_retries_reinspection() {
    run_numbered_marker_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_preserves_custody() {
    run_null_marker_deletion(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_retries_apply() {
    run_null_marker_deletion(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_reconfirms_release() {
    run_null_marker_deletion(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_retries_retirement() {
    run_null_marker_deletion(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_reconfirms_retirement() {
    run_null_marker_deletion(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_deletion_retries_reinspection() {
    run_null_marker_deletion(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_put_abort_preserves_custody() {
    run_put_abort(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_put_abort_retries_apply() {
    run_put_abort(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_put_abort_reconfirms_release() {
    run_put_abort(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_put_abort_retries_retirement() {
    run_put_abort(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_put_abort_reconfirms_retirement() {
    run_put_abort(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_put_abort_retries_reinspection() {
    run_put_abort(Fault::Reinspection);
}
fn run_put_abort(fault: Fault) {
    for kind in [
        Kind::PutAbortEmpty,
        Kind::PutAbortPayload,
        Kind::PutAbortExact,
    ] {
        run_kind(fault, kind);
    }
}

#[path = "payload_staging_stream_introduction_mixed_part_abort_tests.rs"]
mod part_abort;

#[path = "payload_staging_stream_introduction_mixed_multipart_abort_tests.rs"]
mod multipart_abort;

#[test]
fn staging_stream_introduction_mixed_put_abort_missing_proof_rejected_before_transport() {
    for count in [0, 2] {
        for target in [StagingTarget::StreamPut, multipart_target()] {
            for tls in [false, true] {
                let (i, Physical::PutAbort(source)) =
                    physical_inputs(target.clone(), 0, tls, PhysicalSource::PutAbort(count))
                else {
                    unreachable!()
                };
                let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                    source.command().payload().clone()
                else {
                    unreachable!()
                };
                assert_eq!(abort.staged_segments.len(), count);
                assert!(abort
                    .stream_create_bucket_write_reservation
                    .take()
                    .is_some());
                let context = ContextualCommand::decode_field(
                    MetadataCommandEnvelope::new(
                        source.command().id(),
                        MetadataCommandPayload::AbortStreamUpload(abort),
                    ),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap();
                // The wire shape is indistinguishable from UploadPart abort;
                // only the retained owner's authenticated target can decide.
                assert!(context.has_mixed_stream_introduction_contender_shape(&i.proof));
                with_pg(&i, |pg| {
                    pg.conn
                        .execute_batch("DELETE FROM metadata_command_pending_slot")
                        .unwrap();
                    complete_pending::install(&mut context.into_submission(), pg).unwrap();
                });
                // No servers are started: neither publication nor transport
                // may run for this otherwise checksummed, indexed context.
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> = i.f.remote.iter().map(|p| p.client.as_ref()).collect();
                    let before = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    for _ in 0..2 {
                        let failure = section.inspect_request_stream_introduction_contender(scope).unwrap()
                            .into_mixed_drain(&replicas).err().expect("PUT abort without its creation proof");
                        assert!(failure.error().to_string().contains("mixed stream introduction contender requires validated retained subject"), "{}", failure.error());
                        drop(failure);
                        assert_eq!(i.f.observe(), before);
                        assert_eq!(i.f.shadows(), shadows);
                        assert_eq!(reservations(&i), held);
                        assert_eq!(slot_count(&i), 1);
                        for member in 0..5 { source.require(&i.f, member, false); }
                    }
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_put_abort_rejects_crossed_subjects_before_transport() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for damage in ["epoch", "bucket", "key", "segment"] {
                let (i, physical) =
                    physical_inputs(target.clone(), 0, tls, PhysicalSource::PutAbort(2));
                let Physical::PutAbort(source) = &physical else {
                    unreachable!()
                };
                let valid = ContextualCommand::decode_field(
                    source.command().clone(),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap();
                assert!(valid.has_mixed_stream_introduction_contender_shape(&i.proof));
                let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                    source.command().payload().clone()
                else {
                    unreachable!()
                };
                let proof = abort
                    .stream_create_bucket_write_reservation
                    .as_mut()
                    .unwrap();
                match damage {
                    "epoch" => {
                        proof.cluster_epoch =
                            crate::ClusterEpoch::new(proof.cluster_epoch.get() + 1).unwrap()
                    }
                    "bucket" => {
                        proof.bucket = crate::BucketName::try_from("crossed-abort-bucket").unwrap()
                    }
                    "key" => proof.target_context = Some("crossed-abort-key".into()),
                    "segment" => abort.staged_segments[0].session_id = i.request.session_id.clone(),
                    _ => unreachable!(),
                }
                if damage == "segment" {
                    assert_ne!(abort.staged_segments[0].session_id, abort.session_id);
                }
                let context = ContextualCommand::decode_field(
                    MetadataCommandEnvelope::new(
                        source.command().id(),
                        MetadataCommandPayload::AbortStreamUpload(abort),
                    ),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap();
                assert!(context.permits_stream_introduction_contender(&i.proof));
                assert!(
                    !context.has_mixed_stream_introduction_contender_shape(&i.proof),
                    "{damage}"
                );
                if damage == "segment" {
                    // Inventory derivation independently rejects crossed segment
                    // subjects before this malformed context can be installed.
                    let before = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    let error = with_pg(&i, |pg| {
                        complete_pending::install(&mut context.into_submission(), pg).unwrap_err()
                    });
                    assert!(error
                        .to_string()
                        .contains("abort segment belongs to another stream session"));
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(i.f.shadows(), shadows);
                    assert_eq!(reservations(&i), held);
                    for member in 0..5 {
                        source.require(&i.f, member, false);
                    }
                    continue;
                }
                with_pg(&i, |pg| {
                    // Replace the prepared fixture abort with this checksummed
                    // malformed specimen. This is adversarial fixture setup,
                    // not a production reissue path.
                    pg.conn
                        .execute_batch("DELETE FROM metadata_command_pending_slot")
                        .unwrap();
                    complete_pending::install(&mut context.into_submission(), pg).unwrap()
                });
                // Neither remote server is started. The mixed gate must reject
                // before contacting either peer or changing retained custody.
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission
                        .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> =
                        i.f.remote
                            .iter()
                            .map(|remote| remote.client.as_ref())
                            .collect();
                    let before = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    let failure = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_mixed_drain(&replicas)
                        .err()
                        .expect("crossed abort must not reach transport");
                    assert!(
                        failure.error().to_string().contains(
                            "mixed stream introduction contender requires a covered command family"
                        ),
                        "{damage}: {}",
                        failure.error()
                    );
                    drop(failure);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(i.f.shadows(), shadows);
                    assert_eq!(reservations(&i), held);
                    for member in 0..5 {
                        source.require(&i.f, member, false);
                    }
                    Ok(())
                })
                .unwrap()
                .unwrap();
            }
        }
    }
}

fn run_null_marker_deletion(fault: Fault) {
    for kind in [
        Kind::RemoveNullMarker,
        Kind::RemoveNullMarkerOverStandard,
        Kind::RemoveNullMarkerOverMultipart,
        Kind::RemoveNullMarkerBelowLive,
        Kind::RemoveNullMarkerBelowMarker,
        Kind::RemoveNullMarkerWithStandardReclaim,
        Kind::RemoveNullMarkerWithMultipartReclaim,
    ] {
        run_kind(fault, kind);
    }
}

fn run_numbered_marker_deletion(fault: Fault) {
    for kind in [
        Kind::RemoveNumberedMarker,
        Kind::RemoveNumberedMarkerOverStandard,
        Kind::RemoveNumberedMarkerOverMultipart,
        Kind::RemoveNumberedMarkerBelowLive,
        Kind::RemoveNumberedMarkerBelowMarker,
    ] {
        run_kind(fault, kind);
    }
}

fn run_current_numbered_deletion(fault: Fault) {
    for kind in [
        Kind::CurrentNumberedStandard,
        Kind::CurrentNumberedMultipart,
    ] {
        run_kind(fault, kind);
    }
}

fn run_numbered_multipart_deletion(fault: Fault) {
    for kind in [
        Kind::SpecificNumberedMultipart,
        Kind::SpecificNumberedMultipartBelowMarker,
        Kind::SpecificNumberedMultipartBelowLive,
    ] {
        run_kind(fault, kind);
    }
}

fn run_numbered_standard_deletion(fault: Fault) {
    for kind in [
        Kind::SpecificNumberedStandard,
        Kind::SpecificNumberedStandardBelowMarker,
        Kind::SpecificNumberedStandardBelowLive,
    ] {
        run_kind(fault, kind);
    }
}

fn run_specific_deletion(fault: Fault) {
    for kind in [
        Kind::SpecificStandardDeletion,
        Kind::SpecificStandardBelowMarker,
        Kind::SpecificStandardBelowLive,
    ] {
        run_kind(fault, kind);
    }
}

fn seed_displacing_marker(
    i: &mut RemoteInputs,
    physical: &Physical,
    key: &crate::ObjectKey,
) -> crate::metadata_command::InsertDeleteMarkerCommand {
    let mut proof = i.proof.clone();
    proof.reservation_id = "prior-marker".into();
    proof.owner_token = "prior-marker-owner".into();
    proof.operation_kind =
        crate::metadata_command::INSERT_DELETE_MARKER_BUCKET_WRITE_OPERATION_KIND.into();
    proof.target_context = Some(key.as_str().into());
    let created_at = crate::clock::current_time_millis();
    let reclaim = match physical {
        Physical::Standard(old) => old.marker_reclaim(created_at),
        Physical::Multipart(old) => old.marker_reclaim(created_at),
        _ => unreachable!(),
    };
    let marker = crate::metadata_command::InsertDeleteMarkerCommand {
        bucket_write_reservation: proof,
        bucket: i.request.bucket.clone(),
        key: key.clone(),
        version_id: crate::VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("marker-owner"),
        write_sequence: with_pg(i, |pg| {
            pg.next_object_write_sequence(i.request.bucket.as_str(), key.as_str())
                .unwrap()
        }),
        last_modified_millis: created_at,
        stale_payload: Some(reclaim),
    };
    let context = ContextualCommand::decode_field(
        MetadataCommandEnvelope::new(
            i.f.context.id(),
            MetadataCommandPayload::InsertDeleteMarker(marker.clone()),
        ),
        &[1, 0, 0],
        &topology(),
    )
    .unwrap();
    let encoded = context.encode_command().unwrap();
    // Owner-local fixture publication uses the complete apply transaction,
    // including the real retained-owner/reclaim transfer, on actual stores.
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(context.id().pg_id().get()).unwrap();
        pg.apply_complete_metadata_command_and_record(member, &encoded, &topology())
            .unwrap();
    }
    let id = with_pg(i, |pg| {
        let state = pg.metadata_command_replica_state().unwrap();
        crate::metadata_command::MetadataCommandId::new(
            state.cluster_epoch,
            context.id().pg_id(),
            crate::metadata_command::MetadataCommandLogIndex::new(state.applied_log_index + 1)
                .unwrap(),
        )
    });
    i.f.context = ContextualCommand::decode_field(
        MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::ReserveObjectVersion(
                crate::metadata_command::ReserveObjectVersionCommand::new(
                    i.request.bucket.clone(),
                    key.clone(),
                    crate::VersionId::from_u64(99),
                ),
            ),
        ),
        &[1, 0, 0],
        &topology(),
    )
    .unwrap();
    for member in 0..5 {
        match physical {
            Physical::Standard(old) => old.require_marker_displacement(&i.f, member, &marker, true),
            Physical::Multipart(old) => {
                old.require_marker_displacement(&i.f, member, &marker, true)
            }
            _ => unreachable!(),
        }
    }
    marker
}

fn run_kind(fault: Fault, kind: Kind) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                let put_abort = matches!(
                    kind,
                    Kind::PutAbortEmpty | Kind::PutAbortPayload | Kind::PutAbortExact
                );
                let exact_abort = kind == Kind::PutAbortExact;
                if exact_abort && (first != 0 || target != StagingTarget::StreamPut) {
                    continue;
                }
                let null_marker_removal = matches!(
                    kind,
                    Kind::RemoveNullMarker
                        | Kind::RemoveNullMarkerOverStandard
                        | Kind::RemoveNullMarkerOverMultipart
                        | Kind::RemoveNullMarkerBelowLive
                        | Kind::RemoveNullMarkerBelowMarker
                        | Kind::RemoveNullMarkerWithStandardReclaim
                        | Kind::RemoveNullMarkerWithMultipartReclaim
                );
                let marker_removal = null_marker_removal
                    || matches!(
                        kind,
                        Kind::RemoveNumberedMarker
                            | Kind::RemoveNumberedMarkerOverStandard
                            | Kind::RemoveNumberedMarkerOverMultipart
                            | Kind::RemoveNumberedMarkerBelowLive
                            | Kind::RemoveNumberedMarkerBelowMarker
                    );
                let numbered = matches!(
                    kind,
                    Kind::SpecificNumberedStandard
                        | Kind::CurrentNumberedStandard
                        | Kind::CurrentNumberedMultipart
                        | Kind::SpecificNumberedStandardBelowMarker
                        | Kind::SpecificNumberedStandardBelowLive
                        | Kind::SpecificNumberedMultipart
                        | Kind::SpecificNumberedMultipartBelowMarker
                        | Kind::SpecificNumberedMultipartBelowLive
                );
                let (mut i, physical) = if put_abort {
                    let (mut i, physical) = physical_inputs(
                        target.clone(),
                        first,
                        tls,
                        PhysicalSource::PutAbort(if kind == Kind::PutAbortEmpty { 0 } else { 2 }),
                    );
                    if exact_abort {
                        let Physical::PutAbort(abort) = &physical else {
                            unreachable!()
                        };
                        abort.bind_exact_waiter(&mut i.request);
                    }
                    (i, Some(physical))
                } else if matches!(
                    kind,
                    Kind::RemoveNullMarkerOverStandard | Kind::RemoveNullMarkerOverMultipart
                ) {
                    let (i, physical) = physical_inputs(
                        target.clone(),
                        first,
                        tls,
                        if kind == Kind::RemoveNullMarkerOverStandard {
                            PhysicalSource::NumberedStandard
                        } else {
                            PhysicalSource::NumberedMultipart
                        },
                    );
                    (i, Some(physical))
                } else if numbered {
                    let (i, physical) = physical_inputs(
                        target.clone(),
                        first,
                        tls,
                        if matches!(
                            kind,
                            Kind::SpecificNumberedMultipart
                                | Kind::CurrentNumberedMultipart
                                | Kind::SpecificNumberedMultipartBelowMarker
                                | Kind::SpecificNumberedMultipartBelowLive
                        ) {
                            PhysicalSource::NumberedMultipart
                        } else {
                            PhysicalSource::NumberedStandard
                        },
                    );
                    (i, Some(physical))
                } else if matches!(
                    kind,
                    Kind::MetadataPayload
                        | Kind::RemoveNullMarkerWithStandardReclaim
                        | Kind::RemoveNullMarkerWithMultipartReclaim
                        | Kind::RemoveNumberedMarkerOverStandard
                        | Kind::RemoveNumberedMarkerOverMultipart
                        | Kind::CurrentStandardDeletion
                        | Kind::CurrentMultipartDeletion
                        | Kind::SpecificMultipartDeletion
                        | Kind::SpecificMultipartBelowMarker
                        | Kind::SpecificMultipartBelowLive
                        | Kind::SpecificStandardDeletion
                        | Kind::SpecificStandardBelowMarker
                        | Kind::SpecificStandardBelowLive
                        | Kind::NullMarkerPayload
                        | Kind::NullMarkerMultipart
                        | Kind::NumberedMarkerPayload
                        | Kind::MetadataMultipart
                        | Kind::NumberedMarkerMultipart
                ) {
                    let (i, physical) = encrypted_inputs(
                        target.clone(),
                        first,
                        tls,
                        matches!(
                            kind,
                            Kind::MetadataMultipart
                                | Kind::RemoveNullMarkerWithMultipartReclaim
                                | Kind::RemoveNumberedMarkerOverMultipart
                                | Kind::CurrentMultipartDeletion
                                | Kind::SpecificMultipartDeletion
                                | Kind::SpecificMultipartBelowMarker
                                | Kind::SpecificMultipartBelowLive
                                | Kind::NumberedMarkerMultipart
                                | Kind::NullMarkerMultipart
                        ),
                    );
                    (i, Some(physical))
                } else {
                    (
                        fixture_with_remotes(target.clone(), [(first, tls), (first + 1, !tls)]),
                        None,
                    )
                };
                if physical.is_none() {
                    seed(&i);
                }
                let preexisting_reclaim = if matches!(
                    kind,
                    Kind::RemoveNullMarkerWithStandardReclaim
                        | Kind::RemoveNullMarkerWithMultipartReclaim
                ) {
                    let key = contender_key(
                        &i.request.bucket,
                        &i.request.key,
                        i.f.context.id().pg_id(),
                        first,
                    );
                    Some(seed_displacing_marker(
                        &mut i,
                        physical.as_ref().unwrap(),
                        &key,
                    ))
                } else {
                    None
                };
                let id = i.f.context.id();
                let key = contender_key(&i.request.bucket, &i.request.key, id.pg_id(), first);
                assert_eq!(
                    topology().object_pg_for(&i.request.bucket, &key),
                    id.pg_id().get()
                );
                let (command, expected_change, proof) = if put_abort {
                    let Some(Physical::PutAbort(abort)) = &physical else {
                        unreachable!()
                    };
                    let command = abort.command().clone();
                    let MetadataCommandPayload::AbortStreamUpload(a) = command.payload() else {
                        unreachable!()
                    };
                    let proof = a.stream_create_bucket_write_reservation.clone().unwrap();
                    (
                        command,
                        ExpectedChange::NoObject {
                            bucket: i.request.bucket.clone(),
                            key: key.clone(),
                        },
                        proof,
                    )
                } else if marker_removal {
                    let retained = physical
                        .as_ref()
                        .filter(|_| preexisting_reclaim.is_none())
                        .map(|_| {
                            Box::new(with_pg(&i, |pg| {
                                pg.get_object_meta(&i.request.bucket, &key).unwrap()
                            }))
                        });
                    let marker_version = if null_marker_removal {
                        crate::VersionId::Null
                    } else {
                        crate::VersionId::from_u64(42)
                    };
                    let marker = if preexisting_reclaim.is_some() {
                        Box::new(with_pg(&i, |pg| {
                            pg.get_object_meta(&i.request.bucket, &key).unwrap()
                        }))
                    } else {
                        seed_marker(&i, &key, marker_version)
                    };
                    let after_current = if matches!(
                        kind,
                        Kind::RemoveNumberedMarkerBelowLive | Kind::RemoveNullMarkerBelowLive
                    ) {
                        let _ = metadata_command_at_version(
                            &i,
                            i.request.bucket.clone(),
                            key.clone(),
                            crate::VersionId::from_u64(43),
                        );
                        Some(Box::new(with_pg(&i, |pg| {
                            pg.get_object_meta(&i.request.bucket, &key).unwrap()
                        })))
                    } else if matches!(
                        kind,
                        Kind::RemoveNumberedMarkerBelowMarker | Kind::RemoveNullMarkerBelowMarker
                    ) {
                        Some(seed_marker(&i, &key, crate::VersionId::from_u64(43)))
                    } else {
                        retained
                    };
                    let before_current = Box::new(with_pg(&i, |pg| {
                        pg.get_object_meta(&i.request.bucket, &key).unwrap()
                    }));
                    let retained_before = after_current.as_ref().map(|retained| {
                        let version = match retained.as_ref() {
                            crate::StoredObject::Live(live) => live.version_id,
                            crate::StoredObject::DeleteMarker(marker) => marker.version_id,
                        };
                        Box::new(with_pg(&i, |pg| {
                            pg.get_object_version(&i.request.bucket, &key, version)
                                .unwrap()
                        }))
                    });
                    let mut proof = i.proof.clone();
                    proof.reservation_id = "mixed-marker-delete".into();
                    proof.owner_token = "mixed-marker-delete-owner".into();
                    proof.operation_kind =
                        crate::metadata_command::DELETE_OBJECT_VERSION_BUCKET_WRITE_OPERATION_KIND
                            .into();
                    proof.target_context = Some(key.as_str().into());
                    let sequence = with_pg(&i, |pg| {
                        pg.object_write_sequence(
                            i.request.bucket.as_str(),
                            key.as_str(),
                            marker_version,
                        )
                        .unwrap()
                        .unwrap()
                    });
                    let command = MetadataCommandEnvelope::new(id, MetadataCommandPayload::DeleteObjectVersion(Box::new(crate::metadata_command::DeleteObjectVersionCommand {
                        bucket_write_reservation: proof.clone(), bucket: i.request.bucket.clone(), key: key.clone(), version_id: marker_version, mode: crate::metadata_command::DeleteObjectVersionMode::Specific,
                        target: crate::metadata_command::DeleteObjectVersionTarget::DeleteMarker { write_sequence: sequence },
                    })));
                    (
                        command,
                        ExpectedChange::MarkerDeletion {
                            marker,
                            before_current,
                            after_current,
                            retained_before,
                        },
                        proof,
                    )
                } else if numbered
                    || matches!(
                        kind,
                        Kind::CurrentStandardDeletion
                            | Kind::CurrentMultipartDeletion
                            | Kind::SpecificMultipartDeletion
                            | Kind::SpecificMultipartBelowMarker
                            | Kind::SpecificMultipartBelowLive
                            | Kind::SpecificStandardDeletion
                            | Kind::SpecificStandardBelowMarker
                            | Kind::SpecificStandardBelowLive
                    )
                {
                    let retained_current = if matches!(
                        kind,
                        Kind::SpecificStandardBelowMarker
                            | Kind::SpecificMultipartBelowMarker
                            | Kind::SpecificNumberedStandardBelowMarker
                            | Kind::SpecificNumberedMultipartBelowMarker
                    ) {
                        Some(seed_marker(
                            &i,
                            &key,
                            crate::VersionId::from_u64(if numbered { 43 } else { 42 }),
                        ))
                    } else if matches!(
                        kind,
                        Kind::SpecificStandardBelowLive
                            | Kind::SpecificMultipartBelowLive
                            | Kind::SpecificNumberedStandardBelowLive
                            | Kind::SpecificNumberedMultipartBelowLive
                    ) {
                        // This retained zero-length live row is a metadata-only
                        // canary; the deleted predecessor has real ciphertext.
                        let _ = metadata_command_at_version(
                            &i,
                            i.request.bucket.clone(),
                            key.clone(),
                            crate::VersionId::from_u64(if numbered { 43 } else { 42 }),
                        );
                        Some(Box::new(with_pg(&i, |pg| {
                            pg.get_object_meta(&i.request.bucket, &key).unwrap()
                        })))
                    } else {
                        None
                    };
                    let version = if numbered {
                        crate::VersionId::from_u64(42)
                    } else {
                        crate::VersionId::Null
                    };
                    let before = with_pg(&i, |pg| {
                        pg.get_object_version(&i.request.bucket, &key, version)
                            .unwrap()
                    });
                    let crate::StoredObject::Live(row) = &before else {
                        unreachable!()
                    };
                    assert_eq!(row.version_id, version);
                    assert_eq!(
                        row.layout,
                        if matches!(
                            kind,
                            Kind::CurrentMultipartDeletion
                                | Kind::CurrentNumberedMultipart
                                | Kind::SpecificNumberedMultipart
                                | Kind::SpecificNumberedMultipartBelowMarker
                                | Kind::SpecificNumberedMultipartBelowLive
                                | Kind::SpecificMultipartDeletion
                                | Kind::SpecificMultipartBelowMarker
                                | Kind::SpecificMultipartBelowLive
                        ) {
                            crate::ObjectLayout::MultipartManifest {
                                parts_count: std::num::NonZeroU32::new(2).unwrap(),
                            }
                        } else {
                            crate::ObjectLayout::Standard
                        }
                    );
                    let mut proof = i.proof.clone();
                    proof.reservation_id = "mixed-delete-contender".into();
                    proof.owner_token = "mixed-delete-owner".into();
                    let current = matches!(
                        kind,
                        Kind::CurrentStandardDeletion
                            | Kind::CurrentMultipartDeletion
                            | Kind::CurrentNumberedStandard
                            | Kind::CurrentNumberedMultipart
                    );
                    proof.operation_kind = if current {
                        crate::metadata_command::DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND
                    } else {
                        crate::metadata_command::DELETE_OBJECT_VERSION_BUCKET_WRITE_OPERATION_KIND
                    }
                    .into();
                    proof.target_context = Some(key.as_str().into());
                    let reclaim = match &physical {
                        Some(Physical::Standard(old)) => old.marker_reclaim(proof.created_at),
                        Some(Physical::Multipart(old)) => old.marker_reclaim(proof.created_at),
                        _ => unreachable!(),
                    };
                    let command = MetadataCommandEnvelope::new(
                        id,
                        MetadataCommandPayload::DeleteObjectVersion(Box::new(
                            crate::metadata_command::DeleteObjectVersionCommand {
                                bucket_write_reservation: proof.clone(),
                                bucket: row.bucket.clone(),
                                key: row.key.clone(),
                                version_id: row.version_id,
                                mode: if current {
                                    crate::metadata_command::DeleteObjectVersionMode::Current
                                } else {
                                    crate::metadata_command::DeleteObjectVersionMode::Specific
                                },
                                target: crate::metadata_command::DeleteObjectVersionTarget::Live {
                                    generation_id: row.generation_id,
                                    layout: row.layout,
                                    payload: reclaim,
                                },
                            },
                        )),
                    );
                    (
                        command,
                        ExpectedChange::Deletion {
                            before: Box::new(before),
                            retained_current,
                        },
                        proof,
                    )
                } else if matches!(
                    kind,
                    Kind::NumberedMarker
                        | Kind::NullMarker
                        | Kind::NullMarkerPayload
                        | Kind::NullMarkerMultipart
                        | Kind::NullMarkerReplacement
                        | Kind::NumberedMarkerPayload
                        | Kind::NumberedMarkerMultipart
                ) {
                    let mut replaced =
                        (kind == Kind::NullMarkerReplacement).then(|| seed_null_marker(&i, &key));
                    let mut retained = if physical.is_some() || (first == 2 && replaced.is_none()) {
                        if physical.is_none() {
                            let _ = metadata_command_at_version(
                                &i,
                                i.request.bucket.clone(),
                                key.clone(),
                                crate::VersionId::from_u64(41),
                            );
                        }
                        let before = with_pg(&i, |pg| {
                            pg.get_object_meta(&i.request.bucket, &key).unwrap()
                        });
                        let crate::StoredObject::Live(before) = before else {
                            unreachable!()
                        };
                        assert_eq!(
                            before.version_id,
                            if physical.is_some() {
                                crate::VersionId::Null
                            } else {
                                crate::VersionId::from_u64(41)
                            }
                        );
                        assert!(before.became_noncurrent_at.is_none());
                        Some(Box::new(before))
                    } else {
                        None
                    };
                    let mut proof = i.proof.clone();
                    proof.reservation_id = "mixed-marker-contender".into();
                    proof.owner_token = "mixed-marker-owner".into();
                    proof.operation_kind =
                        crate::metadata_command::INSERT_DELETE_MARKER_BUCKET_WRITE_OPERATION_KIND
                            .into();
                    proof.target_context = Some(key.as_str().into());
                    let marker = crate::DeleteMarkerRecord {
                        bucket: i.request.bucket.clone(),
                        key,
                        version_id: if matches!(
                            kind,
                            Kind::NullMarker
                                | Kind::NullMarkerReplacement
                                | Kind::NullMarkerPayload
                                | Kind::NullMarkerMultipart
                        ) {
                            crate::VersionId::Null
                        } else {
                            crate::VersionId::from_u64(42)
                        },
                        owner: crate::OwnerIdentity::from_principal("marker-owner"),
                        last_modified: crate::clock::current_time_millis(),
                    };
                    let write_sequence = with_pg(&i, |pg| {
                        pg.next_object_write_sequence(marker.bucket.as_str(), marker.key.as_str())
                            .unwrap()
                    });
                    if let Some(before) = &replaced {
                        assert_ne!(
                            before.as_ref(),
                            &crate::StoredObject::DeleteMarker(marker.clone())
                        );
                        assert_eq!(write_sequence, 2);
                    }
                    let stale_payload =
                        if matches!(kind, Kind::NullMarkerPayload | Kind::NullMarkerMultipart) {
                            replaced = Some(Box::new(crate::StoredObject::Live(
                                *retained.take().unwrap(),
                            )));
                            Some(match &physical {
                                Some(Physical::Standard(old)) => {
                                    old.marker_reclaim(marker.last_modified)
                                }
                                Some(Physical::Multipart(old)) => {
                                    old.marker_reclaim(marker.last_modified)
                                }
                                _ => unreachable!(),
                            })
                        } else {
                            None
                        };
                    let command = MetadataCommandEnvelope::new(
                        id,
                        MetadataCommandPayload::InsertDeleteMarker(
                            crate::metadata_command::InsertDeleteMarkerCommand {
                                bucket_write_reservation: proof.clone(),
                                bucket: marker.bucket.clone(),
                                key: marker.key.clone(),
                                version_id: marker.version_id,
                                owner: marker.owner.clone(),
                                write_sequence,
                                last_modified_millis: marker.last_modified,
                                stale_payload,
                            },
                        ),
                    );
                    (
                        command,
                        ExpectedChange::Marker {
                            after: Box::new(crate::StoredObject::DeleteMarker(marker)),
                            retained,
                            replaced,
                            write_sequence,
                        },
                        proof,
                    )
                } else if matches!(
                    kind,
                    Kind::Metadata | Kind::MetadataPayload | Kind::MetadataMultipart
                ) {
                    metadata_update(&i, key, physical.is_some())
                } else {
                    let command = command(&i, key);
                    let MetadataCommandPayload::CreateMultipartUpload(create) = command.payload()
                    else {
                        unreachable!()
                    };
                    let expected = create.upload().clone();
                    let proof = create.bucket_write_reservation().clone();
                    if let Some(upload) = &i.upload {
                        assert_ne!(upload.upload_id, expected.upload_id);
                    }
                    (command, ExpectedChange::Upload(Box::new(expected)), proof)
                };
                assert!(command.bucket_write_reservation_subject_matches(&proof));
                for member in 0..5 {
                    let node = i.f.node(NodeId::new(member));
                    let pg = node
                        .get_pg(topology().bucket_pg_for(&proof.bucket))
                        .unwrap();
                    let record = pg
                        .acquire_durable_bucket_write_reservation(
                            DurableBucketWriteReservationAcquire {
                                name: &proof.bucket,
                                reservation_id: &proof.reservation_id,
                                owner_token: &proof.owner_token,
                                cluster_epoch: proof.cluster_epoch,
                                operation_kind: &proof.operation_kind,
                                created_at: proof.created_at,
                                lease_deadline: proof.lease_deadline,
                                target_context: proof.target_context.as_deref(),
                            },
                        )
                        .unwrap();
                    assert!(proof.matches_record(&record));
                }
                let marker = if matches!(kind, Kind::NullMarkerPayload | Kind::NullMarkerMultipart)
                {
                    let MetadataCommandPayload::InsertDeleteMarker(marker) = command.payload()
                    else {
                        unreachable!()
                    };
                    Some(marker.clone())
                } else {
                    None
                };
                let deletion = if numbered
                    || matches!(
                        kind,
                        Kind::CurrentStandardDeletion
                            | Kind::CurrentMultipartDeletion
                            | Kind::SpecificMultipartDeletion
                            | Kind::SpecificMultipartBelowMarker
                            | Kind::SpecificMultipartBelowLive
                            | Kind::SpecificStandardDeletion
                            | Kind::SpecificStandardBelowMarker
                            | Kind::SpecificStandardBelowLive
                    ) {
                    let MetadataCommandPayload::DeleteObjectVersion(delete) = command.payload()
                    else {
                        unreachable!()
                    };
                    Some(delete.clone())
                } else {
                    None
                };
                let require_physical =
                    |partial: bool| {
                        if let Some(Physical::PutAbort(abort)) = &physical {
                            for member in 0..5 {
                                abort.require(
                                    &i.f,
                                    member,
                                    !partial || member <= first || (first != 0 && member == 4),
                                );
                            }
                        } else if let Some(marker) = &preexisting_reclaim {
                            for member in 0..5 {
                                match &physical {
                                    Some(Physical::Standard(old)) => {
                                        old.require_marker_displacement(&i.f, member, marker, true)
                                    }
                                    Some(Physical::Multipart(old)) => {
                                        old.require_marker_displacement(&i.f, member, marker, true)
                                    }
                                    _ => unreachable!(),
                                }
                            }
                        } else if let Some(delete) = &deletion {
                            for member in 0..5 {
                                let applied =
                                    !partial || member <= first || (first != 0 && member == 4);
                                match &physical {
                                    Some(Physical::Standard(old)) => {
                                        old.require_standard_deletion(&i.f, member, delete, applied)
                                    }
                                    Some(Physical::Multipart(old)) => old
                                        .require_multipart_deletion(&i.f, member, delete, applied),
                                    _ => unreachable!(),
                                }
                            }
                        } else if let Some(marker) = &marker {
                            for member in 0..5 {
                                let applied =
                                    !partial || member <= first || (first != 0 && member == 4);
                                match &physical {
                                    Some(Physical::Standard(old)) => old
                                        .require_marker_displacement(&i.f, member, marker, applied),
                                    Some(Physical::Multipart(old)) => old
                                        .require_marker_displacement(&i.f, member, marker, applied),
                                    _ => unreachable!(),
                                }
                            }
                        } else if let Some(physical) = &physical {
                            physical.require(&i.f);
                        }
                    };
                let context =
                    ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                assert!(context.has_mixed_stream_introduction_contender_shape(&i.proof));
                assert!(!context.has_mixed_stream_introduction_contender_shape(&proof));
                let mut renewed = proof.clone();
                renewed.lease_deadline += 1;
                assert!(!context.has_mixed_stream_introduction_contender_shape(&renewed));
                if deletion.is_some() || marker_removal {
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        expected_change.require(&pg, false);
                    }
                }
                with_pg(&i, |pg| {
                    complete_pending::install(&mut context.into_submission(), pg).unwrap()
                });
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let shadows = i.f.shadows();
                let baseline = reservations(&i)
                    .into_iter()
                    .filter(|r| !proof.matches_record(r))
                    .collect::<Vec<_>>();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&i);
                    let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                    let expected = held.iter().filter(|r| !proof.matches_record(r)).cloned().collect::<Vec<_>>();
                    let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
                    let calls = if fault == Fault::ApplyReply { Some(fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true)) } else { None };
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interrupted = 0;
                    let result = if fault == Fault::ReleaseReply {
                        crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_mixed(&replicas))
                    } else {
                        drain.test_finish_mixed(&replicas, |phase, point| {
                            if (fault == Fault::BeforeRetirement && (phase, point) == ("retirement", "before-delete"))
                                || (fault == Fault::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                                || (fault == Fault::Reinspection && (phase, point) == ("reinspection", "before")) {
                                interrupted += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed initiation terminal interruption" });
                            }
                            Ok(())
                        })
                    };
                    let ready = if fault == Fault::None { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected interruption");
                        assert_eq!(reservations(&i), if fault == Fault::ApplyReply { &held } else { &expected }.clone());
                        if let Some(calls) = &calls {
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            assert_eq!(index(&i, first), id.log_index().get());
                            assert_eq!(index(&i, first + 1), id.log_index().get() - 1);
                        } else {
                            if fault == Fault::ReleaseReply { assert!(failure.test_has_lost_release_reply()); }
                            else { assert_eq!(interrupted, 1); assert!(failure.error().to_string().contains("mixed initiation terminal interruption")); }
                            for member in 0..5 { assert_eq!(index(&i, member), id.log_index().get()); }
                        }
                        // Pin the actual per-member effects before retry, not
                        // just the applied index. The lost reply committed on
                        // the first remote; later cohort members remain cold.
                        for member in 0..5 {
                            let applied = fault != Fault::ApplyReply
                                || member <= first
                                || (first != 0 && member == 4);
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            expected_change.require(&pg, applied);
                            if let Some(upload) = &i.upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                            let snapshot = pg.command_build_snapshot().unwrap();
                            if !exact_abort {
                                assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                                assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                            }
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(slot_count(&i), u64::from(!matches!(fault, Fault::RetirementReply | Fault::Reinspection)));
                        require_physical(fault == Fault::ApplyReply);
                        let before_retry = i.f.observe();
                        let mut releases = 0;
                        let mut retirements = 0;
                        let mut reinspections = 0;
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            assert_ne!(phase, "marker");
                            if fault != Fault::ApplyReply { assert!(!matches!(phase, "application" | "remote application")); }
                            if (phase, point) == ("release", "before") { releases += 1; }
                            if (phase, point) == ("retirement", "before-delete") { retirements += 1; }
                            if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(releases, usize::from(matches!(fault, Fault::ApplyReply | Fault::ReleaseReply)));
                        assert_eq!(retirements, usize::from(fault != Fault::Reinspection));
                        assert_eq!(reinspections, 1);
                        if fault == Fault::Reinspection { assert_eq!(i.f.observe(), before_retry); }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    assert_eq!(slot_count(&i), 0);
                    require_physical(false);
                    assert_eq!(reservations(&i), expected);
                    assert!(expected.iter().any(|r| waiting.matches_record(r)));
                    assert_eq!(i.f.shadows(), shadows);
                    for member in 0..5 {
                        assert_eq!(index(&i, member), id.log_index().get());
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        expected_change.require(&pg, true);
                        if let Some(upload) = &i.upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                        let snapshot = pg.command_build_snapshot().unwrap();
                        if !exact_abort { assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none()); }
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                        snapshot.finish().unwrap();
                    }
                    let before = i.f.observe();
                    let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert_eq!(current, expected_change.waiting_current(&i.request.key)),
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                            }
                        }
                        if exact_abort {Ok(())} else {Err("waiting initiation decision declines")}
                    });
                    if exact_abort {
                        let error = result.err().expect("cannot reuse aborted responsibility");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else {
                        assert!(matches!(result.unwrap(), Err("waiting initiation decision declines")));
                    }
                    assert_eq!(decisions, 1);
                    if put_abort { require_physical(false); }
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), expected);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline);
                require_physical(false);
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_metadata_reinspects_changed_object() {
    run_kind(Fault::None, Kind::Metadata);
}

#[test]
fn staging_stream_introduction_mixed_metadata_preserves_encrypted_payload() {
    run_kind(Fault::None, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_metadata_preserves_multipart_payload() {
    run_kind(Fault::None, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_lost_apply_preserves_multipart_payload() {
    run_kind(Fault::ApplyReply, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_preserves_multipart_payload() {
    run_kind(Fault::None, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_apply_preserves_multipart_payload() {
    run_kind(Fault::ApplyReply, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_lost_release_preserves_multipart_payload() {
    run_kind(Fault::ReleaseReply, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_retirement_failure_preserves_multipart_payload() {
    run_kind(Fault::BeforeRetirement, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_lost_retirement_preserves_multipart_payload() {
    run_kind(Fault::RetirementReply, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_reinspection_failure_preserves_multipart_payload() {
    run_kind(Fault::Reinspection, Kind::MetadataMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_release_preserves_multipart_payload() {
    run_kind(Fault::ReleaseReply, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_retirement_failure_preserves_multipart_payload(
) {
    run_kind(Fault::BeforeRetirement, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_retirement_preserves_multipart_payload() {
    run_kind(Fault::RetirementReply, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_reinspection_failure_preserves_multipart_payload(
) {
    run_kind(Fault::Reinspection, Kind::NumberedMarkerMultipart);
}
#[test]
fn staging_stream_introduction_mixed_metadata_lost_apply_preserves_encrypted_payload() {
    run_kind(Fault::ApplyReply, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_preserves_encrypted_payload() {
    run_kind(Fault::None, Kind::NumberedMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_apply_preserves_encrypted_payload() {
    run_kind(Fault::ApplyReply, Kind::NumberedMarkerPayload);
}

#[test]
fn staging_stream_introduction_mixed_metadata_lost_release_preserves_encrypted_payload() {
    run_kind(Fault::ReleaseReply, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_metadata_retirement_failure_preserves_encrypted_payload() {
    run_kind(Fault::BeforeRetirement, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_metadata_lost_retirement_preserves_encrypted_payload() {
    run_kind(Fault::RetirementReply, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_metadata_reinspection_failure_preserves_encrypted_payload() {
    run_kind(Fault::Reinspection, Kind::MetadataPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_release_preserves_encrypted_payload() {
    run_kind(Fault::ReleaseReply, Kind::NumberedMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_retirement_failure_preserves_encrypted_payload(
) {
    run_kind(Fault::BeforeRetirement, Kind::NumberedMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_lost_retirement_preserves_encrypted_payload() {
    run_kind(Fault::RetirementReply, Kind::NumberedMarkerPayload);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_reinspection_failure_preserves_encrypted_payload(
) {
    run_kind(Fault::Reinspection, Kind::NumberedMarkerPayload);
}

#[test]
fn staging_stream_introduction_mixed_numbered_marker_reinspects_marker() {
    run_kind(Fault::None, Kind::NumberedMarker);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_retries_lost_apply() {
    run_kind(Fault::ApplyReply, Kind::NumberedMarker);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_reconfirms_lost_release() {
    run_kind(Fault::ReleaseReply, Kind::NumberedMarker);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::NumberedMarker);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_reconfirms_lost_retirement() {
    run_kind(Fault::RetirementReply, Kind::NumberedMarker);
}
#[test]
fn staging_stream_introduction_mixed_numbered_marker_retries_only_reinspection() {
    run_kind(Fault::Reinspection, Kind::NumberedMarker);
}

#[test]
fn staging_stream_introduction_mixed_null_marker_reinspects_marker() {
    run_kind(Fault::None, Kind::NullMarker);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_retries_lost_apply() {
    run_kind(Fault::ApplyReply, Kind::NullMarker);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_reconfirms_lost_release() {
    run_kind(Fault::ReleaseReply, Kind::NullMarker);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::NullMarker);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_reconfirms_lost_retirement() {
    run_kind(Fault::RetirementReply, Kind::NullMarker);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_retries_only_reinspection() {
    run_kind(Fault::Reinspection, Kind::NullMarker);
}

#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_reinspects_marker() {
    run_kind(Fault::None, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_retries_lost_apply() {
    run_kind(Fault::ApplyReply, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_reconfirms_lost_release() {
    run_kind(Fault::ReleaseReply, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_reconfirms_lost_retirement() {
    run_kind(Fault::RetirementReply, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_null_marker_replacement_retries_only_reinspection() {
    run_kind(Fault::Reinspection, Kind::NullMarkerReplacement);
}
#[test]
fn staging_stream_introduction_mixed_metadata_retries_lost_apply() {
    run_kind(Fault::ApplyReply, Kind::Metadata);
}
#[test]
fn staging_stream_introduction_mixed_metadata_reconfirms_lost_release() {
    run_kind(Fault::ReleaseReply, Kind::Metadata);
}
#[test]
fn staging_stream_introduction_mixed_metadata_retries_retirement() {
    run_kind(Fault::BeforeRetirement, Kind::Metadata);
}
#[test]
fn staging_stream_introduction_mixed_metadata_reconfirms_lost_retirement() {
    run_kind(Fault::RetirementReply, Kind::Metadata);
}
#[test]
fn staging_stream_introduction_mixed_metadata_retries_only_reinspection() {
    run_kind(Fault::Reinspection, Kind::Metadata);
}

#[test]
fn staging_stream_introduction_mixed_initiation_preserves_waiting_upload() {
    run(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_initiation_retries_lost_apply() {
    run(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_initiation_reconfirms_lost_release() {
    run(Fault::ReleaseReply);
}
#[test]
fn staging_stream_introduction_mixed_initiation_retries_retirement() {
    run(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_initiation_reconfirms_lost_retirement() {
    run(Fault::RetirementReply);
}

#[test]
fn staging_stream_introduction_mixed_initiation_retries_only_reinspection() {
    run(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_initiation_rejects_crossed_placement_before_apply() {
    let i = fixture_with_remotes(StagingTarget::StreamPut, [(0, false)]);
    let key = (0..1000)
        .map(|n| crate::ObjectKey::new(format!("crossed-initiation-{n}")).unwrap())
        .find(|key| {
            topology().object_pg_for(&i.request.bucket, key) != i.f.context.id().pg_id().get()
        })
        .unwrap();
    let command = command(&i, key);
    let MetadataCommandPayload::CreateMultipartUpload(create) = command.payload() else {
        unreachable!()
    };
    assert!(command.bucket_write_reservation_subject_matches(create.bucket_write_reservation()));
    let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
    assert!(!context.permits_stream_introduction_contender(&i.proof));
    assert!(!context.has_mixed_stream_introduction_contender_shape(&i.proof));
    assert!(!context.permits_remote_stream_introduction_contender(&i.proof));
    with_pg(&i, |pg| {
        let before = (
            introduction::state(pg),
            complete_pending::observe(pg),
            pg.conn.total_changes(),
        );
        let encoded = context.encode_command().unwrap();
        let decoded = ContextualCommand::decode_command(
            encoded.bytes(),
            encoded.checksum_crc64(),
            &topology(),
        )
        .unwrap();
        let error = pg
            .apply_complete_metadata_command_and_record(
                4,
                &decoded.encode_command().unwrap(),
                &topology(),
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("multipart initiation key does not map to the command PG"),
            "{error}"
        );
        assert_eq!(
            (
                introduction::state(pg),
                complete_pending::observe(pg),
                pg.conn.total_changes()
            ),
            before
        );
    });
}
