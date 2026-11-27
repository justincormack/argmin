// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only admitted construction; no physical payload or live activation.
use super::*;
use crate::metadata_command::{
    CreateStreamUploadCommand, MetadataCommandEnvelope, MetadataCommandPayload,
};
use crate::node_client::CreateStreamUploadPrecondition;
use crate::node_runtime::traits::PgMetadataStore;

#[path = "payload_staging_stream_introduction_installation_tests.rs"]
mod installation;

#[path = "payload_staging_stream_introduction_publication_tests.rs"]
mod publication;
#[path = "payload_staging_stream_introduction_remote_tests.rs"]
mod remote;
#[path = "payload_staging_stream_introduction_terminal_tests.rs"]
mod terminal;

struct Inputs {
    f: Setup,
    request: crate::CreateStreamUploadReq,
    upload: Option<crate::MultipartUploadRecord>,
    proof: BucketWriteReservationProof,
}

fn inputs(target: StagingTarget) -> Inputs {
    let (f, _) = unsettled_setup(target.clone(), false);
    let owner = fresh_capture::template(target);
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
    let upload = match &owner.subject.target {
        StagingTarget::UploadPart { upload_id, .. } => {
            Some(pg.get_multipart_upload(upload_id).unwrap())
        }
        _ => None,
    };
    let request = crate::CreateStreamUploadReq {
        session_id: owner.subject.id.attempt.clone(),
        bucket: owner.subject.bucket.clone(),
        key: owner.subject.key.clone(),
        target: match &owner.subject.target {
            StagingTarget::StreamPut => crate::StreamUploadTarget::PutObject,
            StagingTarget::UploadPart {
                upload_id,
                part_number,
                ..
            } => crate::StreamUploadTarget::UploadPart {
                upload_id: upload_id.clone(),
                part_number: *part_number,
            },
            _ => unreachable!(),
        },
        encryption: upload
            .as_ref()
            .map_or_else(crate::tests::metadata_only_test_encryption, |u| {
                u.encryption.clone()
            }),
    };
    drop(pg);
    Inputs {
        f,
        request,
        upload,
        proof: proof(&owner.subject, owner.subject.creation_operation()),
    }
}

impl Inputs {
    fn precondition(&self) -> CreateStreamUploadPrecondition<'_> {
        match &self.upload {
            Some(upload) => CreateStreamUploadPrecondition::UploadPart {
                expected_upload: upload,
            },
            None => CreateStreamUploadPrecondition::PutObject {
                expected_current: None,
            },
        }
    }
    fn observe(&self) -> impl PartialEq + std::fmt::Debug {
        let node = self.f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(self.f.context.id().pg_id().get()).unwrap();
        (
            introduction::state(&pg),
            complete_pending::observe(&pg),
            pg.conn.total_changes(),
        )
    }
}

#[test]
fn staging_stream_introduction_capture_is_exact_read_only_and_noncloneable() {
    trait NotClone<A> {
        fn check() {}
    }
    impl<T: ?Sized> NotClone<()> for T {}
    impl<T: Clone> NotClone<u8> for T {}
    let _ =
        <crate::node_runtime::pg_store::CapturedStreamIntroduction<'_, '_> as NotClone<_>>::check;
    let _ = <crate::node_runtime::engine::StreamIntroductionAuthority<'_, '_, '_> as NotClone<_>>::check;
    let _clock = crate::clock::test_time_override_guard(2_000);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        let admission = i.f.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                i.f.context.id().pg_id(),
                i.f.context.id().cluster_epoch(),
            )
            .unwrap();
        let section = route.lock_until(deadline()).unwrap();
        let before = i.observe();
        let expected = {
            let node = i.f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(section.pg_id().get()).unwrap();
            MetadataCommandEnvelope::new(i.f.context.id(), MetadataCommandPayload::CreateStreamUpload(Box::new(
                CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline_and_issuer(
                    i.request.clone(), pg.next_generation_id(&i.request.bucket, &i.request.key).unwrap(),
                    2_000, Some(50_000), i.proof.clone(), pg.stream_allocation_issuer(NodeId::new(4)).unwrap(),
                ))))
        };
        for _ in 0..2 {
            let captured = section
                .prepare_stream_introduction(&i.request, &i.precondition(), Some(50_000), &i.proof)
                .unwrap();
            assert_eq!(captured.id(), expected.id());
            captured.test_command(&expected);
            drop(captured);
            assert_eq!(i.observe(), before);
        }
    }
}

#[test]
fn staging_stream_introduction_rejects_crossed_proofs_and_targets_without_effects() {
    let _clock = crate::clock::test_time_override_guard(2_000);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        let admission = i.f.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                i.f.context.id().pg_id(),
                i.f.context.id().cluster_epoch(),
            )
            .unwrap();
        let section = route.lock_until(deadline()).unwrap();
        let before = i.observe();
        for case in 0..4 {
            let mut crossed = i.proof.clone();
            match case {
                0 => crossed.operation_kind = "other-operation".into(),
                1 => crossed.bucket = crate::tests::bucket_name("other-bucket"),
                2 => crossed.target_context = Some("other-key".into()),
                _ => {
                    crossed.cluster_epoch =
                        ClusterEpoch::new(i.proof.cluster_epoch.get() + 1).unwrap()
                }
            }
            let error = section
                .prepare_stream_introduction(&i.request, &i.precondition(), Some(50_000), &crossed)
                .err()
                .expect("crossed proof");
            assert!(
                error.to_string().contains("scoped subject/proof"),
                "{error}"
            );
        }
        let mut crossed = i.request.clone();
        crossed.target = match crossed.target {
            crate::StreamUploadTarget::PutObject => crate::StreamUploadTarget::UploadPart {
                upload_id: crate::tests::multipart_upload_id("other-upload"),
                part_number: 1,
            },
            crate::StreamUploadTarget::UploadPart { .. } => crate::StreamUploadTarget::PutObject,
        };
        // Keep the proof valid for the crossed target so the independent
        // target/precondition check, not the operation-kind check, rejects it.
        let mut target_proof = i.proof.clone();
        target_proof.operation_kind = match crossed.target {
            crate::StreamUploadTarget::PutObject => {
                crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            }
            crate::StreamUploadTarget::UploadPart { .. } => {
                crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
            }
        }
        .into();
        assert!(section
            .prepare_stream_introduction(&crossed, &i.precondition(), Some(50_000), &target_proof)
            .is_err());
        if let Some(upload) = &i.upload {
            let mut stale = upload.clone();
            stale.key = crate::tests::object_key("crossed");
            let error = section
                .prepare_stream_introduction(
                    &i.request,
                    &CreateStreamUploadPrecondition::UploadPart {
                        expected_upload: &stale,
                    },
                    None,
                    &i.proof,
                )
                .err()
                .expect("stale MPU");
            assert!(matches!(
                error,
                crate::node_runtime::pg_store::StreamIntroductionError::Metadata(
                    crate::MetadataError::NoSuchUpload { .. }
                )
            ));
            let mut crossed = i.request.clone();
            crossed.encryption = crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                2,
                [2; crate::SSE_S3_WRAP_NONCE_LEN],
                [3; crate::SSE_S3_WRAPPED_DEK_LEN],
                [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
            ));
            assert!(section
                .prepare_stream_introduction(&crossed, &i.precondition(), None, &i.proof)
                .is_err());
        }
        assert_eq!(i.observe(), before);
    }
}

#[test]
fn staging_stream_introduction_rejects_existing_attempt_or_pending_command() {
    let _clock = crate::clock::test_time_override_guard(2_000);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for applied in [false, true] {
            let i = inputs(target.clone());
            {
                let node = i.f.map.node(NodeId::new(4)).unwrap().test_node();
                let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
                if applied {
                    pg.apply_complete_metadata_command_and_record(
                        4,
                        &i.f.context.encode_command().unwrap(),
                        &topology(),
                    )
                    .unwrap();
                } else {
                    let bytes = i.f.context.encode_command().unwrap();
                    let context = ContextualCommand::decode_command(
                        bytes.bytes(),
                        bytes.checksum_crc64(),
                        &topology(),
                    )
                    .unwrap();
                    complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                }
            }
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let before = i.observe();
            let error = section
                .prepare_stream_introduction(&i.request, &i.precondition(), None, &i.proof)
                .err()
                .expect("occupied");
            if applied {
                assert!(
                    error.to_string().contains("cannot adopt existing attempt"),
                    "{error}"
                );
            }
            assert_eq!(i.observe(), before);
        }
    }
}

#[test]
fn staging_stream_introduction_expiry_during_capture_or_teardown_exports_nothing() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for boundary in ["before capture", "after snapshot"] {
            let clock = crate::clock::test_time_override_guard(2_000);
            let i = inputs(target.clone());
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let before = i.observe();
            let mut reached = false;
            let result = section.test_prepare_stream_introduction(
                &i.request,
                &i.precondition(),
                None,
                &i.proof,
                |point| {
                    if point == boundary {
                        reached = true;
                        clock.set(u64::MAX);
                    }
                },
            );
            assert!(reached);
            assert!(result.is_err());
            assert_eq!(i.observe(), before);
        }
    }
}

#[test]
fn staging_stream_introduction_authority_rejects_foreign_same_pg_store() {
    let i = inputs(StagingTarget::StreamPut);
    let admission = i.f.handle.admit_current_route().unwrap();
    let route = admission
        .embedded_publication_route(
            NodeId::new(4),
            i.f.context.id().pg_id(),
            i.f.context.id().cluster_epoch(),
        )
        .unwrap();
    let section = route.lock_until(deadline()).unwrap();
    let dir = test_util::tempdir();
    let foreign = PgStore::open(dir.path(), section.pg_id().get()).unwrap();
    let before = i.observe();
    let changes = foreign.conn.total_changes();
    assert!(section
        .test_stream_introduction_store_binding(&foreign)
        .is_err());
    assert_eq!(foreign.conn.total_changes(), changes);
    assert_eq!(i.observe(), before);
}

#[test]
fn staging_stream_introduction_rejects_independent_reservation_and_retired_issuer() {
    let _clock = crate::clock::test_time_override_guard(2_000);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for retired in [false, true] {
            let i = inputs(target.clone());
            {
                let node = i.f.map.node(NodeId::new(4)).unwrap().test_node();
                let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
                if retired {
                    drop(pg.begin_allocation_lifetime_replacement().unwrap());
                } else {
                    let generation = pg
                        .next_generation_id(&i.request.bucket, &i.request.key)
                        .unwrap();
                    pg.apply_reserve_object_generation_command(
                        &crate::metadata_command::ReserveObjectGenerationCommand::new(
                            i.request.bucket.clone(),
                            i.request.key.clone(),
                            i.request.session_id.clone(),
                            generation,
                            2_000,
                        ),
                    )
                    .unwrap();
                    pg.refresh_metadata_command_state_digest().unwrap();
                    pg.recover_complete_command_state(
                        PgStoreRecoveryContext::for_node(NodeId::new(4)),
                        &topology(),
                    )
                    .unwrap();
                }
            }
            let admission = i.f.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    i.f.context.id().pg_id(),
                    i.f.context.id().cluster_epoch(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let before = i.observe();
            let error = section
                .prepare_stream_introduction(&i.request, &i.precondition(), None, &i.proof)
                .err()
                .expect("no authority adoption");
            if retired {
                assert!(
                    matches!(
                        error,
                        crate::node_runtime::pg_store::StreamIntroductionError::Store(
                            StoreError::PgAllocationLifetimeUnavailable { .. }
                        )
                    ),
                    "{error}"
                );
            } else {
                assert!(
                    error.to_string().contains("cannot adopt existing attempt"),
                    "{error}"
                );
            }
            assert_eq!(i.observe(), before);
        }
    }
}
