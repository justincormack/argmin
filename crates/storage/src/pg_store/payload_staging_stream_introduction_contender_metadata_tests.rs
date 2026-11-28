// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only contenders. No physical payload is fabricated or deleted.
use super::*;
use crate::metadata_command::{
    CreateMultipartUploadCommand, PutObjectMetadataCommand, PutObjectMetadataMutation,
    ReserveObjectVersionCommand, CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
    PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_runtime::pg_store::CompleteTerminalHandoff;
use crate::traits::DurableBucketWriteReservationAcquire;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Version,
    CreateMultipart,
    Metadata,
}

fn seed_object(i: &Inputs) {
    let request = crate::PutLiveObjectReq {
        bucket: i.request.bucket.clone(),
        key: i.request.key.clone(),
        version_id: crate::VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: Default::default(),
        public_read: false,
        generation_id: GenerationId::new(7).unwrap(),
        size: 0,
        etag: crate::ObjectEtag::single_part(42),
        ec: fresh_capture::template(StagingTarget::StreamPut).windows[0]
            .geometry
            .ec,
        layout: crate::ObjectLayout::Standard,
        tags: None,
        metadata_blob: None,
        system_metadata_blob: None,
        object_lock: Default::default(),
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    for member in 0..5 {
        let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        pg.put_object_with_segments(&request, &[]).unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

fn command(i: &Inputs, case: Case, proof: &BucketWriteReservationProof) -> MetadataCommandEnvelope {
    installation::with_pg(i, |pg| {
        let payload = match case {
            Case::Version => {
                MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                    i.request.bucket.clone(),
                    i.request.key.clone(),
                    crate::VersionId::from_u64(17),
                ))
            }
            Case::CreateMultipart => MetadataCommandPayload::CreateMultipartUpload(Box::new(
                CreateMultipartUploadCommand::from_request_with_bucket_write_reservation_for_test(
                    crate::CreateMultipartUploadReq {
                        upload_id: crate::tests::multipart_upload_id("introduction-contender"),
                        bucket: i.request.bucket.clone(),
                        key: i.request.key.clone(),
                        tags: None,
                        metadata_blob: Default::default(),
                        system_metadata_blob: Default::default(),
                        initiator: crate::OwnerIdentity::from_principal("owner"),
                        owner: crate::OwnerIdentity::from_principal("owner"),
                        acl_grants: Default::default(),
                        public_read: false,
                        object_lock: Default::default(),
                        checksum: None,
                        encryption: crate::tests::metadata_only_test_encryption(),
                    },
                    pg.next_generation_id(&i.request.bucket, &i.request.key)
                        .unwrap(),
                    None,
                    crate::clock::current_time_millis(),
                    proof.clone(),
                ),
            )),
            Case::Metadata => {
                let crate::StoredObject::Live(stored) = pg
                    .get_object_meta(&i.request.bucket, &i.request.key)
                    .unwrap()
                else {
                    panic!("live metadata fixture")
                };
                MetadataCommandPayload::PutObjectMetadata(Box::new(
                    PutObjectMetadataCommand::from_live_object_and_mutation(
                        stored,
                        PutObjectMetadataMutation::PutAcl {
                            acl_grants: Default::default(),
                            public_read: true,
                        },
                        proof.clone(),
                    ),
                ))
            }
        };
        MetadataCommandEnvelope::new(i.f.context.id(), payload)
    })
}

fn proof_for(i: &Inputs, case: Case) -> BucketWriteReservationProof {
    let mut proof = i.proof.clone();
    proof.reservation_id = "metadata-contender".into();
    proof.operation_kind = match case {
        Case::CreateMultipart => CREATE_MULTIPART_UPLOAD_BUCKET_WRITE_OPERATION_KIND,
        Case::Metadata => PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND,
        Case::Version => "unused-version-proof",
    }
    .into();
    proof
}

fn seed_proof(i: &Inputs, proof: &BucketWriteReservationProof) {
    for member in 0..5 {
        let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        let record = pg
            .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
                name: &proof.bucket,
                reservation_id: &proof.reservation_id,
                owner_token: &proof.owner_token,
                cluster_epoch: proof.cluster_epoch,
                operation_kind: &proof.operation_kind,
                created_at: proof.created_at,
                lease_deadline: proof.lease_deadline,
                target_context: proof.target_context.as_deref(),
            })
            .unwrap();
        assert!(proof.matches_record(&record));
    }
}

fn install_command(i: &Inputs, command: MetadataCommandEnvelope) {
    let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
    installation::with_pg(i, |pg| {
        complete_pending::install(&mut context.into_submission(), pg).unwrap();
    });
}

fn assert_visible(i: &Inputs, case: Case) {
    for member in 0..5 {
        let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            i.f.context.id().log_index().get()
        );
        match case {
            Case::Version => assert_eq!(
                pg.next_version_id(&i.request.bucket, &i.request.key)
                    .unwrap(),
                crate::VersionId::from_u64(18)
            ),
            Case::CreateMultipart => {
                let upload = pg
                    .get_multipart_upload(&crate::tests::multipart_upload_id(
                        "introduction-contender",
                    ))
                    .unwrap();
                assert_eq!(
                    (&upload.bucket, &upload.key),
                    (&i.request.bucket, &i.request.key)
                );
            }
            Case::Metadata => assert!(
                matches!(pg.get_object_meta(&i.request.bucket, &i.request.key).unwrap(), crate::StoredObject::Live(stored) if stored.public_read)
            ),
        }
        if let Some(upload) = &i.upload {
            assert_eq!(
                pg.get_multipart_upload(&upload.upload_id).unwrap(),
                *upload,
                "waiting upload changed"
            );
        }
    }
}

fn run(case: Case) {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for fault in ["none", "application", "lost-release", "retirement"] {
            if case == Case::Version && fault == "lost-release" {
                continue;
            }
            let i = inputs(target.clone());
            if case == Case::Metadata {
                seed_object(&i);
            }
            seed(&i);
            let baseline = reservations(&i);
            let proof = proof_for(&i, case);
            if case != Case::Version {
                seed_proof(&i, &proof);
            }
            let command = command(&i, case, &proof);
            if case != Case::Version {
                let context =
                    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
                        .unwrap();
                // Isolate stable proof identity from command-class validation:
                // the very same valid command accepts an independent waiting
                // proof but rejects its own, even after lease renewal.
                assert!(context.permits_stream_introduction_contender(&i.proof));
                assert!(!context.permits_stream_introduction_contender(&proof));
                let mut renewed = proof.clone();
                renewed.lease_deadline += 1;
                assert!(!context.permits_stream_introduction_contender(&renewed));
            }
            install_command(&i, command);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission.embedded_publication_route(NodeId::new(4), i.f.context.id().pg_id(), i.f.context.id().cluster_epoch()).unwrap();
                let section = route.lock_until(deadline()).unwrap();
                let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                let held = reservations(&i);
                let expected: Vec<_> = held.iter().filter(|r| case == Case::Version || !proof.matches_record(r)).cloned().collect();
                let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{case:?}: {}", e.error()));
                let mut applications = 0;
                let result = if fault == "lost-release" {
                    CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded())
                } else {
                    drain.test_finish(|stage, point| {
                        if (stage, point) == ("application", "after-commit") { applications += 1; }
                        if (fault == "application" && (stage, point) == ("application", "after-commit") && applications == 1)
                            || (fault == "retirement" && (stage, point) == ("retirement", "before-delete")) {
                            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "metadata introduction contender fault" });
                        }
                        if case == Case::Version { assert_ne!(stage, "release", "no proof for version reservation"); }
                        Ok(())
                    })
                };
                let ready = if fault == "none" { result.unwrap_or_else(|e| panic!("{case:?}: {}", e.error())) } else {
                    let failure = result.err().expect("injected failure reached");
                    if fault == "application" { assert_eq!(reservations(&i), held); } else { assert_eq!(reservations(&i), expected); }
                    installation::with_pg(&i, |pg| assert_eq!(pg.conn.query_row("SELECT count(*) FROM metadata_command_pending_slot", [], |r| r.get::<_, u64>(0)).unwrap(), 1));
                    failure.test_retry(|stage, _| {
                        if fault != "application" { assert!(!matches!(stage, "marker" | "application"), "confirmed cohort repeated"); }
                        if fault == "retirement" || case == Case::Version { assert_ne!(stage, "release"); }
                        Ok(())
                    }).unwrap_or_else(|e| panic!("{case:?}/{fault}: {}", e.error()))
                };
                assert_visible(&i, case);
                assert_eq!(reservations(&i), expected);
                assert!(expected.iter().any(|r| waiting.matches_record(r)));
                let before = i.observe();
                let rejected = ready.prepare_if(None, |snapshot| {
                    match snapshot {
                        Snapshot::PutObject { current } => match case {
                            Case::Metadata => assert!(matches!(current, Some(crate::StoredObject::Live(stored)) if stored.public_read)),
                            Case::Version | Case::CreateMultipart => assert!(current.is_none()),
                        },
                        Snapshot::UploadPart { upload, .. } => assert_eq!(Some(upload), i.upload.as_ref()),
                    }
                    Err::<(), _>("fresh decision rejects")
                }).unwrap();
                assert!(matches!(rejected, Err("fresh decision rejects")));
                assert_eq!(i.observe(), before);
                assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                Ok::<_, String>(())
            }).unwrap().unwrap();
            assert_eq!(reservations(&i), baseline);
        }
    }
}

#[test]
fn staging_stream_introduction_contender_metadata_version_reservation() {
    run(Case::Version);
}
#[test]
fn staging_stream_introduction_contender_metadata_multipart_creation() {
    run(Case::CreateMultipart);
}
#[test]
fn staging_stream_introduction_contender_metadata_object_update() {
    run(Case::Metadata);
}

#[test]
fn staging_stream_introduction_contender_metadata_rejects_crossed_proof_before_marker() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for case in [Case::CreateMultipart, Case::Metadata] {
            for crossed in ["operation", "bucket", "key"] {
                let i = inputs(target.clone());
                if case == Case::Metadata {
                    seed_object(&i);
                }
                seed(&i);
                let mut proof = proof_for(&i, case);
                match crossed {
                    "operation" => proof.operation_kind = "wrong-operation".into(),
                    "bucket" => proof.bucket = crate::tests::bucket_name("wrong-bucket"),
                    "key" => proof.target_context = Some("wrong-key".into()),
                    _ => unreachable!(),
                }
                install_command(&i, command(&i, case, &proof));
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission
                        .embedded_publication_route(
                            NodeId::new(4),
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let before = i.observe();
                    let proofs = reservations(&i);
                    let captured = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap();
                    let failure = captured.into_drain().err().expect("crossed proof");
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("integrated work and independent custody"));
                    drop(failure);
                    assert_eq!(i.observe(), before);
                    assert_eq!(reservations(&i), proofs);
                    Ok::<_, String>(())
                })
                .unwrap()
                .unwrap();
            }
        }
    }
}
