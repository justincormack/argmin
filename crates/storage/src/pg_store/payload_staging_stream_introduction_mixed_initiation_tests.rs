// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Reservation-only metadata contenders preserve independent waiting custody.
use super::*;
use crate::traits::DurableBucketWriteReservationAcquire;
use crate::node_runtime::pg_store::payload_staging::tests::complete_publication::window_confirmation::direct_introduction::request::encryption::contender_drain::stream as encrypted_source;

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

enum ExpectedChange {
    Upload(Box<crate::MultipartUploadRecord>),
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
            Self::Marker { after, .. } => {
                let crate::StoredObject::DeleteMarker(marker) = after.as_ref() else {
                    unreachable!()
                };
                (&marker.key == key).then_some(after)
            }
            Self::Metadata { after, .. } => {
                let crate::StoredObject::Live(object) = after.as_ref() else {
                    unreachable!()
                };
                (&object.key == key).then_some(after)
            }
            Self::Upload(_) => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Initiation,
    Metadata,
    NumberedMarker,
    NullMarker,
    NullMarkerReplacement,
    MetadataPayload,
    NumberedMarkerPayload,
    MetadataMultipart,
    NumberedMarkerMultipart,
}

enum Physical {
    Standard(Box<encrypted_source::PublishedCiphertext>),
    Multipart(Box<encrypted_source::part_payload::completion_payload::PublishedMultipart>),
}
impl Physical {
    fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        match self {
            Self::Standard(p) => p.seed_remote_files(f),
            Self::Multipart(p) => p.seed_remote_files(f),
        }
    }
    fn require(&self, f: &fanout_mixed::Mixed) {
        match self {
            Self::Standard(p) => p.require(f),
            Self::Multipart(p) => p.require(f),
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
        first,
    );
    let physical = if multipart {
        Physical::Multipart(Box::new(
            encrypted_source::part_payload::completion_payload::published_multipart(&mut i.f, &key),
        ))
    } else {
        Physical::Standard(Box::new(encrypted_source::published_ciphertext(
            &mut i.f, &key,
        )))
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
        f: fanout_mixed::Mixed::from_settled_fixture(
            map,
            handle,
            context,
            [(first, tls), (first + 1, !tls)],
        ),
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
    let _clock = crate::clock::test_time_override_guard(
        crate::clock::current_time_millis().saturating_sub(1),
    );
    let request = crate::PutObjectReq::DeleteMarker(crate::PutDeleteMarkerReq {
        bucket: i.request.bucket.clone(),
        key: key.clone(),
        version_id: crate::VersionId::Null,
        owner: crate::OwnerIdentity::from_principal("previous-marker-owner"),
    });
    let mut expected = None;
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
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
            pg.get_object_version(&i.request.bucket, key, crate::VersionId::Null)
                .unwrap()
        );
        assert_eq!(
            pg.next_object_write_sequence(i.request.bucket.as_str(), key.as_str())
                .unwrap(),
            2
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

fn run_kind(fault: Fault, kind: Kind) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                let (i, physical) = if matches!(
                    kind,
                    Kind::MetadataPayload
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
                            Kind::MetadataMultipart | Kind::NumberedMarkerMultipart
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
                let id = i.f.context.id();
                let key = contender_key(&i.request.bucket, &i.request.key, id.pg_id(), first);
                assert_eq!(
                    topology().object_pg_for(&i.request.bucket, &key),
                    id.pg_id().get()
                );
                let (command, expected_change, proof) = if matches!(
                    kind,
                    Kind::NumberedMarker
                        | Kind::NullMarker
                        | Kind::NullMarkerReplacement
                        | Kind::NumberedMarkerPayload
                        | Kind::NumberedMarkerMultipart
                ) {
                    let replaced =
                        (kind == Kind::NullMarkerReplacement).then(|| seed_null_marker(&i, &key));
                    let retained = if physical.is_some() || (first == 2 && replaced.is_none()) {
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
                            Kind::NullMarker | Kind::NullMarkerReplacement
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
                                stale_payload: None,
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
                    let command = if physical.is_some() {
                        let crate::StoredObject::Live(row) = with_pg(&i, |pg| {
                            pg.get_object_meta(&i.request.bucket, &key).unwrap()
                        }) else {
                            unreachable!()
                        };
                        let mut proof = i.proof.clone();
                        proof.operation_kind = crate::metadata_command::PUT_OBJECT_METADATA_BUCKET_WRITE_OPERATION_KIND.into();
                        proof.target_context = Some(key.as_str().into());
                        MetadataCommandEnvelope::new(id, MetadataCommandPayload::PutObjectMetadata(Box::new(crate::metadata_command::PutObjectMetadataCommand::from_live_object_and_mutation(
                            row, crate::metadata_command::PutObjectMetadataMutation::PutAcl { acl_grants: Default::default(), public_read: true }, proof,
                        ))))
                    } else {
                        metadata_command(&i, i.request.bucket.clone(), key.clone())
                    };
                    let MetadataCommandPayload::PutObjectMetadata(update) = command.payload()
                    else {
                        unreachable!()
                    };
                    let mut update = update.as_ref().clone();
                    update.bucket_write_reservation.reservation_id =
                        "mixed-metadata-contender".into();
                    update.bucket_write_reservation.owner_token = "mixed-metadata-owner".into();
                    let proof = update.bucket_write_reservation.clone();
                    let before = with_pg(&i, |pg| {
                        pg.get_object_meta(&i.request.bucket, &key).unwrap()
                    });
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
                let context =
                    ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                assert!(context.permits_mixed_stream_introduction_contender(&i.proof));
                assert!(!context.permits_mixed_stream_introduction_contender(&proof));
                let mut renewed = proof.clone();
                renewed.lease_deadline += 1;
                assert!(!context.permits_mixed_stream_introduction_contender(&renewed));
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
                            assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                            assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(slot_count(&i), u64::from(!matches!(fault, Fault::RetirementReply | Fault::Reinspection)));
                        if let Some(physical) = &physical { physical.require(&i.f); }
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
                    if let Some(physical) = &physical { physical.require(&i.f); }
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
                        assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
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
                        Err::<(), _>("waiting initiation decision declines")
                    }).unwrap();
                    assert!(matches!(result, Err("waiting initiation decision declines")));
                    assert_eq!(decisions, 1);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), expected);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline);
                if let Some(physical) = &physical {
                    physical.require(&i.f);
                }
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
    assert!(!context.permits_mixed_stream_introduction_contender(&i.proof));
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
