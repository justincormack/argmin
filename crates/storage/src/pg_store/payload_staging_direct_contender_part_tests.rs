// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real encrypted first-part contender. Physical seeding is owner-local fixture
//! setup, not activation of the streamed frontend or replacement cleanup.
use super::*;

#[path = "payload_staging_direct_contender_finalizer_tests.rs"]
mod finalizer;

#[path = "payload_staging_direct_contender_completion_tests.rs"]
mod completion_payload;

#[path = "payload_staging_direct_contender_multipart_abort_tests.rs"]
mod abort_payload;

struct Part {
    owner: StagingOwnerRecord,
    command: MetadataCommandEnvelope,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
}

fn template() -> StagingOwnerRecord {
    let mut owner = fixture(StagingTarget::DirectPut);
    owner.subject.target = multipart_target();
    owner.subject.id.attempt = crate::tests::stream_session_id("part-contender");
    owner
}

fn seed(f: &Setup) {
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        let mut owner = template();
        assert_eq!(owner.subject.object_pg, f.context.id().pg_id());
        let generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
        assert_eq!(
            crypto.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        introduction::seed_upload_with_encryption(&pg, &mut owner, crypto.encryption);
        let StagingTarget::UploadPart {
            upload_generation, ..
        } = owner.subject.target
        else {
            unreachable!()
        };
        assert_eq!(upload_generation, generation);
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

fn acquire(f: &Setup, proof: &BucketWriteReservationProof) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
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

fn prepare(f: &Setup, count: usize) -> Part {
    let part = prepare_attempt(f, count, "part-contender");
    let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
        unreachable!()
    };
    assert!(command.existing_part.is_none());
    assert!(command.displaced_segments.is_empty());
    part
}

fn prepare_attempt(f: &Setup, count: usize, attempt: &str) -> Part {
    finish_attempt(f, stage_attempt(f, count, attempt, 3))
}

struct StagedPart {
    owner: StagingOwnerRecord,
    segments: Vec<crate::tests::SseS3SegmentTestFixture>,
}

fn stage_attempt(f: &Setup, count: usize, attempt: &str, number: u32) -> StagedPart {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let mut owner = template();
    owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
    let StagingTarget::UploadPart { part_number, .. } = &mut owner.subject.target else {
        unreachable!()
    };
    *part_number = number;
    let (context, upload) = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            ..
        } = &mut owner.subject.target
        else {
            unreachable!()
        };
        let upload = pg.get_multipart_upload(upload_id).unwrap();
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        *upload_generation = upload.object_generation_id;
        owner.subject.payload_generation = pg
            .next_generation_id(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
        owner.subject.id.introduction = next_id(&pg);
        let raw = introduction::command(&owner);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CreateStreamUpload(create) = &mut payload else {
            unreachable!()
        };
        create.session.encryption = upload.encryption.clone();
        let command = MetadataCommandEnvelope::new(raw.id(), payload);
        (
            ContextualCommand::from_described(candidate::capture(&pg, &owner, command, false)),
            upload,
        )
    };
    let creation = proof(&owner.subject, owner.subject.creation_operation());
    acquire(f, &creation);
    publish(f, &context);
    assert!(!reservations(f, &creation.bucket)
        .iter()
        .any(|r| r.reservation_id == creation.reservation_id));
    owner = load_owner(f, &owner);
    let StagingTarget::UploadPart { part_number, .. } = owner.subject.target else {
        unreachable!()
    };
    let mut segments = Vec::new();
    for index in 0..count {
        let mut crypto = crate::tests::sse_s3_multipart_segment_test_fixture(
            b"data",
            part_number as u16,
            index as u32,
        );
        assert_eq!(crypto.encryption, upload.encryption);
        let subject = crate::SegmentEncryptionSubject::multipart_part(
            ObjectEncryptionSubject::standard_object(
                owner.subject.bucket_incarnation,
                &owner.subject.bucket,
                &owner.subject.key,
                upload.object_generation_id,
                &upload.encryption,
            ),
            &upload.upload_id,
            part_number,
            owner.subject.payload_generation,
            index as u32,
            4,
        );
        crypto.encrypt_multipart_segment_for_subject(
            &subject,
            &upload.upload_id,
            part_number,
            owner.subject.payload_generation,
            index as u32,
            b"data",
        );
        owner = append_ciphertext(f, owner, &crypto);
        segments.push(crypto);
    }
    StagedPart { owner, segments }
}

fn finish_attempt(f: &Setup, staged: StagedPart) -> Part {
    let StagedPart { owner, segments } = staged;
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let command = {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let raw = part::command(&pg, &owner);
        let id = next_id(&pg);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(commit) = &mut payload else {
            unreachable!()
        };
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        commit.part.etag = commit.part.payload_crc64.to_be_bytes().to_vec();
        if commit.segments.is_empty() {
            commit.part.placement_cluster_epoch = id.cluster_epoch();
        }
        MetadataCommandEnvelope::new(id, payload)
    };
    acquire(
        f,
        command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap(),
    );
    {
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    }
    Part {
        owner,
        command,
        segments,
    }
}

#[test]
fn staging_direct_contender_part_replacement_retains_encrypted_old_and_new_payloads() {
    for (old_count, new_count) in [(0, 2), (2, 0), (2, 2)] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let old = prepare(&f, old_count);
            let context = ContextualCommand::decode_field(old.command.clone(), &[1, 0, 0], &topology()).unwrap();
            publish(&f, &context);
            read_part(&f, &old);
            let old_retained = load_owner(&f, &old.owner);
            let old_files = physical_evidence(&f, &old.owner, old_count);
            let new = prepare_attempt(&f, new_count, "replaced-part");
            let MetadataCommandPayload::CommitStreamPart(command) = new.command.payload() else { unreachable!() };
            assert_eq!(command.existing_part.as_ref().unwrap().part_vid, old.owner.subject.payload_generation);
            assert_eq!(command.displaced_segments.len(), old_count);
            assert_eq!(command.part.generation, 1);
            assert_ne!(new.owner.subject.payload_generation, old.owner.subject.payload_generation);
            let new_files = physical_evidence(&f, &new.owner, new_count);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
                decisions.set(decisions.get() + 1);
                assert!(snapshot.existing_etag.is_none(), "part replacement is not an object winner");
                Err::<(), _>("stop after replacement reinspection")
            });
            let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error())).into_outcome_or_reinspection().expect_err("only the contender completed");
            assert_eq!(decisions.get(), 0);
            read_part(&f, &new);
            let mut expected_old = old_retained;
            expected_old.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            expected_old.references.clear();
            for member in 0..5 {
                let pg = f.map.node(NodeId::new(member)).unwrap().test_node().get_pg(waiting.subject.object_pg.get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                assert_eq!(append::load(&pg, &old.owner), expected_old);
                snapshot.finish().unwrap();
            }
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            assert_eq!(physical_evidence(&f, &old.owner, old_count), old_files, "retirement is a durable handoff, not deletion");
            assert_eq!(physical_evidence(&f, &new.owner, new_count), new_files);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            let failure = request.advance_embedded(&section).err().expect("original callback after winner inspection");
            assert_eq!(failure.request_error(), Some(&"stop after replacement reinspection"));
            assert_eq!(decisions.get(), 1);
        });
    }
}

fn read_part(f: &Setup, part: &Part) {
    let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
        unreachable!()
    };
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(part.owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let upload = pg.get_multipart_upload(&command.upload.upload_id).unwrap();
        assert_eq!(upload, command.upload);
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        assert_eq!(
            pg.get_multipart_part(&upload.upload_id, command.part.part_number)
                .unwrap(),
            command.part
        );
        assert_eq!(
            pg.get_multipart_part_segments_for_upload_part(
                &command.bucket,
                &command.key,
                &upload.upload_id,
                command.part.part_number
            )
            .unwrap(),
            command.segments
        );
        assert!(matches!(
            pg.get_stream_upload(&command.session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        let retained = append::load(&pg, &part.owner);
        assert_eq!(retained.lifecycle, StagingLifecycle::Published);
        assert_eq!(retained.subject, part.owner.subject);
        assert_eq!(retained.windows, part.owner.windows);
        assert_eq!(retained.resources.creation, part.owner.resources.creation);
        assert_eq!(retained.references.len(), part.segments.len());
        assert_eq!(
            retained.resources.finalization,
            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                &command.bucket_write_reservation,
                PgId::new(topology().bucket_pg_for(&command.bucket))
            ))
        );
        for (window, crypto) in part.owner.windows.iter().zip(&part.segments) {
            let mut bytes = window
                .participants
                .files
                .iter()
                .enumerate()
                .take(usize::from(window.geometry.ec.k))
                .flat_map(|(index, member)| {
                    f.map
                        .node(*member)
                        .unwrap()
                        .test_node()
                        .read_shard_file(
                            window.participants.data_pg.get(),
                            &crate::ShardKey::new(
                                &window.segment_hash,
                                window.start.get(),
                                index as u8,
                            ),
                        )
                        .unwrap()
                })
                .collect::<Vec<_>>();
            bytes.truncate(crypto.storage_bytes.len());
            assert_eq!(bytes, crypto.storage_bytes);
            assert_eq!(
                crypto.open_provisional_payload(&upload.encryption, &bytes),
                b"data"
            );
        }
        snapshot.finish().unwrap();
    }
}

#[test]
fn staging_direct_contender_first_part_preserves_encrypted_payloads_and_exact_release() {
    for case in ["two-segments", "empty", "lost-release", "lost-retirement"] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let part = prepare(&f, if case == "empty" { 0 } else { 2 });
            assert_eq!(part.owner.subject.key, waiting.subject.key);
            assert_ne!(part.owner.subject.payload_generation, waiting.subject.payload_generation);
            let part_files = physical_evidence(&f, &part.owner, part.segments.len());
            assert_eq!(reservations(&f, &waiting.subject.bucket).len(), original_reservations.len() + 1);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let captured = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            let mut drain = captured.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.id(), part.command.id());
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), expected.map(NodeId::new));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            read_part(&f, &part);
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section).expect_err("finalization proof still owed");
            if case == "lost-release" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                terminal.retire_embedded(&section).expect_err("release unconfirmed");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            if case == "lost-retirement" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" { return Err(StoreError::OperationDeadlineExceeded { context: "first-part retirement reply lost" }); }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("retain uncertain custody").into_writer();
            }
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(ready.test_attempts(), attempts);
            let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(inspected.auth_snapshot().existing_etag.is_none(), "part publication is not an object winner");
            let before = members(&f);
            let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
            let _prepared = inspected.prepare_terminal_embedded(&section, &input).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(members(&f), before);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_eq!(physical_evidence(&f, &part.owner, part.segments.len()), part_files);
            read_part(&f, &part);
        });
    }
}
