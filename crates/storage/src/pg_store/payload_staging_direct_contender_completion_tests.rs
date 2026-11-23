// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real encrypted MPU completion in the waiting PUT's one-contender driver.
//! Physical seeding and command assembly are owner-local fixtures, not a live
//! multipart frontend. Retirement transfers responsibility; it deletes no data.
use super::*;

struct CompletedUpload {
    command: MetadataCommandEnvelope,
    selected: Vec<Part>,
    owners: Vec<StagingOwnerRecord>,
    physical: Vec<Vec<(Vec<u8>, u64, u64)>>,
    wrap_context: Vec<u8>,
}

fn prepare_completion(f: &Setup, count: usize) -> CompletedUpload {
    let mut selected = Vec::new();
    let mut owners = Vec::new();
    let mut physical = Vec::new();
    for number in [3, 7, 11] {
        let staged = stage_attempt(f, count, &format!("complete-{number}"), number);
        let part = finish_attempt(f, staged);
        let context =
            ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
        publish(f, &context);
        read_part(f, &part); // provisional DEK and real ciphertext before completion
        owners.push(load_owner(f, &part.owner));
        physical.push(physical_evidence(f, &part.owner, count));
        if number != 7 {
            selected.push(part);
        }
    }
    // One unfinalized replacement of a selected part and an empty attempt.
    for (number, segments) in [(3, count), (15, 0)] {
        let staged = stage_attempt(f, segments, &format!("unfinished-{number}"), number);
        physical.push(physical_evidence(f, &staged.owner, segments));
        owners.push(staged.owner);
    }
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let (command, wrap_context) = {
        let pg = node.get_pg(owners[0].subject.object_pg.get()).unwrap();
        let raw = completion::command(&pg, &owners[0], crate::VersionId::Null);
        let id = next_id(&pg);
        let mut payload = raw.payload().clone();
        let MetadataCommandPayload::CommitMultipartObject(commit) = &mut payload else {
            unreachable!()
        };
        let upload = pg.get_multipart_upload(&commit.upload_id).unwrap();
        assert_eq!(
            upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
        assert_eq!(crypto.encryption, upload.encryption);
        let subject = ObjectEncryptionSubject::standard_object(
            owners[0].subject.bucket_incarnation,
            &upload.bucket,
            &upload.key,
            upload.object_generation_id,
            &upload.encryption,
        );
        let wrap_context = subject.dek_wrap_subject().aead_context().to_vec();
        // Replace the metadata-only builder's synthetic wrap with the real DEK.
        commit.object.encryption = crypto.committed_encryption(&subject);
        let part_etags = commit
            .parts
            .iter()
            .flat_map(|part| part.etag.iter().copied())
            .collect::<Vec<_>>();
        commit.object.etag = crate::ObjectEtag::multipart(
            checksum::crc64::checksum(&part_etags).to_be_bytes(),
            commit.parts.len() as u32,
        );
        commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        assert_eq!(
            commit
                .parts
                .iter()
                .map(|p| p.part_number)
                .collect::<Vec<_>>(),
            [3, 11]
        );
        assert_eq!(commit.omitted_parts.len(), 1);
        assert_eq!(commit.omitted_parts[0].part_number, 7);
        assert_eq!(commit.stream_uploads.len(), 2);
        assert_eq!(commit.selected_streaming_segments.len(), count * 2);
        assert_eq!(commit.omitted_streaming_segments.len(), count);
        assert_eq!(commit.stream_upload_segments.len(), count);
        (MetadataCommandEnvelope::new(id, payload), wrap_context)
    };
    acquire(f, &completion::payload(&command).bucket_write_reservation);
    {
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    }
    CompletedUpload {
        command,
        selected,
        owners,
        physical,
        wrap_context,
    }
}

fn assert_completed(f: &Setup, upload: &CompletedUpload) {
    let command = completion::payload(&upload.command);
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        completion::assert_complete(&pg, &upload.command, &upload.owners);
        let StoredObject::Live(object) = pg
            .get_object_version(
                &command.object.bucket,
                &command.object.key,
                command.object.version_id,
            )
            .unwrap()
        else {
            panic!("completed object must be visible")
        };
        assert_eq!(
            object.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ObjectSubjectV2
        );
        let mut plaintext = Vec::new();
        let mut part_etags = Vec::new();
        for part in &upload.selected {
            let MetadataCommandPayload::CommitStreamPart(part_command) = part.command.payload()
            else {
                unreachable!()
            };
            let manifest = pg
                .get_multipart_part_segments(
                    &object.bucket,
                    &object.key,
                    object.version_id,
                    part_command.part.part_number,
                )
                .unwrap();
            assert_eq!(manifest.len(), part.segments.len());
            let start = plaintext.len();
            for (segment, crypto) in manifest.iter().zip(&part.segments) {
                let window = &part.owner.windows[segment.segment_index as usize];
                assert_eq!(segment.segment_okh, window.segment_hash);
                assert_eq!(segment.segment_vid, window.start);
                assert_eq!(segment.segment_crc64, crypto.storage_crc64);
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
                                segment.data_pg_id,
                                &crate::ShardKey::new(
                                    &segment.segment_okh,
                                    segment.segment_vid.get(),
                                    index as u8,
                                ),
                            )
                            .unwrap()
                    })
                    .collect::<Vec<_>>();
                bytes.truncate(crypto.storage_bytes.len());
                assert_eq!(bytes, crypto.storage_bytes);
                let opened =
                    crypto.open_committed_payload(&object.encryption, &upload.wrap_context, &bytes);
                assert_eq!(opened, b"data");
                plaintext.extend(opened);
            }
            let crc = checksum::crc64::checksum(&plaintext[start..]);
            assert_eq!(crc, part_command.part.payload_crc64);
            assert_eq!(part_command.part.etag, crc.to_be_bytes());
            part_etags.extend(crc.to_be_bytes());
        }
        assert_eq!(
            plaintext,
            b"data".repeat(command.selected_streaming_segments.len())
        );
        assert_eq!(plaintext.len() as u64, object.size);
        assert_eq!(
            object.etag,
            crate::ObjectEtag::multipart(
                checksum::crc64::checksum(&part_etags).to_be_bytes(),
                upload.selected.len() as u32,
            )
        );
        snapshot.finish().unwrap();
    }
    for (owner, before) in upload.owners.iter().zip(&upload.physical) {
        assert_eq!(
            physical_evidence(f, owner, owner.windows.len() - 1),
            *before,
            "selected, omitted and unfinished files/acks all survive slot retirement"
        );
    }
}

#[test]
fn staging_direct_contender_completion_reinspects_encrypted_winner_and_retains_all_cleanup() {
    for count in [0, 2] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let upload = prepare_completion(&f, count);
            assert_eq!(completion::payload(&upload.command).object.key, waiting.subject.key);
            let etag = completion::payload(&upload.command).object.etag.format();
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
                decisions.set(decisions.get() + 1);
                assert_eq!(snapshot.existing_etag.as_deref(), Some(etag.as_str()));
                Err::<(), _>("conditional loser after multipart winner")
            });
            let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection().expect_err("only completion contender finished");
            assert_eq!(decisions.get(), 0);
            assert_completed(&f, &upload);
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            let before = members(&f);
            let failure = request.advance_embedded(&section).err().expect("must reinspect completion before evaluating our condition");
            assert_eq!(failure.request_error(), Some(&"conditional loser after multipart winner"));
            assert!(failure.storage_error().is_none());
            assert_eq!(decisions.get(), 1);
            drop(failure);
            assert_eq!(members(&f), before, "rejected waiting PUT cannot publish over the winner");
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_completed(&f, &upload);
        });
    }
}

#[test]
fn staging_direct_contender_completion_lost_terminal_replies_preserve_payload_and_custody() {
    for loss in ["release", "retirement"] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let upload = prepare_completion(&f, 2);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let capture = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(capture.contender_id(), Some(upload.command.id()));
            let mut drain = capture.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), expected.map(NodeId::new));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            assert_completed(&f, &upload);
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section).expect_err("completion proof still owed");
            if loss == "release" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                terminal.retire_embedded(&section).expect_err("release remains unconfirmed");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            if loss == "retirement" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" {
                        return Err(StoreError::OperationDeadlineExceeded { context: "completion retirement reply lost" });
                    }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("uncertain removal retains both commands").into_writer();
            }
            assert_completed(&f, &upload);
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_attempts(), attempts);
            assert_eq!(ready.test_terminal_bounds(), bounds);
            let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            let etag = completion::payload(&upload.command).object.etag.format();
            assert_eq!(inspected.auth_snapshot().existing_etag.as_deref(), Some(etag.as_str()));
            drop(inspected);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_completed(&f, &upload);
        });
    }
}
