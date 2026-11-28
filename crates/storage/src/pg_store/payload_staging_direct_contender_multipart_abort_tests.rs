// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-MPU abort through the encrypted PUT contender driver. Owner-local
//! setup writes real provisional-MPU ciphertext; abort retires the command,
//! never the retained owners, their files or their acknowledgements.
use super::*;

#[path = "payload_staging_stream_introduction_multipart_abort_tests.rs"]
mod introduction;

struct AbortedUpload {
    command: MetadataCommandEnvelope,
    attempts: Vec<StagedPart>,
    physical: Vec<Vec<(Vec<u8>, u64, u64)>>,
}

fn payload(
    command: &MetadataCommandEnvelope,
) -> &crate::metadata_command::AbortMultipartUploadCommand {
    let MetadataCommandPayload::AbortMultipartUpload(abort) = command.payload() else {
        unreachable!()
    };
    abort
}

fn prepare_abort(f: &Setup, count: usize) -> AbortedUpload {
    let mut attempts = Vec::new();
    for number in [3, 7] {
        let staged = stage_attempt(f, count, &format!("abort-part-{number}"), number);
        let part = finish_attempt(f, staged);
        let context =
            ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
        publish(f, &context);
        read_part(f, &part);
        attempts.push(StagedPart {
            owner: load_owner(f, &part.owner),
            segments: part.segments,
        });
    }
    // An unfinished replacement, an empty session, and a previously closed
    // attempt all retain separate physical generations and cleanup obligations.
    for (number, segments) in [(3, count), (15, 0), (20, count)] {
        let mut staged = stage_attempt(f, segments, &format!("abort-open-{number}"), number);
        if number == 20 {
            let context = {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(staged.owner.subject.object_pg.get())
                    .unwrap();
                let command = close::command(&pg, &staged.owner);
                ContextualCommand::decode_field(
                    MetadataCommandEnvelope::new(next_id(&pg), command.payload().clone()),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap()
            };
            publish(f, &context);
            staged.owner = load_owner(f, &staged.owner);
            assert_eq!(
                staged.owner.lifecycle,
                StagingLifecycle::Retiring(StagingRetirement::Unpublished)
            );
        }
        attempts.push(staged);
    }
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let command = {
        let pg = node
            .get_pg(attempts[0].owner.subject.object_pg.get())
            .unwrap();
        let raw = abort::command(&pg, &attempts[0].owner);
        let id = next_id(&pg);
        let mut body = raw.payload().clone();
        let MetadataCommandPayload::AbortMultipartUpload(abort) = &mut body else {
            unreachable!()
        };
        abort.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        assert_eq!(
            abort
                .cleanup
                .parts
                .iter()
                .map(|p| p.part_number)
                .collect::<Vec<_>>(),
            [3, 7]
        );
        assert_eq!(abort.cleanup.streaming_segments.len(), count * 2);
        assert_eq!(
            abort.cleanup.stream_uploads.len(),
            2,
            "closed attempt is not a live session"
        );
        assert_eq!(abort.cleanup.stream_upload_segments.len(), count);
        assert_eq!(
            abort.cleanup.upload.encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        MetadataCommandEnvelope::new(id, body)
    };
    acquire(f, &payload(&command).bucket_write_reservation);
    {
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        let context =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    }
    let physical = attempts
        .iter()
        .map(|part| physical_evidence(f, &part.owner, part.segments.len()))
        .collect();
    let upload = AbortedUpload {
        command,
        attempts,
        physical,
    };
    assert_payloads_retained(f, &upload);
    upload
}

fn assert_payloads_retained(f: &Setup, upload: &AbortedUpload) {
    let encryption = &payload(&upload.command).cleanup.upload.encryption;
    for (part, expected) in upload.attempts.iter().zip(&upload.physical) {
        assert_eq!(part.owner.windows.len(), part.segments.len() + 1);
        assert_eq!(
            physical_evidence(f, &part.owner, part.segments.len()),
            *expected,
            "abort cannot delete files or acknowledgements while transferring custody"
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
            assert_eq!(crypto.open_provisional_payload(encryption, &bytes), b"data");
        }
    }
}

fn assert_aborted(f: &Setup, upload: &AbortedUpload) {
    let owners = upload
        .attempts
        .iter()
        .map(|part| part.owner.clone())
        .collect::<Vec<_>>();
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(upload.command.id().pg_id().get())
            .unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        abort::assert_aborted(&pg, &upload.command, &owners);
        assert!(
            matches!(
                pg.get_object_version(
                    &owners[0].subject.bucket,
                    &owners[0].subject.key,
                    crate::VersionId::Null
                ),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "abort must not publish an object"
        );
        snapshot.finish().unwrap();
    }
    assert_payloads_retained(f, upload);
}

#[test]
fn staging_direct_contender_multipart_abort_yields_before_reinspection_and_retains_every_attempt() {
    for count in [0, 2] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let upload = prepare_abort(&f, count);
            assert_eq!(payload(&upload.command).key, waiting.subject.key);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let decisions = std::cell::Cell::new(0);
            let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
                decisions.set(decisions.get() + 1);
                assert!(snapshot.existing_etag.is_none(), "whole-MPU abort is not an object winner");
                Err::<(), _>("stop after multipart abort reinspection")
            });
            let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection().expect_err("only the abort contender completed");
            assert_eq!(decisions.get(), 0);
            assert_aborted(&f, &upload);
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            let before = members(&f);
            let failure = request.advance_embedded(&section).err().expect("original decision follows reinspection");
            assert_eq!(failure.request_error(), Some(&"stop after multipart abort reinspection"));
            assert!(failure.storage_error().is_none());
            assert_eq!(decisions.get(), 1);
            drop(failure);
            assert_eq!(members(&f), before);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            assert_aborted(&f, &upload);
        });
    }
}

#[test]
fn staging_direct_contender_multipart_abort_retains_uncertain_apply_release_and_retirement() {
    for loss in ["apply", "release", "retirement"] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let original_reservations = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let upload = prepare_abort(&f, 2);
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let captured = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(captured.contender_id(), Some(upload.command.id()));
            let mut drain = captured.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), None);
            if loss == "apply" {
                let mut reached = false;
                drain.test_advance_embedded_with_hook(&section, |point| {
                    if point == "after-commit" {
                        reached = true;
                        return Err(StoreError::OperationDeadlineExceeded { context: "multipart abort witness reply lost" });
                    }
                    Ok(())
                }).unwrap_err();
                assert!(reached);
                assert_eq!(drain.application(NodeId::new(0)), Applied::Unconfirmed);
                assert_eq!(drain.application(NodeId::new(4)), Applied::NoAttemptObserved);
                drain = drain.into_terminal(&section).err().expect("unconfirmed partial apply cannot become terminal").into_writer();
                assert_payloads_retained(&f, &upload);
                let before = members(&f);
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), Some(NodeId::new(0)));
                assert_eq!(members(&f), before, "exact witness retry is not a second mutation");
            } else {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), Some(NodeId::new(0)));
            }
            for member in [4, 1, 2, 3] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), Some(NodeId::new(member)));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            assert_aborted(&f, &upload);
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section).expect_err("abort proof still owed");
            if loss == "release" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                terminal.retire_embedded(&section).expect_err("unconfirmed release cannot retire");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            if loss == "retirement" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" {
                        return Err(StoreError::OperationDeadlineExceeded { context: "multipart abort retirement reply lost" });
                    }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("uncertain removal retains custody").into_writer();
            }
            assert_aborted(&f, &upload);
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(ready.test_attempts(), attempts);
            let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(inspected.auth_snapshot().existing_etag.is_none());
            drop(inspected);
            assert_eq!(files::load_owner(&f), waiting);
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_eq!(reservations(&f, &waiting.subject.bucket), original_reservations);
            assert_aborted(&f, &upload);
        });
    }
}
