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

pub(in crate::node_runtime::pg_store) struct PendingMultipartAbort {
    upload: AbortedUpload,
    before: Vec<crate::node_runtime::pg_store::command_log::MetadataCheckpointTableBlock>,
}

pub(in crate::node_runtime::pg_store) fn pending_multipart_abort(
    f: &mut Setup,
    key: &crate::ObjectKey,
    count: usize,
) -> PendingMultipartAbort {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let id = crate::tests::multipart_upload_id("mixed-whole-abort");
    seed_upload_at_key(f, Some(&id), Some(key));
    let upload = prepare_abort_for_upload(f, count, Some(&id));
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(upload.command.id().pg_id().get()).unwrap();
    let snapshot = pg.command_build_snapshot().unwrap();
    let before = introduction::upload_custody(&pg);
    snapshot.finish().unwrap();
    f.context =
        ContextualCommand::decode_field(upload.command.clone(), &[1, 0, 0], &topology()).unwrap();
    PendingMultipartAbort { upload, before }
}

impl PendingMultipartAbort {
    pub(in crate::node_runtime::pg_store) fn bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
    ) -> crate::MultipartUploadRecord {
        let upload = &payload(&self.upload.command).cleanup.upload;
        assert_eq!(request.bucket, upload.bucket);
        assert_eq!(request.key, upload.key);
        request.encryption = upload.encryption.clone();
        request.target = crate::StreamUploadTarget::UploadPart {
            upload_id: upload.upload_id.clone(),
            part_number: if different_part { 15 } else { 3 },
        };
        upload.clone()
    }

    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        &self.upload.command
    }

    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        for (attempt, shards) in self.upload.attempts.iter().zip(&self.upload.physical) {
            let mut evidence = shards.iter();
            for window in attempt.owner.windows.iter().take(attempt.segments.len()) {
                for (index, member) in window.participants.files.iter().enumerate() {
                    let (bytes, size, crc) = evidence.next().unwrap();
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    if f.remote(*member).is_some() {
                        let ack = f
                            .node(*member)
                            .write_shard_file(window.participants.data_pg.get(), &key, bytes)
                            .unwrap();
                        assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
                    }
                    if f.remote(window.participants.acknowledgement_primary)
                        .is_some()
                    {
                        f.node(window.participants.acknowledgement_primary)
                            .get_pg(window.participants.data_pg.get())
                            .unwrap()
                            .register_written_shard(
                                &key,
                                crate::WriteAck {
                                    stored_size: *size,
                                    crc64: *crc,
                                },
                            )
                            .unwrap();
                    }
                }
            }
            assert!(evidence.next().is_none());
        }
        for member in 0..5 {
            self.require(f, member, false);
        }
    }

    pub(in crate::node_runtime::pg_store) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        let encryption = &payload(&self.upload.command).cleanup.upload.encryption;
        assert_eq!(
            encryption.key_binding(),
            crate::ObjectEncryptionKeyBinding::ProvisionalV1
        );
        for (attempt, shards) in self.upload.attempts.iter().zip(&self.upload.physical) {
            let mut evidence = shards.iter();
            for (window, crypto) in attempt.owner.windows.iter().zip(&attempt.segments) {
                let mut stored = Vec::new();
                for (index, node) in window.participants.files.iter().enumerate() {
                    let expected = evidence.next().unwrap();
                    let key =
                        crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                    let bytes = f
                        .node(*node)
                        .read_shard_file(window.participants.data_pg.get(), &key)
                        .unwrap();
                    let ack = f
                        .node(window.participants.acknowledgement_primary)
                        .get_pg(window.participants.data_pg.get())
                        .unwrap()
                        .stat_shard(&key)
                        .unwrap();
                    assert_eq!(
                        (&bytes, ack.size, ack.crc64),
                        (&expected.0, expected.1, expected.2)
                    );
                    if index < usize::from(window.geometry.ec.k) {
                        stored.extend(bytes);
                    }
                }
                stored.truncate(crypto.storage_bytes.len());
                assert_eq!(stored, crypto.storage_bytes);
                assert_eq!(
                    crypto.open_provisional_payload(encryption, &stored),
                    b"data"
                );
            }
            assert!(evidence.next().is_none());
        }
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.upload.command.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        if applied {
            let owners = self
                .upload
                .attempts
                .iter()
                .map(|attempt| attempt.owner.clone())
                .collect::<Vec<_>>();
            abort::assert_aborted(&pg, &self.upload.command, &owners);
        } else {
            assert_eq!(introduction::upload_custody(&pg), self.before);
            for attempt in &self.upload.attempts {
                assert_eq!(append::load(&pg, &attempt.owner), attempt.owner);
            }
        }
        snapshot.finish().unwrap();
    }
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
    prepare_abort_for_upload(f, count, None)
}

fn prepare_abort_for_upload(
    f: &Setup,
    count: usize,
    upload: Option<&crate::UploadId>,
) -> AbortedUpload {
    let mut attempts = Vec::new();
    for number in [3, 7] {
        let staged =
            stage_attempt_for_upload(f, count, &format!("abort-part-{number}"), number, upload);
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
        let mut staged =
            stage_attempt_for_upload(f, segments, &format!("abort-open-{number}"), number, upload);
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
