// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Competing Direct PUTs use real request scopes, ciphertext and persisted acks.
//! Only the test's stopped frontend is dropped; no raw terminal is reconstructed.
use super::stream::part_payload::completion_payload::{published_multipart, PublishedMultipart};
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::node_runtime::traits::PgMetadataStore;

pub(super) struct Put {
    pub(super) owner: StagingOwnerRecord,
    pub(super) command: MetadataCommandEnvelope,
    crypto: crate::tests::SseS3SegmentTestFixture,
    wrap_context: Vec<u8>,
    plaintext: Vec<u8>,
}

pub(in crate::node_runtime::pg_store) struct PendingDirectPublication {
    put: Put,
    after: StagingOwnerRecord,
    object: crate::StoredObject,
    shards: Vec<(Vec<u8>, u64, u64)>,
    displaced: Option<Box<PendingDirectPublication>>,
    displaced_multipart: Option<PublishedMultipart>,
}

pub(in crate::node_runtime::pg_store) fn pending_direct_publication_over_multipart(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingDirectPublication {
    let old = published_multipart(f, key);
    let mut pending = direct_publication_fixture(f, key, false, false, crate::VersionId::Null);
    pending.displaced_multipart = Some(old);
    pending
}

pub(in crate::node_runtime::pg_store) fn pending_direct_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingDirectPublication {
    pending_direct_publication_with_overwrite(f, key, false)
}

pub(in crate::node_runtime::pg_store) fn pending_direct_publication_with_overwrite(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: bool,
) -> PendingDirectPublication {
    direct_publication_fixture(f, key, overwrite, false, crate::VersionId::Null)
}

pub(in crate::node_runtime::pg_store) fn pending_numbered_direct_publication(
    f: &mut Setup,
    key: &crate::ObjectKey,
) -> PendingDirectPublication {
    direct_publication_fixture(f, key, false, false, crate::VersionId::from_u64(42))
}

fn direct_publication_fixture(
    f: &mut Setup,
    key: &crate::ObjectKey,
    overwrite: bool,
    finish: bool,
    version: crate::VersionId,
) -> PendingDirectPublication {
    let displaced = overwrite.then(|| {
        let old = direct_publication_fixture(f, key, false, true, crate::VersionId::Null);
        require_readable(f, &old.put);
        Box::new(old)
    });
    let bucket = fresh_capture::template(StagingTarget::DirectPut)
        .subject
        .bucket;
    let put = put_on_route(
        f,
        key,
        if overwrite {
            "mixed-new"
        } else {
            "mixed-direct"
        },
        if overwrite { 0x65 } else { 0x64 },
        finish,
        version,
        (
            bucket,
            f.context.id().pg_id(),
            f.context.id().cluster_epoch(),
        ),
    );
    f.context =
        ContextualCommand::decode_field(put.command.clone(), &[1, 0, 0], &topology()).unwrap();
    let w = &put.owner.windows[0];
    let shards = w
        .participants
        .files
        .iter()
        .enumerate()
        .map(|(index, member)| {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            let bytes = f
                .map
                .node(*member)
                .unwrap()
                .test_node()
                .read_shard_file(w.participants.data_pg.get(), &key)
                .unwrap();
            let ack = f
                .map
                .node(w.participants.acknowledgement_primary)
                .unwrap()
                .test_node()
                .get_pg(w.participants.data_pg.get())
                .unwrap()
                .stat_shard(&key)
                .unwrap();
            (bytes, ack.size, ack.crc64)
        })
        .collect();
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(put.owner.subject.object_pg.get()).unwrap();
    let before = introduction::state(&pg);
    let snapshot = finish.then(|| pg.command_build_snapshot().unwrap());
    if !finish {
        pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        f.context
            .application(&topology())
            .unwrap()
            .apply_in_open_transaction(&pg, 4)
            .unwrap();
    }
    let after = append::load(&pg, &put.owner);
    let object = pg.get_object_meta(&put.owner.subject.bucket, key).unwrap();
    if !finish {
        pg.conn.execute_batch("ROLLBACK").unwrap();
    }
    if let Some(snapshot) = snapshot {
        snapshot.finish().unwrap();
    }
    assert_eq!(introduction::state(&pg), before);
    PendingDirectPublication {
        displaced_multipart: None,
        displaced,
        put,
        after,
        object,
        shards,
    }
}

impl PendingDirectPublication {
    pub(in crate::node_runtime::pg_store) fn command(&self) -> &MetadataCommandEnvelope {
        &self.put.command
    }
    pub(in crate::node_runtime::pg_store) fn proof(
        &self,
    ) -> crate::metadata_command::BucketWriteReservationProof {
        self.put
            .command
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap()
            .clone()
    }
    pub(in crate::node_runtime::pg_store) fn expected(&self) -> crate::StoredObject {
        self.object.clone()
    }
    pub(in crate::node_runtime::pg_store) fn seed_remote_files(&self, f: &fanout_mixed::Mixed) {
        self.seed_files(f);
        for member in 0..5 {
            self.require(f, member, false);
        }
    }

    fn seed_files(&self, f: &fanout_mixed::Mixed) {
        if let Some(old) = &self.displaced_multipart {
            old.seed_remote_files(f);
        }
        if let Some(old) = &self.displaced {
            old.seed_files(f);
        }
        let w = &self.put.owner.windows[0];
        for (index, (bytes, size, crc)) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            if f.remote(w.participants.files[index]).is_some() {
                let ack = f
                    .node(w.participants.files[index])
                    .write_shard_file(w.participants.data_pg.get(), &key, bytes)
                    .unwrap();
                assert_eq!((ack.stored_size, ack.crc64), (*size, *crc));
            }
            if f.remote(w.participants.acknowledgement_primary).is_some() {
                f.node(w.participants.acknowledgement_primary)
                    .get_pg(w.participants.data_pg.get())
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
    pub(in crate::node_runtime::pg_store) fn require(
        &self,
        f: &fanout_mixed::Mixed,
        member: u32,
        applied: bool,
    ) {
        self.require_files(f);
        if let Some(old) = &self.displaced_multipart {
            old.require_displaced_by_object(f, member, &self.put.command, applied);
        }
        self.require_metadata(f, member, applied);
    }

    fn require_files(&self, f: &fanout_mixed::Mixed) {
        if let Some(old) = &self.displaced {
            old.require_files(f);
        }
        let w = &self.put.owner.windows[0];
        let mut stored = Vec::new();
        for (index, expected) in self.shards.iter().enumerate() {
            let key = crate::ShardKey::new(&w.segment_hash, w.start.get(), index as u8);
            let bytes = f
                .node(w.participants.files[index])
                .read_shard_file(w.participants.data_pg.get(), &key)
                .unwrap();
            let ack = f
                .node(w.participants.acknowledgement_primary)
                .get_pg(w.participants.data_pg.get())
                .unwrap()
                .stat_shard(&key)
                .unwrap();
            assert_eq!(
                (&bytes, ack.size, ack.crc64),
                (&expected.0, expected.1, expected.2)
            );
            if index < usize::from(w.geometry.ec.k) {
                stored.extend(bytes);
            }
        }
        stored.truncate(self.put.crypto.storage_bytes.len());
        assert_eq!(
            self.put.crypto.open_committed_payload(
                &self.put.crypto.encryption,
                &self.put.wrap_context,
                &stored
            ),
            self.put.plaintext
        );
    }

    fn require_metadata(&self, f: &fanout_mixed::Mixed, member: u32, applied: bool) {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(self.put.owner.subject.object_pg.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, &self.put.owner),
            if applied {
                self.after.clone()
            } else {
                self.put.owner.clone()
            }
        );
        let MetadataCommandPayload::CommitDirectPutObject(commit) = self.put.command.payload()
        else {
            unreachable!()
        };
        if let Some(old) = &self.displaced {
            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
                &commit.stale_payload
            else {
                unreachable!()
            };
            assert_eq!(root.generation_id, old.put.owner.subject.payload_generation);
            assert_eq!(root.created_at, commit.last_modified_millis);
            let mut expected = old.after.clone();
            if applied {
                expected.lifecycle =
                    StagingLifecycle::Retiring(StagingRetirement::PublishedRetained);
                for reference in &mut expected.references {
                    reference.destination = StagingDestination::Reclaim {
                        generation: old.put.owner.subject.payload_generation,
                        part_number: None,
                    };
                }
            }
            assert_eq!(append::load(&pg, &old.put.owner), expected);
            assert_eq!(
                pg.get_object_segments_reclaim(&root.bucket, &root.key, root.generation_id)
                    .unwrap()
                    .as_ref(),
                applied.then_some(root)
            );
        }
        if applied {
            assert_eq!(
                pg.get_object_meta(&commit.object.bucket, &commit.object.key)
                    .unwrap(),
                self.object
            );
            assert_eq!(
                pg.get_object_segments(
                    &commit.object.bucket,
                    &commit.object.key,
                    commit.object.version_id
                )
                .unwrap(),
                commit.segments
            );
        } else {
            if let Some(old) = &self.displaced {
                let MetadataCommandPayload::CommitDirectPutObject(previous) =
                    old.put.command.payload()
                else {
                    unreachable!()
                };
                assert_eq!(
                    pg.get_object_meta(&commit.object.bucket, &commit.object.key)
                        .unwrap(),
                    old.object
                );
                assert_eq!(
                    pg.get_object_segments(
                        &commit.object.bucket,
                        &commit.object.key,
                        commit.object.version_id
                    )
                    .unwrap(),
                    previous.segments
                );
            } else if self.displaced_multipart.is_some() {
                // The complete predecessor object/manifest is checked by its
                // owner-local verifier before entering this metadata snapshot.
                assert!(pg
                    .get_object_meta(&commit.object.bucket, &commit.object.key)
                    .is_ok());
            } else {
                assert!(pg
                    .get_object_meta(&commit.object.bucket, &commit.object.key)
                    .is_err());
                assert!(pg
                    .get_object_segments(
                        &commit.object.bucket,
                        &commit.object.key,
                        commit.object.version_id
                    )
                    .unwrap()
                    .is_empty());
            }
        }
        assert!(pg
            .get_stream_upload(&self.put.owner.subject.id.attempt)
            .is_err());
        assert!(pg
            .list_stream_segments(&self.put.owner.subject.id.attempt)
            .unwrap()
            .is_empty());
        snapshot.finish().unwrap();
    }
}

fn load_owner(f: &Setup, attempt: &crate::SessionId) -> StagingOwnerRecord {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap();
    let snapshot = pg.command_build_snapshot().unwrap();
    let owner = sql::load(&pg.conn, f.context.id().pg_id(), attempt)
        .unwrap()
        .unwrap();
    snapshot.finish().unwrap();
    owner
}

pub(super) fn put(f: &Setup, key: &crate::ObjectKey, attempt: &str, byte: u8, finish: bool) -> Put {
    put_version(f, key, attempt, byte, finish, crate::VersionId::Null)
}

pub(super) fn put_version(
    f: &Setup,
    key: &crate::ObjectKey,
    attempt: &str,
    byte: u8,
    finish: bool,
    version: crate::VersionId,
) -> Put {
    let subject = files::load_owner(f).subject;
    put_on_route(
        f,
        key,
        attempt,
        byte,
        finish,
        version,
        (subject.bucket, subject.object_pg, subject.originating_epoch),
    )
}

fn put_on_route(
    f: &Setup,
    key: &crate::ObjectKey,
    attempt: &str,
    byte: u8,
    finish: bool,
    version: crate::VersionId,
    route_subject: (crate::BucketName, PgId, crate::ClusterEpoch),
) -> Put {
    let (bucket, object_pg, epoch) = route_subject;
    assert_eq!(topology().object_pg_for(&bucket, key), object_pg.get());
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission.active_put_object_route(&bucket, key).unwrap();
    let attempt = crate::tests::stream_session_id(attempt);
    *route
        .with_direct_put_scope(Default::default(), |_, scope| {
            let primary = admission
                .embedded_publication_route(NodeId::new(4), object_pg, epoch)
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let mut introduction = section
                .prepare_request_direct_introduction(scope, &attempt)
                .unwrap();
            introduction.install().unwrap();
            let mut publication = introduction
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish().unwrap();
            for node in [0, 4, 1, 2, 3] {
                publication.apply(NodeId::new(node)).unwrap();
            }
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire().unwrap();
            let window = terminal
                .into_confirmed_window()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let plaintext = vec![byte; 4096];
            let mut crypto = crate::tests::sse_s3_segment_test_fixture(&plaintext, 0);
            let files = window
                .prepare_file_dispatch(&crypto.encryption)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let writer = files
                .release_primary(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let prepared = writer
                .prepare_encryption(plaintext.len() as u64)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            crypto.encrypt_for_subject(prepared.encryption_subject(), &plaintext);
            let wrap_context = prepared
                .object_encryption_subject()
                .dek_wrap_subject()
                .aead_context()
                .to_vec();
            let evidence =
                crypto.committed_encryption_evidence(prepared.object_encryption_subject());
            crypto.encryption = evidence.encryption().clone();
            let mut input = terminal_input(crypto.encryption.clone(), crypto.payload_crc64);
            if !version.is_null() {
                input.versioning = crate::BucketVersioningState::Enabled;
                input.version_id = version;
            }
            let mut payload = prepared
                .bind_ciphertext(crypto.storage_bytes.clone(), evidence)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let owner = load_owner(f, &attempt);
            payload
                .write_files(&vec![None; owner.windows[0].participants.files.len()])
                .unwrap();
            payload.persist_acknowledgements(None).unwrap();
            let ready = payload
                .into_acknowledged()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let section = primary.lock_until(deadline()).unwrap();
            let inspected = ready
                .inspect_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let prepared = inspected
                .prepare_terminal_embedded(&section, &input)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let command = prepared.test_command();
            let mut submission = prepared.into_submission();
            submission.install_embedded(&section).unwrap();
            if finish {
                let mut publication = submission
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                for _ in 0..6 {
                    publication.advance_embedded(&section).unwrap();
                }
                assert!(publication.advance_embedded(&section).unwrap().is_ready());
                let mut terminal = publication
                    .into_terminal()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                terminal.release_reservation().unwrap();
                terminal.retire_embedded(&section).unwrap();
            } else {
                // Simulate the accepted request stopping before publication. Its
                // durable command, descriptor and owner remain the recovery source.
                drop(submission);
            }
            Err::<(), _>(Box::new(Put {
                owner,
                command,
                crypto,
                wrap_context,
                plaintext,
            }))
        })
        .unwrap()
        .unwrap_err()
}

fn require_readable(f: &Setup, put: &Put) {
    let files = physical_owner(f, &put.owner);
    let mut stored = files
        .into_iter()
        .take(usize::from(put.owner.windows[0].geometry.ec.k))
        .flatten()
        .collect::<Vec<_>>();
    stored.truncate(put.crypto.storage_bytes.len());
    assert_eq!(stored, put.crypto.storage_bytes);
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(put.owner.subject.object_pg.get())
            .unwrap();
        object::assert_object(&pg, &put.command);
        let StoredObject::Live(row) = pg
            .get_object_version(
                &put.owner.subject.bucket,
                &put.owner.subject.key,
                crate::VersionId::Null,
            )
            .unwrap()
        else {
            panic!("published object")
        };
        assert_eq!(
            put.crypto
                .open_committed_payload(&row.encryption, &put.wrap_context, &stored),
            put.plaintext
        );
    }
}

#[test]
fn staging_stream_introduction_direct_publication_contender_reinspects_exact_winner() {
    for wait_part in [false, true] {
        for case in [
            "same-key",
            "other-key",
            "overwrite",
            "release-before",
            "release-after",
            "retirement-before",
            "retirement-after",
            "damaged-owner",
            "damaged-reclaim",
        ] {
            with_ready!(|f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical(&f);
                let baseline = reservations(&f, &original.subject.bucket);
                let waiting_encryption =
                    crate::tests::sse_s3_segment_test_fixture(b"wait", 0).encryption;
                let waiting_upload = if wait_part {
                    let request = crate::CreateMultipartUploadReq {
                        upload_id: crate::tests::multipart_upload_id("intro-waiting-upload"),
                        bucket: original.subject.bucket.clone(),
                        key: original.subject.key.clone(),
                        tags: None,
                        metadata_blob: Default::default(),
                        system_metadata_blob: Default::default(),
                        initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                        owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                        acl_grants: Default::default(),
                        public_read: false,
                        object_lock: Default::default(),
                        checksum: None,
                        encryption: waiting_encryption.clone(),
                    };
                    let mut expected = None;
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        pg.create_multipart_upload(&request).unwrap();
                        let upload = pg.get_multipart_upload(&request.upload_id).unwrap();
                        if let Some(expected) = &expected {
                            assert_eq!(&upload, expected);
                        }
                        expected = Some(upload);
                        pg.refresh_metadata_command_state_digest().unwrap();
                        pg.recover_complete_command_state(
                            PgStoreRecoveryContext::for_node(NodeId::new(member)),
                            &topology(),
                        )
                        .unwrap();
                    }
                    expected
                } else {
                    None
                };
                let other = (0..1000)
                    .map(|n| crate::tests::object_key(format!("introduction-winner-{n}")))
                    .find(|key| {
                        key != &original.subject.key
                            && topology().object_pg_for(&original.subject.bucket, key)
                                == original.subject.object_pg.get()
                    })
                    .unwrap();
                let key = if case == "other-key" {
                    &other
                } else {
                    &original.subject.key
                };
                assert_eq!(
                    topology().object_pg_for(&original.subject.bucket, key),
                    original.subject.object_pg.get()
                );
                let displaced = matches!(case, "overwrite" | "damaged-reclaim")
                    .then(|| put(&f, key, "intro-displaced", 0x51, true));
                let displaced_files = displaced.as_ref().map(|p| physical_owner(&f, &p.owner));
                let winner = put(&f, key, "intro-winner", 0x52, false);
                let MetadataCommandPayload::CommitDirectPutObject(commit) =
                    winner.command.payload()
                else {
                    panic!("direct publication")
                };
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("intro-waiter"),
                    bucket: original.subject.bucket.clone(),
                    key: original.subject.key.clone(),
                    target: waiting_upload.as_ref().map_or(
                        crate::StreamUploadTarget::PutObject,
                        |upload| crate::StreamUploadTarget::UploadPart {
                            upload_id: upload.upload_id.clone(),
                            part_number: 7,
                        },
                    ),
                    encryption: waiting_encryption,
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission
                        .embedded_publication_route(
                            NodeId::new(4),
                            original.subject.object_pg,
                            original.subject.originating_epoch,
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&f, &waiting.bucket);
                    let before_identity_check = members(&f);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                            original.subject.object_pg,
                            original.subject.originating_epoch,
                            &topology(),
                        )
                        .unwrap()
                        .read_current_slot(&pg, NodeId::new(4))
                        .unwrap();
                        pending
                            .require_stream_introduction_contender(
                                scope.introduction_subject(&section).unwrap().1,
                            )
                            .unwrap();
                        assert!(pending
                            .require_stream_introduction_contender(&commit.bucket_write_reservation)
                            .is_err());
                        let mut renewed = commit.bucket_write_reservation.clone();
                        renewed.lease_deadline += 1;
                        assert!(pending
                            .require_stream_introduction_contender(&renewed)
                            .is_err());
                    }
                    assert_eq!(members(&f), before_identity_check);
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    let drain = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_drain()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let point = match case {
                        "release-before" => Some(("release", "before")),
                        "release-after" => Some(("release", "after")),
                        "retirement-before" | "damaged-owner" | "damaged-reclaim" => {
                            Some(("retirement", "before-delete"))
                        }
                        "retirement-after" => Some(("retirement", "after-commit")),
                        _ => None,
                    };
                    let ready = if let Some(point) = point {
                        let failure = drain
                            .test_finish(|phase, at| {
                                if (phase, at) == point {
                                    Err(crate::StoreError::RouteCapabilitySubjectMismatch {
                                        operation: "injected publication contender interruption",
                                    })
                                } else {
                                    Ok(())
                                }
                            })
                            .err()
                            .expect("interrupted terminal work");
                        assert!(
                            failure
                                .error()
                                .to_string()
                                .contains("injected publication contender interruption"),
                            "{}",
                            failure.error()
                        );
                        let failure = if matches!(case, "damaged-owner" | "damaged-reclaim") {
                            let attempt = if case == "damaged-owner" {
                                &winner.owner.subject.id.attempt
                            } else {
                                &displaced.as_ref().unwrap().owner.subject.id.attempt
                            };
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                pg.conn.execute("CREATE TEMP TABLE saved_intro_resource AS SELECT * FROM payload_staging_resources WHERE attempt = ?1", [attempt.as_str()]).unwrap();
                                assert!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1", [attempt.as_str()]).unwrap() > 0);
                            }
                            let damaged = members(&f);
                            let proofs = reservations(&f, &waiting.bucket);
                            let failure = failure
                                .test_retry(|phase, _| {
                                    assert!(!matches!(phase, "marker" | "application" | "release"));
                                    Ok(())
                                })
                                .err()
                                .expect("missing retained resource must block retirement");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), proofs);
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                pg.conn.execute_batch("INSERT INTO payload_staging_resources SELECT * FROM saved_intro_resource; DROP TABLE saved_intro_resource;").unwrap();
                            }
                            failure
                        } else {
                            failure
                        };
                        let before_retry = members(&f);
                        let ready = failure
                            .test_retry(|phase, _| {
                                assert!(
                                    !matches!(phase, "marker" | "application"),
                                    "confirmed cohort repeated"
                                );
                                if case != "release-before" {
                                    assert_ne!(phase, "release", "confirmed release repeated");
                                }
                                Ok(())
                            })
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        if case == "retirement-after" {
                            // Commit succeeded but confirmation was interrupted.
                            // Exact absence retry must not perform another write.
                            assert_eq!(members(&f), before_retry);
                        }
                        ready
                    } else {
                        drain
                            .finish_embedded()
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    let expected: Vec<_> = held
                        .into_iter()
                        .filter(|r| {
                            !crate::metadata_command::BucketWriteReservationProof::from(r)
                                .has_same_stable_identity(&commit.bucket_write_reservation)
                        })
                        .collect();
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    require_readable(&f, &winner);
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        if let Some(upload) = &waiting_upload {
                            assert_eq!(
                                &pg.get_multipart_upload(&upload.upload_id).unwrap(),
                                upload
                            );
                        }
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                    }
                    assert_eq!(physical(&f), original_files);
                    if let Some(displaced) = &displaced {
                        assert_eq!(Some(physical_owner(&f, &displaced.owner)), displaced_files);
                    }
                    let before = members(&f);
                    let result = ready.prepare_if(None, |snapshot| {
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                assert!(!wait_part);
                                if case == "other-key" { assert!(current.is_none()); }
                                else {
                                    let Some(StoredObject::Live(row)) = current else { panic!("winner visible") };
                                    assert_eq!(row.etag, commit.object.etag);
                                    assert_eq!(row.generation_id, commit.object.generation_id);
                                }
                            }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), waiting_upload.as_ref());
                                assert_eq!(part_number, 7);
                            }
                        }
                        Err::<(), _>("winner decision")
                    }).unwrap();
                    assert!(matches!(result, Err("winner decision")));
                    assert_eq!(members(&f), before);
                    assert!(section
                        .inspect_request_stream_introduction_contender(scope)
                        .is_err());
                    Ok::<(), String>(())
                };
                if wait_part {
                    admission
                        .active_multipart_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap();
                } else {
                    admission
                        .active_put_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap();
                }
                assert_eq!(reservations(&f, &waiting.bucket), baseline);
                assert_eq!(physical(&f), original_files);
                drop(ready);
                drop(fixture);
            });
        }
    }
}

#[test]
fn staging_direct_request_loop_rechecks_same_key_winner_and_preserves_request_error() {
    with_ready!(|f, ready, fixture, admission| {
        let original = files::load_owner(&f);
        let original_files = physical(&f);
        let winner = put(&f, &original.subject.key, "loop-winner", 0x72, false);
        let MetadataCommandPayload::CommitDirectPutObject(commit) = winner.command.payload() else {
            panic!("PUT")
        };
        let primary = admission
            .embedded_publication_route(
                NodeId::new(4),
                ready.id().pg_id(),
                ready.id().cluster_epoch(),
            )
            .unwrap();
        let section = primary.lock_until(deadline()).unwrap();
        let decisions = std::cell::Cell::new(0);
        let request = ready.into_request(
            terminal_input(fixture.encryption.clone(), fixture.payload_crc64),
            |snapshot| {
                decisions.set(decisions.get() + 1);
                assert_eq!(
                    snapshot.existing_etag.as_deref(),
                    Some(commit.object.etag.format().as_str())
                );
                Err::<(), _>("exact winner violates If-Match")
            },
        );
        let request = request
            .advance_embedded(&section)
            .ok()
            .unwrap()
            .into_outcome_or_reinspection()
            .expect_err("drain yields");
        assert_eq!(decisions.get(), 0);
        require_readable(&f, &winner);
        let before = members(&f);
        let failure = request
            .advance_embedded(&section)
            .err()
            .expect("condition rejects winner");
        assert_eq!(
            failure.request_error(),
            Some(&"exact winner violates If-Match")
        );
        assert!(
            failure.storage_error().is_none(),
            "no contention or SlowDown remapping"
        );
        let failure = failure
            .retry_embedded(&section)
            .err()
            .expect("same retained callback");
        assert_eq!(
            failure.request_error(),
            Some(&"exact winner violates If-Match")
        );
        assert_eq!(decisions.get(), 2);
        assert_eq!(members(&f), before);
        assert_eq!(physical(&f), original_files);
        require_readable(&f, &winner);
    });
}

#[test]
fn staging_direct_contender_publication_preserves_both_payloads_and_exact_winner_reinspection() {
    for case in [
        "same-key",
        "other-key",
        "overwrite",
        "lost-release",
        "lost-retirement",
        "damaged-owner",
        "damaged-reclaim",
    ] {
        with_ready!(|f, ready, fixture, admission| {
            let original = files::load_owner(&f);
            let original_files = physical(&f);
            let original_reservations = reservations(&f, &original.subject.bucket);
            let original_bounds = ready.test_terminal_bounds();
            let other_key = (0..1000)
                .map(|i| crate::tests::object_key(format!("direct-contender-{i}")))
                .find(|key| {
                    topology().object_pg_for(&original.subject.bucket, key)
                        == original.subject.object_pg.get()
                })
                .unwrap();
            assert_ne!(other_key, original.subject.key);
            let key = if case == "other-key" {
                &other_key
            } else {
                &original.subject.key
            };
            let displaced = matches!(case, "overwrite" | "damaged-reclaim")
                .then(|| put(&f, key, "displaced-direct", 0x62, true));
            if let Some(displaced) = &displaced {
                require_readable(&f, displaced);
            }
            let displaced_files = displaced.as_ref().map(|put| physical_owner(&f, &put.owner));
            let contender = put(&f, key, "contender-put", 0x63, false);
            assert_ne!(
                (
                    &contender.owner.subject.key,
                    contender.owner.subject.payload_generation
                ),
                (&original.subject.key, original.subject.payload_generation)
            );
            let contender_files = physical_owner(&f, &contender.owner);
            let MetadataCommandPayload::CommitDirectPutObject(commit) = contender.command.payload()
            else {
                panic!("Direct PUT")
            };
            assert_eq!(commit.stale_payload.is_some(), displaced.is_some());
            let proof = &commit.bucket_write_reservation;
            let contender_etag = commit.object.etag.format();
            assert_eq!(
                reservations(&f, &proof.bucket).len(),
                original_reservations.len() + 1
            );
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let captured = ready
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut drain = captured
                .into_embedded_drain(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.id(), contender.command.id());
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(
                    drain.advance_embedded(&section).unwrap().applied_node(),
                    expected.map(NodeId::new)
                );
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            require_readable(&f, &contender);
            let mut terminal = drain
                .into_terminal(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal
                .retire_embedded(&section)
                .expect_err("contender still owes its own proof release");
            assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
            if case == "lost-release" {
                let error = terminal
                    .test_lose_reservation_release_reply(&section)
                    .unwrap_err();
                assert!(error.reservation_error().is_some());
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                terminal
                    .retire_embedded(&section)
                    .expect_err("physical release without confirmation is insufficient");
            }
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(terminal.reservation(), Reservation::Released);
            assert_eq!(reservations(&f, &proof.bucket), original_reservations);
            if case == "damaged-owner" || case == "damaged-reclaim" {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(original.subject.object_pg.get())
                    .unwrap();
                if case == "damaged-owner" {
                    pg.conn
                        .execute(
                            "DELETE FROM payload_staging_resources WHERE attempt = ?1",
                            [contender.owner.subject.id.attempt.as_str()],
                        )
                        .unwrap();
                } else {
                    let displaced = displaced.as_ref().unwrap();
                    pg.conn
                        .execute(
                            "DELETE FROM payload_staging_resources WHERE attempt = ?1",
                            [displaced.owner.subject.id.attempt.as_str()],
                        )
                        .unwrap();
                }
                let before = complete_pending::observe(&pg);
                drop(pg);
                terminal
                    .retire_embedded(&section)
                    .expect_err("release does not replace exact owner/reclaim custody validation");
                assert!(terminal.into_payload().is_err());
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(original.subject.object_pg.get())
                    .unwrap();
                assert_eq!(complete_pending::observe(&pg), before);
            } else {
                if case == "lost-retirement" {
                    terminal
                        .test_retire_embedded_with_hook(&section, |point| {
                            if point == "after-commit" {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "contending PUT retirement reply lost",
                                });
                            }
                            Ok(())
                        })
                        .unwrap_err();
                    assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                    terminal = terminal
                        .into_payload()
                        .err()
                        .expect("unconfirmed slot custody")
                        .into_writer();
                }
                terminal.retire_embedded(&section).unwrap();
                let retired = members(&f);
                let attempts = terminal.test_attempts();
                terminal.release_reservation_embedded(&section).unwrap();
                terminal.retire_embedded(&section).unwrap();
                assert_eq!(terminal.test_attempts(), attempts);
                assert_eq!(members(&f), retired);
                let ready = terminal
                    .into_payload()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_terminal_bounds(), original_bounds);
                assert_eq!(ready.test_attempts(), attempts);
                let inspected = ready
                    .inspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(
                    inspected.auth_snapshot().existing_etag.as_deref(),
                    (case != "other-key").then_some(contender_etag.as_str()),
                    "fresh inspection observes exactly the contending winner"
                );
                let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
                let _next_preparation = inspected
                    .prepare_terminal_embedded_if(&section, &input, |snapshot| {
                        assert_eq!(
                            snapshot.existing_etag.as_deref(),
                            (case != "other-key").then_some(contender_etag.as_str())
                        );
                        Ok::<(), &'static str>(())
                    })
                    .unwrap_or_else(|e| panic!("{:?}", e.error()));
                assert_eq!(
                    members(&f),
                    retired,
                    "reinspection/preparation cannot publish the waiting PUT"
                );
            }
            assert_eq!(files::load_owner(&f), original);
            assert_eq!(physical(&f), original_files);
            assert_eq!(physical_owner(&f, &contender.owner), contender_files);
            require_readable(&f, &contender);
            if let Some(displaced) = &displaced {
                assert_eq!(
                    Some(physical_owner(&f, &displaced.owner)),
                    displaced_files,
                    "draining must not synchronously delete or change reclaimed payload"
                );
                for member in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(member))
                        .unwrap()
                        .test_node()
                        .get_pg(original.subject.object_pg.get())
                        .unwrap();
                    let root = pg
                        .get_object_segments_reclaim(
                            &displaced.owner.subject.bucket,
                            &displaced.owner.subject.key,
                            displaced.owner.subject.payload_generation,
                        )
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        commit.stale_payload.as_ref(),
                        Some(&crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root))
                    );
                }
            }
        });
    }
}
