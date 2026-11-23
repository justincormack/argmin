// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Competing Direct PUTs use real request scopes, ciphertext and persisted acks.
//! Only the test's stopped frontend is dropped; no raw terminal is reconstructed.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::node_runtime::traits::PgMetadataStore;

struct Put {
    owner: StagingOwnerRecord,
    command: MetadataCommandEnvelope,
    crypto: crate::tests::SseS3SegmentTestFixture,
    wrap_context: Vec<u8>,
    plaintext: Vec<u8>,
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

fn put(f: &Setup, key: &crate::ObjectKey, attempt: &str, byte: u8, finish: bool) -> Put {
    let subject = files::load_owner(f).subject;
    assert_eq!(
        topology().object_pg_for(&subject.bucket, key),
        subject.object_pg.get()
    );
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .active_put_object_route(&subject.bucket, key)
        .unwrap();
    let attempt = crate::tests::stream_session_id(attempt);
    *route
        .with_direct_put_scope(Default::default(), |_, scope| {
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    subject.object_pg,
                    subject.originating_epoch,
                )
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
            let input = terminal_input(crypto.encryption.clone(), crypto.payload_crc64);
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
