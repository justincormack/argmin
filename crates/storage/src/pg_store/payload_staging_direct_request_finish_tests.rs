// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

macro_rules! with_prepared {
    ($released:expr, |$f:ident, $prepared:ident, $section:ident, $fixture:ident, $wrap:ident, $bounds:ident, $decisions:ident| $body:block) => {
        with_request_writer!(@released $released, 4096, |$f, writer, $fixture, admission| {
            let crypto = writer.prepare_encryption(4096).unwrap_or_else(|e| panic!("{}", e.error()));
            $fixture.encrypt_for_subject(crypto.encryption_subject(), &vec![0x61; 4096]);
            let $wrap = crypto.object_encryption_subject().dek_wrap_subject().aead_context().to_vec();
            let evidence = $fixture.committed_encryption_evidence(crypto.object_encryption_subject());
            let input = terminal_input(evidence.encryption().clone(), $fixture.payload_crc64);
            let mut payload = crypto.bind_ciphertext($fixture.storage_bytes.clone(), evidence).unwrap_or_else(|e| panic!("{}", e.error()));
            let owner = files::load_owner(&$f);
            payload.write_files(&vec![None; owner.windows[0].participants.files.len()]).unwrap();
            payload.persist_acknowledgements(None).unwrap();
            let ready = payload.into_acknowledged().unwrap_or_else(|e| panic!("{}", e.error()));
            let $bounds = ready.test_terminal_bounds();
            let primary = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let $section = primary.lock_until(deadline()).unwrap();
            let inspected = ready.inspect_embedded(&$section).unwrap_or_else(|e| panic!("{}", e.error()));
            let $decisions = std::cell::Cell::new(0);
            let $prepared = inspected.prepare_terminal_embedded_if(&$section, &input, |snapshot| {
                $decisions.set($decisions.get() + 1);
                assert!(snapshot.existing_etag.is_none());
                Ok::<_, &'static str>(())
            }).unwrap_or_else(|e| panic!("{:?}", e.error()));
            $body
        });
    };
}

#[test]
fn staging_direct_request_finish_stops_on_first_failure_and_resumes_same_command() {
    for loss in [
        "none",
        "marker",
        "witness",
        "primary",
        "release",
        "retirement",
    ] {
        with_prepared!(true, |f,
                              prepared,
                              section,
                              fixture,
                              wrap,
                              bounds,
                              decisions| {
            let command = prepared.test_command();
            let owner = files::load_owner(&f);
            let bucket_pg = topology().bucket_pg_for(&owner.subject.bucket);
            let primary = f.map.node(NodeId::new(4)).unwrap().test_node();
            if loss == "release" {
                primary.get_pg(bucket_pg).unwrap().conn.execute_batch("CREATE TEMP TRIGGER finish_release_fault BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'request finish release fault'); END;").unwrap();
            }
            let mut applications = 0;
            let mut failed = false;
            let result = prepared.test_finish_embedded(&section, |stage, point| {
                if point == "after-commit" {
                    if stage == "application" {
                        applications += 1;
                    }
                    if stage == loss
                        || (stage == "application"
                            && ((loss == "witness" && applications == 1)
                                || (loss == "primary" && applications == 2)))
                    {
                        failed = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "request finish reply lost",
                        });
                    }
                }
                Ok(())
            });
            let outcome = if loss == "none" {
                result.unwrap_or_else(|e| panic!("{}", e.error()))
            } else {
                let failure = result.expect_err("stop at first error");
                assert_eq!(failed, loss != "release");
                if loss == "release" {
                    let terminal = std::error::Error::source(failure.error()).unwrap();
                    let cause = terminal
                        .source()
                        .unwrap()
                        .downcast_ref::<crate::BucketSnapshotLoadError>()
                        .unwrap();
                    let crate::BucketSnapshotLoadError::Metadata(cause) = cause else {
                        panic!("expected metadata release failure: {cause:?}")
                    };
                    assert!(
                        cause.to_string().contains("request finish release fault"),
                        "{cause}"
                    );
                } else {
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .contains("request finish reply lost"),
                        "{}",
                        failure.error()
                    );
                }
                let attempts = match loss {
                    "marker" => 3,
                    "witness" => 4,
                    "primary" => 5,
                    "release" => 9,
                    "retirement" => 10,
                    _ => unreachable!(),
                };
                assert_eq!(failure.test_attempts(), attempts);
                assert_eq!(
                    failure.test_phase(),
                    if matches!(loss, "release" | "retirement") {
                        "terminal"
                    } else {
                        "publication"
                    }
                );
                let before = members(&f);
                let failure = failure
                    .into_reinspection()
                    .err()
                    .expect("accepted command must not be discarded");
                assert_eq!(failure.test_attempts(), attempts);
                // A later deadline failure must neither retry effects nor reset custody.
                let failure =
                    crate::clock::with_time_override(bounds.1, || failure.retry_embedded(&section))
                        .expect_err("original deadline");
                assert_eq!(failure.test_attempts(), attempts);
                assert_eq!(members(&f), before);
                if loss == "release" {
                    primary
                        .get_pg(bucket_pg)
                        .unwrap()
                        .conn
                        .execute_batch("DROP TRIGGER finish_release_fault")
                        .unwrap();
                }
                failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
            };
            assert_eq!(
                decisions.get(),
                1,
                "accepted command retries never reevaluate request conditions"
            );
            assert_outcome(&outcome, &command);
            let window = &owner.windows[0];
            let mut stored = Vec::new();
            for (index, node) in window
                .participants
                .files
                .iter()
                .enumerate()
                .take(usize::from(window.geometry.ec.k))
            {
                let key =
                    crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                stored.extend(
                    f.map
                        .node(*node)
                        .unwrap()
                        .test_node()
                        .read_shard_file(window.participants.data_pg.get(), &key)
                        .unwrap(),
                );
            }
            stored.truncate(fixture.storage_bytes.len());
            assert_eq!(stored, fixture.storage_bytes);
            for node in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(node))
                    .unwrap()
                    .test_node()
                    .get_pg(owner.subject.object_pg.get())
                    .unwrap();
                object::assert_object(&pg, &command);
                let StoredObject::Live(row) = pg
                    .get_object_version(
                        &owner.subject.bucket,
                        &owner.subject.key,
                        crate::VersionId::Null,
                    )
                    .unwrap()
                else {
                    panic!("live")
                };
                assert_eq!(
                    fixture.open_committed_payload(&row.encryption, &wrap, &stored),
                    vec![0x61; 4096]
                );
            }
            assert!(complete_pending::observe(
                &primary.get_pg(owner.subject.object_pg.get()).unwrap()
            )
            .iter()
            .all(Vec::is_empty));
        });
    }
}

#[test]
fn staging_direct_request_finish_definitive_rejection_requires_fresh_decision() {
    with_prepared!(false, |f,
                           prepared,
                           section,
                           fixture,
                           wrap,
                           bounds,
                           decisions| {
        let _ = (&fixture, &wrap);
        let before = members(&f);
        let failure =
            crate::clock::with_time_override(bounds.1, || prepared.finish_embedded(&section))
                .expect_err("expired before installation");
        assert_eq!(failure.test_phase(), "installation");
        assert_eq!(failure.test_attempts(), 1);
        assert_eq!(members(&f), before);
        let ready = failure
            .into_reinspection()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(ready.test_terminal_bounds(), bounds);
        let inspected = ready
            .inspect_embedded(&section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
        let failure = inspected
            .prepare_terminal_embedded_if(&section, &input, |_| {
                decisions.set(decisions.get() + 1);
                Err("request condition now fails")
            })
            .err()
            .expect("do not reuse earlier condition success");
        assert_eq!(
            failure.request_error(),
            Some(&"request condition now fails")
        );
        assert_eq!(decisions.get(), 2);
        assert_eq!(members(&f), before);
    });
}

#[test]
fn staging_direct_request_finish_uncertain_install_cannot_become_fresh_request() {
    with_prepared!(true, |f,
                          prepared,
                          section,
                          fixture,
                          wrap,
                          bounds,
                          decisions| {
        let _ = (&fixture, &wrap);
        let command = prepared.test_command();
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        node.get_pg(command.id().pg_id().get()).unwrap().conn.execute_batch(
            "CREATE TEMP TABLE finish_commit_failure (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES finish_commit_failure(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TEMP TRIGGER finish_install_failure AFTER INSERT ON metadata_command_pending_slot BEGIN INSERT INTO finish_commit_failure VALUES (1, 2); END;"
        ).unwrap();
        let failure = prepared
            .finish_embedded(&section)
            .expect_err("uncertain COMMIT failure");
        assert!(
            format!("{:?}", failure.error()).contains("FOREIGN KEY"),
            "{}",
            failure.error()
        );
        assert_eq!(failure.test_phase(), "installation");
        assert_eq!(failure.test_attempts(), 2);
        let failure = failure
            .into_reinspection()
            .err()
            .expect("COMMIT uncertainty retains original command");
        let before = members(&f);
        let failure =
            crate::clock::with_time_override(bounds.1, || failure.retry_embedded(&section))
                .expect_err("later definitive rejection");
        assert_eq!(failure.test_attempts(), 2);
        let failure = failure
            .into_reinspection()
            .err()
            .expect("later expiry cannot erase uncertainty");
        assert_eq!(members(&f), before);
        node.get_pg(command.id().pg_id().get())
            .unwrap()
            .conn
            .execute_batch("DROP TRIGGER finish_install_failure")
            .unwrap();
        let outcome = failure
            .retry_embedded(&section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_outcome(&outcome, &command);
        assert_eq!(decisions.get(), 1);
    });
}

#[test]
fn staging_direct_request_finish_does_not_renew_attempt_budget() {
    with_prepared!(false, |f,
                           prepared,
                           section,
                           fixture,
                           wrap,
                           bounds,
                           decisions| {
        let _ = (&fixture, &wrap, bounds, decisions);
        let mut prepared = prepared;
        prepared.test_finish_attempt_limit(2);
        let failure = prepared
            .finish_embedded(&section)
            .expect_err("stop before marker");
        assert!(
            failure.error().to_string().contains("attempt budget"),
            "{}",
            failure.error()
        );
        assert_eq!(failure.test_attempts(), 2);
        assert_eq!(failure.test_phase(), "publication");
        let before = members(&f);
        let failure = failure
            .into_reinspection()
            .err()
            .expect("installed command retained");
        let failure = failure
            .retry_embedded(&section)
            .expect_err("same exhausted budget");
        assert_eq!(failure.test_attempts(), 2);
        assert_eq!(members(&f), before);
    });
}
