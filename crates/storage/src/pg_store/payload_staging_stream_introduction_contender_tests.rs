// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only contender capture: no publication or physical effects.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;

#[path = "payload_staging_stream_introduction_contender_drain_tests.rs"]
mod drain;

#[path = "payload_staging_stream_introduction_contender_metadata_tests.rs"]
mod metadata;

macro_rules! scoped {
    ($i:ident, |$scope:ident, $section:ident| $body:block) => {{
        seed(&$i);
        let before = reservations(&$i);
        let admission = $i.f.handle.admit_current_route().unwrap();
        with_scope(&$i, &admission, |$scope| {
            let route = admission.embedded_publication_route(
                NodeId::new(4), $i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch(),
            ).unwrap();
            let $section = route.lock_until(deadline()).unwrap();
            $body
            Ok(())
        }).unwrap().unwrap();
        assert_eq!(reservations(&$i), before);
    }};
}

fn install(i: &Inputs, started: bool) -> Vec<u8> {
    let bytes = i.f.context.encode_command().unwrap();
    let context =
        ContextualCommand::decode_command(bytes.bytes(), bytes.checksum_crc64(), &topology())
            .unwrap();
    installation::with_pg(i, |pg| {
        complete_pending::install(&mut context.into_submission(), pg).unwrap();
        if started {
            assert_eq!(
                pg.conn
                    .execute(
                        "UPDATE metadata_command_pending_slot SET publication_started = 1",
                        []
                    )
                    .unwrap(),
                1
            );
        }
    });
    bytes.bytes().to_vec()
}

#[test]
fn staging_stream_introduction_contender_retains_exact_pending_without_effects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for started in [false, true] {
            let i = inputs(target.clone());
            let bytes = install(&i, started);
            scoped!(i, |scope, section| {
                let before = i.observe();
                let captured = section
                    .inspect_request_stream_introduction_contender(scope)
                    .unwrap();
                assert_eq!(captured.id(), Some(i.f.context.id()));
                assert_eq!(captured.publication_started(), started);
                assert_eq!(captured.test_bytes(), Some(bytes.clone()));
                assert_eq!(captured.test_deadline(), section.deadline());
                let failure = captured
                    .into_clear_request()
                    .err()
                    .expect("must drain exact contender first");
                assert!(failure.error().to_string().contains("undrained contender"));
                let captured = failure.into_contender();
                assert_eq!(captured.test_bytes(), Some(bytes));
                assert_eq!(captured.publication_started(), started);
                drop(captured);
                // Inspection did not claim custody or release the request proof.
                drop(
                    section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap(),
                );
                assert_eq!(i.observe(), before);
            });
        }
    }
}

#[test]
fn staging_stream_introduction_contender_empty_reloads_changed_decision_facts() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        scoped!(i, |scope, section| {
            let before = i.observe();
            let captured = section
                .inspect_request_stream_introduction_contender(scope)
                .unwrap();
            assert_eq!(captured.id(), None);
            assert!(!captured.publication_started());
            assert_eq!(i.observe(), before);
            let ready = captured.into_clear_request().ok().expect("empty slot");
            let current = if let Some(upload) = &i.upload {
                installation::with_pg(&i, |pg| {
                    assert_eq!(pg.conn.execute("UPDATE multipart_uploads SET initiated_at = initiated_at + 1 WHERE upload_id = ?1", [&upload.upload_id]).unwrap(), 1);
                    decision::refresh(pg);
                });
                None
            } else {
                Some(decision::put_current(&i, false))
            };
            let changed = i.observe();
            let (prepared, ()) = ready
                .prepare_if(None, |snapshot| {
                    match snapshot {
                        Snapshot::PutObject { current: actual } => {
                            assert_eq!(actual, current.as_ref())
                        }
                        Snapshot::UploadPart { upload, .. } => assert_eq!(
                            upload.initiated_at,
                            i.upload.as_ref().unwrap().initiated_at + 1
                        ),
                    }
                    Ok::<_, &str>(())
                })
                .unwrap()
                .unwrap();
            assert_eq!(prepared.installation(), Installed::NoAcceptanceObserved);
            drop(prepared);
            assert_eq!(i.observe(), changed);
        });
    }
}

#[test]
fn staging_stream_introduction_contender_empty_cannot_skip_intervening_slot() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        scoped!(i, |scope, section| {
            let ready = section
                .inspect_request_stream_introduction_contender(scope)
                .unwrap()
                .into_clear_request()
                .ok()
                .expect("empty");
            install(&i, false);
            let changed = i.observe();
            assert!(ready
                .prepare_if(None, |_| -> Result<(), &str> {
                    panic!("unsettled prefix reached logical decision")
                })
                .is_err());
            assert_eq!(i.observe(), changed);
            drop(
                section
                    .inspect_request_stream_introduction_contender(scope)
                    .unwrap(),
            );
        });
    }
}

#[test]
fn staging_stream_introduction_contender_rejects_damaged_scope_and_indexes() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for damage in [
            "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
            "UPDATE metadata_command_pending_slot SET scope_bucket = 'crossed-bucket'",
            "DELETE FROM metadata_command_pending_route_dependencies",
            "UPDATE metadata_command_pending_route_dependencies SET command_sha256 = zeroblob(32)",
            "DELETE FROM metadata_command_pending_staging_protection",
            "UPDATE metadata_command_pending_staging_protection SET protection_checksum = protection_checksum + 1",
        ] {
            let i = inputs(target.clone());
            install(&i, false);
            installation::with_pg(&i, |pg| pg.conn.execute_batch(damage).unwrap());
            scoped!(i, |scope, section| {
                let before = i.observe();
                assert!(section.inspect_request_stream_introduction_contender(scope).is_err(), "{damage}");
                assert_eq!(i.observe(), before, "inspection repaired {damage}");
            });
        }
    }
}

#[test]
fn staging_stream_introduction_contender_rechecks_original_authority() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for transition in ["inspect", "clear", "prepare"] {
            let i = inputs(target.clone());
            seed(&i);
            let reservations_before = reservations(&i);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        i.f.context.id().pg_id(),
                        i.f.context.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = route
                    .lock_until(Instant::now() + std::time::Duration::from_secs(1))
                    .unwrap();
                let expire = || {
                    std::thread::sleep(
                        section.deadline().saturating_duration_since(Instant::now()),
                    );
                    assert!(Instant::now() >= section.deadline());
                };
                let before = i.observe();
                if transition == "inspect" {
                    expire();
                    let error = section
                        .inspect_request_stream_introduction_contender(scope)
                        .err()
                        .expect("expired inspection");
                    assert!(
                        error
                            .to_string()
                            .contains("embedded publication serialization deadline"),
                        "{error}"
                    );
                } else {
                    let captured = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap();
                    if transition == "clear" {
                        expire();
                        let failure = captured
                            .into_clear_request()
                            .err()
                            .expect("expired original section");
                        assert!(failure
                            .error()
                            .to_string()
                            .contains("embedded publication serialization deadline"));
                        assert!(failure.into_contender().id().is_none());
                    } else {
                        let ready = captured.into_clear_request().ok().expect("clear");
                        expire();
                        let error = ready
                            .prepare_if(None, |_| -> Result<(), &str> {
                                panic!("expired authority reached callback")
                            })
                            .err()
                            .expect("expired preparation");
                        assert!(
                            error
                                .to_string()
                                .contains("embedded publication serialization deadline"),
                            "{error}"
                        );
                    }
                }
                assert_eq!(i.observe(), before);
                Ok(())
            })
            .unwrap()
            .unwrap();
            assert_eq!(reservations(&i), reservations_before);
        }
    }
}
