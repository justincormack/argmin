// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request validation and precondition provenance. Metadata-only: no shard IO.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;
use std::cell::Cell;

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
        before
    }};
}

pub(super) fn refresh(pg: &PgStore) {
    pg.refresh_metadata_command_state_digest().unwrap();
    pg.recover_complete_command_state(
        PgStoreRecoveryContext::for_node(NodeId::new(4)),
        &topology(),
    )
    .unwrap();
}

pub(super) fn put_current(i: &Inputs, marker: bool) -> crate::StoredObject {
    installation::with_pg(i, |pg| {
        if marker {
            pg.put_object_meta(&crate::PutObjectReq::DeleteMarker(
                crate::PutDeleteMarkerReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                },
            ))
            .unwrap();
        } else {
            pg.put_object_with_segments(
                &crate::PutLiveObjectReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                    acl_grants: crate::AclGrants::default(),
                    public_read: false,
                    generation_id: crate::GenerationId::MIN,
                    size: 0,
                    etag: crate::ObjectEtag::single_part(42),
                    ec: fresh_capture::template(StagingTarget::StreamPut).windows[0]
                        .geometry
                        .ec,
                    layout: crate::ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: None,
                    system_metadata_blob: None,
                    object_lock: crate::ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                &[],
            )
            .unwrap();
        }
        refresh(pg);
        pg.get_object_meta(&i.request.bucket, &i.request.key)
            .unwrap()
    })
}

#[test]
fn staging_stream_introduction_decision_reads_exact_object_upload_and_keeps_request_error() {
    for case in ["absent", "live", "marker", "part"] {
        let i = inputs(if case == "part" {
            multipart_target()
        } else {
            StagingTarget::StreamPut
        });
        let current = match case {
            "live" => Some(put_current(&i, false)),
            "marker" => Some(put_current(&i, true)),
            _ => None,
        };
        let before = scoped!(i, |scope, section| {
            let state = i.observe();
            let calls = Cell::new(0);
            let result = section
                .prepare_request_stream_introduction_if(scope, None, |snapshot| {
                    calls.set(calls.get() + 1);
                    // The callback holds no PG mutex or SQLite read transaction.
                    installation::with_pg(&i, |pg| assert!(pg.conn.is_autocommit()));
                    match snapshot {
                        Snapshot::PutObject { current: actual } => {
                            assert!(i.upload.is_none());
                            assert_eq!(actual, current.as_ref());
                        }
                        Snapshot::UploadPart {
                            upload,
                            part_number,
                        } => {
                            assert_eq!(Some(upload), i.upload.as_ref());
                            let crate::StreamUploadTarget::UploadPart {
                                part_number: expected,
                                ..
                            } = i.request.target
                            else {
                                panic!("target")
                            };
                            assert_eq!(part_number, expected);
                        }
                    }
                    Err::<(), _>("logical rejection")
                })
                .unwrap();
            assert!(matches!(result, Err("logical rejection")));
            assert_eq!(calls.get(), 1);
            assert_eq!(i.observe(), state);
            // A read/decision rejection has not claimed the scope or allocated
            // anything. A new read can prepare using the same exact reservation.
            let (prepared, value) = section
                .prepare_request_stream_introduction_if(scope, None, |_| Ok::<_, &str>(17))
                .unwrap()
                .unwrap();
            assert_eq!(value, 17);
            assert_eq!(prepared.installation(), Installed::NoAcceptanceObserved);
            drop(prepared);
            assert_eq!(i.observe(), state);
        });
        assert_eq!(reservations(&i), before);
    }
}

#[test]
fn staging_stream_introduction_decision_revalidates_facts_after_callback() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        let before = scoped!(i, |scope, section| {
            let mut changed = None;
            let error = section.prepare_request_stream_introduction_if(scope, None, |snapshot| {
                match snapshot {
                    Snapshot::PutObject { current } => {
                        assert!(current.is_none());
                        put_current(&i, false);
                    }
                    Snapshot::UploadPart { upload, .. } => {
                        assert_eq!(Some(upload), i.upload.as_ref());
                        installation::with_pg(&i, |pg| {
                            assert_eq!(pg.conn.execute("UPDATE multipart_uploads SET initiated_at = initiated_at + 1 WHERE upload_id = ?1", [&upload.upload_id]).unwrap(), 1);
                            refresh(pg);
                        });
                    }
                }
                changed = Some(i.observe());
                Ok::<_, &str>(())
            }).err().expect("changed exact precondition");
            if i.upload.is_some() {
                assert!(
                    matches!(
                        error,
                        crate::node_runtime::pg_store::StreamIntroductionError::Metadata(
                            MetadataError::NoSuchUpload { .. }
                        )
                    ),
                    "{error}"
                );
            } else {
                assert!(
                    matches!(
                        error,
                        crate::node_runtime::pg_store::StreamIntroductionError::Action(
                            crate::ObjectPgActionError::StaleObjectReadSubject
                        )
                    ),
                    "{error}"
                );
            }
            assert_eq!(
                i.observe(),
                changed.unwrap(),
                "no command/session/window allocated after stale decision"
            );
            let (prepared, ()) = section
                .prepare_request_stream_introduction_if(scope, None, |snapshot| {
                    match snapshot {
                        Snapshot::PutObject { current } => assert!(current.is_some()),
                        Snapshot::UploadPart { upload, .. } => {
                            assert_ne!(Some(upload), i.upload.as_ref())
                        }
                    }
                    Ok::<_, &str>(())
                })
                .unwrap()
                .unwrap();
            drop(prepared);
        });
        assert_eq!(reservations(&i), before);
    }
}

#[test]
fn staging_stream_introduction_decision_invalid_uploads_never_reach_callback() {
    for case in ["key", "bucket", "terminal", "missing"] {
        let i = inputs(multipart_target());
        installation::with_pg(&i, |pg| {
            let upload = i.upload.as_ref().unwrap();
            let sql = match case {
                "key" => "UPDATE multipart_uploads SET key = 'crossed-key' WHERE upload_id = ?1",
                "bucket" => {
                    "UPDATE multipart_uploads SET bucket = 'crossed-bucket' WHERE upload_id = ?1"
                }
                "terminal" => "UPDATE multipart_uploads SET state = 1 WHERE upload_id = ?1",
                "missing" => "DELETE FROM multipart_uploads WHERE upload_id = ?1",
                _ => unreachable!(),
            };
            assert_eq!(pg.conn.execute(sql, [&upload.upload_id]).unwrap(), 1);
            refresh(pg);
        });
        let before = scoped!(i, |scope, section| {
            let state = i.observe();
            let error = section
                .prepare_request_stream_introduction_if(scope, None, |_| -> Result<(), &str> {
                    panic!("invalid target reached decision")
                })
                .err()
                .expect("invalid upload");
            assert!(
                matches!(
                    error,
                    crate::node_runtime::pg_store::StreamIntroductionError::Metadata(
                        MetadataError::NoSuchUpload { .. }
                    )
                ),
                "{case}: {error}"
            );
            assert_eq!(i.observe(), state);
        });
        assert_eq!(reservations(&i), before);
    }
}

#[test]
fn staging_stream_introduction_decision_expiry_and_unwind_do_not_claim_scope() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for unwind in [false, true] {
            let now = crate::clock::current_time_millis();
            let clock = crate::clock::test_time_override_guard(now);
            let i = inputs(target.clone());
            let before = scoped!(i, |scope, section| {
                let state = i.observe();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    section
                        .prepare_request_stream_introduction_if(
                            scope,
                            None,
                            |_| -> Result<(), &str> {
                                if unwind {
                                    panic!("decision unwind");
                                }
                                clock.set(u64::MAX);
                                Ok(())
                            },
                        )
                        .map(|result| result.is_ok())
                }));
                if unwind {
                    assert!(result.is_err());
                } else {
                    assert!(result.unwrap().is_err());
                }
                assert_eq!(i.observe(), state);
                clock.set(now);
            });
            assert_eq!(reservations(&i), before);
        }
    }
}

#[test]
fn staging_stream_introduction_decision_pending_or_cold_prefix_never_calls_request() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for pending in [false, true] {
            let i = inputs(target.clone());
            let before = scoped!(i, |scope, section| {
                installation::with_pg(&i, |pg| {
                    if pending {
                        let bytes = i.f.context.encode_command().unwrap();
                        let context = ContextualCommand::decode_command(
                            bytes.bytes(),
                            bytes.checksum_crc64(),
                            &topology(),
                        )
                        .unwrap();
                        complete_pending::install(&mut context.into_submission(), pg).unwrap();
                    } else {
                        // Unrelated local mutation invalidates the validated
                        // prefix. Inspection must not silently revalidate it.
                        pg.conn
                            .execute_batch("CREATE TABLE decision_unrelated(value INTEGER)")
                            .unwrap();
                    }
                });
                let state = i.observe();
                let error = section
                    .prepare_request_stream_introduction_if(scope, None, |_| -> Result<(), &str> {
                        panic!("unsettled facts exposed")
                    })
                    .err()
                    .expect("unsettled prefix");
                assert!(
                    error.to_string().contains(if pending {
                        "with pending command"
                    } else {
                        "requires explicit local validation"
                    }),
                    "{error}"
                );
                assert_eq!(i.observe(), state);
            });
            assert_eq!(reservations(&i), before);
        }
    }
}

#[test]
fn staging_stream_introduction_decision_runs_once_across_uncertain_finish() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        scoped!(i, |scope, section| {
            let calls = Cell::new(0);
            let (owner, value) = section
                .prepare_request_stream_introduction_if(scope, None, |_| {
                    calls.set(calls.get() + 1);
                    Ok::<_, &str>("request result")
                })
                .unwrap()
                .unwrap();
            let id = owner.id();
            let failure = owner
                .test_finish(|stage, point| {
                    if (stage, point) == ("application", "after-commit") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "decision apply confirmation loss",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("uncertain apply");
            let window = failure.retry().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(window.id(), id);
            assert_eq!(calls.get(), 1);
            assert_eq!(value, "request result");
            finish::retained(&i);
        });
    }
}
