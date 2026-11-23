// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only finalization capture, not payload encryption/publication tests.
use super::*;
use crate::node_runtime::traits::PgMetadataStore;
use crate::types::ExpectedStreamAppendState;

#[test]
fn staging_stream_put_snapshot_captures_exact_predecessor_on_shared_pg() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, false, Some(10));
    let template = fresh_capture::template(StagingTarget::StreamPut);
    let crossed = (0..1000)
        .map(|i| crate::tests::object_key(format!("snapshot-canary-{i}")))
        .find(|key| {
            key != &template.subject.key
                && topology().object_pg_for(&template.subject.bucket, key)
                    == template.subject.object_pg.get()
        })
        .unwrap();
    assert_eq!(
        topology().object_pg_for(&template.subject.bucket, &crossed),
        template.subject.object_pg.get()
    );
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        for (key, etag) in [(&template.subject.key, 42), (&crossed, 99)] {
            pg.put_object_with_segments(
                &crate::PutLiveObjectReq {
                    bucket: template.subject.bucket.clone(),
                    key: key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("prior-owner"),
                    acl_grants: crate::AclGrants::default(),
                    public_read: false,
                    generation_id: crate::GenerationId::MIN,
                    size: 0,
                    etag: crate::ObjectEtag::single_part(etag),
                    ec: template.windows[0].geometry.ec,
                    layout: crate::ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: None,
                    system_metadata_blob: None,
                    object_lock: crate::ObjectLockState::default(),
                    encryption: crate::tests::committed_metadata_only_test_encryption(
                        template.subject.bucket_incarnation,
                        &template.subject.bucket,
                        key,
                        crate::GenerationId::MIN,
                    ),
                },
                &[],
            )
            .unwrap();
        }
        complete_application::anchor(&pg, f.context.id());
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let prepared = window
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let etag = crate::ObjectEtag::single_part(42).format();
        assert_eq!(prepared.existing_etag(), Some(etag.as_str()));
        let predecessor = prepared
            .test_snapshot()
            .stale_payload_source
            .as_ref()
            .unwrap()
            .as_live()
            .unwrap();
        assert_eq!(predecessor.key, template.subject.key);
        assert_eq!(predecessor.generation_id, crate::GenerationId::MIN);
        assert_eq!(predecessor.etag.format(), etag);
        drop(prepared);
        assert_eq!(observe(), before);
    });
}

#[test]
fn staging_stream_put_snapshot_rejects_allocated_unpublished_segment() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live(StagingTarget::StreamPut, false);
    allocation::with_confirmed_count(&f, "installed", 2, |section, mut windows| {
        let (_, request, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let allocated = windows
            .pop()
            .unwrap()
            .allocate_stream_embedded(section, &request, &expected, |_| Ok(()))
            .unwrap_or_else(|e| panic!("{}", e.error()));
        // Use the actual advanced cursor: comparing caller evidence alone is
        // insufficient when a write was allocated but never appended.
        let (owner, _, advanced) = allocation::inputs(&f, StagingTarget::StreamPut);
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let observe = || {
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            )
        };
        let before = observe();
        let failure = windows
            .pop()
            .unwrap()
            .prepare_stream_put_embedded(section, &advanced)
            .err()
            .expect("unpublished allocation cannot finalize");
        assert!(
            failure.error().to_string().contains("exact session/cursor"),
            "{}",
            failure.error()
        );
        assert_eq!(
            node.get_pg(f.context.id().pg_id().get())
                .unwrap()
                .get_stream_upload(&owner.subject.id.attempt)
                .unwrap()
                .next_segment_vid,
            owner.windows[0].end
        );
        drop((failure, allocated));
        assert_eq!(observe(), before);
    });
}

#[test]
fn staging_stream_put_snapshot_rejects_multipart_comparison_and_window() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for cross_expected in [false, true] {
        let f = allocation::setup_live(multipart_target(), false);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, multipart_target());
            let expected = if cross_expected {
                let ExpectedStreamAppendState::UploadPart {
                    mut session,
                    part_generation_id,
                    ..
                } = expected
                else {
                    unreachable!()
                };
                session.target = crate::StreamUploadTarget::PutObject;
                ExpectedStreamAppendState::PutObject {
                    session,
                    generation_id: part_generation_id,
                }
            } else {
                expected
            };
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let observe = || {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes(),
                )
            };
            let before = observe();
            let failure = window
                .prepare_stream_put_embedded(section, &expected)
                .err()
                .expect("multipart is not PUT authority");
            assert!(
                failure.error().to_string().contains(if cross_expected {
                    "snapshot: target"
                } else {
                    "PUT comparison evidence"
                }),
                "{}",
                failure.error()
            );
            assert_eq!(failure.into_window().id(), f.context.id());
            assert_eq!(observe(), before);
        });
    }
}

#[test]
fn staging_stream_put_snapshot_consumes_creation_or_append_without_mutation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        for history in ["installed", "inspected", "uncertain"] {
            let f = allocation::setup_live(StagingTarget::StreamPut, appended);
            allocation::with_confirmed(&f, history, |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                let observe = || {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    (
                        complete_node_startup::snapshot(&pg),
                        pg.conn.total_changes(),
                    )
                };
                let before = observe();
                let prepared = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{appended}/{history}: {}", e.error()));
                assert_eq!(prepared.id(), f.context.id());
                let snapshot = prepared.test_snapshot();
                let ExpectedStreamAppendState::PutObject {
                    session,
                    generation_id,
                } = expected
                else {
                    unreachable!()
                };
                assert_eq!(snapshot.session, session);
                assert_eq!(snapshot.generation_id, generation_id);
                assert_eq!(snapshot.generation_id, owner.subject.payload_generation);
                assert_eq!(snapshot.staging_segments.len(), usize::from(appended));
                assert_eq!(
                    snapshot.session.next_segment_vid,
                    owner.windows.last().unwrap().start
                );
                assert!(prepared.existing_etag().is_none());
                assert_eq!(observe(), before);
                drop(prepared);
                assert_eq!(
                    observe(),
                    before,
                    "snapshot Drop cannot clean or release custody"
                );
            });
        }
    }
}

#[test]
fn staging_stream_put_snapshot_rejects_crossed_authority_and_preserves_window() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for case in [
        "session",
        "encryption",
        "generation",
        "cursor",
        "expired",
        "pending",
        "cold",
    ] {
        let f = allocation::setup_live(StagingTarget::StreamPut, true);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, mut expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let original = window.installation_observation();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let ExpectedStreamAppendState::PutObject {
                session,
                generation_id,
            } = &mut expected
            else {
                unreachable!()
            };
            match case {
                "session" => session.created_at += 1,
                "encryption" => {
                    session.encryption =
                        crate::ObjectEncryption::SseS3(crate::SseS3ObjectState::new(
                            1,
                            [2; crate::SSE_S3_WRAP_NONCE_LEN],
                            [9; crate::SSE_S3_WRAPPED_DEK_LEN],
                            [4; crate::SSE_S3_SEGMENT_NONCE_PREFIX_LEN],
                        ))
                }
                "generation" => {
                    *generation_id = crate::GenerationId::new(generation_id.get() + 1).unwrap()
                }
                "cursor" => {
                    session.next_segment_vid =
                        crate::GenerationId::new(session.next_segment_vid.get() + 1).unwrap()
                }
                "pending" => {
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                    complete_pending::install(&mut next.into_submission(), &pg).unwrap();
                }
                "cold" => node
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .complete_prefix_validation
                    .invalidate(),
                "expired" => (),
                _ => unreachable!(),
            }
            let observe = || {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes(),
                )
            };
            let before = observe();
            let result = if case == "expired" {
                crate::clock::with_time_override(owner.windows.last().unwrap().cutoff_ms, || {
                    window.prepare_stream_put_embedded(section, &expected)
                })
            } else {
                window.prepare_stream_put_embedded(section, &expected)
            };
            let failure = result.err().unwrap_or_else(|| panic!("{case} accepted"));
            if matches!(case, "session" | "encryption" | "generation") {
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("captured session authority"),
                    "{case}: {}",
                    failure.error()
                );
            }
            if case == "cursor" {
                assert!(failure.error().to_string().contains("exact session/cursor"));
            }
            let window = failure.into_window();
            assert_eq!(window.id(), f.context.id());
            assert_eq!(window.installation_observation(), original);
            assert_eq!(observe(), before);
            drop(window);
            assert_eq!(observe(), before);
        });
    }
}
