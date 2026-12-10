// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::metadata_command::MetadataCommandPayload;
use crate::node_runtime::pg_store::PendingMetadataCommandSlotInsertError as InsertError;
use crate::node_runtime::pg_store::StagingWindowInspectionDescription;
use crate::node_runtime::traits::PgMetadataStore;

#[test]
fn staging_parked_upload_part_abort_install_rederives_manifest_and_retries() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        let f = allocation::setup_live(multipart_target(), appended);
        allocation::with_confirmed(&f, "installed", |_, _| {
            let (owner, _, expected) = allocation::inputs(&f, multipart_target());
            let id = f.context.id();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let field = f.context.encode_field().unwrap();
            let description = StagingWindowInspectionDescription::decode(&field[7..]).unwrap();
            let topology = topology();
            let prefix = pg.metadata_command_replica_state().unwrap();
            let build = || {
                let read = pg.command_build_snapshot().unwrap();
                let command = description
                    .request(&topology)
                    .unwrap()
                    .stream_part_abort_command_in_transaction(
                        &pg,
                        NodeId::new(4),
                        prefix,
                        &expected,
                    )
                    .unwrap();
                read.finish().unwrap();
                command
            };
            let original = build();
            let before = complete_pending::observe(&pg);
            let after_drift = std::cell::Cell::new(None);
            let result = description.request(&topology).unwrap().test_install_parked_part_abort(
                &pg, &topology, NodeId::new(4), prefix, &expected, || {
                    if appended {
                        // Change the encoded manifest without changing its retained
                        // physical reference. Rechecking only custody would pass.
                        assert_eq!(pg.conn.execute(
                            "UPDATE stream_upload_segments SET payload_crc64 = payload_crc64 + 1 WHERE session_id = ?1",
                            [&owner.subject.id.attempt],
                        ).unwrap(), 1);
                        let changed = build();
                        assert_eq!(changed.id(), original.id());
                        assert_ne!(changed, original);
                    } else {
                        assert_eq!(pg.conn.execute(
                            "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                            rusqlite::params![owner.windows.last().unwrap().end.get(), owner.subject.id.attempt],
                        ).unwrap(), 1);
                    }
                    after_drift.set(Some(pg.conn.total_changes()));
                },
            );
            assert!(
                matches!(
                    result,
                    Err(InsertError::Definitive(
                        crate::StoreError::RouteCapabilitySubjectMismatch {
                            operation:
                                "parked UploadPart abort installation exact retained command"
                        }
                    ))
                ),
                "{result:?}"
            );
            assert_eq!(complete_pending::observe(&pg), before);
            assert_eq!(Some(pg.conn.total_changes()), after_drift.get());
            assert!(pg
                .inspect_complete_pending_command(4, &topology)
                .unwrap()
                .is_none());

            if !appended {
                pg.conn
                    .execute(
                        "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                        rusqlite::params![
                            owner.windows.last().unwrap().start.get(),
                            owner.subject.id.attempt
                        ],
                    )
                    .unwrap();
            }
            let command = build();
            let install = || {
                description
                    .request(&topology)
                    .unwrap()
                    .test_install_parked_part_abort(
                        &pg,
                        &topology,
                        NodeId::new(4),
                        prefix,
                        &expected,
                        || {},
                    )
            };
            assert!(matches!(
                PgStore::test_with_lost_complete_install_confirmation(install),
                Err(InsertError::MayHaveApplied(_)),
            ));
            let installed = (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            );
            let (bytes, checksum) = install().unwrap();
            let context = ContextualCommand::decode_command(&bytes, checksum, &topology).unwrap();
            context.assert_command_for_test(&command);
            assert_eq!(
                installed,
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes()
                )
            );
            assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
            let slot = pg
                .inspect_complete_pending_command(4, &topology)
                .unwrap()
                .unwrap();
            assert_eq!(slot.id, command.id());
            assert!(!slot.publication_started);
        });
    }
}

#[test]
fn staging_parked_upload_part_abort_command_is_exact_and_proof_free() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        let f = allocation::setup_live_with_floor(multipart_target(), appended, Some(10));
        allocation::with_confirmed(&f, "installed", |_, _| {
            let (owner, _, expected) = allocation::inputs(&f, multipart_target());
            let id = f.context.id();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let field = f.context.encode_field().unwrap();
            let desc = StagingWindowInspectionDescription::decode(&field[7..]).unwrap();
            let topology = topology();
            let window = desc.request(&topology).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            let build = |expected: &crate::ExpectedStreamAppendState| {
                window.stream_part_abort_command_in_transaction(
                    &pg,
                    NodeId::new(4),
                    prefix,
                    expected,
                )
            };
            assert!(build(&expected)
                .unwrap_err()
                .to_string()
                .contains("enclosing transaction"));
            let before = (pg.conn.total_changes(), complete_pending::observe(&pg));
            let read = window
                .inspect_primary(&pg, NodeId::new(4), id.cluster_epoch())
                .unwrap();
            let command = build(&expected).unwrap();
            let MetadataCommandPayload::AbortStreamUpload(abort) = command.payload() else {
                panic!("expected ordinary abort");
            };
            let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
            assert_eq!(command.id().pg_id(), id.pg_id());
            assert_eq!(command.id().cluster_epoch(), id.cluster_epoch());
            assert_eq!(command.id().log_index().get(), prefix.applied_log_index + 1);
            assert_eq!(abort.bucket, session.bucket);
            assert_eq!(abort.key, session.key);
            assert_eq!(abort.session_id, session.session_id);
            assert!(abort.stream_create_bucket_write_reservation.is_none());
            assert_eq!(
                abort.staged_segments,
                pg.list_stream_segments(&session.session_id).unwrap()
            );
            assert_eq!(abort.staged_segments.len(), usize::from(appended));
            assert!(window
                .stream_put_abort_command_in_transaction(&pg, NodeId::new(4), prefix, &expected)
                .is_err());
            for field in ["part", "part generation", "upload generation"] {
                let mut crossed = expected.clone();
                let crate::ExpectedStreamAppendState::UploadPart {
                    session,
                    upload,
                    part_generation_id,
                } = &mut crossed
                else {
                    unreachable!()
                };
                match field {
                    "part" => {
                        let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                            &mut session.target
                        else {
                            unreachable!()
                        };
                        *part_number += 1;
                    }
                    "part generation" => *part_generation_id = crate::GenerationId::MIN,
                    "upload generation" => {
                        upload.object_generation_id =
                            crate::GenerationId::new(upload.object_generation_id.get() + 1).unwrap()
                    }
                    _ => unreachable!(),
                }
                assert!(
                    build(&crossed)
                        .unwrap_err()
                        .to_string()
                        .contains("subject/cursor/codec"),
                    "{field}"
                );
            }
            read.finish().unwrap();
            assert_eq!(
                (pg.conn.total_changes(), complete_pending::observe(&pg)),
                before
            );
            let crate::ExpectedStreamAppendState::UploadPart { upload, .. } = &expected else {
                unreachable!()
            };
            assert_eq!(
                pg.conn
                    .execute(
                        "DELETE FROM multipart_uploads WHERE upload_id = ?1",
                        [&upload.upload_id]
                    )
                    .unwrap(),
                1
            );
            let changes = pg.conn.total_changes();
            let read = pg.command_build_snapshot().unwrap();
            assert_eq!(build(&expected).unwrap(), command);
            read.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
            pg.conn
                .execute(
                    "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                    rusqlite::params![owner.windows.last().unwrap().end.get(), session.session_id],
                )
                .unwrap();
            let changes = pg.conn.total_changes();
            let read = pg.command_build_snapshot().unwrap();
            assert!(build(&expected)
                .unwrap_err()
                .to_string()
                .contains("allocator advanced past the parked cursor"));
            read.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
            if appended {
                pg.conn
                    .execute(
                        "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                        rusqlite::params![
                            owner.windows.last().unwrap().start.get(),
                            session.session_id
                        ],
                    )
                    .unwrap();
                assert_eq!(
                    pg.conn
                        .execute(
                            "DELETE FROM stream_upload_segments WHERE session_id = ?1",
                            [&session.session_id],
                        )
                        .unwrap(),
                    1
                );
                let before = (pg.conn.total_changes(), complete_pending::observe(&pg));
                let read = pg.command_build_snapshot().unwrap();
                assert!(build(&expected)
                    .unwrap_err()
                    .to_string()
                    .contains("retained selected prefix"));
                read.finish().unwrap();
                assert_eq!(
                    (pg.conn.total_changes(), complete_pending::observe(&pg)),
                    before
                );
            }
        });
    }
}

#[test]
fn staging_parked_put_abort_command_binds_exact_session_and_manifest_read_only() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, appended, Some(10));
        allocation::with_confirmed(&f, "installed", |_section, _window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let id = f.context.id();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let field = f.context.encode_field().unwrap();
            let description = StagingWindowInspectionDescription::decode(&field[7..]).unwrap();
            let topology = topology();
            let window = description.request(&topology).unwrap();
            let read = window
                .inspect_primary(&pg, NodeId::new(4), id.cluster_epoch())
                .unwrap();
            let prefix = *read.prefix();
            let command = window
                .stream_put_abort_command_in_transaction(&pg, NodeId::new(4), prefix, &expected)
                .unwrap();
            read.finish().unwrap();

            // A corrupt current object must not become a prerequisite for
            // closing this independent stream.
            let prior = crate::PutLiveObjectReq {
                bucket: owner.subject.bucket.clone(),
                key: owner.subject.key.clone(),
                version_id: crate::VersionId::Null,
                owner: crate::OwnerIdentity::from_principal("prior-owner"),
                acl_grants: Default::default(),
                public_read: false,
                generation_id: crate::GenerationId::MIN,
                size: 0,
                etag: crate::ObjectEtag::single_part(42),
                ec: owner.windows[0].geometry.ec,
                layout: crate::ObjectLayout::Standard,
                tags: None,
                metadata_blob: None,
                system_metadata_blob: None,
                object_lock: Default::default(),
                encryption: crate::tests::committed_metadata_only_test_encryption(
                    owner.subject.bucket_incarnation,
                    &owner.subject.bucket,
                    &owner.subject.key,
                    crate::GenerationId::MIN,
                ),
            };
            let build =
                |pg: &PgStore,
                 window: &crate::node_runtime::pg_store::StagingWindowConfirmationRequest<'_>,
                 prefix,
                 expected: &crate::ExpectedStreamAppendState| {
                    window.stream_put_abort_command_in_transaction(
                        pg,
                        NodeId::new(4),
                        prefix,
                        expected,
                    )
                };
            // Use a valid committed generation that does not alias the session.
            assert_ne!(owner.subject.payload_generation, prior.generation_id);
            pg.put_object_with_segments(&prior, &[]).unwrap();
            assert_eq!(
                pg.conn
                    .execute(
                        "UPDATE objects SET encryption_state = ?1 WHERE bucket = ?2 AND key = ?3",
                        rusqlite::params![&[0xFFu8; 4], prior.bucket, prior.key]
                    )
                    .unwrap(),
                1
            );
            assert!(
                matches!(pg.get_object_meta(&prior.bucket, &prior.key), Err(error) if !matches!(error, crate::MetadataError::ObjectNotFound))
            );

            assert!(build(&pg, &window, prefix, &expected)
                .unwrap_err()
                .to_string()
                .contains("enclosing transaction"));
            let changes = pg.conn.total_changes();
            // Direct fixture edits invalidate the settled-prefix cache. Use a
            // read transaction to exercise construction independently of that
            // admission check; the replicated prefix itself is unchanged.
            let read = pg.command_build_snapshot().unwrap();
            assert_eq!(build(&pg, &window, prefix, &expected).unwrap(), command);
            let crate::metadata_command::MetadataCommandPayload::AbortStreamUpload(abort) =
                command.payload()
            else {
                panic!("expected ordinary stream abort");
            };
            assert_eq!(command.id().pg_id(), id.pg_id());
            assert_eq!(command.id().cluster_epoch(), id.cluster_epoch());
            assert_eq!(command.id().log_index().get(), prefix.applied_log_index + 1);
            let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
            assert_eq!(abort.session_id, session.session_id);
            assert_eq!(abort.bucket, session.bucket);
            assert_eq!(abort.key, session.key);
            assert!(session.bucket_write_reservation.is_some());
            assert_eq!(
                abort.stream_create_bucket_write_reservation,
                session.bucket_write_reservation
            );
            assert_eq!(
                abort.staged_segments,
                pg.list_stream_segments(&session.session_id).unwrap()
            );
            assert_eq!(abort.staged_segments.len(), usize::from(appended));
            let mut crossed = expected.clone();
            let crate::ExpectedStreamAppendState::PutObject { generation_id, .. } = &mut crossed
            else {
                unreachable!()
            };
            *generation_id = crate::GenerationId::MIN;
            assert!(build(&pg, &window, prefix, &crossed)
                .unwrap_err()
                .to_string()
                .contains("subject/cursor/codec"));
            let mut crossed_prefix = prefix;
            crossed_prefix.applied_log_index += 1;
            assert!(matches!(
                build(&pg, &window, crossed_prefix, &expected),
                Err(E::PrefixDisagreement)
            ));
            read.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), changes);

            // The shared close validator deliberately permits an allocated
            // cursor. The parked request must not adopt that newer allocation.
            assert_eq!(
                pg.conn
                    .execute(
                        "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                        rusqlite::params![
                            owner.windows.last().unwrap().end.get(),
                            session.session_id
                        ],
                    )
                    .unwrap(),
                1
            );
            let changes = pg.conn.total_changes();
            let read = pg.command_build_snapshot().unwrap();
            assert!(build(&pg, &window, prefix, &expected)
                .unwrap_err()
                .to_string()
                .contains("allocator advanced past the parked cursor"));
            read.finish().unwrap();
            assert_eq!(pg.conn.total_changes(), changes);
        });
    }
}

#[test]
fn staging_parked_put_abort_install_rederives_inside_slot_transaction() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for renew_proof in [false, true] {
        let f = allocation::setup_live(StagingTarget::StreamPut, true);
        allocation::with_confirmed(&f, "installed", |_section, _window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let field = f.context.encode_field().unwrap();
            let description = StagingWindowInspectionDescription::decode(&field[7..]).unwrap();
            let topology = topology();
            let prefix = pg.metadata_command_replica_state().unwrap();
            let read = pg.command_build_snapshot().unwrap();
            let original = description
                .request(&topology)
                .unwrap()
                .stream_put_abort_command_in_transaction(&pg, NodeId::new(4), prefix, &expected)
                .unwrap();
            read.finish().unwrap();
            let before = complete_pending::observe(&pg);
            let mut after_drift = None;
            let result = description
            .request(&topology)
            .unwrap()
            .test_install_parked_put_abort(
                &pg,
                &topology,
                NodeId::new(4),
                prefix,
                &expected,
                || {
                    if renew_proof {
                        assert_eq!(pg.conn.execute(
                            "UPDATE stream_uploads SET bucket_write_lease_deadline = bucket_write_lease_deadline + 1 WHERE session_id = ?1",
                            [&owner.subject.id.attempt],
                        ).unwrap(), 1);
                        // The stable session and owner checks still pass after
                        // renewal. Only the complete command equality can reject.
                        let read = pg.command_build_snapshot().unwrap();
                        let rebuilt = description.request(&topology).unwrap()
                            .stream_put_abort_command_in_transaction(&pg, NodeId::new(4), prefix, &expected).unwrap();
                        assert_eq!(rebuilt.id(), original.id());
                        assert_ne!(rebuilt, original);
                        read.finish().unwrap();
                    } else {
                    pg.conn
                        .execute(
                            "UPDATE stream_uploads SET next_segment_vid = ?1 WHERE session_id = ?2",
                            rusqlite::params![
                                owner.windows.last().unwrap().end.get(),
                                owner.subject.id.attempt
                            ],
                        )
                        .unwrap();
                    }
                    after_drift = Some((
                        complete_node_startup::snapshot(&pg),
                        pg.conn.total_changes(),
                    ));
                },
            );
            assert!(
                matches!(
                    result,
                    Err(InsertError::Definitive(
                        crate::StoreError::RouteCapabilitySubjectMismatch {
                            operation: "parked PUT abort installation exact retained command"
                        }
                    ))
                ),
                "{result:?}"
            );
            assert_eq!(complete_pending::observe(&pg), before);
            assert_eq!(
                after_drift,
                Some((
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes()
                ))
            );
        });
    }
}

#[test]
fn staging_parked_put_abort_install_retries_exact_slot_after_lost_confirmation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for appended in [false, true] {
        let f = allocation::setup_live(StagingTarget::StreamPut, appended);
        allocation::with_confirmed(&f, "installed", |_section, _window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let id = f.context.id();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let field = f.context.encode_field().unwrap();
            let description = StagingWindowInspectionDescription::decode(&field[7..]).unwrap();
            let topology = topology();
            let prefix = pg.metadata_command_replica_state().unwrap();
            let install = || {
                description
                    .request(&topology)
                    .unwrap()
                    .test_install_parked_put_abort(
                        &pg,
                        &topology,
                        NodeId::new(4),
                        prefix,
                        &expected,
                        || {},
                    )
            };
            let result = PgStore::test_with_lost_complete_install_confirmation(install);
            assert!(
                matches!(
                    result,
                    Err(InsertError::MayHaveApplied(
                        crate::StoreError::OperationDeadlineExceeded {
                            context: "injected lost complete installation confirmation"
                        }
                    ))
                ),
                "{result:?}"
            );
            let before_retry = (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            );
            let pending = pg
                .inspect_complete_pending_command(4, &topology)
                .unwrap()
                .unwrap();
            assert!(!pending.publication_started);
            assert_eq!(pending.id.log_index().get(), id.log_index().get() + 1);
            let (stored_bytes, stored_crc): (Vec<u8>, i64) = pg
                .conn
                .query_row(
                    "SELECT command_bytes, command_checksum FROM metadata_command_pending_slot",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            let (bytes, checksum) = install().unwrap();
            assert_eq!(bytes, stored_bytes);
            assert_eq!(checksum, stored_crc as u64);
            assert_eq!(
                before_retry,
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes()
                )
            );
            assert!(pg.get_stream_upload(&owner.subject.id.attempt).is_ok());
            assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);

            pg.conn
                .execute_batch("UPDATE metadata_command_pending_slot SET scope_bucket = NULL")
                .unwrap();
            let before_retry = (
                complete_node_startup::snapshot(&pg),
                pg.conn.total_changes(),
            );
            let result = install();
            assert!(
                matches!(
                    result,
                    Err(InsertError::MayHaveApplied(
                        crate::StoreError::RouteCapabilitySubjectMismatch {
                            operation: "pending-staging-install-existing-scope"
                        }
                    ))
                ),
                "{result:?}"
            );
            assert_eq!(
                before_retry,
                (
                    complete_node_startup::snapshot(&pg),
                    pg.conn.total_changes()
                )
            );
        });
    }
}
