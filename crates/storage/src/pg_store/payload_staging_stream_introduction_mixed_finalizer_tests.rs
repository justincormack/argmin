// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Source-bearing cleanup across mixed cohorts and retained-lineage gates.
use super::*;

#[path = "payload_staging_stream_introduction_remote_finalizer_tests.rs"]
mod remote;

#[test]
fn staging_stream_introduction_mixed_finalizer_requires_completed_proof_at_retirement() {
    for count in [0, 1] {
        for stop in ["retirement", "retirement-reply"] {
            run_destination_with_proof_damage(
                PhysicalSource::CompletedFinalizer(count),
                Some(stop),
                true,
            );
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finalizer_requires_reclaimed_proof_at_retirement() {
    for count in [0, 1] {
        for stop in ["retirement", "retirement-reply"] {
            run_destination_with_proof_damage(
                PhysicalSource::ReclaimedFinalizer(count),
                Some(stop),
                true,
            );
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_crossed_retained_manifest() {
    for reclaimed in [false, true] {
        for first in [0, 2] {
            for tls in [false, true] {
                let fixture = if reclaimed {
                    PhysicalSource::ReclaimedFinalizer(1)
                } else {
                    PhysicalSource::CompletedFinalizer(1)
                };
                let (mut i, Physical::CompletedFinalizer(source)) =
                    physical_inputs_with_key(multipart_target(), first, tls, fixture, true)
                else {
                    unreachable!()
                };
                i.upload = Some(source.bind_waiter(&mut i.request, false, true));
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                    let node = i.f.node(NodeId::new(4));
                    let attempt = &i.request.session_id;
                    let original_owner = {
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let read = pg.command_build_snapshot().unwrap();
                        assert!(i.f.context.inspect_mixed_contender_subject(&pg).is_ok());
                        let owner = sql::load(&pg.conn, id.pg_id(), attempt).unwrap().unwrap();
                        read.finish().unwrap();
                        owner
                    };
                    assert_eq!(original_owner.references.len(), 1);
                    let original = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    assert!(held.iter().any(|row| source.proof().matches_record(row)));
                    let cases = [
                        ("reference sizes", "UPDATE payload_staging_references SET logical_size = logical_size + ?1, stored_size = stored_size + ?1", 1),
                        ("selected window epoch", "UPDATE payload_staging_windows SET placement_epoch = placement_epoch + ?1", 1),
                        ("reference destination", "UPDATE payload_staging_references SET destination = destination + ?1", if reclaimed { -1 } else { 1 }),
                    ];
                    for (case, update, delta) in cases {
                        let update = format!("{update} WHERE attempt = ?2 AND window_index = 0");
                        {
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            assert_eq!(pg.conn.execute(&update, rusqlite::params![delta, attempt]).unwrap(), 1);
                            let read = pg.command_build_snapshot().unwrap();
                            let damaged = sql::load(&pg.conn, id.pg_id(), attempt).unwrap().unwrap();
                            damaged.validate(&topology()).unwrap();
                            assert_ne!(damaged, original_owner);
                            assert_eq!(damaged.subject, original_owner.subject);
                            assert_eq!(damaged.resources, original_owner.resources);
                            let error = i.f.context.inspect_mixed_contender_subject(&pg).err().expect(case);
                            let expected = if case == "reference destination" {
                                "mixed finalizer requires retained unpublished, selected, displaced, completed-object or reclaim custody"
                            } else {
                                "staging part publication disagrees with the retained selected prefix"
                            };
                            assert!(error.to_string().contains(expected), "{case}: {error}");
                            read.finish().unwrap();
                        }
                        let damaged = i.f.observe();
                        // No peer servers: this must fail before publication and transport.
                        for _ in 0..2 {
                            let failure = section.inspect_request_stream_introduction_contender(scope).unwrap()
                                .into_mixed_drain(&replicas).err().unwrap_or_else(|| panic!("{case} passed mixed admission"));
                            assert!(failure.error().to_string().contains("mixed stream introduction contender requires validated retained subject"), "{case}: {}", failure.error());
                            drop(failure);
                            assert!(i.f.observe() == damaged, "{case}: admission changed a member");
                            assert!(i.f.shadows() == shadows);
                            assert_eq!(reservations(&i), held);
                            assert_eq!(slot_count(&i), 1);
                        }
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.conn.execute(&update, rusqlite::params![-delta, attempt]).unwrap(), 1);
                    }
                    assert!(i.f.observe().iter().zip(&original).all(|((actual, _), (expected, _))| actual == expected));
                    source.require(&i.f);
                    assert!(section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).is_ok());
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finalizer_requires_exact_source_tombstone() {
    for count in [0, 1] {
        for first in [0, 2] {
            for tls in [false, true] {
                let (mut i, Physical::CompletedFinalizer(source)) = physical_inputs_with_key(
                    multipart_target(),
                    first,
                    tls,
                    PhysicalSource::ReclaimedFinalizer(count),
                    true,
                ) else {
                    unreachable!()
                };
                i.upload = Some(source.bind_waiter(&mut i.request, false, true));
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                    let node = i.f.node(NodeId::new(4));
                    // This fixture installs its follow-up immediately after the duplicate's tombstone.
                    let position = rusqlite::params![id.cluster_epoch().get(), id.pg_id().get(), id.log_index().get() - 1];
                    let source_row = "WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3 AND abandoned = 1";
                    let original = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    assert!(held.iter().any(|row| source.proof().matches_record(row)));
                    let (bytes, previous_hash): (Vec<u8>, i64) = {
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), &topology()).unwrap().read(&pg, 4).unwrap();
                        pending.require_mixed_stream_introduction_contender(&i.proof).unwrap();
                        pg.conn.execute(&format!("CREATE TEMP TABLE saved_mixed_source AS SELECT * FROM metadata_command_log {source_row}"), position).unwrap();
                        pg.conn.query_row("SELECT command_bytes, previous_log_hash FROM saved_mixed_source", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
                    };
                    for case in ["missing", "crossed source digest", "broken hash link"] {
                        {
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let changed = match case {
                                "missing" => pg.conn.execute(&format!("DELETE FROM metadata_command_log {source_row}"), position),
                                "crossed source digest" => {
                                    // Tombstone V2 ends with the source SHA-256. Preserve the
                                    // source ID and original source CRC. Reseal the row so
                                    // the exact identity check, not row CRC, rejects it.
                                    let mut crossed = bytes.clone();
                                    *crossed.last_mut().unwrap() ^= 1;
                                    let checksum = checksum::crc64::checksum(&crossed);
                                    let index = crate::metadata_command::MetadataCommandLogIndex::new(id.log_index().get() - 1).unwrap();
                                    let hash = crate::metadata_command::metadata_command_log_hash(id.cluster_epoch(), id.pg_id(), index, previous_hash as u64, checksum).value();
                                    pg.conn.execute(&format!("UPDATE metadata_command_log SET command_bytes = ?4, command_checksum = ?5, log_hash = ?6 {source_row}"), rusqlite::params![id.cluster_epoch().get(), id.pg_id().get(), index.get(), crossed, checksum as i64, hash as i64])
                                }
                                "broken hash link" => pg.conn.execute(&format!("UPDATE metadata_command_log SET log_hash = ~log_hash {source_row}"), position),
                                _ => unreachable!(),
                            };
                            assert_eq!(changed.unwrap(), 1);
                        }
                        let damaged = i.f.observe();
                        // No peers are serving. A missing or damaged tombstone
                        // must fail at admission, not after marking publication.
                        for _ in 0..2 {
                            let error = section.inspect_request_stream_introduction_contender(scope)
                                .err().unwrap_or_else(|| panic!("{case} passed pending inspection"));
                            let message = error.to_string();
                            assert!(message.contains("derive complete pending command indexes"), "{case}: {error}");
                            let expected = match case {
                                "missing" => "requires exact durable terminal abandonment",
                                "crossed source digest" => "conflicts with already-applied log index",
                                "broken hash link" => "metadata command log hash mismatch",
                                _ => unreachable!(),
                            };
                            assert!(message.contains(expected), "{case}: {error}");
                            assert!(i.f.observe() == damaged, "{case}: admission changed a member");
                            assert!(i.f.shadows() == shadows);
                            assert_eq!(reservations(&i), held);
                            assert_eq!(slot_count(&i), 1);
                        }
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.conn.execute("INSERT OR REPLACE INTO metadata_command_log SELECT * FROM saved_mixed_source", []).unwrap(), 1);
                    }
                    node.get_pg(id.pg_id().get()).unwrap().conn.execute_batch("DROP TABLE saved_mixed_source").unwrap();
                    assert!(i.f.observe().iter().zip(&original).all(|((actual, _), (expected, _))| actual == expected));
                    source.require(&i.f);
                    assert!(section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).is_ok());
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_damaged_empty_reclaim() {
    damaged_reclaim(0);
}

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_damaged_encrypted_reclaim() {
    damaged_reclaim(1);
}

fn damaged_reclaim(count: usize) {
    for first in [0, 2] {
        for tls in [false, true] {
            let (mut i, Physical::CompletedFinalizer(source)) = physical_inputs_with_key(
                multipart_target(),
                first,
                tls,
                PhysicalSource::ReclaimedFinalizer(count),
                true,
            ) else {
                unreachable!()
            };
            let upload = source.bind_waiter(&mut i.request, false, true);
            let generation = upload.object_generation_id;
            i.upload = Some(upload);
            let crate::StreamUploadTarget::UploadPart { part_number, .. } = i.request.target else {
                unreachable!()
            };
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let id = i.f.context.id();
                let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                let section = route.lock_until(deadline()).unwrap();
                let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                let primary = i.f.node(NodeId::new(4));
                let root = {
                    let pg = primary.get_pg(id.pg_id().get()).unwrap();
                    let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), &topology())
                        .unwrap().read(&pg, 4).unwrap();
                    pending.require_mixed_stream_introduction_contender(&i.proof).unwrap();
                    pg.get_multipart_reclaim(&i.request.bucket, &i.request.key, generation).unwrap().unwrap()
                };
                let selected = root.parts.iter().position(|part| part.part_number == part_number).unwrap();
                assert_eq!(root.parts[selected].segments.len(), count);
                let mut crossed = root.clone();
                crossed.generation_id = crate::GenerationId::new(i64::MAX as u64).unwrap();
                let mut missing_part = root.clone();
                missing_part.parts.remove(selected);
                assert!(!missing_part.parts.is_empty(), "keep the sibling part");
                let mut cases = vec![
                    ("missing root", None),
                    ("crossed generation", Some(crossed)),
                    ("missing selected part", Some(missing_part)),
                ];
                if count != 0 {
                    let mut missing = root.clone();
                    missing.parts[selected].segments.clear();
                    cases.push(("missing selected segment", Some(missing)));
                    let mut crossed = root.clone();
                    crossed.parts[selected].segments[0].segment_okh[0] ^= 1;
                    cases.push(("crossed segment hash", Some(crossed)));
                    let mut crossed = root.clone();
                    crossed.parts[selected].segments[0].segment_vid = crate::GenerationId::new(i64::MAX as u64).unwrap();
                    cases.push(("crossed segment VID", Some(crossed)));
                    let mut crossed = root.clone();
                    crossed.parts[selected].segments[0].data_pg_id ^= 1;
                    cases.push(("crossed segment data PG", Some(crossed)));
                    let mut crossed = root.clone();
                    crossed.parts[selected].segments[0].segment_index += 1;
                    cases.push(("crossed segment index", Some(crossed)));
                    let mut crossed = root.clone();
                    crossed.parts[selected].segments[0].ec.m += 1;
                    cases.push(("crossed segment EC geometry", Some(crossed)));
                }
                let original = i.f.observe();
                let shadows = i.f.shadows();
                let held = reservations(&i);
                assert!(held.iter().any(|row| source.proof().matches_record(row)));
                for (case, replacement) in cases {
                    {
                        let pg = primary.get_pg(id.pg_id().get()).unwrap();
                        pg.delete_multipart_reclaim(&root.bucket, &root.key, generation).unwrap();
                        if let Some(record) = &replacement {
                            pg.put_multipart_reclaim(record).unwrap();
                            assert_eq!(pg.get_multipart_reclaim(&root.bucket, &root.key, record.generation_id).unwrap().as_ref(), Some(record), "{case}");
                        }
                        assert_eq!(pg.get_multipart_reclaim(&root.bucket, &root.key, generation).unwrap().as_ref(),
                            replacement.as_ref().filter(|record| record.generation_id == generation), "{case}");
                    }
                    let damaged = i.f.observe();
                    // No peer servers: a damaged record must fail the mixed
                    // subject gate before any publication or transport.
                    for _ in 0..2 {
                        let failure = section.inspect_request_stream_introduction_contender(scope).unwrap()
                            .into_mixed_drain(&replicas).err().unwrap_or_else(|| panic!("{case} passed mixed admission"));
                        assert!(failure.error().to_string().contains("mixed stream introduction contender requires validated retained subject"), "{case}: {}", failure.error());
                        drop(failure);
                        assert!(i.f.observe() == damaged, "{case}: admission changed a member");
                        assert!(i.f.shadows() == shadows);
                        assert_eq!(reservations(&i), held);
                        assert_eq!(slot_count(&i), 1);
                    }
                    let pg = primary.get_pg(id.pg_id().get()).unwrap();
                    if let Some(record) = replacement {
                        pg.delete_multipart_reclaim(&root.bucket, &root.key, record.generation_id).unwrap();
                    }
                    pg.put_multipart_reclaim(&root).unwrap();
                }
                assert!(i.f.observe().iter().zip(&original).all(|((actual, _), (expected, _))| actual == expected));
                source.require(&i.f);
                assert!(section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).is_ok());
                Ok(())
            }).unwrap().unwrap();
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_damaged_current_completion() {
    damaged_completion(false);
}

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_damaged_noncurrent_completion() {
    damaged_completion(true);
}

fn damaged_completion(noncurrent: bool) {
    use rusqlite::{params, types::Value};

    for count in [0, 1] {
        for first in [0, 2] {
            for tls in [false, true] {
                let fixture = if noncurrent {
                    PhysicalSource::NoncurrentFinalizer(count)
                } else {
                    PhysicalSource::CompletedFinalizer(count)
                };
                let (mut i, Physical::CompletedFinalizer(source)) =
                    physical_inputs_with_key(multipart_target(), first, tls, fixture, true)
                else {
                    unreachable!()
                };
                let other_upload = i.upload.as_ref().unwrap().upload_id.clone();
                let upload = source.bind_waiter(&mut i.request, false, true);
                assert_ne!(upload.upload_id, other_upload);
                i.upload = Some(upload);
                let crate::StreamUploadTarget::UploadPart { part_number, .. } = i.request.target
                else {
                    unreachable!()
                };
                let version = if noncurrent {
                    crate::VersionId::from_u64(42)
                } else {
                    crate::VersionId::Null
                };
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                    // Check the intact pending gate without consuming the waiting
                    // scope's one-contender admission.
                    {
                        let node = i.f.node(NodeId::new(4));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), &topology())
                            .unwrap().read(&pg, 4).unwrap();
                        pending.require_mixed_stream_introduction_contender(&i.proof).unwrap();
                    }
                    let original = i.f.observe();
                    let shadows = i.f.shadows();
                    let held = reservations(&i);
                    assert!(held.iter().any(|row| source.proof().matches_record(row)));
                    let mut cases = vec![
                        ("objects", "multipart_completion_upload_id", "AND ?4 IS NOT NULL", Value::Text(other_upload.to_string())),
                        ("object_parts", "part_vid", "AND part_number = ?4", Value::Integer(i64::MAX)),
                    ];
                    if count != 0 {
                        cases.push(("multipart_part_segments", "segment_crc64", "AND part_number = ?4 AND segment_index = 0", Value::Integer(0)));
                    }
                    if noncurrent {
                        cases.push(("objects", "became_noncurrent_at", "AND ?4 IS NOT NULL", Value::Null));
                    }
                    for (table, field, extra, damaged_value) in cases {
                        let node = i.f.node(NodeId::new(4));
                        let base = format!("WHERE bucket = ?1 AND key = ?2 AND version_id = ?3 {extra}");
                        let values = params![i.request.bucket, i.request.key, version.to_u64() as i64, part_number, damaged_value];
                        // Use a fixed bind layout for both object and part rows.
                        let original_value: Value = {
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let original = pg.conn.query_row(&format!("SELECT {field} FROM {table} {base}"), params![i.request.bucket, i.request.key, version.to_u64() as i64, part_number], |row| row.get(0)).unwrap();
                            assert_ne!(original, damaged_value, "{table}.{field}");
                            assert_eq!(pg.conn.execute(&format!("UPDATE {table} SET {field} = ?5 {base}"), values).unwrap(), 1);
                            original
                        };
                        let damaged = i.f.observe();
                        for _ in 0..2 {
                            let failure = section.inspect_request_stream_introduction_contender(scope).unwrap()
                                .into_mixed_drain(&replicas).err().unwrap_or_else(|| panic!("{table}.{field} corruption passed mixed admission"));
                            assert!(failure.error().to_string().contains("mixed stream introduction contender requires validated retained subject"), "{table}.{field}: {}", failure.error());
                            drop(failure);
                            assert!(i.f.observe() == damaged, "{table}.{field}: rejected admission changed a member");
                            assert!(i.f.shadows() == shadows);
                            assert_eq!(reservations(&i), held);
                            assert_eq!(slot_count(&i), 1);
                        }
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.conn.execute(&format!("UPDATE {table} SET {field} = ?5 {base}"), params![i.request.bucket, i.request.key, version.to_u64() as i64, part_number, original_value]).unwrap(), 1);
                    }
                    assert!(i.f.observe().iter().zip(&original).all(|((actual, _), (expected, _))| actual == expected));
                    source.require(&i.f);
                    assert!(section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).is_ok());
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}

macro_rules! noncurrent_case {
    ($empty:ident, $payload:ident, $stop:expr) => {
        #[test]
        fn $empty() {
            run_destination(PhysicalSource::NoncurrentFinalizer(0), $stop);
        }
        #[test]
        fn $payload() {
            run_destination(PhysicalSource::NoncurrentFinalizer(1), $stop);
        }
    };
}
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_converges,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_converges,
    None
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_marker_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_marker_retry,
    Some("marker")
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_apply_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_apply_retry,
    Some("apply")
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_release_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_release_retry,
    Some("release")
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_retirement_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_retirement_retry,
    Some("retirement")
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_retirement_reply_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_retirement_reply_retry,
    Some("retirement-reply")
);
noncurrent_case!(
    staging_stream_introduction_mixed_finalizer_noncurrent_empty_reinspection_retry,
    staging_stream_introduction_mixed_finalizer_noncurrent_payload_reinspection_retry,
    Some("reinspection")
);

#[test]
fn staging_stream_introduction_mixed_finalizer_rejects_crossed_source_owner_bindings() {
    for count in [0, 1] {
        for first in [0, 2] {
            for tls in [false, true] {
                for field in ["upload-generation", "equal-position", "later-position"] {
                    let (mut i, Physical::PublishedFinalizer(source)) = physical_inputs_with_key(
                        multipart_target(),
                        first,
                        tls,
                        PhysicalSource::PublishedFinalizer(false, count),
                        true,
                    ) else {
                        unreachable!()
                    };
                    i.upload = Some(source.bind_waiter(&mut i.request, false, true));
                    // No servers: rejection must precede marker publication and transport.
                    let original_state = i.f.observe();
                    let admission = i.f.handle.admit_current_route().unwrap();
                    with_scope(&i, &admission, |scope| {
                        let id = i.f.context.id();
                        let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                        let section = route.lock_until(deadline()).unwrap();
                        let (column, original_value) = {
                            let node = i.f.node(NodeId::new(4));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            assert!(i.f.context.inspect_mixed_contender_subject(&pg).is_ok());
                            let original = sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().unwrap();
                            read.finish().unwrap();
                            let mut crossed = original.clone();
                            let (column, original_value, value) = if field == "upload-generation" {
                                let StagingTarget::UploadPart { upload_generation, .. } = original.subject.target else { unreachable!() };
                                let value = (upload_generation.get() + 1..upload_generation.get() + 10_000).find(|value| {
                                    let StagingTarget::UploadPart { upload_generation, .. } = &mut crossed.subject.target else { unreachable!() };
                                    *upload_generation = crate::GenerationId::new(*value).unwrap();
                                    crossed.validate(&topology()).is_ok()
                                }).expect("independently valid colliding placement");
                                ("upload_generation", upload_generation.get(), value)
                            } else {
                                // This fixture installs cleanup immediately after its duplicate source.
                                let source_index = id.log_index().get() - 1;
                                assert!(original.subject.id.introduction.log_index().get() < source_index);
                                let value = source_index + u64::from(field == "later-position");
                                crossed.subject.id.introduction = MetadataCommandId::new(id.cluster_epoch(), id.pg_id(), crate::metadata_command::MetadataCommandLogIndex::new(value).unwrap());
                                // SQL reconstructs each window's owner ID from its parent.
                                for window in &mut crossed.windows { window.owner = crossed.subject.id.clone(); }
                                ("introduction_index", original.subject.id.introduction.log_index().get(), value)
                            };
                            crossed.validate(&topology()).unwrap();
                            let mut original_windows = original.windows.clone();
                            for window in &mut original_windows { window.owner = crossed.subject.id.clone(); }
                            assert_eq!(crossed.windows, original_windows);
                            assert_eq!(crossed.references, original.references);
                            assert_eq!(crossed.resources, original.resources);
                            assert_eq!(pg.conn.execute(&format!("UPDATE payload_staging_owners SET {column} = ?1 WHERE attempt = ?2"), rusqlite::params![value, i.request.session_id]).unwrap(), 1);
                            let read = pg.command_build_snapshot().unwrap();
                            assert_eq!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().unwrap(), crossed);
                            let error = i.f.context.inspect_mixed_contender_subject(&pg).err().expect("crossed source binding");
                            assert!(error.to_string().contains("staging abandonment cleanup does not bind its source, owner and follow-up"), "{error}");
                            read.finish().unwrap();
                            (column, original_value)
                        };
                        let damaged = i.f.observe();
                        let held = reservations(&i);
                        let shadows = i.f.shadows();
                        let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                        for _ in 0..2 {
                            let failure = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).err().expect("mixed binding gate");
                            assert!(failure.error().to_string().contains("mixed stream introduction contender requires validated retained subject"), "{}", failure.error());
                            drop(failure);
                            assert_eq!(i.f.observe(), damaged);
                            assert_eq!(reservations(&i), held);
                            assert_eq!(i.f.shadows(), shadows);
                            assert_eq!(slot_count(&i), 1);
                        }
                        {
                            let node = i.f.node(NodeId::new(4));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            pg.conn.execute(&format!("UPDATE payload_staging_owners SET {column} = ?1 WHERE attempt = ?2"), rusqlite::params![original_value, i.request.session_id]).unwrap();
                        }
                        // Fixture damage/restoration advances SQLite's write counter;
                        // the two admission attempts above must not advance it at all.
                        for ((actual, _), (expected, _)) in i.f.observe().iter().zip(&original_state) {
                            assert_eq!(actual, expected);
                        }
                        source.require(&i.f);
                        Ok(())
                    }).unwrap().unwrap();
                }
            }
        }
    }
}

macro_rules! reclaimed_case {
    ($empty:ident, $payload:ident, $stop:expr) => {
        #[test]
        fn $empty() {
            run_destination(PhysicalSource::ReclaimedFinalizer(0), $stop);
        }
        #[test]
        fn $payload() {
            run_destination(PhysicalSource::ReclaimedFinalizer(1), $stop);
        }
    };
}
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_converges,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_converges,
    None
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_marker_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_marker_retry,
    Some("marker")
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_apply_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_apply_retry,
    Some("apply")
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_release_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_release_retry,
    Some("release")
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_retirement_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_retirement_retry,
    Some("retirement")
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_retirement_reply_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_retirement_reply_retry,
    Some("retirement-reply")
);
reclaimed_case!(
    staging_stream_introduction_mixed_finalizer_reclaimed_empty_reinspection_retry,
    staging_stream_introduction_mixed_finalizer_reclaimed_payload_reinspection_retry,
    Some("reinspection")
);

macro_rules! completed_case {
    ($empty:ident, $payload:ident, $stop:expr) => {
        #[test]
        fn $empty() {
            run_destination(PhysicalSource::CompletedFinalizer(0), $stop);
        }
        #[test]
        fn $payload() {
            run_destination(PhysicalSource::CompletedFinalizer(1), $stop);
        }
    };
}
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_converges,
    staging_stream_introduction_mixed_finalizer_completed_payload_converges,
    None
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_marker_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_marker_retry,
    Some("marker")
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_apply_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_apply_retry,
    Some("apply")
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_release_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_release_retry,
    Some("release")
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_retirement_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_retirement_retry,
    Some("retirement")
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_retirement_reply_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_retirement_reply_retry,
    Some("retirement-reply")
);
completed_case!(
    staging_stream_introduction_mixed_finalizer_completed_empty_reinspection_retry,
    staging_stream_introduction_mixed_finalizer_completed_payload_reinspection_retry,
    Some("reinspection")
);

macro_rules! displaced_case {
    ($empty:ident, $payload:ident, $stop:expr) => {
        #[test]
        fn $empty() {
            run_destination(PhysicalSource::DisplacedFinalizer(0), $stop);
        }
        #[test]
        fn $payload() {
            run_destination(PhysicalSource::DisplacedFinalizer(1), $stop);
        }
    };
}
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_converges,
    staging_stream_introduction_mixed_finalizer_displaced_payload_converges,
    None
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_marker_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_marker_retry,
    Some("marker")
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_apply_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_apply_retry,
    Some("apply")
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_release_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_release_retry,
    Some("release")
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_retirement_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_retirement_retry,
    Some("retirement")
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_retirement_reply_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_retirement_reply_retry,
    Some("retirement-reply")
);
displaced_case!(
    staging_stream_introduction_mixed_finalizer_displaced_empty_reinspection_retry,
    staging_stream_introduction_mixed_finalizer_displaced_payload_reinspection_retry,
    Some("reinspection")
);

impl Physical {
    fn finalizer_proof(&self) -> crate::metadata_command::BucketWriteReservationProof {
        match self {
            Self::PartPublication(source) => source.proof(),
            Self::PublishedFinalizer(source) => source.proof().clone(),
            Self::CompletedFinalizer(source) => source.proof().clone(),
            _ => unreachable!(),
        }
    }
    fn require_finalizer(&self, f: &fanout_mixed::Mixed, member: u32, applied: bool) {
        match self {
            Self::PartPublication(source) => source.require_abandoned(f, member, applied),
            Self::PublishedFinalizer(source) => source.require_applied(f, member, applied),
            Self::CompletedFinalizer(source) => source.require_applied(f, member, applied),
            _ => unreachable!(),
        }
    }
    fn finalizer_bind_waiter(
        &self,
        request: &mut crate::CreateStreamUploadReq,
        different_part: bool,
        exact: bool,
    ) -> crate::MultipartUploadRecord {
        match self {
            Self::CompletedFinalizer(source) => source.bind_waiter(request, different_part, exact),
            Self::PublishedFinalizer(source) => source.bind_waiter(request, different_part, exact),
            Self::PartPublication(source) => {
                let upload = source.bind_waiter(request, different_part);
                if exact {
                    let MetadataCommandPayload::CommitStreamPart(command) =
                        source.command().payload()
                    else {
                        unreachable!()
                    };
                    request.session_id = command.session_id.clone();
                }
                upload
            }
            _ => unreachable!(),
        }
    }
}

macro_rules! published_case {
    ($empty:ident, $payload:ident, $stop:expr) => {
        #[test]
        fn $empty() {
            for replacement in [false, true] {
                run_destination(PhysicalSource::PublishedFinalizer(replacement, 0), $stop);
            }
        }
        #[test]
        fn $payload() {
            for replacement in [false, true] {
                run_destination(PhysicalSource::PublishedFinalizer(replacement, 1), $stop);
            }
        }
    };
}
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_converges,
    staging_stream_introduction_mixed_finalizer_published_payload_converges,
    None
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_marker_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_marker_retry,
    Some("marker")
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_apply_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_apply_retry,
    Some("apply")
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_release_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_release_retry,
    Some("release")
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_retirement_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_retirement_retry,
    Some("retirement")
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_retirement_reply_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_retirement_reply_retry,
    Some("retirement-reply")
);
published_case!(
    staging_stream_introduction_mixed_finalizer_published_empty_reinspection_retry,
    staging_stream_introduction_mixed_finalizer_published_payload_reinspection_retry,
    Some("reinspection")
);

#[test]
fn staging_stream_introduction_mixed_finalizer_empty_first_part_converges() {
    run_count(false, None, 0);
}

#[test]
fn staging_stream_introduction_mixed_finalizer_empty_replacement_converges() {
    run_count(true, None, 0);
}

macro_rules! empty_retry {
    ($name:ident, $phase:literal) => {
        #[test]
        fn $name() {
            for replacement in [false, true] {
                run_count(replacement, Some($phase), 0);
            }
        }
    };
}
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_marker_retry,
    "marker"
);
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_apply_retry,
    "apply"
);
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_release_retry,
    "release"
);
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_retirement_retry,
    "retirement"
);
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_retirement_reply_retry,
    "retirement-reply"
);
empty_retry!(
    staging_stream_introduction_mixed_finalizer_empty_reinspection_retry,
    "reinspection"
);

#[test]
fn staging_stream_introduction_mixed_finalizer_first_part_converges() {
    run(false, None);
}

#[test]
fn staging_stream_introduction_mixed_finalizer_replacement_converges() {
    run(true, None);
}

#[test]
fn staging_stream_introduction_mixed_finalizer_marker_retry() {
    retry("marker");
}
#[test]
fn staging_stream_introduction_mixed_finalizer_apply_retry() {
    retry("apply");
}
#[test]
fn staging_stream_introduction_mixed_finalizer_release_retry() {
    retry("release");
}
#[test]
fn staging_stream_introduction_mixed_finalizer_retirement_retry() {
    retry("retirement");
}
#[test]
fn staging_stream_introduction_mixed_finalizer_retirement_reply_retry() {
    retry("retirement-reply");
}
#[test]
fn staging_stream_introduction_mixed_finalizer_reinspection_retry() {
    retry("reinspection");
}

fn retry(phase: &'static str) {
    for replacement in [false, true] {
        run(replacement, Some(phase));
    }
}

fn run(replacement: bool, stop: Option<&str>) {
    run_count(replacement, stop, 1);
}

fn run_count(replacement: bool, stop: Option<&str>, count: usize) {
    let source = if count == 0 {
        PhysicalSource::EmptyFinalizerCleanup(replacement)
    } else {
        PhysicalSource::FinalizerCleanup(replacement)
    };
    run_destination(source, stop);
}

fn run_destination(fixture: PhysicalSource, stop: Option<&str>) {
    run_destination_with_proof_damage(fixture, stop, false);
}

fn run_destination_with_proof_damage(
    fixture: PhysicalSource,
    stop: Option<&str>,
    damage_proof: bool,
) {
    let completed = matches!(
        fixture,
        PhysicalSource::CompletedFinalizer(_)
            | PhysicalSource::ReclaimedFinalizer(_)
            | PhysicalSource::NoncurrentFinalizer(_)
    );
    for relationship in 0..7 {
        // Same-key PUT and exact-session UploadPart pin the two waiting
        // outcomes; the convergence tests already exercise the other subjects.
        if damage_proof && !matches!(relationship, 0 | 6) {
            continue;
        }
        for first in [0, 2] {
            for tls in [false, true] {
                let target = if matches!(relationship, 0 | 4) {
                    StagingTarget::StreamPut
                } else {
                    multipart_target()
                };
                let (mut i, source) = physical_inputs_with_key(
                    target,
                    first,
                    tls,
                    fixture,
                    relationship < 4 || relationship == 6,
                );
                let independent_upload = i.upload.clone();
                if matches!(relationship, 2 | 3 | 6) {
                    i.upload = Some(source.finalizer_bind_waiter(
                        &mut i.request,
                        relationship == 3,
                        relationship == 6,
                    ));
                }
                assert_eq!(
                    i.f.context.terminal_slot_work(),
                    crate::node_runtime::pg_store::payload_staging::TerminalSlotWork::AbandonedPart
                );
                assert!(i.f.context.permits_stream_introduction_contender(&i.proof));
                assert!(i
                    .f
                    .context
                    .has_mixed_stream_introduction_contender_shape(&i.proof));
                let source_proof = source.finalizer_proof();
                assert!(!i
                    .f
                    .context
                    .permits_stream_introduction_contender(&source_proof));
                let mut renewed = source_proof.clone();
                renewed.lease_deadline += 1;
                assert!(!i.f.context.permits_stream_introduction_contender(&renewed));
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let shadows = i.f.shadows();
                    let held = reservations(&i);
                    assert!(held.iter().any(|record| source_proof.matches_record(record)));
                    let expected = held.iter().filter(|record| !source_proof.matches_record(record)).cloned().collect::<Vec<_>>();
                    let replicas: Vec<_> = i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                    let require_members = |partial: bool| {
                        for member in 0..5 {
                            let applied = !partial || (stop == Some("apply") && (member <= first || (first != 0 && member == 4)));
                            source.require_finalizer(&i.f, member, applied);
                            assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            if let Some(upload) = &independent_upload {
                                assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                            }
                            if relationship != 6 {
                                assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                                assert!(matches!(pg.get_stream_upload(&i.request.session_id), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                            }
                            read.finish().unwrap();
                        }
                        assert_eq!(i.f.shadows(), shadows);
                    };
                    let calls = (stop == Some("apply")).then(|| fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true));
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interruptions = 0;
                    let result = if stop == Some("release") {
                        crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_mixed(&replicas))
                    } else {
                        drain.test_finish_mixed(&replicas, |phase, point| {
                            if matches!((stop, phase, point),
                                (Some("marker"), "marker", "after-commit") |
                                (Some("retirement"), "retirement", "before-delete") |
                                (Some("retirement-reply"), "retirement", "after-commit") |
                                (Some("reinspection"), "reinspection", "before")) {
                                interruptions += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed finalizer interruption" });
                            }
                            Ok(())
                        })
                    };
                    let ready = if stop.is_none() { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected finalizer failure");
                        if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                        else if stop == Some("release") { assert!(failure.test_has_lost_release_reply()); }
                        else { assert_eq!(interruptions, 1); assert!(failure.error().to_string().contains("mixed finalizer interruption")); }
                        let partial = matches!(stop, Some("marker" | "apply"));
                        require_members(partial);
                        assert_eq!(reservations(&i), if partial { &held } else { &expected }.clone());
                        assert_eq!(slot_count(&i), u64::from(!matches!(stop, Some("retirement-reply" | "reinspection"))));
                        let failure = if damage_proof {
                            assert!(matches!(stop, Some("retirement" | "retirement-reply")));
                            let node = i.f.node(NodeId::new(4));
                            let intact = i.f.observe();
                            let corrupted_token = format!("{}-crossed", source_proof.owner_token);
                            let update = "UPDATE payload_staging_resources SET owner_token = ?1 WHERE attempt = ?2 AND role = 2 AND reservation_id = ?3 AND owner_token = ?4";
                            let attempt = {
                                let pg = node.get_pg(id.pg_id().get()).unwrap();
                                let attempt: crate::SessionId = pg.conn.query_row(
                                    "SELECT attempt FROM payload_staging_resources WHERE role = 2 AND reservation_id = ?1 AND owner_token = ?2",
                                    rusqlite::params![source_proof.reservation_id, source_proof.owner_token], |row| row.get(0),
                                ).unwrap();
                                assert_eq!(pg.conn.execute(update, rusqlite::params![corrupted_token, attempt, source_proof.reservation_id, source_proof.owner_token]).unwrap(), 1);
                                let read = pg.command_build_snapshot().unwrap();
                                let owner = sql::load(&pg.conn, id.pg_id(), &attempt).unwrap().unwrap();
                                owner.validate(&topology()).unwrap();
                                read.finish().unwrap();
                                attempt
                            };
                            let damaged = i.f.observe();
                            let failed_retry = failure.test_retry_mixed(&replicas, |phase, point| {
                                panic!("damaged proof reached {phase}/{point}");
                            }).err().expect("crossed retained finalization proof");
                            let diagnostic = failed_retry.error().to_string();
                            assert!(diagnostic.contains("staging abandonment cleanup found conflicting terminal responsibility"), "{diagnostic}");
                            assert!(i.f.observe() == damaged);
                            assert!(i.f.shadows() == shadows);
                            assert_eq!(reservations(&i), expected);
                            assert_eq!(slot_count(&i), u64::from(stop == Some("retirement")));
                            {
                                let pg = node.get_pg(id.pg_id().get()).unwrap();
                                assert_eq!(pg.conn.execute(update, rusqlite::params![source_proof.owner_token, attempt, source_proof.reservation_id, corrupted_token]).unwrap(), 1);
                            }
                            assert!(i.f.observe().iter().zip(&intact).all(|((actual, _), (expected, _))| actual == expected));
                            require_members(false);
                            failed_retry
                        } else {
                            failure
                        };
                        let before = i.f.observe();
                        let (mut marker, mut release, mut retirement, mut reinspection) = (0, 0, 0, 0);
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            if stop != Some("marker") { assert_ne!(phase, "marker"); }
                            if !partial { assert!(!matches!(phase, "application" | "remote application")); }
                            match (phase, point) {
                                ("marker", "after-commit") => marker += 1,
                                ("release", "before") => release += 1,
                                ("retirement", "before-delete") => retirement += 1,
                                ("reinspection", "before") => reinspection += 1,
                                _ => {}
                            }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(marker, usize::from(stop == Some("marker")));
                        assert_eq!(release, usize::from(partial || stop == Some("release")));
                        assert_eq!(retirement, usize::from(stop != Some("reinspection")));
                        assert_eq!(reinspection, 1);
                        if stop == Some("reinspection") || (damage_proof && stop == Some("retirement-reply")) {
                            assert_eq!(i.f.observe(), before);
                        }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    assert_eq!(reservations(&i), expected);
                    assert_eq!(slot_count(&i), 0);
                    require_members(false);
                    let before = i.f.observe();
                    let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                if let Physical::CompletedFinalizer(source) = &source {
                                    assert_eq!(current.cloned(), if relationship == 0 { Some(source.expected()) } else { None });
                                } else { assert!(current.is_none()); }
                            },
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                            }
                        }
                        if relationship == 6 { Ok(()) } else { Err("finalizer waiter declines") }
                    });
                    let gone = completed && matches!(relationship, 2 | 3 | 6);
                    if gone {
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { ref upload_id })) if upload_id == &i.upload.as_ref().unwrap().upload_id.to_string()));
                    } else if relationship == 6 {
                        let error = result.err().expect("retained abandoned attempt cannot be adopted");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else { assert!(matches!(result.unwrap(), Err("finalizer waiter declines"))); }
                    assert_eq!(decisions, usize::from(!gone));
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), expected);
                    assert_eq!(i.f.shadows(), shadows);
                    require_members(false);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}
