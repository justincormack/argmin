// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Ordinary stream abort transfers cleanup without consuming the waiting attempt.
use super::*;

pub(super) fn assert_abort_proof_isolation(
    command: &MetadataCommandEnvelope,
    released: &BucketWriteReservationProof,
    waiting: &BucketWriteReservationProof,
) {
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert!(!released.has_same_stable_identity(waiting));
    assert!(context.permits_stream_introduction_contender(waiting));
    assert_eq!(
        context.has_mixed_stream_introduction_contender_shape(waiting),
        matches!(
            command.payload(),
            MetadataCommandPayload::AbortMultipartUpload(_)
        ) || released.operation_kind
            == crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        "only covered abort lineages have a mixed command shape"
    );
    assert!(!context.permits_stream_introduction_contender(released));
    let mut renewed = released.clone();
    renewed.lease_deadline += 1;
    assert!(renewed.has_same_stable_identity(released));
    assert!(!context.permits_stream_introduction_contender(&renewed));
}

#[test]
fn staging_stream_introduction_part_abort_preserves_upload_and_other_attempts() {
    part_abort_cases(false);
}

#[test]
fn staging_stream_introduction_part_abort_preserves_committed_parts() {
    part_abort_cases(true);
}

fn part_abort_cases(with_committed_parts: bool) {
    part_abort_relationships(with_committed_parts, &[0, 1, 2, 3]);
}

#[test]
fn staging_stream_introduction_part_abort_isolates_unrelated_same_pg_waiters() {
    for committed in [false, true] {
        part_abort_relationships(committed, &[4, 5]);
    }
}

fn part_abort_relationships(with_committed_parts: bool, relationships: &[usize]) {
    part_abort_scenario(with_committed_parts, relationships, None);
}

#[test]
fn staging_stream_introduction_part_abort_retries_retirement_and_reinspection() {
    for point in [
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
        ("reinspection", "before"),
    ] {
        part_abort_scenario(true, &[0, 1, 2, 3], Some(point));
    }
}

fn part_abort_scenario(
    with_committed_parts: bool,
    relationships: &[usize],
    fault: Option<(&str, &str)>,
) {
    part_abort_occurrence(with_committed_parts, relationships, fault, 1, None);
}

#[test]
fn staging_stream_introduction_part_abort_retries_partial_publication() {
    for (phase, occurrence) in [("marker", 1), ("application", 1), ("application", 2)] {
        part_abort_occurrence(
            true,
            &[0, 1, 2, 3],
            Some((phase, "after-commit")),
            occurrence,
            None,
        );
    }
}

#[test]
fn staging_stream_introduction_part_abort_retirement_requires_creation_custody() {
    damaged_part_abort(AbortDamage::CreationResource);
}

#[test]
fn staging_stream_introduction_part_abort_retirement_requires_unused_window() {
    damaged_part_abort(AbortDamage::UnusedWindow);
}

fn damaged_part_abort(damage: AbortDamage) {
    for at in ["before-delete", "after-commit"] {
        part_abort_occurrence(
            true,
            &[0, 1, 2, 3],
            Some(("retirement", at)),
            1,
            Some(damage),
        );
    }
}

fn part_abort_occurrence(
    with_committed_parts: bool,
    relationships: &[usize],
    fault: Option<(&str, &str)>,
    occurrence: usize,
    damage: Option<AbortDamage>,
) {
    for count in [0, 2] {
        // 0..3: same-key relationships; 4/5: unrelated key; 6: exact session.
        for &relationship in relationships {
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical_evidence(&f, &original, 1);
                let wait_put = matches!(relationship, 0 | 4);
                let unrelated = matches!(relationship, 4 | 5);
                let waiting_key = if unrelated {
                    (0..1000).map(|n| crate::tests::object_key(format!("part-abort-wait-{n}")))
                        .find(|key| key != &original.subject.key && topology().object_pg_for(&original.subject.bucket, key) == original.subject.object_pg.get()).unwrap()
                } else { original.subject.key.clone() };
                assert_eq!(waiting_key != original.subject.key, unrelated);
                assert_eq!(topology().object_pg_for(&original.subject.bucket, &waiting_key), original.subject.object_pg.get());
                let independent = crate::tests::multipart_upload_id("abort-other");
                let independent_upload = matches!(relationship, 3 | 5);
                if independent_upload { seed_upload_at_key(&f, Some(&independent), Some(&waiting_key)); }
                let baseline = reservations(&f, &original.subject.bucket);
                let committed = if with_committed_parts {
                    [3, 11].into_iter().map(|number| {
                        let staged = stage_attempt(&f, 2, &format!("kept-part-{number}"), number);
                        let part = finish_attempt(&f, staged);
                        let context = ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
                        publish(&f, &context);
                        read_part(&f, &part);
                        let owner = load_owner(&f, &part.owner);
                        let evidence = physical_evidence(&f, &part.owner, 2);
                        (part, owner, evidence)
                    }).collect::<Vec<_>>()
                } else { Vec::new() };
                let sibling = stage_attempt(&f, 1, "abort-sibling", 7);
                let sibling_files = physical_evidence(&f, &sibling.owner, 1);
                let staged = stage_attempt(&f, count, "aborted-part", 3);
                let evidence = physical_evidence(&f, &staged.owner, count);
                let (staged_session, staged_segments) = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    (pg.get_stream_upload(&staged.owner.subject.id.attempt).unwrap(), pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap())
                };
                let StagingTarget::UploadPart { upload_id, .. } = &staged.owner.subject.target else { unreachable!() };
                let waiting_id = if independent_upload { &independent } else { upload_id };
                let (upload, waiting_upload, sibling_session, sibling_segments) = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    let raw = close::command(&pg, &staged.owner);
                    let MetadataCommandPayload::AbortStreamUpload(abort) = raw.payload() else { unreachable!() };
                    assert!(abort.stream_create_bucket_write_reservation.is_none(), "UploadPart creation proof was already released");
                    let command = MetadataCommandEnvelope::new(next_id(&pg), raw.payload().clone());
                    let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                    complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                    (pg.get_multipart_upload(upload_id).unwrap(), pg.get_multipart_upload(waiting_id).unwrap(), pg.get_stream_upload(&sibling.owner.subject.id.attempt).unwrap(), pg.list_stream_segments(&sibling.owner.subject.id.attempt).unwrap())
                };
                let number = if relationship == 2 { 15 } else { 3 };
                let waiting = crate::CreateStreamUploadReq {
                    session_id: if relationship == 6 { staged.owner.subject.id.attempt.clone() } else { crate::tests::stream_session_id("part-abort-wait") },
                    bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                    target: if wait_put { crate::StreamUploadTarget::PutObject } else { crate::StreamUploadTarget::UploadPart { upload_id: waiting_id.clone(), part_number: number } },
                    encryption: waiting_upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&f, &waiting.bucket);
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some(point) = fault {
                        let partial = matches!(point.0, "marker" | "application");
                        let mut hits = 0;
                        let failure = drain.test_finish(|phase, at| {
                            if (phase, at) == point {
                                hits += 1;
                                if hits != occurrence { return Ok(()); }
                                Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected part abort interruption" })
                            } else { Ok(()) }
                        }).err().expect("part abort interruption");
                        assert_eq!(hits, occurrence);
                        assert!(failure.error().to_string().contains("injected part abort interruption"));
                        assert_eq!(reservations(&f, &waiting.bucket), held);
                        assert_eq!(physical_evidence(&f, &staged.owner, count), evidence);
                        assert_eq!(physical_evidence(&f, &sibling.owner, 1), sibling_files);
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_files);
                        let mut closed = staged.owner.clone();
                        closed.lifecycle = StagingLifecycle::Retiring(StagingRetirement::Unpublished);
                        closed.references.clear();
                        release_due(&mut closed.resources.creation);
                        release_due(&mut closed.resources.generation);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            let applied = !partial || (point.0 == "application" && (member == 0 || (occurrence == 2 && member == 4)));
                            assert_eq!(append::load(&pg, &staged.owner), if applied { closed.clone() } else { staged.owner.clone() });
                            if applied {
                                assert!(matches!(pg.get_stream_upload(&staged.owner.subject.id.attempt), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                                assert!(pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap().is_empty());
                            } else {
                                assert_eq!(pg.get_stream_upload(&staged.owner.subject.id.attempt).unwrap(), staged_session);
                                assert_eq!(pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap(), staged_segments);
                            }
                            assert_eq!(append::load(&pg, &sibling.owner), sibling.owner);
                            assert_eq!(pg.get_stream_upload(&sibling.owner.subject.id.attempt).unwrap(), sibling_session);
                            assert_eq!(pg.list_stream_segments(&sibling.owner.subject.id.attempt).unwrap(), sibling_segments);
                            assert_eq!(pg.get_multipart_upload(upload_id).unwrap(), upload);
                            assert_eq!(pg.get_multipart_upload(waiting_id).unwrap(), waiting_upload);
                            for (part, owner, _) in &committed { assert_eq!(&append::load(&pg, &part.owner), owner); }
                            if member == 4 {
                                let slots: u64 = pg.conn.query_row("SELECT COUNT(*) FROM metadata_command_pending_slot", [], |r| r.get(0)).unwrap();
                                assert_eq!(slots, u64::from(partial || point == ("retirement", "before-delete")));
                            }
                            snapshot.finish().unwrap();
                        }
                        for (part, _, evidence) in &committed {
                            read_part(&f, part);
                            assert_eq!(&physical_evidence(&f, &part.owner, 2), evidence);
                        }
                        let failure = if let Some(damage) = damage {
                            let durable_rows = || (0..5).map(|member| {
                                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                introduction::state(&pg)
                            }).collect::<Vec<_>>();
                            let intact = durable_rows();
                            change_abort_custody(&f, &staged.owner, damage, false);
                            let damaged = members(&f);
                            let mut retirement_attempts = 0;
                            let failure = failure.test_retry(|phase, at| {
                                assert_eq!(phase, "retirement", "damaged custody cannot advance or repeat confirmed work");
                                if at == "before-delete" { retirement_attempts += 1; }
                                Ok(())
                            }).err().expect("damaged UploadPart custody must prevent retirement confirmation");
                            assert_eq!(retirement_attempts, 0, "custody validation must precede the mutation boundary");
                            let diagnostic = failure.error().to_string();
                            assert!(diagnostic.contains(damage.diagnostic()), "{diagnostic}");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), held);
                            assert_eq!(physical_evidence(&f, &staged.owner, count), evidence);
                            assert_eq!(physical_evidence(&f, &sibling.owner, 1), sibling_files);
                            assert_eq!(files::load_owner(&f), original);
                            assert_eq!(physical_evidence(&f, &original, 1), original_files);
                            for (part, _, evidence) in &committed {
                                read_part(&f, part);
                                assert_eq!(&physical_evidence(&f, &part.owner, 2), evidence);
                            }
                            change_abort_custody(&f, &staged.owner, damage, true);
                            assert_eq!(durable_rows(), intact);
                            failure
                        } else { failure };
                        let before = members(&f);
                        let mut retirements = 0;
                        let mut reinspections = 0;
                        let mut markers = 0;
                        let mut applications = 0;
                        let next = failure.test_retry(|phase, at| {
                            assert_ne!(phase, "release", "UploadPart abort has no creation proof to release");
                            if !partial { assert!(!matches!(phase, "marker" | "application"), "confirmed work repeated"); }
                            if point.0 == "application" { assert_ne!(phase, "marker"); }
                            if phase == "marker" && at == "after-commit" { markers += 1; }
                            if phase == "application" && at == "after-commit" { applications += 1; }
                            if phase == "retirement" && at == "after-commit" { retirements += 1; }
                            if phase == "reinspection" { reinspections += 1; }
                            if point.0 == "reinspection" { assert_eq!(phase, "reinspection"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(markers, usize::from(point.0 == "marker"));
                        assert_eq!(applications, if point.0 == "marker" { 5 } else if point.0 == "application" { 6 - occurrence } else { 0 });
                        assert_eq!(retirements, usize::from(point.0 != "reinspection"));
                        assert_eq!(reinspections, 1);
                        if !partial && point != ("retirement", "before-delete") { assert_eq!(members(&f), before); }
                        next
                    } else { drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error())) };
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    let mut closed = staged.owner.clone();
                    closed.lifecycle = StagingLifecycle::Retiring(StagingRetirement::Unpublished);
                    closed.references.clear();
                    release_due(&mut closed.resources.creation);
                    release_due(&mut closed.resources.generation);
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert_eq!(append::load(&pg, &staged.owner), closed);
                        assert_eq!(append::load(&pg, &sibling.owner), sibling.owner);
                        for (part, owner, _) in &committed {
                            assert_eq!(&append::load(&pg, &part.owner), owner);
                        }
                        assert!(matches!(pg.get_stream_upload(&staged.owner.subject.id.attempt), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                        assert!(pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap().is_empty());
                        assert_eq!(pg.get_stream_upload(&sibling.owner.subject.id.attempt).unwrap(), sibling_session);
                        assert_eq!(pg.list_stream_segments(&sibling.owner.subject.id.attempt).unwrap(), sibling_segments);
                        assert_eq!(pg.get_multipart_upload(upload_id).unwrap(), upload);
                        assert_eq!(pg.get_multipart_upload(waiting_id).unwrap(), waiting_upload);
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        snapshot.finish().unwrap();
                    }
                    assert_eq!(physical_evidence(&f, &staged.owner, count), evidence);
                    assert_eq!(physical_evidence(&f, &sibling.owner, 1), sibling_files);
                    for (part, _, evidence) in &committed {
                        read_part(&f, part);
                        assert_eq!(&physical_evidence(&f, &part.owner, 2), evidence);
                    }
                    assert_eq!(files::load_owner(&f), original);
                    assert_eq!(physical_evidence(&f, &original, 1), original_files);
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(wait_put); assert!(current.is_none()); }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => { assert!(!wait_put); assert_eq!(upload, &waiting_upload); assert_eq!(upload.key, waiting_key); assert_eq!(part_number, number); }
                        }
                        if relationship == 6 { Ok(()) } else { Err("waiting decision after part abort") }
                    });
                    if relationship == 6 {
                        let error = result.err().expect("retained aborted attempt cannot be adopted");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else { assert!(matches!(result.unwrap(), Err("waiting decision after part abort"))); }
                    assert_eq!(calls.get(), 1);
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok::<(), String>(())
                };
                if wait_put {
                    admission.active_put_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                } else {
                    admission.active_multipart_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                }
                assert_eq!(reservations(&f, &waiting.bucket), baseline);
                drop(ready); drop(fixture);
            });
        }
    }
}

#[test]
fn staging_stream_introduction_put_abort_preserves_waiter_and_physical_custody() {
    put_abort_cases(false);
}

#[test]
fn staging_stream_introduction_put_abort_rejects_exact_session_reuse() {
    put_abort_cases(true);
}

#[test]
fn staging_stream_introduction_part_abort_rejects_exact_session_reuse() {
    for committed in [false, true] {
        part_abort_relationships(committed, &[6]);
    }
}

fn put_abort_cases(exact_session: bool) {
    put_abort_schedule(exact_session, None);
}

#[test]
fn staging_stream_introduction_put_abort_retries_creation_release() {
    for at in ["before", "after", "lost-reply"] {
        put_abort_schedule(false, Some(("release", at)));
    }
}

#[test]
fn staging_stream_introduction_put_abort_retries_retirement_and_reinspection() {
    for point in [
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
        ("reinspection", "before"),
    ] {
        put_abort_schedule(false, Some(point));
    }
}

fn put_abort_schedule(exact_session: bool, fault: Option<(&str, &str)>) {
    put_abort_schedule_occurrence(exact_session, fault, 1);
}

#[test]
fn staging_stream_introduction_put_abort_retries_partial_publication() {
    for (phase, occurrence) in [("marker", 1), ("application", 1), ("application", 2)] {
        put_abort_schedule_occurrence(false, Some((phase, "after-commit")), occurrence);
    }
}

fn put_abort_schedule_occurrence(
    exact_session: bool,
    fault: Option<(&str, &str)>,
    occurrence: usize,
) {
    put_abort_scenario(exact_session, fault, occurrence, None);
}

#[derive(Clone, Copy)]
pub(super) enum AbortDamage {
    CreationResource,
    UnusedWindow,
}

impl AbortDamage {
    pub(super) fn diagnostic(self) -> &'static str {
        match self {
            Self::CreationResource => {
                "staging resource responsibility does not match its owner or role"
            }
            Self::UnusedWindow => {
                "staging windows are missing, duplicated, reordered or overlapping"
            }
        }
    }
}

#[test]
fn staging_stream_introduction_put_abort_retirement_requires_creation_custody() {
    damaged_put_abort(AbortDamage::CreationResource);
}

#[test]
fn staging_stream_introduction_put_abort_retirement_requires_unused_window() {
    damaged_put_abort(AbortDamage::UnusedWindow);
}

fn damaged_put_abort(damage: AbortDamage) {
    for at in ["before-delete", "after-commit"] {
        put_abort_scenario(false, Some(("retirement", at)), 1, Some(damage));
    }
}

pub(super) fn change_abort_custody(
    f: &Setup,
    owner: &StagingOwnerRecord,
    damage: AbortDamage,
    restore: bool,
) {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let (table, column, index) = match damage {
        AbortDamage::CreationResource => ("payload_staging_resources", "role", 0),
        AbortDamage::UnusedWindow => (
            "payload_staging_windows",
            "window_index",
            owner.windows.len() - 1,
        ),
    };
    if restore {
        pg.conn.execute_batch(&format!("INSERT INTO {table} SELECT * FROM saved_abort_custody; DROP TABLE saved_abort_custody;")).unwrap();
        if matches!(damage, AbortDamage::UnusedWindow) {
            pg.conn.execute_batch("INSERT INTO payload_staging_participants SELECT * FROM saved_abort_participants; DROP TABLE saved_abort_participants;").unwrap();
        }
    } else {
        let params = rusqlite::params![owner.subject.id.attempt.as_str(), index as i64];
        if matches!(damage, AbortDamage::UnusedWindow) {
            // Window deletion cascades to its participants; restore the exact
            // captured rows before asking the same failed owner to retry.
            pg.conn.execute("CREATE TEMP TABLE saved_abort_participants AS SELECT * FROM payload_staging_participants WHERE attempt = ?1 AND window_index = ?2", params).unwrap();
        }
        pg.conn.execute(&format!("CREATE TEMP TABLE saved_abort_custody AS SELECT * FROM {table} WHERE attempt = ?1 AND {column} = ?2"), params).unwrap();
        assert_eq!(
            pg.conn
                .execute(
                    &format!("DELETE FROM {table} WHERE attempt = ?1 AND {column} = ?2"),
                    params
                )
                .unwrap(),
            1
        );
    }
}

fn put_abort_scenario(
    exact_session: bool,
    fault: Option<(&str, &str)>,
    occurrence: usize,
    damage: Option<AbortDamage>,
) {
    for count in [0, 2] {
        for unrelated in [false, true] {
            for wait_part in [false, true] {
                if fault.is_some() && unrelated {
                    continue;
                }
                if exact_session && (unrelated || wait_part) {
                    continue;
                }
                with_ready!(|f, ready, fixture, admission| {
                    let original = files::load_owner(&f);
                    let original_files = physical_evidence(&f, &original, 1);
                    let baseline = reservations(&f, &original.subject.bucket);
                    let waiting_upload_id = crate::tests::multipart_upload_id("abort-independent");
                    if wait_part {
                        seed_upload(&f, Some(&waiting_upload_id));
                    }
                    let contender_key = if unrelated {
                        (0..1000)
                            .map(|n| crate::tests::object_key(format!("abort-contender-{n}")))
                            .find(|key| {
                                key != &original.subject.key
                                    && topology().object_pg_for(&original.subject.bucket, key)
                                        == original.subject.object_pg.get()
                            })
                            .unwrap()
                    } else {
                        original.subject.key.clone()
                    };
                    assert_eq!(
                        topology().object_pg_for(&original.subject.bucket, &contender_key),
                        original.subject.object_pg.get()
                    );
                    assert_eq!(contender_key != original.subject.key, unrelated);
                    let stream = prepare_stream_terminal(&f, &contender_key, count, true);
                    let evidence = physical_evidence(&f, &stream.owner, count);
                    let waiting_upload = if wait_part {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        Some(pg.get_multipart_upload(&waiting_upload_id).unwrap())
                    } else {
                        None
                    };
                    let waiting = crate::CreateStreamUploadReq {
                        session_id: if exact_session {
                            stream.owner.subject.id.attempt.clone()
                        } else {
                            crate::tests::stream_session_id("abort-waiting")
                        },
                        bucket: original.subject.bucket.clone(),
                        key: original.subject.key.clone(),
                        target: if wait_part {
                            crate::StreamUploadTarget::UploadPart {
                                upload_id: waiting_upload_id.clone(),
                                part_number: 3,
                            }
                        } else {
                            crate::StreamUploadTarget::PutObject
                        },
                        encryption: crate::tests::sse_s3_segment_test_fixture(b"data", 0)
                            .encryption,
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
                        let MetadataCommandPayload::AbortStreamUpload(abort) =
                            stream.command.payload()
                        else {
                            unreachable!()
                        };
                        let proof = abort
                            .stream_create_bucket_write_reservation
                            .as_ref()
                            .unwrap();
                        let before = members(&f);
                        let waiting_proof = scope.introduction_subject(&section).unwrap().1.clone();
                        assert_abort_proof_isolation(&stream.command, proof, &waiting_proof);
                        assert_eq!(members(&f), before);
                        assert_eq!(reservations(&f, &waiting.bucket), held);
                        let drain = section
                            .inspect_request_stream_introduction_contender(scope)
                            .unwrap()
                            .into_drain()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let next = if let Some(point) = fault {
                            let lost_release = point == ("release", "lost-reply");
                            let partial = matches!(point.0, "marker" | "application");
                            let mut hits = 0;
                            let failure = if lost_release {
                                crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded()).err().expect("lost creation release reply")
                            } else {
                                drain
                                    .test_finish(|phase, at| {
                                        if (phase, at) == point {
                                            hits += 1;
                                            if hits != occurrence {
                                                return Ok(());
                                            }
                                            Err(StoreError::RouteCapabilitySubjectMismatch {
                                                operation: "injected abort interruption",
                                            })
                                        } else {
                                            Ok(())
                                        }
                                    })
                                    .err()
                                    .expect("abort interruption")
                            };
                            if !lost_release {
                                assert_eq!(hits, occurrence);
                                assert!(
                                    failure
                                        .error()
                                        .to_string()
                                        .contains("injected abort interruption"),
                                    "{}",
                                    failure.error()
                                );
                            }
                            let before_release = partial || point == ("release", "before");
                            let expected: Vec<_> = held
                                .iter()
                                .filter(|r| {
                                    before_release
                                        || !BucketWriteReservationProof::from(*r)
                                            .has_same_stable_identity(proof)
                                })
                                .cloned()
                                .collect();
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            assert_eq!(physical_evidence(&f, &stream.owner, count), evidence);
                            assert_eq!(files::load_owner(&f), original);
                            assert_eq!(physical_evidence(&f, &original, 1), original_files);
                            if partial {
                                for member in 0..5 {
                                    let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                    let snapshot = pg.command_build_snapshot().unwrap();
                                    let applied = point.0 == "application"
                                        && (member == 0 || (occurrence == 2 && member == 4));
                                    let mut expected_owner = stream.owner.clone();
                                    if applied {
                                        expected_owner.lifecycle = StagingLifecycle::Retiring(
                                            StagingRetirement::Unpublished,
                                        );
                                        expected_owner.references.clear();
                                        release_due(&mut expected_owner.resources.creation);
                                        release_due(&mut expected_owner.resources.generation);
                                        assert!(matches!(
                                            pg.get_stream_upload(&stream.owner.subject.id.attempt),
                                            Err(crate::MetadataError::StreamSessionNotFound { .. })
                                        ));
                                        assert!(pg
                                            .list_stream_segments(&stream.owner.subject.id.attempt)
                                            .unwrap()
                                            .is_empty());
                                    } else {
                                        assert!(pg
                                            .get_stream_upload(&stream.owner.subject.id.attempt)
                                            .is_ok());
                                        assert_eq!(
                                            pg.list_stream_segments(
                                                &stream.owner.subject.id.attempt
                                            )
                                            .unwrap()
                                            .len(),
                                            count
                                        );
                                    }
                                    assert_eq!(append::load(&pg, &stream.owner), expected_owner);
                                    snapshot.finish().unwrap();
                                }
                            }
                            {
                                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                let slots: u64 = pg
                                    .conn
                                    .query_row(
                                        "SELECT COUNT(*) FROM metadata_command_pending_slot",
                                        [],
                                        |r| r.get(0),
                                    )
                                    .unwrap();
                                assert_eq!(
                                    slots,
                                    u64::from(!matches!(
                                        point,
                                        ("retirement", "after-commit") | ("reinspection", "before")
                                    ))
                                );
                            }
                            let failure = if let Some(damage) = damage {
                                change_abort_custody(&f, &stream.owner, damage, false);
                                let damaged = members(&f);
                                let failure = failure.test_retry(|phase, at| {
                                    panic!("damaged custody reached {phase}/{at} before rejection")
                                }).err().expect("damaged abort custody must prevent retirement confirmation");
                                let diagnostic = failure.error().to_string();
                                assert!(diagnostic.contains(damage.diagnostic()), "{diagnostic}");
                                assert_eq!(members(&f), damaged);
                                assert_eq!(reservations(&f, &waiting.bucket), expected);
                                assert_eq!(physical_evidence(&f, &stream.owner, count), evidence);
                                assert_eq!(files::load_owner(&f), original);
                                assert_eq!(physical_evidence(&f, &original, 1), original_files);
                                change_abort_custody(&f, &stream.owner, damage, true);
                                failure
                            } else {
                                failure
                            };
                            let before = members(&f);
                            let mut release_retried = false;
                            let mut reinspections = 0;
                            let mut retirements = 0;
                            let mut marker_retries = 0;
                            let mut applied_retries = 0;
                            let next = failure
                                .test_retry(|phase, at| {
                                    if !partial {
                                        assert!(
                                            !matches!(phase, "marker" | "application"),
                                            "confirmed cohort repeated"
                                        );
                                    }
                                    if phase == "marker" && at == "after-commit" {
                                        marker_retries += 1;
                                    }
                                    if phase == "application" && at == "after-commit" {
                                        applied_retries += 1;
                                    }
                                    if point.0 == "application" {
                                        assert_ne!(phase, "marker");
                                    }
                                    if phase == "release" {
                                        release_retried = true;
                                    }
                                    if phase == "retirement" {
                                        retirements += 1;
                                        if before_release || lost_release {
                                            assert!(
                                                release_retried,
                                                "retirement before release confirmation"
                                            );
                                        }
                                    }
                                    if phase == "reinspection" {
                                        reinspections += 1;
                                    }
                                    if point.0 == "reinspection" {
                                        assert_eq!(phase, "reinspection");
                                    }
                                    if !before_release && !lost_release {
                                        assert_ne!(phase, "release");
                                    }
                                    Ok(())
                                })
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(release_retried, before_release || lost_release);
                            if point.0 == "marker" {
                                assert_eq!(
                                    marker_retries, 1,
                                    "lost marker reply requires exactly one reconfirmation"
                                );
                                assert_eq!(applied_retries, 5);
                            }
                            if point.0 == "application" {
                                assert_eq!(applied_retries, 6 - occurrence);
                            }
                            assert_eq!(reinspections, 1);
                            if point.0 != "reinspection" {
                                assert!(retirements > 0);
                            }
                            if matches!(
                                point,
                                ("retirement", "after-commit") | ("reinspection", "before")
                            ) {
                                assert_eq!(members(&f), before);
                            }
                            next
                        } else {
                            drain
                                .finish_embedded()
                                .unwrap_or_else(|e| panic!("{}", e.error()))
                        };
                        let expected: Vec<_> = held
                            .into_iter()
                            .filter(|r| {
                                !BucketWriteReservationProof::from(r)
                                    .has_same_stable_identity(proof)
                            })
                            .collect();
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        let mut closed = stream.owner.clone();
                        closed.lifecycle =
                            StagingLifecycle::Retiring(StagingRetirement::Unpublished);
                        closed.references.clear();
                        release_due(&mut closed.resources.creation);
                        release_due(&mut closed.resources.generation);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            assert_eq!(append::load(&pg, &stream.owner), closed);
                            assert!(matches!(
                                pg.get_stream_upload(&stream.owner.subject.id.attempt),
                                Err(crate::MetadataError::StreamSessionNotFound { .. })
                            ));
                            assert!(pg
                                .list_stream_segments(&stream.owner.subject.id.attempt)
                                .unwrap()
                                .is_empty());
                            assert!(matches!(
                                pg.get_object_meta(&waiting.bucket, &contender_key),
                                Err(crate::MetadataError::ObjectNotFound)
                            ));
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                            if let Some(upload) = &waiting_upload {
                                assert_eq!(
                                    &pg.get_multipart_upload(&waiting_upload_id).unwrap(),
                                    upload
                                );
                            }
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(physical_evidence(&f, &stream.owner, count), evidence);
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_files);
                        let before = members(&f);
                        let calls = std::cell::Cell::new(0);
                        let result = next.prepare_if(None, |snapshot| {
                            calls.set(calls.get() + 1);
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(!wait_part); assert!(current.is_none()); }
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => { assert_eq!(Some(upload), waiting_upload.as_ref()); assert_eq!(part_number, 3); }
                            }
                            if exact_session { Ok(()) } else { Err("waiting decision after abort") }
                        });
                        if exact_session {
                            let error = result
                                .err()
                                .expect("retained aborted attempt cannot be adopted");
                            assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                        } else {
                            assert!(matches!(
                                result.unwrap(),
                                Err("waiting decision after abort")
                            ));
                        }
                        assert_eq!(calls.get(), 1);
                        assert_eq!(members(&f), before);
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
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
                    drop(ready);
                    drop(fixture);
                });
            }
        }
    }
}
