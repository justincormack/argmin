// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authenticated abandoned finalizer custody, never an ordinary abort projection.
use super::*;

#[test]
fn staging_stream_introduction_finalizer_retains_source_proof_and_waiting_subject() {
    finalizer_relationships(&[0, 1, 2, 3], false, None);
}

#[test]
fn staging_stream_introduction_finalizer_isolates_unrelated_same_pg_keys() {
    finalizer_relationships(&[4, 5], false, None);
}

#[test]
fn staging_stream_introduction_finalizer_rejects_exact_session_reuse() {
    finalizer_relationships(&[6], false, None);
}

#[test]
fn staging_stream_introduction_finalizer_preserves_committed_parts_and_sibling() {
    finalizer_relationships(&[0, 1], true, None);
}

#[test]
fn staging_stream_introduction_finalizer_retries_lost_marker_reply() {
    finalizer_relationships(&[0, 1], true, Some(("marker", 1)));
}

#[test]
fn staging_stream_introduction_finalizer_retries_lost_witness_reply() {
    finalizer_relationships(&[0, 1], true, Some(("application", 1)));
}

#[test]
fn staging_stream_introduction_finalizer_retries_lost_primary_reply() {
    finalizer_relationships(&[0, 1], true, Some(("application", 2)));
}

#[test]
fn staging_stream_introduction_finalizer_retries_release_without_repeating_confirmed_work() {
    for phase in ["release-before", "release-lost", "release-after"] {
        finalizer_relationships(&[0, 1], true, Some((phase, 1)));
    }
}

#[test]
fn staging_stream_introduction_finalizer_retries_retirement_without_releasing_again() {
    for phase in ["retirement-before", "retirement-lost"] {
        finalizer_relationships(&[0, 1], true, Some((phase, 1)));
    }
}

#[test]
fn staging_stream_introduction_finalizer_retries_only_failed_reinspection() {
    finalizer_relationships(&[0, 1], true, Some(("reinspection", 1)));
}

#[test]
fn staging_stream_introduction_finalizer_requires_exact_finalization_proof() {
    for phase in ["retirement-before", "retirement-lost"] {
        finalizer_scenario(
            &[0, 1],
            true,
            Some((phase, 1)),
            Some(FinalizerDamage::Proof),
        );
    }
}

#[test]
fn staging_stream_introduction_finalizer_requires_unused_window() {
    for phase in ["retirement-before", "retirement-lost"] {
        finalizer_scenario(
            &[0, 1],
            true,
            Some((phase, 1)),
            Some(FinalizerDamage::Window),
        );
    }
}

#[derive(Clone, Copy)]
enum FinalizerDamage {
    Proof,
    Window,
    SourceTombstone,
}

#[test]
fn staging_stream_introduction_finalizer_requires_authenticated_source_tombstone() {
    for phase in ["retirement-before", "retirement-lost"] {
        finalizer_scenario(
            &[0, 1],
            true,
            Some((phase, 1)),
            Some(FinalizerDamage::SourceTombstone),
        );
    }
}

impl FinalizerDamage {
    fn diagnostic(self) -> &'static str {
        match self {
            Self::Proof => "staging abandonment cleanup found conflicting terminal responsibility",
            Self::Window => "staging windows are missing, duplicated, reordered or overlapping",
            Self::SourceTombstone => "conflicts with already-applied log index",
        }
    }

    fn change(
        self,
        f: &Setup,
        owner: &StagingOwnerRecord,
        source: &MetadataCommandEnvelope,
        restore: bool,
    ) {
        if matches!(self, Self::Window) {
            introduction_abort::change_abort_custody(
                f,
                owner,
                introduction_abort::AbortDamage::UnusedWindow,
                restore,
            );
            return;
        }
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        if matches!(self, Self::SourceTombstone) {
            if restore {
                assert_eq!(
                    pg.conn
                        .execute(
                            "INSERT INTO metadata_command_log SELECT * FROM saved_finalizer_source",
                            []
                        )
                        .unwrap(),
                    1
                );
                pg.conn
                    .execute_batch("DROP TABLE saved_finalizer_source")
                    .unwrap();
            } else {
                let id = source.id();
                let params = rusqlite::params![
                    id.cluster_epoch().get(),
                    id.pg_id().get(),
                    id.log_index().get()
                ];
                pg.conn.execute("CREATE TEMP TABLE saved_finalizer_source AS SELECT * FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3 AND abandoned = 1", params).unwrap();
                assert_eq!(pg.conn.execute("DELETE FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3 AND abandoned = 1", params).unwrap(), 1);
            }
            return;
        }
        let proof = source
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap();
        let crossed = format!("{}-crossed", proof.owner_token);
        let (from, to) = if restore {
            (&crossed, &proof.owner_token)
        } else {
            (&proof.owner_token, &crossed)
        };
        assert_eq!(pg.conn.execute("UPDATE payload_staging_resources SET owner_token = ?1 WHERE attempt = ?2 AND role = 1 AND owner_token = ?3", rusqlite::params![to, owner.subject.id.attempt.as_str(), from]).unwrap(), 1);
    }
}

#[test]
fn staging_stream_introduction_finalizer_preserves_already_published_owner() {
    published_finalizer(false);
}

#[test]
fn staging_stream_introduction_finalizer_preserves_replaced_source_and_winner() {
    published_finalizer(true);
}

fn published_finalizer(replaced: bool) {
    published_finalizer_scenario(replaced, None);
}

#[test]
fn staging_stream_introduction_finalizer_requires_published_proof_custody() {
    for replaced in [false, true] {
        for at in ["before-delete", "after-commit"] {
            published_finalizer_scenario(replaced, Some((PublishedDamage::Proof, at)));
        }
    }
}

#[test]
fn staging_stream_introduction_finalizer_requires_authenticated_published_manifest() {
    for at in ["before-delete", "after-commit"] {
        published_finalizer_scenario(false, Some((PublishedDamage::Manifest, at)));
    }
}

#[derive(Clone, Copy)]
enum PublishedDamage {
    Proof,
    Manifest,
}

impl PublishedDamage {
    fn diagnostic(self) -> &'static str {
        match self {
            Self::Proof => "staging abandonment cleanup found conflicting terminal responsibility",
            Self::Manifest => "staging abandonment published custody differs from the authenticated source manifest",
        }
    }

    fn change(
        self,
        f: &Setup,
        owner: &StagingOwnerRecord,
        proof: &BucketWriteReservationProof,
        restore: bool,
    ) {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
        match self {
            Self::Proof => {
                let crossed = format!("{}-crossed", proof.owner_token);
                let (from, to) = if restore {
                    (&crossed, &proof.owner_token)
                } else {
                    (&proof.owner_token, &crossed)
                };
                assert_eq!(pg.conn.execute("UPDATE payload_staging_resources SET owner_token = ?1 WHERE attempt = ?2 AND role = 2 AND owner_token = ?3", rusqlite::params![to, owner.subject.id.attempt.as_str(), from]).unwrap(), 1);
            }
            Self::Manifest => {
                let delta = if restore { -1 } else { 1 };
                assert_eq!(pg.conn.execute("UPDATE payload_staging_references SET logical_size = logical_size + ?1, stored_size = stored_size + ?1 WHERE attempt = ?2 AND window_index = 0", rusqlite::params![delta, owner.subject.id.attempt.as_str()]).unwrap(), 1);
            }
        }
    }
}

fn published_finalizer_scenario(replaced: bool, damage: Option<(PublishedDamage, &str)>) {
    for count in [0, 2] {
        if count == 0 && matches!(damage, Some((PublishedDamage::Manifest, _))) {
            continue;
        }
        for wait_put in [false, true] {
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical_evidence(&f, &original, 1);
                let baseline = reservations(&f, &original.subject.bucket);
                let part = prepare(&f, count);
                let context = ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
                publish(&f, &context);
                read_part(&f, &part);
                let published_owner = load_owner(&f, &part.owner);
                assert_eq!(published_owner.lifecycle, StagingLifecycle::Published);
                let physical = physical_evidence(&f, &part.owner, count);
                let replacement = replaced.then(|| {
                    let replacement = prepare_attempt(&f, 2, "fin-successor");
                    let context = ContextualCommand::decode_field(replacement.command.clone(), &[1, 0, 0], &topology()).unwrap();
                    publish(&f, &context);
                    read_part(&f, &replacement);
                    let evidence = physical_evidence(&f, &replacement.owner, 2);
                    (replacement, evidence)
                });
                let mut retained_before = published_owner.clone();
                if replaced {
                    retained_before.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
                    retained_before.references.clear();
                }
                assert_eq!(load_owner(&f, &part.owner), retained_before);
                let MetadataCommandPayload::CommitStreamPart(winner) = part.command.payload() else { unreachable!() };
                let selected = replacement.as_ref().map_or(&part, |(replacement, _)| replacement);
                let MetadataCommandPayload::CommitStreamPart(selected_command) = selected.command.payload() else { unreachable!() };
                if replaced {
                    assert_ne!(selected.owner.subject.payload_generation, part.owner.subject.payload_generation);
                    assert_eq!(selected_command.existing_part.as_ref(), Some(&winner.part));
                    assert_eq!(selected_command.displaced_segments, winner.segments);
                }
                // A distinct finalization attempt for the same already-published
                // payload is abandoned, not the command that published it.
                let mut duplicate = winner.clone();
                duplicate.bucket_write_reservation.reservation_id.push_str("-duplicate");
                duplicate.bucket_write_reservation.owner_token.push_str("-duplicate");
                let proof = duplicate.bucket_write_reservation.clone();
                acquire(&f, &proof);
                let source = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    let source = MetadataCommandEnvelope::new(next_id(&pg), MetadataCommandPayload::CommitStreamPart(duplicate));
                    let context = abandonment::source_context(&source);
                    complete_pending::install(&mut context.into_submission(), &pg).unwrap();
                    source
                };
                assert_ne!(source.id(), part.command.id());
                assert!(!proof.has_same_stable_identity(&winner.bucket_write_reservation));
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("published-wait"),
                    bucket: original.subject.bucket.clone(), key: original.subject.key.clone(),
                    target: if wait_put { crate::StreamUploadTarget::PutObject } else { crate::StreamUploadTarget::UploadPart { upload_id: winner.upload.upload_id.clone(), part_number: winner.part.part_number } },
                    encryption: winner.upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let cleanup_id = install_cleanup_command(&f, &admission, &section, &source);
                    // Both selected and displaced part sources require retained
                    // subject validation, even when their manifests are empty.
                    let before_gate = members(&f);
                    {
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let pg = node.get_pg(cleanup_id.pg_id().get()).unwrap();
                        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                            cleanup_id.pg_id(), cleanup_id.cluster_epoch(), &topology(),
                        ).unwrap().read(&pg, 4).unwrap();
                        let mut independent = proof.clone();
                        independent.owner_token.push_str("-mixed-independent");
                        pending.require_stream_introduction_contender(&independent).unwrap();
                        pending.require_mixed_stream_introduction_contender(&independent).unwrap();
                    }
                    assert_eq!(members(&f), before_gate);
                    let held = reservations(&f, &waiting.bucket);
                    let expected = held.iter().filter(|record| !BucketWriteReservationProof::from(*record).has_same_stable_identity(&proof)).cloned().collect::<Vec<_>>();
                    assert_eq!(expected.len() + 1, held.len());
                    let mut retained = retained_before.clone();
                    retained.resources.abandoned_finalizations.push(StagingBucketResource::capture(&proof, PgId::new(topology().bucket_pg_for(&proof.bucket))));
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some((damage, point)) = damage {
                        let mut interruptions = 0;
                        let failure = drain.test_finish(|phase, at| {
                            if phase == "retirement" && at == point {
                                interruptions += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "published finalizer retirement interrupted" });
                            }
                            Ok(())
                        }).err().expect("interrupted published retirement");
                        assert_eq!(interruptions, 1);
                        assert!(failure.error().to_string().contains("published finalizer retirement interrupted"));
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        assert_eq!(load_owner(&f, &part.owner), retained);
                        let durable_rows = || (0..5).map(|member| {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            crate::node_runtime::pg_store::payload_staging::tests::introduction::state(&pg)
                        }).collect::<Vec<_>>();
                        let intact = durable_rows();
                        damage.change(&f, &part.owner, &proof, false);
                        // The row-level owner remains legal: rejection must bind
                        // custody to the authenticated source, not just its shape.
                        load_owner(&f, &part.owner).validate(&topology()).unwrap();
                        let damaged = members(&f);
                        let mut effects = 0;
                        let failure = failure.test_retry(|phase, at| {
                            assert_eq!(phase, "retirement");
                            if at == "before-delete" { effects += 1; }
                            Ok(())
                        }).err().expect("crossed published custody");
                        assert_eq!(effects, 0);
                        let diagnostic = failure.error().to_string();
                        assert!(diagnostic.contains(damage.diagnostic()), "{diagnostic}");
                        assert_eq!(members(&f), damaged);
                        assert_eq!(reservations(&f, &waiting.bucket), expected);
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_files);
                        assert_eq!(physical_evidence(&f, &part.owner, count), physical);
                        readable_staged_payload(&f, &part);
                        if let Some((replacement, evidence)) = &replacement {
                            read_part(&f, replacement);
                            assert_eq!(&physical_evidence(&f, &replacement.owner, 2), evidence);
                        }
                        damage.change(&f, &part.owner, &proof, true);
                        assert_eq!(durable_rows(), intact);
                        let before_retry = members(&f);
                        let (mut retirements, mut reinspections) = (0, 0);
                        let next = failure.test_retry(|phase, at| {
                            assert!(matches!(phase, "retirement" | "reinspection"));
                            if phase == "retirement" && at == "after-commit" { retirements += 1; }
                            if phase == "reinspection" { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!((retirements, reinspections), (1, 1));
                        if point == "after-commit" { assert_eq!(members(&f), before_retry); }
                        next
                    } else { drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error())) };
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert_eq!(append::load(&pg, &part.owner), retained);
                        assert_eq!(pg.get_multipart_upload(&winner.upload.upload_id).unwrap(), winner.upload);
                        assert_eq!(pg.get_multipart_part(&winner.upload.upload_id, winner.part.part_number).unwrap(), selected_command.part);
                        assert_eq!(pg.get_multipart_part_segments_for_upload_part(&winner.bucket, &winner.key, &winner.upload.upload_id, winner.part.part_number).unwrap(), selected_command.segments);
                        assert!(matches!(pg.get_stream_upload(&part.owner.subject.id.attempt), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                        assert!(pg.list_stream_segments(&part.owner.subject.id.attempt).unwrap().is_empty());
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index, cleanup_id.log_index().get());
                        snapshot.finish().unwrap();
                    }
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    assert_eq!(files::load_owner(&f), original);
                    assert_eq!(physical_evidence(&f, &original, 1), original_files);
                    assert_eq!(physical_evidence(&f, &part.owner, count), physical);
                    readable_staged_payload(&f, &part);
                    if let Some((replacement, evidence)) = &replacement {
                        read_part(&f, replacement);
                        assert_eq!(&physical_evidence(&f, &replacement.owner, 2), evidence);
                    }
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(wait_put); assert!(current.is_none()); }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => { assert!(!wait_put); assert_eq!(upload, &winner.upload); assert_eq!(part_number, winner.part.part_number); }
                        }
                        Err::<(), _>("waiting decision after published finalizer cleanup")
                    });
                    assert!(matches!(result.unwrap(), Err("waiting decision after published finalizer cleanup")));
                    assert_eq!(calls.get(), 1);
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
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

fn finalizer_relationships(
    relationships: &[usize],
    with_committed_parts: bool,
    interruption: Option<(&str, usize)>,
) {
    finalizer_scenario(relationships, with_committed_parts, interruption, None);
}

fn finalizer_scenario(
    relationships: &[usize],
    with_committed_parts: bool,
    interruption: Option<(&str, usize)>,
    damage: Option<FinalizerDamage>,
) {
    for count in [0, 2] {
        for &relationship in relationships {
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical_evidence(&f, &original, 1);
                let wait_put = matches!(relationship, 0 | 4);
                let unrelated = matches!(relationship, 4 | 5);
                let waiting_key = if unrelated {
                    (0..1000).map(|n| crate::tests::object_key(format!("finalizer-wait-{n}")))
                        .find(|key| key != &original.subject.key && topology().object_pg_for(&original.subject.bucket, key) == original.subject.object_pg.get()).unwrap()
                } else { original.subject.key.clone() };
                assert_eq!(waiting_key != original.subject.key, unrelated);
                assert_eq!(topology().object_pg_for(&original.subject.bucket, &waiting_key), original.subject.object_pg.get());
                let independent = crate::tests::multipart_upload_id("finalizer-independent");
                let independent_upload = matches!(relationship, 3 | 5);
                if independent_upload { seed_upload_at_key(&f, Some(&independent), Some(&waiting_key)); }
                let baseline = reservations(&f, &original.subject.bucket);
                let committed = if with_committed_parts {
                    [3, 11].into_iter().map(|number| {
                        let staged = stage_attempt(&f, 2, &format!("fin-old-{number}"), number);
                        let part = finish_attempt(&f, staged);
                        let context = ContextualCommand::decode_field(part.command.clone(), &[1, 0, 0], &topology()).unwrap();
                        publish(&f, &context);
                        read_part(&f, &part);
                        let owner = load_owner(&f, &part.owner);
                        let evidence = physical_evidence(&f, &part.owner, 2);
                        (part, owner, evidence)
                    }).collect::<Vec<_>>()
                } else { Vec::new() };
                let sibling = with_committed_parts.then(|| {
                    let staged = stage_attempt(&f, 1, "fin-sibling", 7);
                    let evidence = physical_evidence(&f, &staged.owner, 1);
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    let session = pg.get_stream_upload(&staged.owner.subject.id.attempt).unwrap();
                    let segments = pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap();
                    (staged, evidence, session, segments)
                });
                let part = if with_committed_parts { prepare_attempt(&f, count, "fin-replacement") } else { prepare(&f, count) };
                readable_staged_payload(&f, &part);
                let physical = physical_evidence(&f, &part.owner, count);
                let MetadataCommandPayload::CommitStreamPart(source) = part.command.payload() else { unreachable!() };
                if let Some((old, _, _)) = committed.first() {
                    let MetadataCommandPayload::CommitStreamPart(previous) = old.command.payload() else { unreachable!() };
                    assert_eq!(source.existing_part.as_ref(), Some(&previous.part));
                    assert_eq!(source.displaced_segments, previous.segments);
                }
                let waiting_id = if independent_upload { &independent } else { &source.upload.upload_id };
                let upload = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    pg.get_multipart_upload(waiting_id).unwrap()
                };
                let number = if relationship == 2 { 15 } else { source.part.part_number };
                let (source_session, source_segments) = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    (pg.get_stream_upload(&part.owner.subject.id.attempt).unwrap(), pg.list_stream_segments(&part.owner.subject.id.attempt).unwrap())
                };
                let waiting = crate::CreateStreamUploadReq {
                    session_id: if relationship == 6 { part.owner.subject.id.attempt.clone() } else { crate::tests::stream_session_id("finalizer-wait") },
                    bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                    target: if wait_put { crate::StreamUploadTarget::PutObject } else { crate::StreamUploadTarget::UploadPart { upload_id: waiting_id.clone(), part_number: number } },
                    encryption: upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let cleanup_id = install_cleanup(&f, &admission, &section, &part);
                    let held = reservations(&f, &waiting.bucket);
                    let expected = held.iter().filter(|record| !BucketWriteReservationProof::from(*record).has_same_stable_identity(&source.bucket_write_reservation)).cloned().collect::<Vec<_>>();
                    assert_eq!(expected.len() + 1, held.len());
                    let mut closed = part.owner.clone();
                    closed.lifecycle = StagingLifecycle::Retiring(StagingRetirement::Unpublished);
                    closed.references.clear();
                    release_due(&mut closed.resources.generation);
                    closed.resources.finalization = ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(&source.bucket_write_reservation, PgId::new(topology().bucket_pg_for(&source.bucket))));
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some((phase, occurrence)) = interruption {
                        let partial = matches!(phase, "marker" | "application");
                        let point = match phase {
                            "release-before" | "release-lost" => ("release", "before"),
                            "release-after" => ("release", "after"),
                            "retirement-before" => ("retirement", "before-delete"),
                            "retirement-lost" => ("retirement", "after-commit"),
                            "reinspection" => ("reinspection", "before"),
                            _ => (phase, "after-commit"),
                        };
                        let mut hits = 0;
                        let run = || drain.test_finish(|actual_phase, at| {
                            if (actual_phase, at) == point {
                                hits += 1;
                                if hits == occurrence && phase != "release-lost" {
                                    return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected finalizer reply loss" });
                                }
                            }
                            Ok(())
                        });
                        let result = if phase == "release-lost" {
                            crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(run)
                        } else { run() };
                        let failure = result.err().expect("interrupted finalizer");
                        assert_eq!(hits, occurrence);
                        let diagnostic = failure.error().to_string();
                        if phase == "release-lost" {
                            assert!(failure.test_has_lost_release_reply(), "unexpected release failure: {:?}", failure.error());
                        } else { assert!(diagnostic.contains("injected finalizer reply loss"), "{diagnostic}"); }
                        assert_eq!(reservations(&f, &waiting.bucket), if partial || phase == "release-before" { held.clone() } else { expected.clone() });
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_files);
                        assert_eq!(physical_evidence(&f, &part.owner, count), physical);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            let applied = !partial || (phase == "application" && (member == 0 || (occurrence == 2 && member == 4)));
                            assert_eq!(append::load(&pg, &part.owner), if applied { closed.clone() } else { part.owner.clone() });
                            if applied {
                                assert!(matches!(pg.get_stream_upload(&part.owner.subject.id.attempt), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                                assert!(pg.list_stream_segments(&part.owner.subject.id.attempt).unwrap().is_empty());
                            } else {
                                assert_eq!(pg.get_stream_upload(&part.owner.subject.id.attempt).unwrap(), source_session);
                                assert_eq!(pg.list_stream_segments(&part.owner.subject.id.attempt).unwrap(), source_segments);
                            }
                            for (committed, owner, _) in &committed { assert_eq!(&append::load(&pg, &committed.owner), owner); }
                            if let Some((staged, _, session, segments)) = &sibling {
                                assert_eq!(append::load(&pg, &staged.owner), staged.owner);
                                assert_eq!(&pg.get_stream_upload(&staged.owner.subject.id.attempt).unwrap(), session);
                                assert_eq!(&pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap(), segments);
                            }
                            assert_eq!(pg.get_multipart_upload(&source.upload.upload_id).unwrap(), source.upload);
                            if member == 4 {
                                let slots: u64 = pg.conn.query_row("SELECT COUNT(*) FROM metadata_command_pending_slot", [], |r| r.get(0)).unwrap();
                                assert_eq!(slots, u64::from(!matches!(phase, "retirement-lost" | "reinspection")));
                            }
                            snapshot.finish().unwrap();
                        }
                        for (committed, _, evidence) in &committed {
                            read_part(&f, committed);
                            assert_eq!(&physical_evidence(&f, &committed.owner, 2), evidence);
                        }
                        if let Some((staged, evidence, _, _)) = &sibling { assert_eq!(&physical_evidence(&f, &staged.owner, 1), evidence); }
                        let failure = if let Some(damage) = damage {
                            assert!(matches!(phase, "retirement-before" | "retirement-lost"));
                            let durable_rows = || (0..5).map(|member| {
                                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                crate::node_runtime::pg_store::payload_staging::tests::introduction::state(&pg)
                            }).collect::<Vec<_>>();
                            let intact = durable_rows();
                            damage.change(&f, &part.owner, &part.command, false);
                            let damaged = members(&f);
                            let mut attempts = 0;
                            let failure = failure.test_retry(|actual_phase, at| {
                                assert_eq!(actual_phase, "retirement", "confirmed work cannot repeat");
                                if at == "before-delete" { attempts += 1; }
                                Ok(())
                            }).err().expect("damaged finalizer custody must block retirement");
                            assert_eq!(attempts, 0, "custody validation must reject before effects");
                            let diagnostic = failure.error().to_string();
                            assert!(diagnostic.contains(damage.diagnostic()), "{diagnostic}");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            assert_eq!(files::load_owner(&f), original);
                            assert_eq!(physical_evidence(&f, &original, 1), original_files);
                            assert_eq!(physical_evidence(&f, &part.owner, count), physical);
                            for (committed, _, evidence) in &committed {
                                read_part(&f, committed);
                                assert_eq!(&physical_evidence(&f, &committed.owner, 2), evidence);
                            }
                            if let Some((staged, evidence, _, _)) = &sibling { assert_eq!(&physical_evidence(&f, &staged.owner, 1), evidence); }
                            damage.change(&f, &part.owner, &part.command, true);
                            assert_eq!(durable_rows(), intact);
                            failure
                        } else { failure };
                        let before_retry = members(&f);
                        let (mut markers, mut applications, mut releases, mut retirements, mut reinspections) = (0, 0, 0, 0, 0);
                        let next = failure.test_retry(|actual_phase, at| {
                            if !partial { assert!(!matches!(actual_phase, "marker" | "application"), "confirmed publication must not repeat"); }
                            if phase == "application" { assert_ne!(actual_phase, "marker", "confirmed marker must not repeat"); }
                            if matches!(phase, "release-after" | "retirement-before" | "retirement-lost" | "reinspection") { assert_ne!(actual_phase, "release", "confirmed release must not repeat"); }
                            if phase == "reinspection" { assert_eq!(actual_phase, "reinspection"); }
                            if actual_phase == "marker" && at == "after-commit" { markers += 1; }
                            if actual_phase == "application" && at == "after-commit" { applications += 1; }
                            if actual_phase == "release" && at == "before" { releases += 1; }
                            if actual_phase == "retirement" && at == "after-commit" { retirements += 1; }
                            if actual_phase == "reinspection" { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(markers, usize::from(phase == "marker"));
                        assert_eq!(applications, if phase == "marker" { 5 } else if phase == "application" { 6 - occurrence } else { 0 });
                        assert_eq!(releases, usize::from(partial || matches!(phase, "release-before" | "release-lost")));
                        assert_eq!(retirements, usize::from(phase != "reinspection"));
                        assert_eq!(reinspections, 1);
                        if matches!(phase, "retirement-lost" | "reinspection") { assert_eq!(members(&f), before_retry); }
                        next
                    } else { drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error())) };
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert_eq!(append::load(&pg, &part.owner), closed);
                        for (committed, owner, _) in &committed {
                            assert_eq!(&append::load(&pg, &committed.owner), owner);
                        }
                        if let Some((staged, _, session, segments)) = &sibling {
                            assert_eq!(append::load(&pg, &staged.owner), staged.owner);
                            assert_eq!(&pg.get_stream_upload(&staged.owner.subject.id.attempt).unwrap(), session);
                            assert_eq!(&pg.list_stream_segments(&staged.owner.subject.id.attempt).unwrap(), segments);
                        }
                        assert!(matches!(pg.get_stream_upload(&part.owner.subject.id.attempt), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                        assert!(pg.list_stream_segments(&part.owner.subject.id.attempt).unwrap().is_empty());
                        assert_eq!(pg.get_multipart_upload(&source.upload.upload_id).unwrap(), source.upload);
                        assert_eq!(pg.get_multipart_upload(waiting_id).unwrap(), upload);
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index, cleanup_id.log_index().get());
                        snapshot.finish().unwrap();
                    }
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    assert_eq!(files::load_owner(&f), original);
                    assert_eq!(physical_evidence(&f, &original, 1), original_files);
                    assert_eq!(physical_evidence(&f, &part.owner, count), physical);
                    readable_staged_payload(&f, &part);
                    for (committed, _, evidence) in &committed {
                        read_part(&f, committed);
                        assert_eq!(&physical_evidence(&f, &committed.owner, 2), evidence);
                    }
                    if let Some((staged, evidence, _, _)) = &sibling {
                        assert_eq!(&physical_evidence(&f, &staged.owner, 1), evidence);
                    }
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(wait_put); assert!(current.is_none()); }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload: actual, part_number } => { assert!(!wait_put); assert_eq!(actual, &upload); assert_eq!(actual.key, waiting_key); assert_eq!(part_number, number); }
                        }
                        if relationship == 6 { Ok(()) } else { Err("waiting decision after authenticated finalizer cleanup") }
                    });
                    if relationship == 6 {
                        let error = result.err().expect("retained abandoned attempt cannot be adopted");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else { assert!(matches!(result.unwrap(), Err("waiting decision after authenticated finalizer cleanup"))); }
                    assert_eq!(calls.get(), 1);
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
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
