// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only part contenders. No shard deletion or encryption/readback claim.
use super::*;
use crate::metadata_command::{CommitStreamPartCommand, MetadataCommandEnvelope};
use crate::node_runtime::pg_store::TerminalReservationObservation;

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap()
}

pub(super) fn seed_upload(f: &Setup, waiting: &StagingOwnerRecord) -> StagingOwnerRecord {
    let command = reservation::command(f, waiting, true);
    object_publication::apply_all(f, &context(&command));
    let MetadataCommandPayload::CreateMultipartUpload(upload) = command.payload() else {
        unreachable!()
    };
    let mut owner = waiting.clone();
    let StagingTarget::UploadPart { part_number, .. } = multipart_target() else {
        unreachable!()
    };
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(command.id().pg_id().get())
        .unwrap();
    let upload = pg.get_multipart_upload(&upload.upload().upload_id).unwrap();
    assert_eq!(
        upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    owner.subject.target = StagingTarget::UploadPart {
        upload_id: upload.upload_id,
        upload_generation: upload.object_generation_id,
        part_number,
    };
    assert_eq!(owner.subject.bucket, waiting.subject.bucket);
    assert_eq!(owner.subject.key, waiting.subject.key);
    assert_eq!(owner.subject.object_pg, waiting.subject.object_pg);
    owner
}

fn stage(
    f: &Setup,
    template: &StagingOwnerRecord,
    count: usize,
    attempt: &str,
) -> StagingOwnerRecord {
    let mut owner = template.clone();
    owner.subject.id.attempt = crate::tests::stream_session_id(attempt);
    object_publication::stage(f, owner, count)
}

pub(in super::super::super) fn command(
    f: &Setup,
    owner: &StagingOwnerRecord,
) -> MetadataCommandEnvelope {
    let id = next(f).id();
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(id.pg_id().get())
        .unwrap();
    let raw = part::command(&pg, owner);
    let MetadataCommandPayload::CommitStreamPart(mut commit) = raw.payload().clone() else {
        unreachable!()
    };
    // The shared component fixture deliberately crosses into epoch 6. This
    // contender stays on the waiting request's admitted epoch and exact prefix.
    commit.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
    if commit.segments.is_empty() {
        commit.part.placement_cluster_epoch = id.cluster_epoch();
    }
    MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitStreamPart(commit))
}

fn payload(command: &MetadataCommandEnvelope) -> &CommitStreamPartCommand {
    let MetadataCommandPayload::CommitStreamPart(part) = command.payload() else {
        unreachable!()
    };
    part
}

fn predecessor(f: &Setup, template: &StagingOwnerRecord, count: usize) -> StagingOwnerRecord {
    let old = stage(f, template, count, "previous-part");
    object_publication::apply_all(f, &context(&command(f, &old)));
    object_publication::load(f, &old)
}

pub(in super::super::super) fn assert_publication(
    f: &Setup,
    owner: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
    old: Option<&StagingOwnerRecord>,
) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        part::assert_part(&pg, command);
        assert_eq!(
            append::load(&pg, owner),
            part::expected_publication(owner, command)
        );
        if let Some(old) = old {
            let mut retired = old.clone();
            retired.lifecycle =
                StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
            retired.references.clear();
            // Full equality pins all windows and resource obligations, including
            // the future window of a zero-segment displaced part.
            assert_eq!(append::load(&pg, old), retired);
        }
        assert!(matches!(
            pg.get_stream_upload(&owner.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(matches!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_contender_part_publication_retains_selected_displaced_and_waiting_owners() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (old_count, count) in [
        (None, 0),
        (None, 2),
        (Some(0), 2),
        (Some(2), 0),
        (Some(2), 2),
    ] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        let (current, segment) = overwrite::predecessor(false);
        overwrite::seed(&f, &current, &segment);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let snapshot = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let original_etag = snapshot.existing_etag().unwrap().to_owned();
            let waiting = snapshot.into_reinspection();
            let template = seed_upload(&f, &waiting_owner);
            let old = old_count.map(|count| predecessor(&f, &template, count));
            let winner = stage(&f, &template, count, "new-part");
            assert_ne!(
                winner.subject.payload_generation,
                waiting_owner.subject.payload_generation
            );
            if let Some(old) = &old {
                assert_ne!(
                    winner.subject.payload_generation,
                    old.subject.payload_generation
                );
            }
            let command = command(&f, &winner);
            assert_eq!(payload(&command).segments.len(), count);
            assert_eq!(
                payload(&command).displaced_segments.len(),
                old_count.unwrap_or(0)
            );
            reservation::seed(&f, &waiting_owner, &command);
            let proof = &payload(&command).bucket_write_reservation;
            let retained: Vec<_> = reservation::reservations(&f, &command)
                .1
                .into_iter()
                .filter(|r| !proof.matches_record(r))
                .collect();
            assert_eq!(retained.len(), 2);
            let context = context(&command);
            assert_eq!(
                context.terminal_slot_work(),
                if old.is_some() {
                    TerminalSlotWork::PartReplacementPublication
                } else {
                    TerminalSlotWork::FirstPartPublication
                }
            );
            install(&f, &context);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish_losing_release_reply(section)
                .err()
                .expect("lost finalizer release reply");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Unconfirmed
            );
            assert_publication(&f, &winner, &command, old.as_ref());
            let bucket_changes = reservation::reservations(&f, &command).0;
            let after = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(
                reservation::reservations(&f, &command),
                (bucket_changes, retained)
            );
            assert_applied(&f, &context, &waiting_owner);
            let fresh = after
                .reinspect_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            // Publishing a part changes neither the current object nor the
            // waiting PUT's precondition facts. It still requires reinspection.
            assert_eq!(fresh.existing_etag(), Some(original_etag.as_str()));
            let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
            let input = input(fresh.test_snapshot(), &committed);
            let prepared = fresh
                .prepare_terminal_embedded(section, &input, &committed)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let command_put = prepared.test_command();
            let Some(crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root)) =
                &object::payload(&command_put).stale_payload
            else {
                panic!("waiting PUT must still displace the original object")
            };
            assert_eq!(root.generation_id, current.subject.payload_generation);
            assert_publication(&f, &winner, &command, old.as_ref());
        });
    }
}

#[test]
fn staging_stream_put_contender_part_retirement_rejects_missing_selected_or_displaced_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["selected", "empty-displaced", "displaced"] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let template = seed_upload(&f, &waiting_owner);
            let old = predecessor(&f, &template, usize::from(damage != "empty-displaced"));
            let winner = stage(&f, &template, 1, "new-part");
            let command = command(&f, &winner);
            reservation::seed(&f, &waiting_owner, &command);
            let context = context(&command);
            install(&f, &context);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish(section, |stage, point| {
                    if (stage, point) == ("retirement", "before-delete") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "before part retirement",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("stop after finalizer release");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            assert_publication(&f, &winner, &command, Some(&old));
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            let (sql, attempt) = if damage == "selected" {
                (
                    "DELETE FROM payload_staging_references WHERE attempt = ?1",
                    &winner.subject.id.attempt,
                )
            } else {
                (
                    "DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0",
                    &old.subject.id.attempt,
                )
            };
            assert_eq!(pg.conn.execute(sql, [attempt.as_str()]).unwrap(), 1);
            drop(pg);
            let before = (observe(&f), reservation::reservations(&f, &command));
            let failure = failure
                .retry_embedded(section)
                .err()
                .expect("missing part custody");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            drop(failure);
            assert_eq!(
                (observe(&f), reservation::reservations(&f, &command)),
                before
            );
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            assert_eq!(
                pg.conn
                    .query_row(
                        "SELECT count(*) FROM metadata_command_pending_slot",
                        [],
                        |r| r.get::<_, u64>(0)
                    )
                    .unwrap(),
                1
            );
            let read = pg.command_build_snapshot().unwrap();
            assert_eq!(append::load(&pg, &waiting_owner), waiting_owner);
            read.finish().unwrap();
        });
    }
}
