// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::metadata_command::{
    DeleteObjectVersionCommand, DeleteObjectVersionMode, DeleteObjectVersionTarget,
};
use crate::node_runtime::pg_store::{CompletePendingRequest, CompleteTerminalHandoff};
use crate::storage_rpc::StorageRpcMessageKind;

#[test]
fn staging_stream_introduction_remote_reservation_rejects_crossed_proofs() {
    for (metadata, tls) in [(false, false), (false, true), (true, false), (true, true)] {
        let i = fixture(StagingTarget::StreamPut, tls);
        seed(&i);
        let id = i.f.context.id();
        let crossed = contender_key(&i.request.bucket, &i.request.key, id.pg_id(), 2);
        let payload = if metadata {
            let (candidate, _, _) = metadata_update(&i, i.request.key.clone(), false);
            let MetadataCommandPayload::PutObjectMetadata(update) = candidate.payload() else {
                unreachable!()
            };
            let mut update = update.clone();
            update.bucket_write_reservation.target_context = Some(crossed.as_str().into());
            MetadataCommandPayload::PutObjectMetadata(update)
        } else {
            let candidate = command(&i, i.request.key.clone());
            let MetadataCommandPayload::CreateMultipartUpload(create) = candidate.payload() else {
                unreachable!()
            };
            let mut proof = create.bucket_write_reservation().clone();
            proof.target_context = Some(crossed.as_str().into());
            MetadataCommandPayload::CreateMultipartUpload(Box::new(
                crate::metadata_command::CreateMultipartUploadCommand::from_parts_for_test(
                    create.upload().clone(),
                    proof,
                ),
            ))
        };
        let pending = MetadataCommandEnvelope::new(id, payload);
        let context = ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route
                .inspect_request_stream_introduction_contender_remote(
                    scope,
                    &primary.client,
                    &session,
                )
                .unwrap();
            let (_, error) = captured
                .into_remote_drain(&[])
                .err()
                .expect("crossed proof must not reach publication");
            assert!(
                error.to_string().contains(
                    "requires a covered family with matching placement and independent custody"
                ),
                "{error}"
            );
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Normal,
    Apply,
    Release,
    Retirement,
    DamagedReclaim,
}

#[test]
fn staging_stream_introduction_remote_initiation_preserves_waiter() {
    run(Reply::Normal, Family::Initiation);
}

#[test]
fn staging_stream_introduction_remote_initiation_resumes_lost_apply() {
    run(Reply::Apply, Family::Initiation);
}

#[test]
fn staging_stream_introduction_remote_initiation_reconfirms_lost_release() {
    run(Reply::Release, Family::Initiation);
}

#[derive(Clone, Copy)]
enum Family {
    Initiation,
    Metadata(Option<PhysicalSource>),
    NumberedMarker(Option<PhysicalSource>),
    NullMarker(NullMarkerTarget),
    RemoveMarker(MarkerRemoval),
    LiveDeletion(LivePosition, PhysicalSource),
    ObjectPublication(PhysicalSource, bool),
    PartPublication(PartWaiter, PhysicalSource),
    Completion(PhysicalSource, Option<u32>),
    MultipartAbort(usize, Option<bool>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PartWaiter {
    Independent,
    SamePart,
    DifferentPart,
    ExactSession,
}

#[derive(Clone, Copy)]
enum LivePosition {
    Current,
    CurrentMode,
    BelowLive,
    BelowMarker,
}

#[derive(Clone, Copy)]
enum MarkerRemoval {
    CurrentOnly,
    RevealNumbered(PhysicalSource),
    BelowLive,
    BelowMarker,
}

#[derive(Clone, Copy)]
enum NullMarkerTarget {
    Empty,
    ExistingMarker,
    RetainedNumbered(PhysicalSource),
    DisplacedNull(PhysicalSource),
}

#[test]
fn staging_stream_introduction_remote_metadata_reinspects_changed_object() {
    run(Reply::Normal, Family::Metadata(None));
}

#[test]
fn staging_stream_introduction_remote_metadata_lost_apply_preserves_standard_payload() {
    run(
        Reply::Apply,
        Family::Metadata(Some(PhysicalSource::Standard)),
    );
}

#[test]
fn staging_stream_introduction_remote_metadata_lost_release_preserves_multipart_payload() {
    run(
        Reply::Release,
        Family::Metadata(Some(PhysicalSource::Multipart)),
    );
}

#[test]
fn staging_stream_introduction_remote_numbered_marker_reinspects_exact_subject() {
    run(Reply::Normal, Family::NumberedMarker(None));
}

#[test]
fn staging_stream_introduction_remote_numbered_marker_lost_apply_preserves_standard_payload() {
    run(
        Reply::Apply,
        Family::NumberedMarker(Some(PhysicalSource::Standard)),
    );
}

#[test]
fn staging_stream_introduction_remote_numbered_marker_lost_release_preserves_multipart_payload() {
    run(
        Reply::Release,
        Family::NumberedMarker(Some(PhysicalSource::Multipart)),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_reinspects_empty_key() {
    run(Reply::Normal, Family::NullMarker(NullMarkerTarget::Empty));
}

#[test]
fn staging_stream_introduction_remote_null_marker_replacement_reconfirms_lost_release() {
    run(
        Reply::Release,
        Family::NullMarker(NullMarkerTarget::ExistingMarker),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_lost_apply_preserves_numbered_standard() {
    run(
        Reply::Apply,
        Family::NullMarker(NullMarkerTarget::RetainedNumbered(
            PhysicalSource::NumberedStandard,
        )),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_lost_release_preserves_numbered_multipart() {
    run(
        Reply::Release,
        Family::NullMarker(NullMarkerTarget::RetainedNumbered(
            PhysicalSource::NumberedMultipart,
        )),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_lost_apply_transfers_standard_reclaim() {
    run(
        Reply::Apply,
        Family::NullMarker(NullMarkerTarget::DisplacedNull(PhysicalSource::Standard)),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_lost_release_transfers_multipart_reclaim() {
    run(
        Reply::Release,
        Family::NullMarker(NullMarkerTarget::DisplacedNull(PhysicalSource::Multipart)),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_reconfirms_standard_reclaim_retirement() {
    run(
        Reply::Retirement,
        Family::NullMarker(NullMarkerTarget::DisplacedNull(PhysicalSource::Standard)),
    );
}

#[test]
fn staging_stream_introduction_remote_null_marker_reconfirms_multipart_reclaim_retirement() {
    run(
        Reply::Retirement,
        Family::NullMarker(NullMarkerTarget::DisplacedNull(PhysicalSource::Multipart)),
    );
}

#[test]
fn staging_stream_introduction_remote_marker_removal_reinspects_absence() {
    run(
        Reply::Normal,
        Family::RemoveMarker(MarkerRemoval::CurrentOnly),
    );
}

#[test]
fn staging_stream_introduction_remote_marker_removal_reveals_numbered_standard_after_lost_apply() {
    run(
        Reply::Apply,
        Family::RemoveMarker(MarkerRemoval::RevealNumbered(
            PhysicalSource::NumberedStandard,
        )),
    );
}

#[test]
fn staging_stream_introduction_remote_marker_removal_reveals_numbered_multipart_after_lost_release()
{
    run(
        Reply::Release,
        Family::RemoveMarker(MarkerRemoval::RevealNumbered(
            PhysicalSource::NumberedMultipart,
        )),
    );
}

#[test]
fn staging_stream_introduction_remote_marker_removal_below_live_preserves_current() {
    run(
        Reply::Retirement,
        Family::RemoveMarker(MarkerRemoval::BelowLive),
    );
}

#[test]
fn staging_stream_introduction_remote_marker_removal_below_marker_preserves_current() {
    run(
        Reply::Normal,
        Family::RemoveMarker(MarkerRemoval::BelowMarker),
    );
}

fn remove_marker(
    i: &RemoteInputs,
    key: crate::ObjectKey,
    removal: MarkerRemoval,
    null: bool,
) -> (
    MetadataCommandEnvelope,
    ExpectedChange,
    BucketWriteReservationProof,
) {
    let version = if null {
        crate::VersionId::Null
    } else if matches!(removal, MarkerRemoval::RevealNumbered(_)) {
        crate::VersionId::from_u64(44)
    } else {
        crate::VersionId::from_u64(42)
    };
    let below = matches!(
        removal,
        MarkerRemoval::BelowLive | MarkerRemoval::BelowMarker
    );
    let revealed = if matches!(removal, MarkerRemoval::RevealNumbered(_)) {
        let live = with_pg(i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap());
        assert!(matches!(&live, crate::StoredObject::Live(row)
            if !row.version_id.is_null() && row.version_id != version && row.became_noncurrent_at.is_none()));
        Some(Box::new(live))
    } else {
        None
    };
    let marker = seed_marker(i, &key, version);
    let after_current = match removal {
        MarkerRemoval::BelowLive => {
            let _ = metadata_command_at_version(
                i,
                i.request.bucket.clone(),
                key.clone(),
                crate::VersionId::from_u64(43),
            );
            Some(Box::new(with_pg(i, |pg| {
                pg.get_object_meta(&i.request.bucket, &key).unwrap()
            })))
        }
        MarkerRemoval::BelowMarker => Some(seed_marker(i, &key, crate::VersionId::from_u64(43))),
        _ => revealed,
    };
    let (before_current, retained_before, write_sequence) = with_pg(i, |pg| {
        let current = pg.get_object_meta(&i.request.bucket, &key).unwrap();
        assert_eq!(current == *marker, !below);
        if below {
            assert_eq!(Some(&current), after_current.as_deref());
        }
        let retained = after_current.as_ref().map(|after| {
            Box::new(
                pg.get_object_version(&i.request.bucket, &key, after.version_id())
                    .unwrap(),
            )
        });
        if !below {
            if let Some(crate::StoredObject::Live(live)) = retained.as_deref() {
                assert!(live.became_noncurrent_at.is_some());
            }
        }
        let sequence = pg
            .object_write_sequence(i.request.bucket.as_str(), key.as_str(), version)
            .unwrap()
            .unwrap();
        (Box::new(current), retained, sequence)
    });
    let mut proof = i.proof.clone();
    proof.reservation_id = "remote-marker-removal".into();
    proof.owner_token = "remote-marker-removal-owner".into();
    proof.operation_kind =
        crate::metadata_command::DELETE_OBJECT_VERSION_BUCKET_WRITE_OPERATION_KIND.into();
    proof.target_context = Some(key.as_str().into());
    let pending = MetadataCommandEnvelope::new(
        i.f.context.id(),
        MetadataCommandPayload::DeleteObjectVersion(Box::new(
            crate::metadata_command::DeleteObjectVersionCommand {
                bucket_write_reservation: proof.clone(),
                bucket: i.request.bucket.clone(),
                key,
                version_id: version,
                mode: crate::metadata_command::DeleteObjectVersionMode::Specific,
                target: crate::metadata_command::DeleteObjectVersionTarget::DeleteMarker {
                    write_sequence,
                },
            },
        )),
    );
    (
        pending,
        ExpectedChange::MarkerDeletion {
            marker,
            before_current,
            after_current,
            retained_before,
        },
        proof,
    )
}

#[test]
fn staging_stream_introduction_remote_marker_removal_rejects_current_mode_marker() {
    use crate::metadata_command::DeleteObjectVersionMode;
    for tls in [false, true] {
        for null in [false, true] {
            let i = fixture_with_remotes(StagingTarget::StreamPut, [(4, tls), (0, !tls)]);
            seed(&i);
            let (specific, change, _) =
                remove_marker(&i, i.request.key.clone(), MarkerRemoval::CurrentOnly, null);
            let id = specific.id();
            let MetadataCommandPayload::DeleteObjectVersion(delete) = specific.payload() else {
                unreachable!()
            };
            let mut current = delete.clone();
            current.mode = DeleteObjectVersionMode::Current;
            current.bucket_write_reservation.operation_kind =
                crate::metadata_command::DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND.into();
            let proof = current.bucket_write_reservation.clone();
            let pending = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::DeleteObjectVersion(current),
            );
            assert!(pending.bucket_write_reservation_subject_matches(&proof));
            acquire_contender_proof(&i, &proof);
            let specific =
                ContextualCommand::decode_field(specific, &[1, 0, 0], &topology()).unwrap();
            let context =
                ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
            let bytes = context.encode_command().unwrap().bytes().to_vec();
            with_pg(&i, |pg| {
                change.require(pg, false);
                complete_pending::install(&mut context.into_submission(), pg).unwrap();
            });

            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let witness = i.f.remote(NodeId::new(0)).unwrap();
            let replies = Arc::new(AtomicUsize::new(0));
            for peer in [primary, witness] {
                let replies = Arc::clone(&replies);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |_, _| {
                        replies.fetch_add(1, Ordering::SeqCst);
                    }));
            }
            let _running = [serve(primary), serve(witness)];
            let baseline = reservations(&i);
            assert!(baseline.iter().any(|record| proof.matches_record(record)));
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let replicas = [&*witness.client];
                route.require_complete_replica_clients(&replicas).unwrap();
                let (_, waiting, _) = scope.introduction_subject_remote(&route).unwrap();
                assert!(specific.permits_remote_stream_introduction_contender(waiting));
                let held = reservations(&i);
                assert!(held.iter().any(|record| waiting.matches_record(record)));
                let before = i.f.observe();
                let shadows = i.f.shadows();
                let before_capture = replies.load(Ordering::SeqCst);
                let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
                assert_eq!(captured.test_bytes(), bytes);
                let before_drain = replies.load(Ordering::SeqCst);
                assert_eq!(before_drain, before_capture + 1);
                let (_, error) = captured.into_remote_drain(&replicas).err().expect("current-mode marker must not enter remote drain");
                assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
                    operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
                }), "{error}");
                assert_eq!(replies.load(Ordering::SeqCst), before_drain);
                assert!(i.f.observe() == before);
                assert!(i.f.shadows() == shadows);
                assert_eq!(reservations(&i), held);
                Ok(())
            }).unwrap().unwrap();
            assert_eq!(reservations(&i), baseline);
        }
    }
}

fn live_version_deletion(
    i: &RemoteInputs,
    before: &crate::StoredObject,
    evidence: &Physical,
    mode: DeleteObjectVersionMode,
) -> (MetadataCommandEnvelope, BucketWriteReservationProof) {
    let crate::StoredObject::Live(row) = before else {
        unreachable!()
    };
    let mut proof = i.proof.clone();
    proof.reservation_id = "remote-live-deletion".into();
    proof.owner_token = "remote-live-deletion-owner".into();
    proof.target_context = Some(row.key.as_str().into());
    proof.operation_kind = match mode {
        DeleteObjectVersionMode::Specific => {
            crate::metadata_command::DELETE_OBJECT_VERSION_BUCKET_WRITE_OPERATION_KIND
        }
        DeleteObjectVersionMode::Current => {
            crate::metadata_command::DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND
        }
    }
    .into();
    let payload = match evidence {
        Physical::Standard(old) => old.marker_reclaim(proof.created_at),
        Physical::Multipart(old) => old.marker_reclaim(proof.created_at),
        _ => unreachable!(),
    };
    let pending = MetadataCommandEnvelope::new(
        i.f.context.id(),
        MetadataCommandPayload::DeleteObjectVersion(Box::new(DeleteObjectVersionCommand {
            bucket_write_reservation: proof.clone(),
            bucket: row.bucket.clone(),
            key: row.key.clone(),
            version_id: row.version_id,
            mode,
            target: DeleteObjectVersionTarget::Live {
                generation_id: row.generation_id,
                layout: row.layout,
                payload,
            },
        })),
    );
    (pending, proof)
}

#[test]
fn staging_stream_introduction_remote_live_deletion_rejects_mismatched_reclaim_layout() {
    for (tls, mode, source) in [
        (
            false,
            DeleteObjectVersionMode::Specific,
            PhysicalSource::Standard,
        ),
        (
            true,
            DeleteObjectVersionMode::Specific,
            PhysicalSource::NumberedStandard,
        ),
        (
            true,
            DeleteObjectVersionMode::Current,
            PhysicalSource::Multipart,
        ),
        (
            false,
            DeleteObjectVersionMode::Current,
            PhysicalSource::NumberedMultipart,
        ),
    ] {
        let (i, old) = physical_inputs_with_endpoints(
            StagingTarget::StreamPut,
            [(4, tls), (0, !tls)],
            source,
            true,
        );
        let id = i.f.context.id();
        let before = with_pg(&i, |pg| {
            pg.get_object_meta(&i.request.bucket, &i.request.key)
                .unwrap()
        });
        let (exact, proof) = live_version_deletion(&i, &before, &old, mode);
        let MetadataCommandPayload::DeleteObjectVersion(delete) = exact.payload() else {
            unreachable!()
        };
        let mut delete = delete.clone();
        let DeleteObjectVersionTarget::Live { layout, .. } = &mut delete.target else {
            unreachable!()
        };
        *layout = match layout {
            crate::ObjectLayout::Standard => crate::ObjectLayout::MultipartManifest {
                parts_count: std::num::NonZeroU32::new(1).unwrap(),
            },
            crate::ObjectLayout::MultipartManifest { .. } => crate::ObjectLayout::Standard,
        };
        let pending =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::DeleteObjectVersion(delete));
        acquire_contender_proof(&i, &proof);
        assert!(pending.bucket_write_reservation_subject_matches(&proof));
        let exact = ContextualCommand::decode_field(exact, &[1, 0, 0], &topology()).unwrap();
        assert!(exact.permits_remote_stream_introduction_contender(&i.proof));
        let context = ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let peer = i.f.remote(NodeId::new(0)).unwrap();
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
            let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
            let replicas = [&*peer.client];
            route.require_complete_replica_clients(&replicas).unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
            let (_, error) = captured.into_remote_drain(&replicas).err().expect("reclaim kind must match the live deletion layout");
            assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
            }), "{error}");
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            old.require(&i.f);
            Ok(())
        }).unwrap().unwrap();
    }
}

#[test]
fn staging_stream_introduction_remote_current_live_deletion_null_standard() {
    run(
        Reply::Apply,
        Family::LiveDeletion(LivePosition::CurrentMode, PhysicalSource::Standard),
    );
}

#[test]
fn staging_stream_introduction_remote_current_live_deletion_numbered_standard() {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::CurrentMode, PhysicalSource::NumberedStandard),
    );
}

#[test]
fn staging_stream_introduction_remote_current_live_deletion_null_multipart() {
    run(
        Reply::Release,
        Family::LiveDeletion(LivePosition::CurrentMode, PhysicalSource::Multipart),
    );
}

#[test]
fn staging_stream_introduction_remote_current_live_deletion_numbered_multipart() {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::CurrentMode, PhysicalSource::NumberedMultipart),
    );
}

#[test]
fn staging_stream_introduction_remote_direct_publication_null_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::ObjectPublication(PhysicalSource::DirectPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_direct_publication_numbered_reconfirms_release() {
    run(
        Reply::Release,
        Family::ObjectPublication(PhysicalSource::NumberedDirectPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_direct_publication_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::ObjectPublication(PhysicalSource::DirectPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_direct_publication_rejects_crossed_authority() {
    let (i, Physical::Direct(evidence)) = physical_inputs_with_endpoints(
        StagingTarget::StreamPut,
        [(4, false), (0, true)],
        PhysicalSource::DirectPublication,
        true,
    ) else {
        unreachable!()
    };
    let valid = evidence.command();
    let id = valid.id();
    let MetadataCommandPayload::CommitDirectPutObject(put) = valid.payload() else {
        unreachable!()
    };
    let mut crossed = put.clone();
    let other = contender_key(&i.request.bucket, &i.request.key, id.pg_id(), 2);
    crossed.bucket_write_reservation.target_context = Some(other.as_str().into());
    let crossed_proof =
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitDirectPutObject(crossed));
    assert!(!crossed_proof.bucket_write_reservation_subject_matches(
        crossed_proof
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap()
    ));
    let other_pg = (0..1000)
        .map(|n| crate::ObjectKey::new(format!("crossed-direct-publication-{n}")).unwrap())
        .map(|key| PgId::new(topology().object_pg_for(&i.request.bucket, &key)))
        .find(|pg| *pg != id.pg_id())
        .unwrap();
    let crossed_pg = MetadataCommandEnvelope::new(
        crate::metadata_command::MetadataCommandId::new(
            id.cluster_epoch(),
            other_pg,
            id.log_index(),
        ),
        valid.payload().clone(),
    );
    assert!(crossed_pg.bucket_write_reservation_subject_matches(&evidence.proof()));
    for (command, allowed) in [
        (valid.clone(), true),
        (crossed_proof, false),
        (crossed_pg, false),
    ] {
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        let wire = context.encode_command().unwrap();
        let observed =
            ContextualCommand::decode_command(wire.bytes(), wire.checksum_crc64(), &topology())
                .unwrap();
        assert_eq!(
            observed.permits_remote_stream_introduction_contender(&i.proof),
            allowed
        );
    }
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_rejects_crossed_reclaim() {
    use crate::metadata_command::ObjectPayloadReclaimCommand;
    for (tls, source) in [
        (false, PhysicalSource::DirectOverwrite),
        (true, PhysicalSource::DirectMultipartOverwrite),
        (false, PhysicalSource::StreamOverwrite),
        (true, PhysicalSource::StreamMultipartOverwrite),
    ] {
        let (i, physical) = physical_inputs_with_endpoints(
            StagingTarget::StreamPut,
            [(4, tls), (0, !tls)],
            source,
            true,
        );
        let (pending, proof) = match &physical {
            Physical::Direct(evidence) => (evidence.command(), evidence.proof()),
            Physical::Publication(evidence) => (evidence.command(), evidence.proof()),
            _ => unreachable!(),
        };
        let id = pending.id();
        assert!(pending.bucket_write_reservation_subject_matches(&proof));
        let valid =
            ContextualCommand::decode_field(pending.clone(), &[1, 0, 0], &topology()).unwrap();
        assert!(valid.permits_remote_stream_introduction_contender(&i.proof));
        let MetadataCommandPayload::CommitDirectPutObject(put) = pending.payload() else {
            unreachable!()
        };
        let crossed_key = contender_key(&put.object.bucket, &put.object.key, id.pg_id(), 2);
        let crossed_bucket = (0..1000)
            .map(|n| crate::BucketName::new(format!("crossed-overwrite-{n}")).unwrap())
            .find(|bucket| {
                bucket != &put.object.bucket
                    && topology().object_pg_for(bucket, &put.object.key) == id.pg_id().get()
            })
            .unwrap();
        let crossed = |field| {
            let mut put = put.clone();
            if field == "version" {
                put.object.version_id = crate::VersionId::from_u64(42);
                for segment in &mut put.segments {
                    segment.version_id = put.object.version_id;
                }
            } else {
                let (bucket, key, generation) = match put.stale_payload.as_mut().unwrap() {
                    ObjectPayloadReclaimCommand::Segments(root) => {
                        (&mut root.bucket, &mut root.key, &mut root.generation_id)
                    }
                    ObjectPayloadReclaimCommand::Multipart(root) => {
                        (&mut root.bucket, &mut root.key, &mut root.generation_id)
                    }
                };
                match field {
                    "bucket" => *bucket = crossed_bucket.clone(),
                    "key" => *key = crossed_key.clone(),
                    "generation" => *generation = put.object.generation_id,
                    _ => unreachable!(),
                }
            }
            ContextualCommand::decode_field(
                MetadataCommandEnvelope::new(
                    id,
                    MetadataCommandPayload::CommitDirectPutObject(put),
                ),
                &[1, 0, 0],
                &topology(),
            )
            .unwrap()
        };
        for field in ["bucket", "key", "version"] {
            let mutated = crossed(field);
            let encoded = mutated.encode_command().unwrap();
            let decoded = ContextualCommand::decode_command(
                encoded.bytes(),
                encoded.checksum_crc64(),
                &topology(),
            )
            .unwrap();
            assert!(
                !decoded.permits_remote_stream_introduction_contender(&i.proof),
                "{field}"
            );
        }
        let context = crossed("generation");
        acquire_contender_proof(&i, &proof);
        let bytes = context.encode_command().unwrap().bytes().to_vec();
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let witness = i.f.remote(NodeId::new(0)).unwrap();
        let replies = Arc::new(AtomicUsize::new(0));
        for peer in [primary, witness] {
            let replies = Arc::clone(&replies);
            peer.server
                .set_response_frame_test_hook(Arc::new(move |_, _| {
                    replies.fetch_add(1, Ordering::SeqCst);
                }));
        }
        let _running = [serve(primary), serve(witness)];
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
            let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
            let replicas = [&*witness.client];
            route.require_complete_replica_clients(&replicas).unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
            assert_eq!(captured.test_bytes(), bytes);
            let before_drain = replies.load(Ordering::SeqCst);
            let (_, error) = captured.into_remote_drain(&replicas).err().expect("overwrite must not reclaim its own new generation");
            assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
            }), "{error}");
            assert_eq!(replies.load(Ordering::SeqCst), before_drain);
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            for member in 0..5 {
                match &physical {
                    Physical::Direct(evidence) => evidence.require(&i.f, member, false),
                    Physical::Publication(evidence) => evidence.require(&i.f, member, false),
                    _ => unreachable!(),
                }
            }
            Ok(())
        }).unwrap().unwrap();
    }
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_direct_standard_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::ObjectPublication(PhysicalSource::DirectOverwrite, false),
    );
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_direct_multipart_reconfirms_release() {
    run(
        Reply::Release,
        Family::ObjectPublication(PhysicalSource::DirectMultipartOverwrite, false),
    );
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_stream_standard_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::ObjectPublication(PhysicalSource::StreamOverwrite, false),
    );
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_stream_multipart_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::ObjectPublication(PhysicalSource::StreamMultipartOverwrite, false),
    );
}

#[test]
fn staging_stream_introduction_remote_object_overwrite_stream_rejects_exact_session_reuse() {
    run(
        Reply::Normal,
        Family::ObjectPublication(PhysicalSource::StreamMultipartOverwrite, true),
    );
}

#[test]
fn staging_stream_introduction_remote_stream_publication_null_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::ObjectPublication(PhysicalSource::StreamPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_stream_publication_numbered_reconfirms_release() {
    run(
        Reply::Release,
        Family::ObjectPublication(PhysicalSource::NumberedStreamPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_stream_publication_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::ObjectPublication(PhysicalSource::StreamPublication, false),
    );
}

#[test]
fn staging_stream_introduction_remote_stream_publication_rejects_exact_session_reuse() {
    run(
        Reply::Normal,
        Family::ObjectPublication(PhysicalSource::StreamPublication, true),
    );
}

#[test]
fn staging_stream_introduction_remote_live_deletion_rejects_crossed_reclaim_subject() {
    use crate::metadata_command::ObjectPayloadReclaimCommand;
    for source in [
        PhysicalSource::NumberedStandard,
        PhysicalSource::NumberedMultipart,
    ] {
        let (i, physical) = physical_inputs_with_endpoints(
            StagingTarget::StreamPut,
            [(4, false), (0, true)],
            source,
            true,
        );
        let before = with_pg(&i, |pg| {
            pg.get_object_meta(&i.request.bucket, &i.request.key)
                .unwrap()
        });
        let (command, _) =
            live_version_deletion(&i, &before, &physical, DeleteObjectVersionMode::Specific);
        let id = command.id();
        let MetadataCommandPayload::DeleteObjectVersion(delete) = command.payload() else {
            unreachable!()
        };
        let crossed_key = contender_key(&delete.bucket, &delete.key, id.pg_id(), 2);
        let crossed_bucket = (0..1000)
            .map(|n| crate::BucketName::new(format!("crossed-live-delete-{n}")).unwrap())
            .find(|bucket| {
                bucket != &delete.bucket
                    && topology().object_pg_for(bucket, &delete.key) == id.pg_id().get()
            })
            .unwrap();
        for field in ["exact", "bucket", "key", "generation", "part-count"] {
            let mut delete = delete.clone();
            let DeleteObjectVersionTarget::Live {
                layout, payload, ..
            } = &mut delete.target
            else {
                unreachable!()
            };
            if field == "part-count" {
                let crate::ObjectLayout::MultipartManifest { parts_count } = layout else {
                    continue;
                };
                *parts_count = std::num::NonZeroU32::new(parts_count.get() + 1).unwrap();
            } else {
                let (bucket, key, generation) = match payload {
                    ObjectPayloadReclaimCommand::Segments(root) => {
                        (&mut root.bucket, &mut root.key, &mut root.generation_id)
                    }
                    ObjectPayloadReclaimCommand::Multipart(root) => {
                        (&mut root.bucket, &mut root.key, &mut root.generation_id)
                    }
                };
                match field {
                    "exact" => {}
                    "bucket" => *bucket = crossed_bucket.clone(),
                    "key" => *key = crossed_key.clone(),
                    "generation" => *generation = GenerationId::new(generation.get() + 1).unwrap(),
                    _ => unreachable!(),
                }
            }
            let context = ContextualCommand::decode_field(
                MetadataCommandEnvelope::new(
                    id,
                    MetadataCommandPayload::DeleteObjectVersion(delete),
                ),
                &[1, 0, 0],
                &topology(),
            )
            .unwrap();
            let encoded = context.encode_command().unwrap();
            let decoded = ContextualCommand::decode_command(
                encoded.bytes(),
                encoded.checksum_crc64(),
                &topology(),
            )
            .unwrap();
            assert_eq!(
                decoded.permits_remote_stream_introduction_contender(&i.proof),
                field == "exact",
                "{field}"
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_live_deletion_current_standard_transfers_after_lost_apply() {
    run(
        Reply::Apply,
        Family::LiveDeletion(LivePosition::Current, PhysicalSource::NumberedStandard),
    );
}

#[test]
fn staging_stream_introduction_remote_live_deletion_below_live_transfers_after_lost_release() {
    run(
        Reply::Release,
        Family::LiveDeletion(LivePosition::BelowLive, PhysicalSource::NumberedStandard),
    );
}

#[test]
fn staging_stream_introduction_remote_live_deletion_below_marker_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::BelowMarker, PhysicalSource::NumberedStandard),
    );
}

#[test]
fn staging_stream_introduction_remote_numbered_multipart_deletion_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::LiveDeletion(LivePosition::Current, PhysicalSource::NumberedMultipart),
    );
}

#[test]
fn staging_stream_introduction_remote_numbered_multipart_deletion_below_live_reconfirms_release() {
    run(
        Reply::Release,
        Family::LiveDeletion(LivePosition::BelowLive, PhysicalSource::NumberedMultipart),
    );
}

#[test]
fn staging_stream_introduction_remote_numbered_multipart_deletion_below_marker_reconfirms_retirement(
) {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::BelowMarker, PhysicalSource::NumberedMultipart),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_current_standard_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::LiveDeletion(LivePosition::Current, PhysicalSource::Standard),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_standard_below_live_reconfirms_release() {
    run(
        Reply::Release,
        Family::LiveDeletion(LivePosition::BelowLive, PhysicalSource::Standard),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_standard_below_marker_reconfirms_retirement(
) {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::BelowMarker, PhysicalSource::Standard),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_current_multipart_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::LiveDeletion(LivePosition::Current, PhysicalSource::Multipart),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_multipart_below_live_reconfirms_release() {
    run(
        Reply::Release,
        Family::LiveDeletion(LivePosition::BelowLive, PhysicalSource::Multipart),
    );
}

#[test]
fn staging_stream_introduction_remote_null_live_deletion_multipart_below_marker_reconfirms_retirement(
) {
    run(
        Reply::Retirement,
        Family::LiveDeletion(LivePosition::BelowMarker, PhysicalSource::Multipart),
    );
}

fn displacing_null_marker(
    i: &RemoteInputs,
    key: crate::ObjectKey,
    physical: &Physical,
) -> (
    MetadataCommandEnvelope,
    ExpectedChange,
    BucketWriteReservationProof,
) {
    let old = with_pg(i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap());
    assert!(matches!(&old, crate::StoredObject::Live(live) if live.version_id.is_null()));
    let (plain, change, proof) =
        marker_command(i, key, crate::VersionId::Null, false, Some(Box::new(old)));
    let MetadataCommandPayload::InsertDeleteMarker(marker) = plain.payload() else {
        unreachable!()
    };
    let mut marker = marker.clone();
    marker.stale_payload = Some(match physical {
        Physical::Standard(old) => old.marker_reclaim(marker.last_modified_millis),
        Physical::Multipart(old) => old.marker_reclaim(marker.last_modified_millis),
        _ => unreachable!(),
    });
    (
        MetadataCommandEnvelope::new(
            plain.id(),
            MetadataCommandPayload::InsertDeleteMarker(marker),
        ),
        change,
        proof,
    )
}

fn marker_command(
    i: &RemoteInputs,
    key: crate::ObjectKey,
    version_id: crate::VersionId,
    has_payload: bool,
    replaced: Option<Box<crate::StoredObject>>,
) -> (
    MetadataCommandEnvelope,
    ExpectedChange,
    BucketWriteReservationProof,
) {
    let mut proof = i.proof.clone();
    proof.reservation_id = "remote-marker-contender".into();
    proof.owner_token = "remote-marker-owner".into();
    proof.operation_kind =
        crate::metadata_command::INSERT_DELETE_MARKER_BUCKET_WRITE_OPERATION_KIND.into();
    proof.target_context = Some(key.as_str().into());
    let marker = crate::DeleteMarkerRecord {
        bucket: i.request.bucket.clone(),
        key,
        version_id,
        owner: crate::OwnerIdentity::from_principal("marker-owner"),
        last_modified: crate::clock::current_time_millis(),
    };
    let (retained, write_sequence) = with_pg(i, |pg| {
        let retained = if has_payload {
            let crate::StoredObject::Live(live) =
                pg.get_object_meta(&marker.bucket, &marker.key).unwrap()
            else {
                panic!("expected a current payload before inserting the marker")
            };
            assert!(live.became_noncurrent_at.is_none());
            assert_ne!(live.version_id, marker.version_id);
            Some(Box::new(live))
        } else {
            None
        };
        let sequence = pg
            .next_object_write_sequence(marker.bucket.as_str(), marker.key.as_str())
            .unwrap();
        (retained, sequence)
    });
    let command = MetadataCommandEnvelope::new(
        i.f.context.id(),
        MetadataCommandPayload::InsertDeleteMarker(
            crate::metadata_command::InsertDeleteMarkerCommand {
                bucket_write_reservation: proof.clone(),
                bucket: marker.bucket.clone(),
                key: marker.key.clone(),
                version_id: marker.version_id,
                owner: marker.owner.clone(),
                write_sequence,
                last_modified_millis: marker.last_modified,
                stale_payload: None,
            },
        ),
    );
    (
        command,
        ExpectedChange::Marker {
            after: Box::new(crate::StoredObject::DeleteMarker(marker)),
            retained,
            replaced,
            write_sequence,
        },
        proof,
    )
}

#[test]
fn staging_stream_introduction_remote_null_marker_rejects_crossed_reclaim_key() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for (source, tls) in [
            (PhysicalSource::Standard, false),
            (PhysicalSource::Standard, true),
            (PhysicalSource::Multipart, false),
            (PhysicalSource::Multipart, true),
        ] {
            let (i, physical) =
                physical_inputs_with_endpoints(target.clone(), [(4, tls), (0, !tls)], source, true);
            let (plain, _, proof) = displacing_null_marker(&i, i.request.key.clone(), &physical);
            let id = plain.id();
            let MetadataCommandPayload::InsertDeleteMarker(marker) = plain.payload() else {
                unreachable!()
            };
            let mut marker = marker.clone();
            let crossed = contender_key(&i.request.bucket, &i.request.key, id.pg_id(), 2);
            match marker.stale_payload.as_mut().unwrap() {
                crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root) => {
                    root.key = crossed
                }
                crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root) => {
                    root.key = crossed
                }
            }
            let pending = MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::InsertDeleteMarker(marker),
            );
            assert!(pending.bucket_write_reservation_subject_matches(&proof));
            assert_eq!(
                topology().object_pg_for(&i.request.bucket, &i.request.key),
                id.pg_id().get()
            );
            acquire_contender_proof(&i, &proof);
            let context =
                ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
            let bytes = context.encode_command().unwrap().bytes().to_vec();
            with_pg(&i, |pg| {
                complete_pending::install(&mut context.into_submission(), pg).unwrap()
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let witness = i.f.remote(NodeId::new(0)).unwrap();
            let replies = Arc::new(AtomicUsize::new(0));
            for peer in [primary, witness] {
                let count = Arc::clone(&replies);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |_, _| {
                        count.fetch_add(1, Ordering::SeqCst);
                    }));
            }
            let _running = [serve(primary), serve(witness)];
            let baseline = reservations(&i);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let replicas = [&*witness.client];
                route.require_complete_replica_clients(&replicas).unwrap();
                let (_, waiting, _) = scope.introduction_subject_remote(&route).unwrap();
                let valid = ContextualCommand::decode_field(plain, &[1, 0, 0], &topology()).unwrap();
                assert!(valid.permits_remote_stream_introduction_contender(waiting));
                let held = reservations(&i);
                assert!(held.iter().any(|record| proof.matches_record(record)));
                assert!(held.iter().any(|record| waiting.matches_record(record)));
                let before = i.f.observe();
                let shadows = i.f.shadows();
                let before_capture = replies.load(Ordering::SeqCst);
                let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
                assert_eq!(captured.test_bytes(), bytes);
                let before_drain = replies.load(Ordering::SeqCst);
                assert_eq!(before_drain, before_capture + 1);
                let (_, error) = captured.into_remote_drain(&replicas).err().expect("crossed reclaim key must reject before publication");
                assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
                    operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
                }), "{error}");
                assert_eq!(replies.load(Ordering::SeqCst), before_drain);
                assert!(i.f.observe() == before);
                assert!(i.f.shadows() == shadows);
                assert_eq!(reservations(&i), held);
                physical.require(&i.f);
                Ok(())
            }).unwrap().unwrap();
            assert_eq!(reservations(&i), baseline);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_numbered_marker_rejects_crossed_pg() {
    for tls in [false, true] {
        let i = fixture(StagingTarget::StreamPut, tls);
        seed(&i);
        let id = i.f.context.id();
        let crossed = (0..1000)
            .map(|n| crate::ObjectKey::new(format!("crossed-remote-marker-{n}")).unwrap())
            .find(|key| topology().object_pg_for(&i.request.bucket, key) != id.pg_id().get())
            .unwrap();
        let (command, _, proof) =
            marker_command(&i, crossed, crate::VersionId::from_u64(42), false, None);
        assert!(command.bucket_write_reservation_subject_matches(&proof));
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route
                .inspect_request_stream_introduction_contender_remote(
                    scope,
                    &primary.client,
                    &session,
                )
                .unwrap();
            let (_, error) = captured
                .into_remote_drain(&[])
                .err()
                .expect("crossed marker PG must not reach publication");
            assert!(
                error.to_string().contains(
                    "requires a covered family with matching placement and independent custody"
                ),
                "{error}"
            );
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

pub(super) fn acquire_contender_proof(i: &RemoteInputs, proof: &BucketWriteReservationProof) {
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node
            .get_pg(topology().bucket_pg_for(&proof.bucket))
            .unwrap();
        let record = pg
            .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
                name: &proof.bucket,
                reservation_id: &proof.reservation_id,
                owner_token: &proof.owner_token,
                cluster_epoch: proof.cluster_epoch,
                operation_kind: &proof.operation_kind,
                created_at: proof.created_at,
                lease_deadline: proof.lease_deadline,
                target_context: proof.target_context.as_deref(),
            })
            .unwrap();
        assert!(proof.matches_record(&record));
    }
}

#[test]
fn staging_stream_introduction_remote_first_part_publication_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::PartPublication(PartWaiter::Independent, PhysicalSource::PartPublication),
    );
}

#[test]
fn staging_stream_introduction_remote_first_part_publication_same_part_reconfirms_release() {
    run(
        Reply::Release,
        Family::PartPublication(PartWaiter::SamePart, PhysicalSource::PartPublication),
    );
}

#[test]
fn staging_stream_introduction_remote_first_part_publication_other_part_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::PartPublication(PartWaiter::DifferentPart, PhysicalSource::PartPublication),
    );
}

#[test]
fn staging_stream_introduction_remote_first_part_publication_rejects_exact_session_reuse() {
    run(
        Reply::Normal,
        Family::PartPublication(PartWaiter::ExactSession, PhysicalSource::PartPublication),
    );
}

#[test]
fn staging_stream_introduction_remote_first_part_publication_preserves_empty_part() {
    run(
        Reply::Normal,
        Family::PartPublication(
            PartWaiter::Independent,
            PhysicalSource::EmptyPartPublication,
        ),
    );
}

#[test]
fn staging_stream_introduction_remote_part_replacement_resumes_lost_apply() {
    run(
        Reply::Apply,
        Family::PartPublication(PartWaiter::Independent, PhysicalSource::PartReplacement),
    );
}

#[test]
fn staging_stream_introduction_remote_part_replacement_same_part_reconfirms_release() {
    run(
        Reply::Release,
        Family::PartPublication(PartWaiter::SamePart, PhysicalSource::PartReplacement),
    );
}

#[test]
fn staging_stream_introduction_remote_part_replacement_other_part_reconfirms_retirement() {
    run(
        Reply::Retirement,
        Family::PartPublication(PartWaiter::DifferentPart, PhysicalSource::PartReplacement),
    );
}

#[test]
fn staging_stream_introduction_remote_part_replacement_rejects_exact_session_reuse() {
    run(
        Reply::Normal,
        Family::PartPublication(PartWaiter::ExactSession, PhysicalSource::PartReplacement),
    );
}

#[test]
fn staging_stream_introduction_remote_part_replacement_preserves_empty_successor() {
    run(
        Reply::Normal,
        Family::PartPublication(
            PartWaiter::Independent,
            PhysicalSource::EmptyPartReplacement,
        ),
    );
}

#[test]
fn staging_stream_introduction_remote_rejects_reused_part_vid_and_crossed_completion_timestamp() {
    for (tls, source) in [
        (false, PhysicalSource::PartReplacement),
        (false, PhysicalSource::CompletionOverwrite),
        (true, PhysicalSource::CompletionMultipartOverwrite),
    ] {
        let (i, physical) =
            physical_inputs_with_endpoints(multipart_target(), [(4, tls), (0, !tls)], source, true);
        let (pending, proof) = match &physical {
            Physical::PartPublication(evidence) => (evidence.command(), evidence.proof()),
            Physical::Completion(evidence) => (evidence.command(), evidence.proof()),
            _ => unreachable!(),
        };
        let id = pending.id();
        assert!(pending.bucket_write_reservation_subject_matches(&proof));
        let valid =
            ContextualCommand::decode_field(pending.clone(), &[1, 0, 0], &topology()).unwrap();
        assert!(valid.permits_remote_stream_introduction_contender(&i.proof));
        let pending = match pending.payload() {
            MetadataCommandPayload::CommitStreamPart(part) => {
                let mut crossed = part.clone();
                crossed.part.part_vid = crossed.existing_part.as_ref().unwrap().part_vid;
                MetadataCommandEnvelope::new(id, MetadataCommandPayload::CommitStreamPart(crossed))
            }
            MetadataCommandPayload::CommitMultipartObject(completion) => {
                use crate::metadata_command::ObjectPayloadReclaimCommand as Reclaim;
                let mut crossed = completion.clone();
                match crossed.stale_payload.as_mut().unwrap() {
                    Reclaim::Segments(root) => root.created_at += 1,
                    Reclaim::Multipart(root) => root.created_at += 1,
                }
                MetadataCommandEnvelope::new(
                    id,
                    MetadataCommandPayload::CommitMultipartObject(crossed),
                )
            }
            _ => unreachable!(),
        };
        assert!(pending.bucket_write_reservation_subject_matches(&proof));
        let context = ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
        if matches!(source, PhysicalSource::PartReplacement) {
            assert!(context.has_mixed_stream_introduction_contender_shape(&i.proof));
        } else {
            assert!(context.permits_stream_introduction_contender(&i.proof));
        }
        acquire_contender_proof(&i, &proof);
        let bytes = context.encode_command().unwrap().bytes().to_vec();
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let witness = i.f.remote(NodeId::new(0)).unwrap();
        let replies = Arc::new(AtomicUsize::new(0));
        for peer in [primary, witness] {
            let replies = Arc::clone(&replies);
            peer.server
                .set_response_frame_test_hook(Arc::new(move |_, _| {
                    replies.fetch_add(1, Ordering::SeqCst);
                }));
        }
        let _running = [serve(primary), serve(witness)];
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
            let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
            let replicas = [&*witness.client];
            route.require_complete_replica_clients(&replicas).unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
            assert_eq!(captured.test_bytes(), bytes);
            let count = replies.load(Ordering::SeqCst);
            let (_, error) = captured.into_remote_drain(&replicas).err().expect("reused part VID and crossed reclaim timestamp must stay gated");
            assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
            }), "{error}");
            assert_eq!(replies.load(Ordering::SeqCst), count);
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            for member in 0..5 {
                match &physical {
                    Physical::PartPublication(evidence) => evidence.require(&i.f, member, false),
                    Physical::Completion(evidence) => evidence.require(&i.f, member, false),
                    _ => unreachable!(),
                }
            }
            Ok(())
        }).unwrap().unwrap();
    }
}

#[test]
fn staging_stream_introduction_remote_completion_reinspects_independent_waiters() {
    run(
        Reply::Apply,
        Family::Completion(PhysicalSource::Completion, None),
    );
}

#[test]
fn staging_stream_introduction_remote_completion_rejects_same_upload_waiter_after_release() {
    run(
        Reply::Release,
        Family::Completion(PhysicalSource::Completion, Some(3)),
    );
}

#[test]
fn staging_stream_introduction_remote_completion_rejects_other_part_waiter_after_retirement() {
    for part in [7, 15, 19] {
        run(
            Reply::Retirement,
            Family::Completion(PhysicalSource::Completion, Some(part)),
        );
    }
}

#[test]
fn staging_stream_introduction_remote_completion_overwrite_converges_after_lost_apply() {
    for source in [
        PhysicalSource::CompletionOverwrite,
        PhysicalSource::CompletionMultipartOverwrite,
    ] {
        run(Reply::Apply, Family::Completion(source, None));
    }
}

#[test]
fn staging_stream_introduction_remote_completion_overwrite_preserves_same_upload_outcome() {
    run(
        Reply::Release,
        Family::Completion(PhysicalSource::CompletionOverwrite, Some(3)),
    );
    run(
        Reply::Retirement,
        Family::Completion(PhysicalSource::CompletionMultipartOverwrite, Some(7)),
    );
}

#[test]
fn staging_stream_introduction_remote_completion_overwrite_refuses_retirement_with_damaged_reclaim()
{
    for source in [
        PhysicalSource::CompletionOverwrite,
        PhysicalSource::CompletionMultipartOverwrite,
    ] {
        run(Reply::DamagedReclaim, Family::Completion(source, Some(15)));
    }
}

#[test]
fn staging_stream_introduction_remote_stream_abort_requires_retained_target() {
    for (tls, count) in [(false, 0), (true, 2)] {
        let (i, Physical::PutAbort(source)) = physical_inputs_with_endpoints(
            StagingTarget::StreamPut,
            [(4, tls), (0, !tls)],
            PhysicalSource::PutAbort(count),
            true,
        ) else {
            unreachable!()
        };
        let id = source.command().id();
        let MetadataCommandPayload::AbortStreamUpload(mut abort) =
            source.command().payload().clone()
        else {
            unreachable!()
        };
        assert_eq!(abort.staged_segments.len(), count);
        abort.stream_create_bucket_write_reservation.take().unwrap();
        let command =
            MetadataCommandEnvelope::new(id, MetadataCommandPayload::AbortStreamUpload(abort));
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        assert!(context.permits_remote_stream_introduction_contender(&i.proof));
        with_pg(&i, |pg| {
            complete_pending::install(&mut context.into_submission(), pg).unwrap()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let inspected = Arc::new(std::sync::Mutex::new(None));
        let observed = Arc::clone(&inspected);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                assert_ne!(kind, StorageRpcMessageKind::MetadataCommandPublicationStart);
                if kind == StorageRpcMessageKind::StagingStreamIntroductionContender {
                    *observed.lock().unwrap() =
                        rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .err();
                }
            }));
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = (i.f.observe(), reservations(&i), i.f.shadows());
            let result = route.inspect_request_stream_introduction_contender_remote(
                scope,
                &primary.client,
                &session,
            );
            assert!(result.is_err());
            let error = inspected
                .lock()
                .unwrap()
                .take()
                .expect("receiver rejected the retained target");
            assert!(
                error
                    .message
                    .contains("stream introduction contender requires validated retained subject"),
                "{error:?}"
            );
            assert!(before == (i.f.observe(), reservations(&i), i.f.shadows()));
            assert_eq!(slot_count(&i), 1);
            for member in 0..5 {
                source.require(&i.f, member, false);
            }
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

#[test]
fn staging_stream_introduction_remote_stream_abort_keeps_ordinary_put_custody() {
    run_stream_abort(false);
}

#[test]
fn staging_stream_introduction_remote_stream_abort_preserves_multipart_upload() {
    run_stream_abort(true);
}

fn run_stream_abort(part: bool) {
    for tls in [false, true] {
        for peer in [0, 2] {
            for exact in [false, true] {
                let count = if exact { 2 } else { 0 };
                let target = if part {
                    multipart_target()
                } else {
                    StagingTarget::StreamPut
                };
                let source = if part {
                    PhysicalSource::PartAbort(count, true)
                } else {
                    PhysicalSource::PutAbort(count)
                };
                let (mut i, physical) =
                    physical_inputs_with_endpoints(target, [(4, tls), (peer, !tls)], source, true);
                let original = i.upload.clone();
                let command = match &physical {
                    Physical::PutAbort(source) => {
                        if exact {
                            source.bind_exact_waiter(&mut i.request);
                        }
                        source.command()
                    }
                    Physical::PartAbort(source) => {
                        i.upload = Some(source.bind_waiter(&mut i.request, !exact, exact));
                        source.command()
                    }
                    _ => unreachable!(),
                };
                let MetadataCommandPayload::AbortStreamUpload(abort) = command.payload() else {
                    unreachable!()
                };
                assert_eq!(i.request.session_id == abort.session_id, exact);
                let proof = abort.stream_create_bucket_write_reservation.as_ref();
                assert_eq!(proof.is_none(), part);
                if let Some(proof) = proof {
                    acquire_contender_proof(&i, proof);
                }
                let id = command.id();
                with_pg(&i, |pg| {
                    let context =
                        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology())
                            .unwrap();
                    assert!(context.permits_remote_stream_introduction_contender(&i.proof));
                    complete_pending::install(&mut context.into_submission(), pg).unwrap();
                    let topology = topology();
                    let query =
                        CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), &topology)
                            .unwrap();
                    let generic = query.read_response(pg, 4).unwrap();
                    assert!(query
                        .decode_response(&generic)
                        .unwrap()
                        .require_remote_stream_introduction_contender(&i.proof)
                        .is_err());
                });
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let follower = i.f.remote(NodeId::new(peer)).unwrap();
                let lost_retirement = exact && peer == 2;
                let lost_apply = (part && !lost_retirement).then(|| fault_apply(follower, true));
                let retirement_replies = Arc::new(AtomicUsize::new(0));
                let replies = Arc::clone(&retirement_replies);
                let decision_error = Arc::new(std::sync::Mutex::new(None));
                let recorded = Arc::clone(&decision_error);
                primary.server.set_response_frame_test_hook(Arc::new(
                    move |kind, frame| match kind {
                        StorageRpcMessageKind::StagingStreamIntroductionDecision => {
                            *recorded.lock().unwrap() =
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .err();
                        }
                        StorageRpcMessageKind::MetadataCommandPendingSlotRemove
                            if lost_retirement && replies.fetch_add(1, Ordering::SeqCst) == 0 =>
                        {
                            frame.payload = rpc::encode_storage_rpc_success_response(
                                b"malformed retirement confirmation",
                            );
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                        _ => {}
                    },
                ));
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let admission = i.f.handle.admit_current_route().unwrap();
                let require_members = |applied: &dyn Fn(u32) -> bool| {
                    for member in 0..5 {
                        let applied = applied(member);
                        assert_eq!(
                            index(&i, member),
                            id.log_index().get() - u64::from(!applied)
                        );
                        match &physical {
                            Physical::PutAbort(source) => source.require(&i.f, member, applied),
                            Physical::PartAbort(source) => source.require(&i.f, member, applied),
                            _ => unreachable!(),
                        }
                        if let Some(original) = &original {
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            assert_eq!(
                                &pg.get_multipart_upload(&original.upload_id).unwrap(),
                                original
                            );
                        }
                    }
                };
                let shadows = i.f.shadows();
                let baseline = reservations(&i);
                with_scope(&i, &admission, |scope| {
                    let held = reservations(&i);
                    assert_eq!(held.len(), baseline.len() + 1);
                    let settled: Vec<_> = held.iter().filter(|r| !proof.is_some_and(|p| p.matches_record(r))).cloned().collect();
                    assert_eq!(held.len() - settled.len(), usize::from(proof.is_some()));
                    let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                    let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                    let drain = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap()
                        .into_remote_drain(&[&*follower.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                    let failure = if part || lost_retirement { drain.finish_remote() } else {
                        CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_remote())
                    }.err().expect("lost reply must retain custody");
                    assert_eq!(slot_count(&i), u64::from(!lost_retirement));
                    if let Some(calls) = &lost_apply {
                        assert_eq!(calls.load(Ordering::SeqCst), 1);
                        require_members(&|member| member <= peer || (peer == 2 && member == 4));
                    } else if lost_retirement {
                        assert_eq!(retirement_replies.load(Ordering::SeqCst), 1);
                        require_members(&|_| true);
                    } else {
                        assert!(failure.error().test_is_lost_release_reply(), "{}", failure.error());
                        require_members(&|_| true);
                    }
                    assert_eq!(reservations(&i), settled);
                    let mut retried = Vec::new();
                    let ready = failure.test_retry_remote(|phase, point| {
                        if point == "before" { retried.push(phase); }
                        Ok(())
                    }).unwrap_or_else(|failure| panic!("{}", failure.error()));
                    let expected = if let Some(calls) = &lost_apply {
                        assert_eq!(calls.load(Ordering::SeqCst), 2);
                        ["application"].repeat(if peer == 0 {5} else {2})
                    } else if lost_retirement {
                        assert_eq!(retirement_replies.load(Ordering::SeqCst), 2);
                        Vec::new()
                    } else { vec!["release"] };
                    assert_eq!(retried, expected.into_iter().chain(["retirement"]).collect::<Vec<_>>());
                    assert_eq!(slot_count(&i), 0);
                    require_members(&|_| true);
                    assert_eq!(reservations(&i), settled);
                    let before = i.f.observe();
                    let mut callbacks = 0;
                    let decision = ready.prepare_if(None, |snapshot| {
                        callbacks += 1;
                        use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;
                        match snapshot {
                            Snapshot::PutObject { current } => assert!(current.is_none()),
                            Snapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert_eq!(part_number, 15);
                            }
                        }
                        Err::<(), _>("decline after abort")
                    });
                    if exact {
                        assert!(decision.is_err());
                        let error = decision_error.lock().unwrap().take().expect("receiver must reject reuse of the aborted attempt");
                        assert_eq!(error.code, rpc::StorageRpcErrorCode::MetadataCommandContention);
                        assert!(error.message.contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error:?}");
                        assert_eq!(callbacks, 0);
                    } else {
                        assert!(matches!(decision.unwrap(), Err("decline after abort")));
                        assert_eq!(callbacks, 1);
                    }
                    assert!(i.f.observe() == before);
                    assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                    Ok(())
                }).unwrap().unwrap();
                assert!(i.f.shadows() == shadows);
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_multipart_abort_rejects_crossed_authority() {
    use crate::metadata_command::AbortMultipartUploadCommand as Abort;
    let (i, Physical::MultipartAbort(source)) = physical_inputs_with_endpoints(
        multipart_target(),
        [(4, true), (0, false)],
        PhysicalSource::MultipartAbort(2),
        true,
    ) else {
        unreachable!()
    };
    let id = source.command().id();
    let decode =
        |command| ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
    assert!(decode(source.command().clone()).permits_remote_stream_introduction_contender(&i.proof));
    let MetadataCommandPayload::AbortMultipartUpload(abort) = source.command().payload() else {
        unreachable!()
    };
    let different_pg = (0..1000)
        .map(|n| crate::ObjectKey::new(format!("crossed-multipart-abort-{n}")).unwrap())
        .map(|key| PgId::new(topology().object_pg_for(&abort.bucket, &key)))
        .find(|pg| *pg != id.pg_id())
        .unwrap();
    let crossed_pg = crate::metadata_command::MetadataCommandId::new(
        id.cluster_epoch(),
        different_pg,
        id.log_index(),
    );
    assert!(!decode(MetadataCommandEnvelope::new(
        crossed_pg,
        source.command().payload().clone()
    ))
    .permits_remote_stream_introduction_contender(&i.proof));
    let alter = |damage: fn(&mut Abort)| {
        let mut crossed = abort.clone();
        damage(&mut crossed);
        decode(MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::AbortMultipartUpload(crossed),
        ))
    };
    let damages: [fn(&mut Abort); 5] = [
        |a| a.bucket_write_reservation.bucket_incarnation_generation = 0,
        |a| {
            a.bucket_write_reservation.cluster_epoch =
                crate::ClusterEpoch::new(a.bucket_write_reservation.cluster_epoch.get() + 1)
                    .unwrap()
        },
        |a| {
            a.bucket_write_reservation.bucket =
                crate::BucketName::try_from("crossed-abort-bucket").unwrap()
        },
        |a| a.bucket_write_reservation.target_context = Some("crossed-abort-key".into()),
        |a| a.upload_id = crate::UploadId::for_test("crossed-abort-upload"),
    ];
    for damage in damages {
        assert!(!alter(damage).permits_remote_stream_introduction_contender(&i.proof));
    }
    let crossed = alter(|a| {
        a.bucket_write_reservation.operation_kind =
            crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.into();
    });
    let bytes = crossed.encode_command().unwrap().bytes().to_vec();
    with_pg(&i, |pg| {
        complete_pending::install(&mut crossed.into_submission(), pg).unwrap()
    });
    let replies = Arc::new(AtomicUsize::new(0));
    for peer in &i.f.remote {
        let replies = Arc::clone(&replies);
        peer.server
            .set_response_frame_test_hook(Arc::new(move |_, _| {
                replies.fetch_add(1, Ordering::SeqCst);
            }));
    }
    let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
    let primary = i.f.remote(NodeId::new(4)).unwrap();
    let witness = i.f.remote(NodeId::new(0)).unwrap();
    let admission = i.f.handle.admit_current_route().unwrap();
    with_scope(&i, &admission, |scope| {
        let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
        let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
        let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
        assert_eq!(captured.test_bytes(), bytes);
        let before = (replies.load(Ordering::SeqCst), i.f.observe(), reservations(&i), i.f.shadows());
        let (_, error) = captured.into_remote_drain(&[&*witness.client]).err().expect("crossed abort operation must not enter the drain");
        assert!(matches!(error, StoreError::RouteCapabilitySubjectMismatch {
            operation: "remote stream introduction contender requires a covered family with matching placement and independent custody"
        }), "{error}");
        assert!(before == (replies.load(Ordering::SeqCst), i.f.observe(), reservations(&i), i.f.shadows()));
        for member in 0..5 { source.require(&i.f, member, false); }
        Ok(())
    }).unwrap().unwrap();
}

#[test]
fn staging_stream_introduction_remote_multipart_abort_reinspects_independent_waiters() {
    run(Reply::Normal, Family::MultipartAbort(0, None));
    run(Reply::Apply, Family::MultipartAbort(2, None));
}

#[test]
fn staging_stream_introduction_remote_multipart_abort_rejects_same_upload_waiters() {
    run(Reply::Release, Family::MultipartAbort(2, Some(false)));
    run(Reply::Retirement, Family::MultipartAbort(2, Some(true)));
}

fn run(reply: Reply, family: Family) {
    let same_upload_waiter = matches!(
        family,
        Family::Completion(_, Some(_)) | Family::MultipartAbort(_, Some(_))
    );
    let related_part = match family {
        Family::PartPublication(waiter, _) if waiter != PartWaiter::Independent => Some(waiter),
        _ => None,
    };
    let exact_object = matches!(family, Family::ObjectPublication(_, true));
    let exact_session = exact_object || related_part == Some(PartWaiter::ExactSession);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        if (exact_object && target != StagingTarget::StreamPut)
            || ((related_part.is_some() || same_upload_waiter)
                && target == StagingTarget::StreamPut)
        {
            continue;
        }
        for tls in [false, true] {
            for peer_id in [0, 2] {
                for same_key in [true, false] {
                    if (exact_object || related_part.is_some() || same_upload_waiter) && !same_key {
                        continue;
                    }
                    let endpoints = [(4, tls), (peer_id, !tls)];
                    let (mut i, physical) = match family {
                        Family::Completion(source, _)
                        | Family::Metadata(Some(source))
                        | Family::NumberedMarker(Some(source))
                        | Family::NullMarker(
                            NullMarkerTarget::RetainedNumbered(source)
                            | NullMarkerTarget::DisplacedNull(source),
                        )
                        | Family::RemoveMarker(MarkerRemoval::RevealNumbered(source))
                        | Family::LiveDeletion(_, source)
                        | Family::ObjectPublication(source, _)
                        | Family::PartPublication(_, source) => {
                            let (i, evidence) = physical_inputs_with_endpoints(
                                target.clone(),
                                endpoints,
                                source,
                                same_key,
                            );
                            (i, Some(evidence))
                        }
                        Family::MultipartAbort(count, _) => {
                            let (i, evidence) = physical_inputs_with_endpoints(
                                target.clone(),
                                endpoints,
                                PhysicalSource::MultipartAbort(count),
                                same_key,
                            );
                            (i, Some(evidence))
                        }
                        _ => (fixture_with_remotes(target.clone(), endpoints), None),
                    };
                    let original_upload = i.upload.clone();
                    if let Family::Completion(_, Some(part)) = family {
                        let Some(Physical::Completion(evidence)) = &physical else {
                            unreachable!()
                        };
                        let upload = evidence.bind_waiter(&mut i.request, part);
                        assert_ne!(
                            original_upload.as_ref().unwrap().upload_id,
                            upload.upload_id
                        );
                        i.upload = Some(upload);
                    }
                    if let Family::MultipartAbort(_, Some(different_part)) = family {
                        let Some(Physical::MultipartAbort(evidence)) = &physical else {
                            unreachable!()
                        };
                        let upload = evidence.bind_waiter(&mut i.request, different_part);
                        assert_ne!(
                            original_upload.as_ref().unwrap().upload_id,
                            upload.upload_id
                        );
                        i.upload = Some(upload);
                    }
                    if exact_object {
                        let Some(Physical::Publication(evidence)) = &physical else {
                            unreachable!()
                        };
                        evidence.bind_exact_waiter(&mut i.request);
                    }
                    if let Some(waiter) = related_part {
                        let Some(Physical::PartPublication(evidence)) = &physical else {
                            unreachable!()
                        };
                        let upload = if waiter == PartWaiter::ExactSession {
                            evidence.bind_exact_waiter(&mut i.request)
                        } else {
                            evidence
                                .bind_waiter(&mut i.request, waiter == PartWaiter::DifferentPart)
                        };
                        assert_ne!(
                            original_upload.as_ref().unwrap().upload_id,
                            upload.upload_id
                        );
                        i.upload = Some(upload);
                    }
                    let id = i.f.context.id();
                    let key = contender_key(
                        &i.request.bucket,
                        &i.request.key,
                        id.pg_id(),
                        if same_key { 0 } else { 2 },
                    );
                    assert_eq!(key == i.request.key, same_key);
                    let (pending, change, proof) = match family {
                        Family::Initiation => {
                            let pending = command(&i, key);
                            let MetadataCommandPayload::CreateMultipartUpload(create) =
                                pending.payload()
                            else {
                                unreachable!()
                            };
                            let proof = create.bucket_write_reservation().clone();
                            let upload = create.upload().clone();
                            if let Some(waiting) = &i.upload {
                                assert_ne!(waiting.upload_id, upload.upload_id);
                            }
                            (pending, ExpectedChange::Upload(Box::new(upload)), proof)
                        }
                        Family::Metadata(_) => metadata_update(&i, key, physical.is_some()),
                        Family::MultipartAbort(_, waiter) => {
                            let Some(Physical::MultipartAbort(evidence)) = &physical else {
                                unreachable!()
                            };
                            let command = evidence.command().clone();
                            let MetadataCommandPayload::AbortMultipartUpload(abort) =
                                command.payload()
                            else {
                                unreachable!()
                            };
                            assert_eq!(abort.key, key);
                            if let Some(upload) = &i.upload {
                                assert_eq!(upload.upload_id == abort.upload_id, same_upload_waiter);
                            }
                            if let Some(different_part) = waiter {
                                assert!(
                                    matches!(&i.request.target, crate::StreamUploadTarget::UploadPart { upload_id, part_number }
                                    if upload_id == &abort.upload_id && *part_number == if different_part {15} else {3})
                                );
                            }
                            let proof = abort.bucket_write_reservation.clone();
                            (
                                command,
                                ExpectedChange::NoObject {
                                    bucket: i.request.bucket.clone(),
                                    key,
                                },
                                proof,
                            )
                        }
                        Family::Completion(source, _) => {
                            let Some(Physical::Completion(evidence)) = &physical else {
                                unreachable!()
                            };
                            let command = evidence.command().clone();
                            let MetadataCommandPayload::CommitMultipartObject(completion) =
                                command.payload()
                            else {
                                unreachable!()
                            };
                            assert_eq!(completion.object.key, key);
                            use crate::metadata_command::ObjectPayloadReclaimCommand as Reclaim;
                            let before = match (source, &completion.stale_payload) {
                                (PhysicalSource::Completion, None) => None,
                                (PhysicalSource::CompletionOverwrite, Some(Reclaim::Segments(root))) => Some(root.generation_id),
                                (PhysicalSource::CompletionMultipartOverwrite, Some(Reclaim::Multipart(root))) => Some(root.generation_id),
                                _ => panic!("fixture displacement must match the expected layout"),
                            }.map(|generation| {
                                let old = with_pg(&i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap());
                                assert!(matches!(&old, crate::StoredObject::Live(live)
                                    if live.version_id.is_null() && live.generation_id == generation));
                                assert_ne!(old, evidence.expected());
                                Box::new(old)
                            });
                            if let Some(upload) = &i.upload {
                                assert_eq!(
                                    upload.upload_id == completion.upload_id,
                                    same_upload_waiter
                                );
                            }
                            (
                                command,
                                ExpectedChange::Publication {
                                    before,
                                    after: Box::new(evidence.expected()),
                                },
                                evidence.proof(),
                            )
                        }
                        Family::PartPublication(_, source) => {
                            let Some(Physical::PartPublication(evidence)) = &physical else {
                                unreachable!()
                            };
                            let command = evidence.command().clone();
                            let MetadataCommandPayload::CommitStreamPart(part) = command.payload()
                            else {
                                unreachable!()
                            };
                            assert_eq!(part.key, key);
                            if matches!(
                                source,
                                PhysicalSource::PartReplacement
                                    | PhysicalSource::EmptyPartReplacement
                            ) {
                                let old = part
                                    .existing_part
                                    .as_ref()
                                    .expect("replacement has a previous part");
                                assert_eq!(part.part.generation, old.generation + 1);
                                assert_ne!(old.part_vid, part.part.part_vid);
                                assert!(!part.displaced_segments.is_empty());
                            } else {
                                assert_eq!(part.part.generation, 0);
                                assert!(part.existing_part.is_none());
                                assert!(part.displaced_segments.is_empty());
                            }
                            if let Some(waiter) = related_part {
                                assert!(matches!(&i.request.target,
                                    crate::StreamUploadTarget::UploadPart { upload_id, part_number }
                                    if upload_id == &part.upload.upload_id
                                        && *part_number == part.part.part_number + u32::from(waiter == PartWaiter::DifferentPart)));
                                assert_eq!(i.request.session_id == part.session_id, exact_session);
                            }
                            if let Some(upload) = &i.upload {
                                assert_eq!(
                                    upload.upload_id == part.upload.upload_id,
                                    related_part.is_some()
                                );
                            }
                            (
                                command,
                                ExpectedChange::NoObject {
                                    bucket: i.request.bucket.clone(),
                                    key,
                                },
                                evidence.proof(),
                            )
                        }
                        Family::ObjectPublication(..) => {
                            let (command, expected, proof) = match &physical {
                                Some(Physical::Direct(evidence)) => {
                                    (evidence.command(), evidence.expected(), evidence.proof())
                                }
                                Some(Physical::Publication(evidence)) => {
                                    (evidence.command(), evidence.expected(), evidence.proof())
                                }
                                _ => unreachable!(),
                            };
                            assert!(
                                matches!(&expected, crate::StoredObject::Live(live) if live.key == key)
                            );
                            let MetadataCommandPayload::CommitDirectPutObject(put) =
                                command.payload()
                            else {
                                unreachable!()
                            };
                            let before = put.stale_payload.as_ref().map(|root| {
                                let before = with_pg(&i, |pg| pg.get_object_meta(&i.request.bucket, &key).unwrap());
                                let generation = match root {
                                    crate::metadata_command::ObjectPayloadReclaimCommand::Segments(root) => root.generation_id,
                                    crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(root) => root.generation_id,
                                };
                                assert!(matches!(&before, crate::StoredObject::Live(live) if live.version_id.is_null() && live.generation_id == generation));
                                assert_ne!(before, expected, "overwrite must replace the visible object");
                                Box::new(before)
                            });
                            (
                                command.clone(),
                                ExpectedChange::Publication {
                                    before,
                                    after: Box::new(expected),
                                },
                                proof,
                            )
                        }
                        Family::NumberedMarker(_) => marker_command(
                            &i,
                            key,
                            crate::VersionId::from_u64(42),
                            physical.is_some(),
                            None,
                        ),
                        Family::NullMarker(NullMarkerTarget::DisplacedNull(_)) => {
                            displacing_null_marker(
                                &i,
                                key,
                                physical.as_ref().expect("displaced payload"),
                            )
                        }
                        Family::NullMarker(target) => {
                            let replaced = matches!(target, NullMarkerTarget::ExistingMarker)
                                .then(|| seed_null_marker(&i, &key));
                            marker_command(
                                &i,
                                key,
                                crate::VersionId::Null,
                                physical.is_some(),
                                replaced,
                            )
                        }
                        Family::RemoveMarker(removal) => {
                            remove_marker(&i, key, removal, same_key == (peer_id == 0))
                        }
                        Family::LiveDeletion(position, source) => {
                            let version = match source {
                                PhysicalSource::Standard | PhysicalSource::Multipart => {
                                    crate::VersionId::Null
                                }
                                PhysicalSource::NumberedStandard
                                | PhysicalSource::NumberedMultipart => {
                                    crate::VersionId::from_u64(42)
                                }
                                _ => unreachable!("specific live deletion fixture"),
                            };
                            let old_current = with_pg(&i, |pg| {
                                pg.get_object_meta(&i.request.bucket, &key).unwrap()
                            });
                            assert!(matches!(&old_current, crate::StoredObject::Live(live)
                                if live.version_id == version
                                    && live.became_noncurrent_at.is_none()));
                            let retained_current = match position {
                                LivePosition::Current | LivePosition::CurrentMode => None,
                                LivePosition::BelowLive => {
                                    let _ = metadata_command_at_version(
                                        &i,
                                        i.request.bucket.clone(),
                                        key.clone(),
                                        crate::VersionId::from_u64(43),
                                    );
                                    Some(Box::new(with_pg(&i, |pg| {
                                        pg.get_object_meta(&i.request.bucket, &key).unwrap()
                                    })))
                                }
                                LivePosition::BelowMarker => {
                                    Some(seed_marker(&i, &key, crate::VersionId::from_u64(43)))
                                }
                            };
                            let before = with_pg(&i, |pg| {
                                pg.get_object_version(
                                    &i.request.bucket,
                                    &key,
                                    old_current.version_id(),
                                )
                                .unwrap()
                            });
                            if retained_current.is_some() {
                                assert!(
                                    matches!(&before, crate::StoredObject::Live(live) if live.became_noncurrent_at.is_some())
                                );
                            } else {
                                assert_eq!(before, old_current);
                            }
                            let mode = if matches!(position, LivePosition::CurrentMode) {
                                DeleteObjectVersionMode::Current
                            } else {
                                DeleteObjectVersionMode::Specific
                            };
                            let (pending, proof) = live_version_deletion(
                                &i,
                                &before,
                                physical.as_ref().unwrap(),
                                mode,
                            );
                            (
                                pending,
                                ExpectedChange::Deletion {
                                    before: Box::new(before),
                                    retained_current,
                                },
                                proof,
                            )
                        }
                    };
                    let displacement = match pending.payload() {
                        MetadataCommandPayload::InsertDeleteMarker(marker)
                            if marker.stale_payload.is_some() =>
                        {
                            Some(marker.clone())
                        }
                        _ => None,
                    };
                    let live_delete = match pending.payload() {
                        MetadataCommandPayload::DeleteObjectVersion(delete)
                            if matches!(delete.target, DeleteObjectVersionTarget::Live { .. }) =>
                        {
                            Some(delete.clone())
                        }
                        _ => None,
                    };
                    let transfers_payload = displacement.is_some()
                        || live_delete.is_some()
                        || matches!(
                            physical,
                            Some(
                                Physical::Direct(_)
                                    | Physical::Publication(_)
                                    | Physical::PartPublication(_)
                                    | Physical::Completion(_)
                                    | Physical::MultipartAbort(_)
                            )
                        );
                    let damaged_reclaim = (reply == Reply::DamagedReclaim).then(|| {
                        let MetadataCommandPayload::CommitMultipartObject(commit) =
                            pending.payload()
                        else {
                            unreachable!()
                        };
                        commit
                            .stale_payload
                            .clone()
                            .expect("overwrite reclaim root")
                    });
                    assert!(pending.bucket_write_reservation_subject_matches(&proof));
                    if physical.is_none() {
                        for member in 0..5 {
                            let node = i.f.node(NodeId::new(member));
                            let pg = node
                                .get_pg(topology().bucket_pg_for(&proof.bucket))
                                .unwrap();
                            terminal_release::seed_pg_reservations(&pg, &i.proof, None);
                        }
                    }
                    acquire_contender_proof(&i, &proof);
                    let context =
                        ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
                    assert!(context.permits_remote_stream_introduction_contender(&i.proof));
                    assert!(!context.permits_remote_stream_introduction_contender(&proof));
                    let mut renewed = proof.clone();
                    renewed.lease_deadline += 1;
                    assert!(!context.permits_remote_stream_introduction_contender(&renewed));
                    with_pg(&i, |pg| {
                        complete_pending::install(&mut context.into_submission(), pg).unwrap()
                    });
                    let primary = i.f.remote(NodeId::new(4)).unwrap();
                    let peer = i.f.remote(NodeId::new(peer_id)).unwrap();
                    let decision_reply = Arc::new(std::sync::Mutex::new(None));
                    let retirement_replies = Arc::new(AtomicUsize::new(0));
                    let retirements = Arc::clone(&retirement_replies);
                    let retirement_rejection = Arc::new(std::sync::Mutex::new(None));
                    let rejected = Arc::clone(&retirement_rejection);
                    let recorded = Arc::clone(&decision_reply);
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| match kind {
                            StorageRpcMessageKind::StagingStreamIntroductionDecision => {
                                *recorded.lock().unwrap() =
                                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                                        .unwrap()
                                        .err();
                            }
                            StorageRpcMessageKind::MetadataCommandPendingSlotRemove
                                if reply == Reply::DamagedReclaim
                                    && retirements.fetch_add(1, Ordering::SeqCst) == 0 =>
                            {
                                *rejected.lock().unwrap() =
                                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                                        .unwrap()
                                        .err();
                            }
                            StorageRpcMessageKind::MetadataCommandPendingSlotRemove
                                if reply == Reply::Retirement
                                    && retirements.fetch_add(1, Ordering::SeqCst) == 0 =>
                            {
                                frame.payload = rpc::encode_storage_rpc_success_response(
                                    b"malformed retirement confirmation",
                                );
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }
                            _ => {}
                        }));
                    let calls = match reply {
                        Reply::Apply => Some(fault_apply(peer, true)),
                        Reply::Retirement => Some(Arc::clone(&retirement_replies)),
                        Reply::Normal | Reply::Release | Reply::DamagedReclaim => None,
                    };
                    let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                    let baseline = reservations(&i);
                    let without_contender = |rows: &[crate::BucketWriteReservationRecord]| {
                        rows.iter()
                            .filter(|row| !proof.matches_record(row))
                            .cloned()
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(without_contender(&baseline).len() + 1, baseline.len());
                    let shadows = i.f.shadows();
                    let admission = i.f.handle.admit_current_route().unwrap();
                    let check_member = |member, applied: bool| {
                        assert_eq!(
                            index(&i, member),
                            id.log_index().get() - u64::from(!applied)
                        );
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        change.require(&pg, applied);
                        let retained_live = match &change {
                            ExpectedChange::Marker { retained, .. } => retained.as_deref(),
                            ExpectedChange::MarkerDeletion { after_current, .. } => {
                                match after_current.as_deref() {
                                    Some(crate::StoredObject::Live(live)) => Some(live),
                                    _ => None,
                                }
                            }
                            _ => None,
                        };
                        if let Some(live) = retained_live {
                            assert!(pg
                                .get_object_segments_reclaim(
                                    &live.bucket,
                                    &live.key,
                                    live.generation_id
                                )
                                .unwrap()
                                .is_none());
                            assert!(pg
                                .get_multipart_reclaim(&live.bucket, &live.key, live.generation_id)
                                .unwrap()
                                .is_none());
                        }
                        if let Some(upload) = &i.upload {
                            let actual = pg.get_multipart_upload(&upload.upload_id);
                            if applied && same_upload_waiter {
                                assert!(matches!(actual,
                                    Err(crate::MetadataError::NoSuchUpload {upload_id})
                                    if upload_id == upload.upload_id.as_str()));
                            } else {
                                assert_eq!(&actual.unwrap(), upload);
                            }
                        }
                        if same_upload_waiter {
                            let original = original_upload.as_ref().unwrap();
                            assert_eq!(
                                &pg.get_multipart_upload(&original.upload_id).unwrap(),
                                original
                            );
                        }
                        if let (Some(original), Some(waiter)) = (&original_upload, related_part) {
                            assert_eq!(
                                &pg.get_multipart_upload(&original.upload_id).unwrap(),
                                original
                            );
                            if waiter == PartWaiter::DifferentPart {
                                let crate::StreamUploadTarget::UploadPart {
                                    upload_id,
                                    part_number,
                                } = &i.request.target
                                else {
                                    unreachable!()
                                };
                                assert!(matches!(
                                    pg.get_multipart_part(upload_id, *part_number),
                                    Err(crate::MetadataError::PartNotFound { .. })
                                ));
                                assert!(pg
                                    .get_multipart_part_segments_for_upload_part(
                                        &i.request.bucket,
                                        &i.request.key,
                                        upload_id,
                                        *part_number
                                    )
                                    .unwrap()
                                    .is_empty());
                            }
                        }
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert_eq!(
                            sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                                .unwrap()
                                .is_some(),
                            exact_session
                        );
                        assert_eq!(
                            pg.get_stream_upload(&i.request.session_id).is_ok(),
                            exact_session && !applied
                        );
                        snapshot.finish().unwrap();
                        drop(pg);
                        if let Some(marker) = &displacement {
                            match physical.as_ref().expect("displaced payload") {
                                Physical::Standard(old) => {
                                    old.require_marker_displacement(&i.f, member, marker, applied)
                                }
                                Physical::Multipart(old) => {
                                    old.require_marker_displacement(&i.f, member, marker, applied)
                                }
                                _ => unreachable!(),
                            }
                        }
                        if let Some(delete) = &live_delete {
                            match physical.as_ref().expect("live deletion payload") {
                                Physical::Standard(old) => {
                                    old.require_standard_deletion(&i.f, member, delete, applied)
                                }
                                Physical::Multipart(old) => {
                                    old.require_multipart_deletion(&i.f, member, delete, applied)
                                }
                                _ => unreachable!(),
                            }
                        }
                        if let Some(Physical::Direct(evidence)) = &physical {
                            evidence.require(&i.f, member, applied);
                        }
                        if let Some(Physical::Publication(evidence)) = &physical {
                            evidence.require(&i.f, member, applied);
                        }
                        if let Some(Physical::PartPublication(evidence)) = &physical {
                            evidence.require(&i.f, member, applied);
                        }
                        if let Some(Physical::Completion(evidence)) = &physical {
                            evidence.require(&i.f, member, applied);
                        }
                        if let Some(Physical::MultipartAbort(evidence)) = &physical {
                            evidence.require(&i.f, member, applied);
                        }
                    };
                    if transfers_payload {
                        for member in 0..5 {
                            check_member(member, false);
                        }
                    }
                    with_scope(&i, &admission, |scope| {
                        let held = reservations(&i);
                        let expected = without_contender(&held);
                        assert_eq!(held.len(), baseline.len() + 1);
                        let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                        let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                        let drain = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap()
                            .into_remote_drain(&[&*peer.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                        let mut damaged_state = None;
                        let finish = || drain.test_finish_remote(|phase, point| {
                            if transfers_payload && (phase, point) == ("retirement", "before") {
                                assert_eq!(reservations(&i), expected);
                                for member in 0..5 { check_member(member, true); }
                                if let Some(root) = &damaged_reclaim {
                                    with_pg(&i, |pg| encrypted_source::part_payload::completion_payload::change_reclaim_timestamp(pg, root, false));
                                    damaged_state = Some(i.f.observe());
                                }
                            }
                            Ok(())
                        });
                        let result = if reply == Reply::Release {
                            CompleteTerminalHandoff::test_with_lost_reservation_release_reply(finish)
                        } else {
                            finish()
                        };
                        let ready = if reply == Reply::Normal {
                            result.unwrap_or_else(|failure| panic!("{}", failure.error()))
                        } else {
                            let failure = result.err().expect("interrupted drain must retain custody");
                            assert_eq!(slot_count(&i), u64::from(reply != Reply::Retirement));
                            if let Some(calls) = &calls {
                                assert_eq!(calls.load(Ordering::SeqCst), 1);
                                assert_eq!(reservations(&i), if reply == Reply::Apply { &held } else { &expected }.clone());
                            } else if let Some(root) = &damaged_reclaim {
                                assert!(failure.error().to_string().starts_with("complete retirement unconfirmed:"));
                                let rejection = retirement_rejection.lock().unwrap().take().expect("receiver must reject the damaged reclaim");
                                assert!(rejection.message.contains("displaced object does not match its exact retained owner"), "{rejection:?}");
                                assert_eq!(retirement_replies.load(Ordering::SeqCst), 1);
                                assert!(i.f.observe() == damaged_state.take().unwrap());
                                assert_eq!(reservations(&i), expected);
                                with_pg(&i, |pg| encrypted_source::part_payload::completion_payload::change_reclaim_timestamp(pg, root, true));
                            } else {
                                assert!(failure.error().test_is_lost_release_reply(), "{:?}", failure.error());
                                assert_eq!(reservations(&i), expected);
                            }
                            for member in 0..5 {
                                check_member(member, reply != Reply::Apply || member <= peer_id || (peer_id == 2 && member == 4));
                            }
                            if let Some(evidence) = physical.as_ref().filter(|_| !transfers_payload) { evidence.require(&i.f); }
                            let before_retry = i.f.observe();
                            let mut retried = Vec::new();
                            let ready = failure.test_retry_remote(|phase, point| {
                                if point == "before" { retried.push(phase); }
                                Ok(())
                            }).unwrap_or_else(|failure| panic!("{}", failure.error()));
                            if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                            if damaged_reclaim.is_some() {
                                assert_eq!(retirement_replies.load(Ordering::SeqCst), 2);
                            }
                            let applications = if reply != Reply::Apply { 0 } else if peer_id == 0 { 5 } else { 2 };
                            assert_eq!(retried, ["application"].repeat(applications).into_iter()
                                .chain(matches!(reply, Reply::Apply | Reply::Release).then_some("release"))
                                .chain(["retirement"]).collect::<Vec<_>>());
                            if reply == Reply::Retirement { assert!(i.f.observe() == before_retry); }
                            ready
                        };
                        assert_eq!(slot_count(&i), 0);
                        assert_eq!(reservations(&i), expected);
                        for member in 0..5 { check_member(member, true); }
                        if let Some(evidence) = physical.as_ref().filter(|_| !transfers_payload) { evidence.require(&i.f); }
                        let before = i.f.observe();
                        let mut decisions = 0;
                        let decision = ready.prepare_if(None, |snapshot| {
                            decisions += 1;
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert_eq!(current, change.waiting_current(&i.request.key)),
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), i.upload.as_ref());
                                    assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                                }
                            }
                            Err::<(), _>("decline after remote reservation-only contender")
                        });
                        if same_upload_waiter {
                            let expected_upload = &i.upload.as_ref().unwrap().upload_id;
                            assert!(matches!(decision,
                                Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { upload_id }))
                                if upload_id == expected_upload.as_str()));
                            let error = decision_reply.lock().unwrap().take().expect("receiver observed the removed upload");
                            assert_eq!(error.code, rpc::StorageRpcErrorCode::NotFound);
                            assert_eq!(decisions, 0);
                        } else if exact_session {
                            assert!(decision.is_err());
                            let error = decision_reply.lock().unwrap().take().expect("receiver rejects the reused stream attempt");
                            assert_eq!(error.code, rpc::StorageRpcErrorCode::MetadataCommandContention);
                            assert_eq!(error.message, "staging window differs from its durable active frontier: fresh staging capture cannot adopt existing attempt responsibility");
                            assert_eq!(decisions, 0);
                        } else {
                            let decision = decision.unwrap_or_else(|error| {
                                panic!("{error}; receiver decision: {:?}", decision_reply.lock().unwrap().as_ref())
                            });
                            assert!(matches!(decision, Err("decline after remote reservation-only contender")));
                            assert_eq!(decisions, 1);
                        }
                        assert!(i.f.observe() == before);
                        assert_eq!(reservations(&i), expected);
                        assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                        Ok(())
                    }).unwrap().unwrap();
                    assert_eq!(reservations(&i), without_contender(&baseline));
                    assert!(i.f.shadows() == shadows);
                }
            }
        }
    }
}
