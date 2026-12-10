// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Historical command-proof release and same-epoch abandonment recovery.
//! No physical deletion or owner retirement.

use super::*;
use crate::metadata_command::{
    MetadataCommandEnvelope, MetadataCommandPayload, MetadataCommandReservationDisposition as R,
};
use crate::node_runtime::pg_store::CompletePendingEvidence;
use crate::node_runtime::pg_store::{CompleteTerminalHandoff, TerminalReservationObservation as O};
use crate::node_runtime::traits::PgMetadataStore;
use std::sync::atomic::AtomicBool;

#[path = "payload_staging_terminal_historical_command_release_fault_tests.rs"]
mod faults;

#[path = "payload_staging_release_handoff_tests.rs"]
mod release_handoff;

#[path = "payload_staging_reclaim_handoff_tests.rs"]
mod reclaim_handoff;

#[path = "payload_staging_stream_abort_handoff_tests.rs"]
mod stream_abort_handoff;

use deletion_retirement::Operation as Deletion;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    DirectPut,
    ReleaseDirect,
    Reclaim(u8),
    OverwriteStandard,
    OverwriteMultipart,
    StreamPut,
    EmptyStreamPut,
    CreateMultipart,
    UpdateMetadata,
    Deletion(u8, Deletion),
    CreatePart,
    FirstPart(usize),
    ReplacePart,
    ReplaceEmptyPart,
    InvalidPartReplacement,
    AbortPut,
    EmptyAbortPut,
    CompleteMultipart,
    EmptyCompleteMultipart,
    AbortMultipart,
    EmptyAbortMultipart,
    RetainPut,
    AppendPut,
    AppendPart,
    AbortPart,
    EmptyAbortPart,
}

const RELEASES: [Case; 10] = [
    Case::DirectPut,
    Case::StreamPut,
    Case::EmptyStreamPut,
    Case::CreateMultipart,
    Case::UpdateMetadata,
    Case::CreatePart,
    Case::ReplacePart,
    Case::AbortPut,
    Case::CompleteMultipart,
    Case::AbortMultipart,
];

fn context_for(
    pg: &PgStore,
    case: Case,
) -> (ContextualCommand, Option<BucketWriteReservationProof>) {
    let _clock = crate::clock::test_time_override_guard(2_000);
    let mut described = None;
    let command = match case {
        Case::Reclaim(kind) => {
            let (_, command) = reclaim::setup(pg, kind, crate::VersionId::Null);
            MetadataCommandEnvelope::new(
                MetadataCommandId::new(
                    command.id().cluster_epoch(),
                    command.id().pg_id(),
                    MetadataCommandLogIndex::new(2).unwrap(),
                ),
                command.payload().clone(),
            )
        }
        Case::AppendPut | Case::AppendPart => {
            let owner = append::initialize(
                pg,
                if case == Case::AppendPut {
                    StagingTarget::StreamPut
                } else {
                    multipart_target()
                },
            );
            let command = append::command(&owner);
            // Anchor the metadata-only introduction with complete-prefix
            // evidence, not a legacy applied-command record in a candidate log.
            complete_application::anchor(pg, command.id());
            fresh_append_capture::prepare(pg, &owner);
            described = Some(ContextualCommand::from_described(candidate::capture(
                pg,
                &owner,
                command.clone(),
                true,
            )));
            command
        }
        Case::ReleaseDirect => {
            let owner = object::initialize(pg, StagingTarget::DirectPut, 1);
            close::command(pg, &owner)
        }
        Case::CreateMultipart | Case::UpdateMetadata => {
            terminal_work::reservation_only_command(pg, case == Case::CreateMultipart)
        }
        Case::OverwriteStandard => displaced_retirement::setup(pg, 1, 2),
        Case::OverwriteMultipart => displaced_retirement::setup(pg, 2, 2),
        Case::Deletion(kind, operation) => deletion_retirement::setup(pg, kind, operation),
        Case::CreatePart | Case::RetainPut => {
            let mut owner = fixture(if case == Case::CreatePart {
                multipart_target()
            } else {
                StagingTarget::StreamPut
            });
            let digest = pg.metadata_command_replica_state().unwrap().state_digest;
            pg.initialize_metadata_transfer_empty_state(4, owner.subject.originating_epoch, digest)
                .unwrap();
            owner.subject.id.introduction = MetadataCommandId::new(
                owner.subject.originating_epoch,
                owner.subject.object_pg,
                MetadataCommandLogIndex::new(1).unwrap(),
            );
            let command = fresh_capture::candidate(pg, &mut owner);
            described = Some(ContextualCommand::from_described(candidate::capture(
                pg,
                &owner,
                command.clone(),
                false,
            )));
            command
        }
        Case::DirectPut | Case::StreamPut | Case::EmptyStreamPut => {
            let owner = object::initialize(
                pg,
                if case == Case::DirectPut {
                    StagingTarget::DirectPut
                } else {
                    StagingTarget::StreamPut
                },
                if case == Case::EmptyStreamPut { 0 } else { 2 },
            );
            object::command(pg, &owner, crate::VersionId::from_u64(42))
        }
        Case::ReplacePart | Case::ReplaceEmptyPart | Case::InvalidPartReplacement => {
            let old = part::initialize(pg, usize::from(case != Case::ReplaceEmptyPart));
            part::apply(pg, &part::command(pg, &old)).unwrap();
            let new = part::next_attempt(pg, &old, 1);
            let command = part::command(pg, &new);
            if case == Case::InvalidPartReplacement {
                let MetadataCommandPayload::CommitStreamPart(mut part) = command.payload().clone()
                else {
                    unreachable!()
                };
                part.part.generation = part.existing_part.as_ref().unwrap().generation;
                MetadataCommandEnvelope::new(
                    command.id(),
                    MetadataCommandPayload::CommitStreamPart(part),
                )
            } else {
                command
            }
        }
        Case::FirstPart(count) => {
            let owner = part::initialize(pg, count);
            part::command(pg, &owner)
        }
        Case::AbortPut | Case::AbortPart | Case::EmptyAbortPut | Case::EmptyAbortPart => {
            let count = usize::from(matches!(case, Case::AbortPut | Case::AbortPart));
            let owner = if matches!(case, Case::AbortPut | Case::EmptyAbortPut) {
                object::initialize(pg, StagingTarget::StreamPut, count)
            } else {
                part::initialize(pg, count)
            };
            close::command(pg, &owner)
        }
        Case::CompleteMultipart
        | Case::EmptyCompleteMultipart
        | Case::AbortMultipart
        | Case::EmptyAbortMultipart => {
            let owners = completion::setup(
                pg,
                usize::from(!matches!(
                    case,
                    Case::EmptyAbortMultipart | Case::EmptyCompleteMultipart
                )),
            );
            let command = if matches!(case, Case::CompleteMultipart | Case::EmptyCompleteMultipart)
            {
                completion::command(pg, &owners[0], crate::VersionId::from_u64(42))
            } else {
                abort::command(pg, &owners[0])
            };
            // These component fixtures use deliberately sparse positions. At
            // their new epoch a short real anchored prefix is sufficient.
            MetadataCommandEnvelope::new(
                MetadataCommandId::new(
                    command.id().cluster_epoch(),
                    command.id().pg_id(),
                    MetadataCommandLogIndex::new(2).unwrap(),
                ),
                command.payload().clone(),
            )
        }
    };
    let proof = match command.payload().bucket_write_reservation_disposition() {
        R::ReleaseOnApply(proof)
        | R::ReleaseStreamCreationOnApply(proof)
        | R::RetainForStream(proof) => Some(proof.clone()),
        R::NoCommandProof => None,
    };
    let context = described.unwrap_or_else(|| {
        ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap()
    });
    complete_application::anchor(pg, context.id());
    (context, proof)
}

fn setup(case: Case, endpoints: &[(u32, bool)]) -> (Mixed, Option<BucketWriteReservationProof>) {
    let dir = test_util::tempdir();
    let mut proof = None;
    // Two original peers allow real Active publication at epoch 5, before the
    // fixtures' creation proofs. Epochs 6/7 remain Active until replacement.
    let fixture = Fixture::with_context_builder(&dir, 0, &[4, 2], None, true, |pg| {
        let (context, captured) = context_for(pg, case);
        proof = captured;
        context
    });
    (Mixed::from_fixture(dir, fixture, 0, endpoints, None), proof)
}

fn with_fanout(
    mixed: &Mixed,
    history: &str,
    cutoff: Instant,
    action: impl FnOnce(&crate::cluster::StorageClusterRouteAdmission, CompleteFanoutSender<'_>),
) {
    let f = &mixed.fixture;
    let admission = f.handle.admit_current_route().unwrap();
    let mut owner = mixed
        .owner(history, cutoff)
        .into_fanout(
            admission
                .complete_historical_fanout_route(&f.runtime_map, f.context.id().pg_id())
                .unwrap(),
        )
        .unwrap_or_else(|(_, e)| panic!("{e}"));
    let original = owner.installation_observation();
    {
        let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
        let remote = mixed.peers.iter().find(|p| p.id == NodeId::new(4));
        let route = remote.is_none().then(|| {
            admission
                .embedded_historical_publication_route(&f.runtime_map, f.context.id().pg_id())
                .unwrap()
        });
        let section = route.as_ref().map(|r| r.lock_until(deadline()).unwrap());
        let session = remote.map(|p| owner.open_primary_session(&p.client, deadline()).unwrap());
        if let Some(section) = &section {
            owner.publish_embedded(section, deadline()).unwrap();
        } else {
            owner
                .publish(
                    &remote.unwrap().client,
                    session.as_ref().unwrap(),
                    deadline(),
                )
                .unwrap();
        }
        mixed
            .apply(&mut owner, section.as_ref(), session.as_ref(), 2)
            .unwrap();
        owner = owner
            .into_terminal()
            .err()
            .expect("the primary must also confirm")
            .into_fanout();
        assert_eq!(owner.installation_observation(), original);
        mixed
            .apply(&mut owner, section.as_ref(), session.as_ref(), 4)
            .unwrap();
    }
    assert!(owner.completion().is_ok());
    action(&admission, owner);
}

fn with_terminal(
    mixed: &Mixed,
    history: &str,
    cutoff: Instant,
    action: impl FnOnce(&crate::cluster::StorageClusterRouteAdmission, &mut CompleteTerminalHandoff<'_>),
) {
    with_fanout(mixed, history, cutoff, |admission, owner| {
        let original = owner.installation_observation();
        let before = mixed.observe();
        let mut terminal = owner
            .into_terminal()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(mixed.observe(), before);
        assert_eq!(
            terminal.retained_finalizer_reservation_observation(),
            O::NotRequired
        );
        action(admission, &mut terminal);
        assert_eq!(terminal.installation_observation(), original);
        for id in [2, 4] {
            assert_eq!(
                terminal.application_observation(NodeId::new(id)),
                Applied::Applied
            );
        }
        let before = mixed.observe();
        drop(terminal);
        assert_eq!(mixed.observe(), before, "Drop does not retry or retire");
    });
}

fn reservations(
    mixed: &Mixed,
    id: u32,
    proof: &BucketWriteReservationProof,
) -> (u64, Vec<crate::BucketWriteReservationRecord>) {
    let node = mixed.node(id);
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    (
        pg.conn.total_changes(),
        pg.durable_bucket_write_reservations(&proof.bucket).unwrap(),
    )
}

fn seed(mixed: &Mixed, proof: &BucketWriteReservationProof) {
    let pg_id = PgId::new(topology().bucket_pg_for(&proof.bucket));
    assert_ne!(pg_id, mixed.fixture.context.id().pg_id());
    assert!(proof.cluster_epoch < mixed.fixture.runtime_map.cluster_epoch());
    assert_eq!(
        mixed
            .fixture
            .map
            .metadata_pg_primary_node_for_retained_cleanup(proof.cluster_epoch, pg_id)
            .unwrap()
            .node_id(),
        NodeId::new(4)
    );
    assert_eq!(
        mixed.fixture.map.pg_route(pg_id).unwrap().primary_node_id(),
        NodeId::new(2)
    );
    for id in [4, 2] {
        let node = mixed.node(id);
        let pg = node.get_pg(pg_id.get()).unwrap();
        terminal_release::seed_pg_reservations(&pg, proof, None);
        pg.refresh_metadata_command_state_digest().unwrap();
    }
}

#[test]
fn staging_upload_part_recovery_drives_exact_reported_finalization() {
    for tls in [false, true] {
        let (mixed, proof) = setup(Case::FirstPart(2), &[(4, tls), (2, !tls)]);
        let proof = proof.unwrap();
        seed(&mixed, &proof);
        let f = &mixed.fixture;
        let id = f.context.id();
        let admission = f.handle.admit_current_route().unwrap();
        let route = || {
            admission
                .complete_historical_fanout_route(&f.runtime_map, id.pg_id())
                .unwrap()
        };
        let owner = mixed.peer(4);
        let replica = mixed.peer(2);
        let lost_release = tls.then(|| corrupt_first_success(owner));
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                if tls {
                    // The TLS client pools its ordinary pending-read connection
                    // alongside the dedicated object-primary section.
                    application_sender::RunningReplica::start_concurrent(
                        Arc::clone(&peer.server),
                        peer.tls,
                    )
                } else {
                    peer.run()
                }
            })
            .collect();
        let current_proof = reservations(&mixed, 2, &proof);
        let old_proofs = reservations(&mixed, 4, &proof).1;
        assert_eq!(
            old_proofs
                .iter()
                .filter(|row| proof.matches_record(row))
                .count(),
            1
        );
        let canary: Vec<_> = old_proofs
            .into_iter()
            .filter(|row| !proof.matches_record(row))
            .collect();
        assert_eq!(canary.len(), 1);
        let attempt = || {
            CompletePendingEvidence::recover_reported_upload_part(
                route(),
                &owner.client,
                &[&replica.client],
                deadline(),
            )
        };
        if let Some(replies) = lost_release {
            let error = attempt().unwrap_err();
            assert!(
                error.to_string().contains("command reservation release"),
                "{error}"
            );
            assert_eq!(
                replies.load(Ordering::SeqCst),
                1,
                "{error:?}: {:?}",
                error.test_remote_detail()
            );
            assert_eq!(reservations(&mixed, 4, &proof).1, canary);
            let local = mixed.node(4);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            assert!(!complete_pending::observe(&pg)[0].is_empty());
            assert_eq!(
                pg.metadata_command_replica_state()
                    .unwrap()
                    .applied_log_index,
                id.log_index().get()
            );
            drop(pg);
            let (recovered, diagnostic) =
                attempt().unwrap_or_else(|e| panic!("{e}: {:?}", e.test_remote_detail()));
            assert_eq!(
                recovered,
                crate::node_runtime::ReportedUploadPartProgress::Retired(id)
            );
            assert!(diagnostic.is_none(), "{diagnostic:?}");
            assert_eq!(replies.load(Ordering::SeqCst), 2);
        } else {
            let replies = corrupt_first_success_of(owner, Kind::MetadataCommandPendingSlotRemove);
            let error = attempt().unwrap_err();
            assert!(error.to_string().contains("slot retirement"), "{error}");
            assert_eq!(
                replies.load(Ordering::SeqCst),
                1,
                "{error}: {:?}",
                error.test_remote_detail()
            );
            let local = mixed.node(4);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            drop(pg);
        }
        assert_eq!(reservations(&mixed, 4, &proof).1, canary);
        assert_eq!(reservations(&mixed, 2, &proof), current_proof);
        let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = multipart_target()
        else {
            unreachable!()
        };
        for node in [4, 2] {
            let local = mixed.node(node);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            assert_eq!(
                pg.metadata_command_replica_state()
                    .unwrap()
                    .applied_log_index,
                id.log_index().get()
            );
            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            let upload = pg.get_multipart_upload(&upload_id).unwrap();
            let published = pg.get_multipart_part(&upload_id, part_number).unwrap();
            let segments = pg
                .get_multipart_part_segments_for_upload_part(
                    &upload.bucket,
                    &upload.key,
                    &upload_id,
                    part_number,
                )
                .unwrap();
            assert_eq!(segments.len(), 2);
            let snapshot = pg.command_build_snapshot().unwrap();
            let retained = append::load(&pg, &fixture(multipart_target()));
            assert_eq!(retained.lifecycle, StagingLifecycle::Published);
            assert_eq!(retained.references.len(), segments.len());
            assert_eq!(published.part_vid, retained.subject.payload_generation);
            snapshot.finish().unwrap();
        }
        let completed = mixed.observe();
        let primary_publication_dispatches = Arc::new(AtomicUsize::new(0));
        let primary_count = Arc::clone(&primary_publication_dispatches);
        owner
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                if matches!(
                    kind,
                    Kind::MetadataCommandPublicationStart | Kind::MetadataCommandApplyAndRecord
                ) {
                    primary_count.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let replica_applies = replica.count(Kind::MetadataCommandApplyAndRecord);
        let (recovered, diagnostic) =
            attempt().unwrap_or_else(|e| panic!("{e}: {:?}", e.test_remote_detail()));
        assert_eq!(
            recovered,
            crate::node_runtime::ReportedUploadPartProgress::Retired(id)
        );
        assert!(diagnostic.is_none(), "{diagnostic:?}");
        assert_eq!(primary_publication_dispatches.load(Ordering::SeqCst), 0);
        assert_eq!(replica_applies.load(Ordering::SeqCst), 0);
        assert_eq!(mixed.observe(), completed);

        // The primary still has exact evidence, but the original replica
        // can no longer prove application. No terminal effect is authorized.
        let local = mixed.node(2);
        let pg = local.get_pg(id.pg_id().get()).unwrap();
        for table in ["metadata_command_log", "metadata_command_terminal_receipts"] {
            pg.conn
                .execute(
                    &format!("DELETE FROM {table} WHERE cluster_epoch = ?1 AND log_index = ?2"),
                    rusqlite::params![id.cluster_epoch().get(), id.log_index().get()],
                )
                .unwrap();
        }
        drop(pg);
        let incomplete = mixed.observe();
        let terminal_dispatches = Arc::new(AtomicUsize::new(0));
        let terminal_count = Arc::clone(&terminal_dispatches);
        owner
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                if matches!(
                    kind,
                    Kind::ProofRelease | Kind::MetadataCommandPendingSlotRemove
                ) {
                    terminal_count.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let error = attempt().unwrap_err();
        assert!(error.to_string().contains("terminal handoff"), "{error}");
        assert_eq!(terminal_dispatches.load(Ordering::SeqCst), 0);
        assert_eq!(mixed.observe(), incomplete);
    }
}

#[test]
fn staging_upload_part_recovery_runtime_map_dispatch_rechecks_report_and_converges() {
    let (mixed, proof) = setup(Case::FirstPart(2), &[(4, false), (2, true)]);
    let proof = proof.unwrap();
    seed(&mixed, &proof);
    let f = &mixed.fixture;
    let id = f.context.id();
    let now = crate::clock::current_time_millis;
    let report = crate::control_plane::PendingMetadataCommandRecovery::new(
        NodeId::new(4),
        application::observation(&f.context),
    );
    let changed =
        crate::control_plane::PendingMetadataCommandRecovery::new(NodeId::new(2), report.pending());
    let current = f.handle.current();
    let before = mixed.observe();
    let exact_proofs = reservations(&mixed, 4, &proof).1;
    let error = f
        .handle
        .test_recover_reported_retained_upload_part(&f.authority, now(), id.pg_id(), changed)
        .unwrap_err();
    assert!(error.contains("authorization changed"), "{error}");
    assert_eq!(mixed.observe(), before);
    assert_eq!(reservations(&mixed, 4, &proof).1, exact_proofs);

    let _running: Vec<_> = mixed
        .peers
        .iter()
        .map(|peer| {
            application_sender::RunningReplica::start_concurrent(Arc::clone(&peer.server), peer.tls)
        })
        .collect();
    let replacement_proofs = reservations(&mixed, 2, &proof);
    assert_eq!(
        f.handle
            .test_recover_reported_retained_upload_part(&f.authority, now(), id.pg_id(), report,)
            .unwrap(),
        1
    );
    assert!(
        Arc::ptr_eq(&f.handle.current(), &current),
        "PG-scoped recovery must not publish its map"
    );
    assert_eq!(reservations(&mixed, 2, &proof), replacement_proofs);
    assert_eq!(
        reservations(&mixed, 4, &proof).1,
        exact_proofs
            .into_iter()
            .filter(|row| !proof.matches_record(row))
            .collect::<Vec<_>>()
    );
    for member in [4, 2] {
        let local = mixed.node(member);
        let pg = local.get_pg(id.pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            id.log_index().get()
        );
        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
    }
}

#[test]
fn staging_upload_part_recovery_runtime_map_recovers_introduction_and_append() {
    for (case, tls) in [(Case::CreatePart, false), (Case::AppendPart, true)] {
        let (mixed, introduced_proof) = setup(case, &[(4, tls), (2, !tls)]);
        let introduction = case == Case::CreatePart;
        assert_eq!(introduced_proof.is_some(), introduction);
        let template = fixture(multipart_target());
        // The append has no proof. Seed a reservation canary on both routes
        // to ensure append recovery does not infer a creation release.
        let proof = introduced_proof.unwrap_or_else(|| {
            crate::node_runtime::pg_store::payload_staging::tests::proof(
                &template.subject,
                template.subject.creation_operation(),
            )
        });
        seed(&mixed, &proof);
        let f = &mixed.fixture;
        let id = f.context.id();
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let attempt = || {
            f.handle.test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
        };
        let old = reservations(&mixed, 4, &proof);
        let replacement = reservations(&mixed, 2, &proof);
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                application_sender::RunningReplica::start_concurrent(
                    Arc::clone(&peer.server),
                    peer.tls,
                )
            })
            .collect();
        let primary = mixed.peer(4);
        let replies = corrupt_first_success_of(primary, Kind::MetadataCommandPendingSlotRemove);
        let err = attempt().unwrap_err();
        assert!(err.contains("slot retirement"), "{case:?}: {err}");
        assert_eq!(replies.load(Ordering::SeqCst), 1);

        let expected_reservations = old
            .1
            .iter()
            .filter(|row| !introduction || !proof.matches_record(row))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(reservations(&mixed, 4, &proof).1, expected_reservations);
        assert_eq!(reservations(&mixed, 2, &proof), replacement);
        let mut first = None;
        for member in [4, 2] {
            let local = mixed.node(member);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            assert_eq!(
                pg.metadata_command_replica_state()
                    .unwrap()
                    .applied_log_index,
                id.log_index().get()
            );
            let snapshot = pg.command_build_snapshot().unwrap();
            let owner = append::load(&pg, &template);
            assert_eq!(owner.lifecycle, StagingLifecycle::Active);
            assert_eq!(owner.windows.len(), if introduction { 1 } else { 2 });
            assert_eq!(owner.references.len(), usize::from(!introduction));
            let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
            assert_eq!(session.state, crate::StreamUploadState::InProgress);
            assert!(session.bucket_write_reservation.is_none());
            assert_eq!(
                pg.list_stream_segments(&session.session_id).unwrap().len(),
                usize::from(!introduction)
            );
            assert_eq!(
                pg.get_object_generation_reservation(
                    &owner.subject.bucket,
                    &owner.subject.key,
                    &owner.subject.id.attempt,
                )
                .unwrap(),
                owner.subject.payload_generation
            );
            assert_eq!(first.get_or_insert_with(|| owner.clone()), &owner);
            snapshot.finish().unwrap();
        }
        let completed = mixed.observe();
        let before_release = reservations(&mixed, 4, &proof);
        assert_eq!(attempt().unwrap(), 1);
        assert_eq!(
            replies.load(Ordering::SeqCst),
            2,
            "retry must reconfirm retirement"
        );
        assert_eq!(mixed.observe(), completed);
        assert_eq!(reservations(&mixed, 4, &proof), before_release);
        assert_eq!(reservations(&mixed, 2, &proof), replacement);
        if !introduction {
            assert_eq!(
                before_release, old,
                "append recovery must not release a proof"
            );
        }
    }
}

#[test]
fn staging_upload_part_recovery_runtime_map_recovers_same_epoch_append() {
    let dir = test_util::tempdir();
    let active =
        Fixture::with_context_builder_in_mode(&dir, 0, &[4, 2, 0], None, true, true, |pg| {
            context_for(pg, Case::AppendPart).0
        });
    let mut mixed = Mixed::from_fixture(dir, active, 0, &[(4, false), (2, true), (0, false)], None);
    let pending = application::observation(&mixed.fixture.context);
    let mut sha = pending.command_sha256();
    sha[0] ^= 1;
    let crossed = PendingMetadataCommandObservation::new(
        pending.cluster_epoch(),
        NonZeroU64::new(pending.log_index()).unwrap(),
        pending.command_checksum(),
        sha,
    );
    let template = fixture(multipart_target());
    let bucket_pg = PgId::new(topology().bucket_pg_for(&template.subject.bucket));
    let crossed_map = mixed
        .fixture
        .report_with_bucket(Some(crossed), Some(bucket_pg));
    assert_eq!(crossed_map.cluster_epoch(), pending.cluster_epoch());
    let _running: Vec<_> = mixed
        .peers
        .iter()
        .map(|peer| {
            application_sender::RunningReplica::start_concurrent(Arc::clone(&peer.server), peer.tls)
        })
        .collect();
    let marks = mixed.peer(4).count(Kind::MetadataCommandPublicationStart);
    let error = mixed
        .fixture
        .handle
        .test_recover_reported_retained_upload_part(
            &mixed.fixture.authority,
            crate::clock::current_time_millis(),
            mixed.fixture.context.id().pg_id(),
            crate::control_plane::PendingMetadataCommandRecovery::new(NodeId::new(4), crossed),
        )
        .unwrap_err();
    assert!(
        error.contains("complete fanout command differs from admitted route"),
        "{error}"
    );
    assert_eq!(marks.load(Ordering::SeqCst), 0);
    mixed
        .fixture
        .report_with_bucket(Some(pending), Some(bucket_pg));
    let f = &mixed.fixture;
    let id = f.context.id();
    let report = crate::control_plane::PendingMetadataCommandRecovery::new(
        NodeId::new(4),
        application::observation(&f.context),
    );
    let route = f
        .runtime_map
        .pg_routes()
        .iter()
        .find(|r| r.pg_id() == id.pg_id())
        .unwrap();
    assert_eq!(route.state(), PgState::Active);
    assert_eq!(f.runtime_map.cluster_epoch(), id.cluster_epoch());
    assert_eq!(route.pending_metadata_command_recovery(), Some(report));
    let attempt = || {
        f.handle.test_recover_reported_retained_upload_part(
            &f.authority,
            crate::clock::current_time_millis(),
            id.pg_id(),
            report,
        )
    };
    let current = f.handle.current();
    let observe = || {
        [4, 2, 0].map(|member| {
            let node = mixed.node(member);
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let read = pg.command_build_snapshot().unwrap();
            let state = pg.metadata_command_replica_state().unwrap();
            let pending = complete_pending::observe(&pg);
            let owner = append::load(&pg, &template);
            let segments = pg.list_stream_segments(&owner.subject.id.attempt).unwrap();
            read.finish().unwrap();
            (state, pending, owner, segments, pg.conn.total_changes())
        })
    };
    let before = observe();
    let replica_applies = [2, 0].map(|member| {
        mixed
            .peer(member)
            .count(Kind::MetadataCommandApplyAndRecord)
    });
    let replies = corrupt_first_success_of(mixed.peer(4), Kind::MetadataCommandPendingSlotRemove);
    let error = attempt().unwrap_err();
    assert!(error.contains("slot retirement"), "{error}");
    assert_eq!(replies.load(Ordering::SeqCst), 1);
    let completed = observe();
    for (prior, applied) in before.iter().zip(&completed) {
        assert_eq!(prior.0.applied_log_index + 1, applied.0.applied_log_index);
        assert_eq!(applied.0.applied_log_index, id.log_index().get());
        assert!(applied.1.iter().all(Vec::is_empty));
        assert_eq!(applied.2.lifecycle, StagingLifecycle::Active);
        assert_eq!(applied.2.windows.len(), 2);
        assert_eq!(applied.2.references.len(), 1);
        assert_eq!(applied.3.len(), 1);
    }
    assert_eq!(completed[0].2, completed[1].2);
    assert_eq!(completed[0].2, completed[2].2);
    assert_eq!(completed[0].3, completed[1].3);
    assert_eq!(completed[0].3, completed[2].3);
    assert!(replica_applies
        .iter()
        .all(|count| count.load(Ordering::SeqCst) == 1));
    assert_eq!(attempt().unwrap(), 1);
    assert_eq!(replies.load(Ordering::SeqCst), 2);
    assert_eq!(observe(), completed);
    assert!(replica_applies
        .iter()
        .all(|count| count.load(Ordering::SeqCst) == 1));
    assert!(Arc::ptr_eq(&f.handle.current(), &current));
}

#[test]
fn staging_upload_part_recovery_runtime_map_finalizes_in_active_epoch() {
    for (case, tls) in [(Case::FirstPart(2), false), (Case::ReplacePart, true)] {
        let dir = test_util::tempdir();
        let mut proof = None;
        let active =
            Fixture::with_context_builder_in_mode(&dir, 2, &[4, 2, 0], None, true, true, |pg| {
                let (context, captured) = context_for(pg, case);
                proof = captured;
                context
            });
        let proof = proof.unwrap();
        let members = [4, 2, 0];
        let mixed = Mixed::from_fixture(dir, active, 2, &[(4, tls), (2, !tls), (0, !tls)], None);
        let f = &mixed.fixture;
        let id = f.context.id();
        assert_eq!(f.runtime_map.cluster_epoch(), id.cluster_epoch());
        assert_eq!(proof.cluster_epoch, id.cluster_epoch());
        assert_eq!(f.map.pg_route(id.pg_id()).unwrap().state(), PgState::Active);
        let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
        assert_ne!(bucket_pg, id.pg_id());
        let bucket_route = f.map.pg_route(bucket_pg).unwrap();
        assert_eq!(bucket_route.state(), PgState::Active);
        assert_eq!(bucket_route.primary_node_id(), NodeId::new(4));
        for member in members {
            let node = mixed.node(member);
            let pg = node.get_pg(bucket_pg.get()).unwrap();
            terminal_release::seed_pg_reservations(&pg, &proof, None);
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        let before_proofs = members.map(|member| reservations(&mixed, member, &proof));
        let expected_proofs: Vec<_> = before_proofs[0]
            .1
            .iter()
            .filter(|row| !proof.matches_record(row))
            .cloned()
            .collect();
        assert_eq!(expected_proofs.len(), 1, "unrelated proof canary");
        assert_eq!(before_proofs[0].1.len(), 2);
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let attempt = || {
            f.handle.test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
        };
        let template = fixture(multipart_target());
        let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = &template.subject.target
        else {
            unreachable!()
        };
        let (session, displaced) = {
            let node = mixed.node(4);
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let [session]: [crate::StreamUploadRecord; 1] =
                pg.list_all_stream_uploads().unwrap().try_into().unwrap();
            let displaced = matches!(case, Case::ReplacePart).then(|| {
                let read = pg.command_build_snapshot().unwrap();
                let old = append::load(&pg, &template);
                read.finish().unwrap();
                old
            });
            (session, displaced)
        };
        let observe_publication = || {
            members.map(|member| {
                let node = mixed.node(member);
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                let read = pg.command_build_snapshot().unwrap();
                let state = pg.metadata_command_replica_state().unwrap();
                assert_eq!(state.applied_log_index, id.log_index().get());
                assert!(pg.list_all_stream_uploads().unwrap().is_empty());
                assert!(pg
                    .list_stream_segments(&session.session_id)
                    .unwrap()
                    .is_empty());
                let published = pg.get_multipart_part(upload_id, *part_number).unwrap();
                let segments = pg
                    .get_multipart_part_segments_for_upload_part(
                        &session.bucket,
                        &session.key,
                        upload_id,
                        *part_number,
                    )
                    .unwrap();
                let owner = sql::load(&pg.conn, id.pg_id(), &session.session_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(owner.lifecycle, StagingLifecycle::Published);
                assert_eq!(published.part_vid, owner.subject.payload_generation);
                assert_eq!(owner.references.len(), segments.len());
                if let Some(old) = &displaced {
                    let retired = append::load(&pg, old);
                    assert_eq!(
                        retired.lifecycle,
                        StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
                    );
                    assert_eq!(retired.windows, old.windows);
                    assert_eq!(retired.resources, old.resources);
                    assert!(retired.references.is_empty());
                }
                let pending = complete_pending::observe(&pg);
                read.finish().unwrap();
                ((state, published, segments, owner), pending)
            })
        };
        let primary = mixed.peer(4);
        let [releases, retirements] = corrupt_first_successes(
            primary,
            [Kind::ProofRelease, Kind::MetadataCommandPendingSlotRemove],
        );
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                application_sender::RunningReplica::start_concurrent(
                    Arc::clone(&peer.server),
                    peer.tls,
                )
            })
            .collect();
        let current = f.handle.current();
        let error = attempt().unwrap_err();
        assert!(
            error.contains("command reservation release"),
            "{case:?}: {error}"
        );
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        assert_eq!(retirements.load(Ordering::SeqCst), 0);
        assert_eq!(reservations(&mixed, 4, &proof).1, expected_proofs);
        let applied = observe_publication();
        assert_eq!(applied[0].0, applied[1].0);
        assert_eq!(applied[0].0, applied[2].0);
        let (_, _, segments, _) = &applied[0].0;
        assert_eq!(segments.len(), if displaced.is_some() { 1 } else { 2 });
        assert!(
            !applied[0].1[0].is_empty(),
            "release uncertainty must retain the slot"
        );
        assert!(applied[1..]
            .iter()
            .all(|(_, rows)| rows.iter().all(Vec::is_empty)));

        let released = reservations(&mixed, 4, &proof);
        let error = attempt().unwrap_err();
        assert!(error.contains("slot retirement"), "{case:?}: {error}");
        assert_eq!(releases.load(Ordering::SeqCst), 2);
        assert_eq!(retirements.load(Ordering::SeqCst), 1);
        let retired = observe_publication();
        for ((published, _), (exact, rows)) in applied.iter().zip(&retired) {
            assert_eq!(published, exact);
            assert!(rows.iter().all(Vec::is_empty));
        }

        let publication_rpcs = members.map(|member| {
            let count = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&count);
            mixed
                .peer(member)
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if matches!(
                        kind,
                        Kind::MetadataCommandPublicationStart | Kind::MetadataCommandApplyAndRecord
                    ) {
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            count
        });
        assert_eq!(attempt().unwrap(), 1);
        assert_eq!(retirements.load(Ordering::SeqCst), 2);
        assert!(publication_rpcs
            .iter()
            .all(|count| count.load(Ordering::SeqCst) == 0));
        assert_eq!(observe_publication(), retired);
        assert_eq!(reservations(&mixed, 4, &proof), released);
        for (member, before) in members.into_iter().zip(before_proofs).skip(1) {
            assert_eq!(reservations(&mixed, member, &proof), before);
        }
        assert!(Arc::ptr_eq(&f.handle.current(), &current));
    }
}

#[test]
fn staging_upload_part_recovery_checks_pending_abort_custody_before_effects() {
    for active in [false, true] {
        for crossed_put in [false, true] {
            let dir = test_util::tempdir();
            let case = if active {
                Case::EmptyAbortPart
            } else {
                Case::AbortPart
            };
            let retained = Fixture::with_context_builder_in_mode(
                &dir,
                2,
                &[4, 2, 0],
                None,
                false,
                active,
                |pg| {
                    if !crossed_put {
                        return context_for(pg, case).0;
                    }
                    let owner =
                        object::initialize(pg, StagingTarget::StreamPut, usize::from(!active));
                    let original = close::command(pg, &owner);
                    let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                        original.payload().clone()
                    else {
                        unreachable!()
                    };
                    assert!(abort
                        .stream_create_bucket_write_reservation
                        .take()
                        .is_some());
                    let crossed = MetadataCommandEnvelope::new(
                        original.id(),
                        MetadataCommandPayload::AbortStreamUpload(abort),
                    );
                    let context =
                        ContextualCommand::decode_field(crossed, &[1, 0, 0], &topology()).unwrap();
                    complete_application::anchor(pg, context.id());
                    context
                },
            );
            let mixed = Mixed::from_fixture(
                dir,
                retained,
                2,
                &[(4, !active), (2, active), (0, false)],
                None,
            );
            let f = &mixed.fixture;
            let id = f.context.id();
            assert_eq!(f.runtime_map.cluster_epoch() == id.cluster_epoch(), active);
            let report = crate::control_plane::PendingMetadataCommandRecovery::new(
                NodeId::new(4),
                application::observation(&f.context),
            );
            let attempt = || {
                f.handle.test_recover_reported_retained_upload_part(
                    &f.authority,
                    crate::clock::current_time_millis(),
                    id.pg_id(),
                    report,
                )
            };
            let template = fixture(if crossed_put {
                StagingTarget::StreamPut
            } else {
                multipart_target()
            });
            let observe = || {
                [4, 2, 0].map(|member| {
                    let node = mixed.node(member);
                    let pg = node.get_pg(id.pg_id().get()).unwrap();
                    let read = pg.command_build_snapshot().unwrap();
                    let owner = append::load(&pg, &template);
                    let result = (
                        owner,
                        snapshot(&pg),
                        complete_pending::observe(&pg),
                        pg.conn.total_changes(),
                    );
                    read.finish().unwrap();
                    result
                })
            };
            let before = observe();
            let primary = mixed.peer(4);
            let applies = [2, 0].map(|n| mixed.peer(n).count(Kind::MetadataCommandApplyAndRecord));
            let _running: Vec<_> = mixed
                .peers
                .iter()
                .map(|peer| {
                    application_sender::RunningReplica::start_concurrent(
                        Arc::clone(&peer.server),
                        peer.tls,
                    )
                })
                .collect();
            if crossed_put {
                let denials = Arc::new(AtomicUsize::new(0));
                let observed = Arc::clone(&denials);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingReportedPartAbortInspect {
                            let denial = crate::storage_rpc::decode_storage_rpc_response_payload(
                                &frame.payload,
                            )
                            .unwrap()
                            .unwrap_err();
                            assert!(
                                denial.message.contains(
                                    "requires the exact pending command and retained part owner"
                                ),
                                "{denial:?}"
                            );
                            observed.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                let error = attempt().unwrap_err();
                assert!(error.contains("recovery pending inspection"), "{error}");
                assert_eq!(denials.load(Ordering::SeqCst), 1);
                assert_eq!(observe(), before);
                assert!(applies
                    .iter()
                    .all(|count| count.load(Ordering::SeqCst) == 0));
                continue;
            }
            // Keep authentication and the success envelope intact, but cross
            // the request confirmation before the server authenticates it.
            primary
                .server
                .set_response_frame_test_hook(Arc::new(|kind, frame| {
                    if kind == Kind::StagingReportedPartAbortInspect {
                        assert!(crate::storage_rpc::decode_storage_rpc_response_payload(
                            &frame.payload
                        )
                        .unwrap()
                        .is_ok());
                        *frame.payload.last_mut().unwrap() ^= 1;
                    }
                }));
            let error = attempt().unwrap_err();
            assert!(error.contains("crossed inspection confirmation"), "{error}");
            assert_eq!(observe(), before);
            assert!(applies
                .iter()
                .all(|count| count.load(Ordering::SeqCst) == 0));
            let inspections = primary.count(Kind::StagingReportedPartAbortInspect);
            let retirements = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&retirements);
            primary
                .server
                .set_response_envelope_test_hook(Arc::new(move |kind, bytes| {
                    if kind == Kind::MetadataCommandPendingSlotRemove
                        && count.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        *bytes.last_mut().unwrap() ^= 1;
                    }
                }));
            let error = attempt().unwrap_err();
            assert!(error.contains("slot retirement"), "{error}");
            assert_eq!(inspections.load(Ordering::SeqCst), 1);
            assert_eq!(retirements.load(Ordering::SeqCst), 1);
            assert!(applies
                .iter()
                .all(|count| count.load(Ordering::SeqCst) == 1));
            let retired = observe();
            for (prior, settled) in before.iter().zip(&retired) {
                assert_eq!(settled.0, close::expected_closed(&prior.0));
                assert!(settled.2.iter().all(Vec::is_empty));
            }

            let rejected = Arc::new(AtomicUsize::new(0));
            let rejected_replies = Arc::clone(&rejected);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    assert!(!matches!(
                        kind,
                        Kind::MetadataCommandPublicationStart
                            | Kind::MetadataCommandApplyAndRecord
                            | Kind::StagingReportedPartAbortInspect
                            | Kind::ProofRelease
                            | Kind::ShardDelete
                            | Kind::ShardAckDelete
                    ));
                    if kind == Kind::MetadataCommandPendingSlotRemove {
                        let response =
                            crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap();
                        if let Err(error) = response {
                            assert!(
                                error.message.contains(
                                    "staging closure has missing or changed live responsibility"
                                ),
                                "{error:?}"
                            );
                            rejected_replies.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }));

            let primary_runtime = mixed.node(4);
            {
                // Keep the exact command history and closed windows intact;
                // an unexpected live reservation alone invalidates custody.
                let pg = primary_runtime.get_pg(id.pg_id().get()).unwrap();
                assert_eq!(pg.conn.execute(
                    "INSERT INTO object_generation_reservations
                     SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners",
                    [],
                ).unwrap(), 1);
            }
            let damaged = observe();
            let error = attempt().unwrap_err();
            assert!(error.contains("slot retirement"), "{error}");
            assert_eq!(retirements.load(Ordering::SeqCst), 2);
            assert_eq!(rejected.load(Ordering::SeqCst), 1);
            assert_eq!(observe(), damaged);
            {
                let pg = primary_runtime.get_pg(id.pg_id().get()).unwrap();
                assert_eq!(
                    pg.conn
                        .execute(
                            "DELETE FROM object_generation_reservations WHERE reservation_id = ?1",
                            [&retired[0].0.subject.id.attempt],
                        )
                        .unwrap(),
                    1
                );
            }
            let repaired = observe();
            assert_eq!(attempt().unwrap(), 1);
            assert_eq!(retirements.load(Ordering::SeqCst), 3);
            assert_eq!(observe(), repaired);

            // Remove only the last replica's application evidence. Checking
            // just the primary or witness cannot authorize another retirement.
            {
                let node = mixed.node(2);
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                for table in ["metadata_command_log", "metadata_command_terminal_receipts"] {
                    pg.conn
                        .execute(
                            &format!(
                                "DELETE FROM {table} WHERE cluster_epoch = ?1 AND log_index = ?2"
                            ),
                            rusqlite::params![id.cluster_epoch().get(), id.log_index().get()],
                        )
                        .unwrap();
                }
            }
            let missing_replica_evidence = observe();
            let error = attempt().unwrap_err();
            assert!(error.contains("terminal handoff"), "{error}");
            assert_eq!(retirements.load(Ordering::SeqCst), 3);
            assert_eq!(observe(), missing_replica_evidence);
            assert!(applies
                .iter()
                .all(|count| count.load(Ordering::SeqCst) == 1));
        }
    }
}

#[test]
fn staging_upload_part_recovery_releases_exact_pending_abandoned_finalizer() {
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;
    for (tls, count) in [(false, 0), (true, 2)] {
        let dir = test_util::tempdir();
        let mut proof = None;
        let retained = Fixture::with_context_builder(&dir, 2, &[4, 2], None, true, |pg| {
            let owner = part::initialize(pg, count);
            let source = part::command(pg, &owner);
            let MetadataCommandPayload::CommitStreamPart(part) = source.payload() else {
                unreachable!()
            };
            proof = Some(part.bucket_write_reservation.clone());
            let cleanup = abandonment::cleanup(pg, &owner, &source);
            abandonment::terminal(pg, &source, true);
            let context = ContextualCommand::abandoned_part(
                PartFinalizationSource::capture_for_test(&source)
                    .unwrap()
                    .bind_cleanup(cleanup, &topology())
                    .unwrap(),
                &topology(),
            )
            .unwrap();
            complete_application::anchor(pg, context.id());
            context
        });
        let mixed = Mixed::from_fixture(dir, retained, 2, &[(4, tls), (2, !tls)], None);
        let proof = proof.unwrap();
        seed(&mixed, &proof);
        let f = &mixed.fixture;
        let id = f.context.id();
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let attempt = || {
            f.handle.test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
        };
        let initial_proofs = reservations(&mixed, 4, &proof).1;
        assert_eq!(initial_proofs.len(), 2);
        let expected_remaining = initial_proofs
            .into_iter()
            .filter(|row| !proof.matches_record(row))
            .collect::<Vec<_>>();
        assert_eq!(expected_remaining.len(), 1);
        let other_bucket = reservations(&mixed, 2, &proof);
        let primary = mixed.peer(4);
        let [replies, retirements] = corrupt_first_successes(
            primary,
            [Kind::ProofRelease, Kind::MetadataCommandPendingSlotRemove],
        );
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                application_sender::RunningReplica::start_concurrent(
                    Arc::clone(&peer.server),
                    peer.tls,
                )
            })
            .collect();

        let error = attempt().unwrap_err();
        assert!(
            error.contains("retained finalizer reservation release"),
            "{error}"
        );
        assert_eq!(replies.load(Ordering::SeqCst), 1);
        assert_eq!(reservations(&mixed, 4, &proof).1, expected_remaining);
        let template = fixture(multipart_target());
        let owners = || {
            [4, 2].map(|member| {
                let node = mixed.node(member);
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                let read = pg.command_build_snapshot().unwrap();
                let owner = append::load(&pg, &template);
                assert_eq!(
                    owner.lifecycle,
                    StagingLifecycle::Retiring(StagingRetirement::Unpublished)
                );
                assert_eq!(owner.windows.len(), count + 1);
                assert!(owner.references.is_empty());
                assert_eq!(
                    owner.resources.finalization,
                    ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                        &proof,
                        PgId::new(topology().bucket_pg_for(&proof.bucket))
                    ))
                );
                assert!(pg.list_all_stream_uploads().unwrap().is_empty());
                assert!(pg
                    .list_stream_segments(&owner.subject.id.attempt)
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    pg.metadata_command_replica_state()
                        .unwrap()
                        .applied_log_index,
                    id.log_index().get()
                );
                let pending = complete_pending::observe(&pg);
                read.finish().unwrap();
                (owner, pending)
            })
        };
        let applied = owners();
        assert_eq!(applied[0].0, applied[1].0);
        assert!(
            !applied[0].1[0].is_empty(),
            "release uncertainty retains the cleanup slot"
        );
        assert!(applied[1].1.iter().all(Vec::is_empty));
        // A fully applied cleanup with the exact slot still installed is not
        // a retired cleanup. The read-only kind may not remove or bless it.
        {
            let admission = f.handle.admit_current_route().unwrap();
            let route = admission
                .complete_historical_fanout_route(&f.runtime_map, id.pg_id())
                .unwrap();
            let evidence = primary
                .client
                .complete_pending_command_until(id.pg_id(), id.cluster_epoch(), deadline())
                .unwrap();
            let request = evidence
                .publication_request(NodeId::new(4), &topology())
                .unwrap();
            let before = mixed.observe();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let mut held = session
                .borrow_complete_primary(
                    &primary.client,
                    id.pg_id(),
                    id.cluster_epoch(),
                    deadline(),
                )
                .unwrap();
            let error = held.inspect_retired_part_cleanup(&request).unwrap_err();
            assert!(
                matches!(&error, StoreError::StorageRpc { detail, .. }
                if detail.as_str().contains("requires exact applied identity and retained finalizer custody")),
                "{error}"
            );
            held.release_until().unwrap();
            assert_eq!(mixed.observe(), before);
            assert_eq!(retirements.load(Ordering::SeqCst), 0);
        }
        let primary_node = mixed.node(4);
        {
            let pg = primary_node.get_pg(id.pg_id().get()).unwrap();
            // Exact applied identity still matches; only durable terminal
            // custody is damaged. Without the marker recheck this would
            // reach another finalizer release before retirement rejected it.
            assert_eq!(
                pg.conn
                    .execute(
                        "INSERT INTO object_generation_reservations
                 SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners",
                        [],
                    )
                    .unwrap(),
                1
            );
            // Keep the materialized digest internally consistent so generic
            // prefix validation cannot mask the missing custody check.
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        let denials = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&denials);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                assert!(!matches!(kind, Kind::ShardDelete | Kind::ShardAckDelete));
                if kind == Kind::MetadataCommandPublicationStart {
                    if let Err(error) =
                        crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                    {
                        assert!(
                            error
                                .message
                                .contains("conflicting terminal responsibility"),
                            "{error:?}"
                        );
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }));
        let damaged = mixed.observe();
        let error = attempt().unwrap_err();
        assert!(error.contains("recovery marker"), "{error}");
        assert_eq!(denials.load(Ordering::SeqCst), 1);
        assert_eq!(replies.load(Ordering::SeqCst), 1);
        assert_eq!(mixed.observe(), damaged);
        {
            let pg = primary_node.get_pg(id.pg_id().get()).unwrap();
            assert_eq!(
                pg.conn
                    .execute(
                        "DELETE FROM object_generation_reservations WHERE reservation_id = ?1",
                        [&template.subject.id.attempt],
                    )
                    .unwrap(),
                1
            );
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        let released = reservations(&mixed, 4, &proof);
        let error = attempt().unwrap_err();
        assert!(error.contains("slot retirement"), "{error}");
        assert_eq!(replies.load(Ordering::SeqCst), 2);
        assert_eq!(retirements.load(Ordering::SeqCst), 1);
        for (prior, (owner, pending)) in applied.iter().zip(owners()) {
            assert_eq!(prior.0, owner);
            assert!(pending.iter().all(Vec::is_empty));
        }
        assert_eq!(reservations(&mixed, 4, &proof), released);
        assert_eq!(reservations(&mixed, 2, &proof), other_bucket);

        let inspections = Arc::new(AtomicUsize::new(0));
        let expected_rejection = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let inspected = Arc::clone(&inspections);
        let reject = Arc::clone(&expected_rejection);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                assert!(!matches!(
                    kind,
                    Kind::MetadataCommandPublicationStart
                        | Kind::MetadataCommandApplyAndRecord
                        | Kind::ShardDelete
                        | Kind::ShardAckDelete
                ));
                if kind == Kind::StagingRetiredPartCleanupInspect {
                    let reply =
                        crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap();
                    if reject.load(Ordering::SeqCst) {
                        assert!(reply.unwrap_err().message.contains(
                            "requires exact applied identity and retained finalizer custody"
                        ));
                    } else {
                        assert!(reply.is_ok());
                    }
                    inspected.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let replica_applies = mixed.peer(2).count(Kind::MetadataCommandApplyAndRecord);
        {
            let pg = primary_node.get_pg(id.pg_id().get()).unwrap();
            assert_eq!(
                pg.conn
                    .execute(
                        "INSERT INTO object_generation_reservations
                 SELECT attempt, bucket, key, payload_generation, 0 FROM payload_staging_owners",
                        [],
                    )
                    .unwrap(),
                1
            );
        }
        let damaged = mixed.observe();
        let error = attempt().unwrap_err();
        assert!(error.contains("terminal handoff"), "{error}");
        assert_eq!(inspections.load(Ordering::SeqCst), 1);
        assert_eq!(replies.load(Ordering::SeqCst), 2);
        assert_eq!(retirements.load(Ordering::SeqCst), 1);
        assert_eq!(mixed.observe(), damaged);
        {
            let pg = primary_node.get_pg(id.pg_id().get()).unwrap();
            assert_eq!(
                pg.conn
                    .execute(
                        "DELETE FROM object_generation_reservations WHERE reservation_id = ?1",
                        [&template.subject.id.attempt],
                    )
                    .unwrap(),
                1
            );
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        expected_rejection.store(false, Ordering::SeqCst);
        let done = mixed.observe();
        assert_eq!(attempt().unwrap(), 1);
        assert_eq!(inspections.load(Ordering::SeqCst), 2);
        assert_eq!(replies.load(Ordering::SeqCst), 3);
        assert_eq!(retirements.load(Ordering::SeqCst), 2);
        assert_eq!(replica_applies.load(Ordering::SeqCst), 0);
        assert_eq!(mixed.observe(), done);
        assert_eq!(reservations(&mixed, 4, &proof), released);
    }
}

fn stage_encrypted_recovery_part(pg: &PgStore) -> (StagingOwnerRecord, Vec<Vec<u8>>) {
    let target = multipart_target();
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &target
    else {
        unreachable!()
    };
    let mut crypto =
        crate::tests::sse_s3_multipart_segment_test_fixture(b"data", *part_number as u16, 0);
    let configure = |config: &mut StorageNodeProcessConfig| {
        for route in &mut config.pg_routes {
            route.acting_set = [4, 2, 0].map(NodeId::new).to_vec();
        }
    };
    let (owner, create) = introduction::setup_with_encryption(
        pg,
        target.clone(),
        crypto.encryption.clone(),
        configure,
    );
    pg.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    crate::node_runtime::pg_store::payload_staging::descriptor::apply_introduction_for_test(
        pg,
        &topology(),
        &create,
        &owner,
    )
    .unwrap();
    let upload = pg.get_multipart_upload(upload_id).unwrap();
    assert_eq!(upload.encryption, crypto.encryption);
    let subject = crate::SegmentEncryptionSubject::multipart_part(
        crate::ObjectEncryptionSubject::standard_object(
            owner.subject.bucket_incarnation,
            &upload.bucket,
            &upload.key,
            upload.object_generation_id,
            &upload.encryption,
        ),
        upload_id,
        *part_number,
        owner.subject.payload_generation,
        0,
        crypto.logical_size,
    );
    crypto.encrypt_multipart_segment_for_subject(
        &subject,
        upload_id,
        *part_number,
        owner.subject.payload_generation,
        0,
        b"data",
    );
    let window = &owner.windows[0];
    let shape = window.geometry.ec;
    let shard_len = crypto.storage_bytes.len().div_ceil(usize::from(shape.k));
    let mut shards = vec![vec![0; shard_len]; usize::from(shape.k + shape.m)];
    for (shard, bytes) in shards
        .iter_mut()
        .zip(crypto.storage_bytes.chunks(shard_len))
    {
        shard[..bytes.len()].copy_from_slice(bytes);
    }
    let (data, parity) = shards.split_at_mut(usize::from(shape.k));
    ec::ErasureCodec::new(ec::EcConfig::new(shape.k, shape.m).unwrap())
        .unwrap()
        .encode(
            &data.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            &mut parity.iter_mut().map(Vec::as_mut_slice).collect::<Vec<_>>(),
        )
        .unwrap();
    let acks: Vec<_> = shards
        .iter()
        .enumerate()
        .map(|(index, bytes)| {
            (
                crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8),
                crate::WriteAck {
                    stored_size: bytes.len() as u64,
                    crc64: checksum::crc64::checksum(bytes),
                },
            )
        })
        .collect();
    let witness = crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
        window.participants.data_pg.get(),
        shape,
        &window.segment_hash,
        window.start,
        crypto.storage_bytes.len() as u64,
        crypto.storage_crc64,
        &acks
            .iter()
            .map(|(key, ack)| (key, *ack))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let raw = append::command(&owner);
    let MetadataCommandPayload::AppendStreamSegment(mut append) = raw.payload().clone() else {
        unreachable!()
    };
    append.segment.segment_crc64 = crypto.storage_crc64;
    append.segment.payload_crc64 = crypto.payload_crc64;
    append.segment.shard_integrity = Some(witness.durable_record());
    let command = MetadataCommandEnvelope::new(
        raw.id(),
        MetadataCommandPayload::AppendStreamSegment(append),
    );
    crate::node_runtime::pg_store::payload_staging::descriptor::apply_append_for_test(
        pg,
        &topology(),
        &command,
        &append::next_with_config(pg, &owner, configure),
    )
    .unwrap();
    (append::load(pg, &owner), shards)
}

type RecoveryShardAckRow = (i64, i64, i64, Option<i64>, i64);

fn observe_recovery_shards(
    mixed: &Mixed,
    window: &StagingWindow,
) -> Vec<(Vec<u8>, RecoveryShardAckRow)> {
    let data_pg = window.participants.data_pg.get();
    let ack_node = mixed.node(window.participants.acknowledgement_primary.as_u32());
    let ack_pg = ack_node.get_pg(data_pg).unwrap();
    window
        .participants
        .files
        .iter()
        .enumerate()
        .map(|(index, node)| {
            let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
            let bytes = mixed.node(node.as_u32()).read_shard_file(data_pg, &key).unwrap();
            let row = ack_pg.conn.query_row(
                "SELECT data_size, crc64_nvme, created_at, last_verified, status FROM shards WHERE shard_key = ?1",
                [key.as_bytes().as_slice()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            ).unwrap();
            (bytes, row)
        })
        .collect()
}

#[test]
fn staging_upload_part_recovery_installs_same_epoch_abandonment_only_from_complete_handoff() {
    for (active, lose_install_reply) in [(false, false), (true, false), (true, true)] {
        let dir = test_util::tempdir();
        let mut proof = None;
        let mut payload = None;
        let retained =
            Fixture::with_context_builder_in_mode(&dir, 2, &[4, 2, 0], None, true, active, |pg| {
                if lose_install_reply {
                    let (owner, shards) = stage_encrypted_recovery_part(pg);
                    let command = part::command(pg, &owner);
                    proof = command
                        .payload()
                        .primary_bucket_write_reservation_proof()
                        .cloned();
                    let context =
                        ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                    complete_application::anchor(pg, context.id());
                    payload = Some((owner, shards));
                    return context;
                }
                let (context, captured) = context_for(pg, Case::FirstPart(1));
                proof = captured;
                context
            });
        let proof = proof.unwrap();
        let mut mixed = Mixed::from_fixture(
            dir,
            retained,
            2,
            &[(4, !active), (2, active), (0, false)],
            None,
        );
        let physical = payload.map(|(owner, shards)| {
            let window = &owner.windows[0];
            let data_pg = window.participants.data_pg.get();
            let ack_node = mixed.node(window.participants.acknowledgement_primary.as_u32());
            assert_eq!(shards.len(), window.participants.files.len());
            assert!(!shards.is_empty());
            for (index, (member, bytes)) in
                window.participants.files.iter().zip(&shards).enumerate()
            {
                let key =
                    crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
                let ack = mixed
                    .node(member.as_u32())
                    .write_shard_file(data_pg, &key, bytes)
                    .unwrap();
                ack_node
                    .get_pg(data_pg)
                    .unwrap()
                    .register_written_shard(&key, ack)
                    .unwrap();
            }
            let before = observe_recovery_shards(&mixed, window);
            for ((bytes, row), expected) in before.iter().zip(&shards) {
                assert_eq!(bytes, expected);
                assert_eq!(row.0 as u64, bytes.len() as u64);
                assert_eq!(row.1 as u64, checksum::crc64::checksum(bytes));
                assert_eq!(row.4, 0, "seeded acknowledgement must be live");
            }
            (window.clone(), before)
        });
        let f = &mixed.fixture;
        let id = f.context.id();
        assert_eq!(f.runtime_map.cluster_epoch() == id.cluster_epoch(), active);
        let bucket_pg = topology().bucket_pg_for(&proof.bucket);
        let members = [4, 2, 0];
        for member in members {
            let node = mixed.node(member);
            let pg = node.get_pg(bucket_pg).unwrap();
            terminal_release::seed_pg_reservations(&pg, &proof, None);
            if lose_install_reply {
                // This fixture seeds the bucket row below the normal create
                // command. Anchor that metadata before reporting an Active
                // PG: its digest cannot change at the bootstrap log index.
                complete_application::anchor(
                    &pg,
                    MetadataCommandId::new(
                        id.cluster_epoch(),
                        PgId::new(bucket_pg),
                        MetadataCommandLogIndex::new(2).unwrap(),
                    ),
                );
            } else {
                pg.refresh_metadata_command_state_digest().unwrap();
            }
        }
        let encoded = f.context.encode_command().unwrap();
        let record = |member| {
            let node = mixed.node(member);
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            pg.test_record_complete_command_abandoned(member, &encoded)
                .unwrap();
        };
        record(0);
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let attempt = || {
            f.handle.test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
        };
        let observe = || {
            members.map(|member| {
                let node = mixed.node(member);
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                let payload = (
                    snapshot(&pg),
                    complete_pending::observe(&pg),
                    pg.conn.total_changes(),
                );
                drop(pg);
                (payload, reservations(&mixed, member, &proof))
            })
        };
        let markers = Arc::new(AtomicUsize::new(0));
        let preparations = Arc::new(AtomicUsize::new(0));
        let installations = Arc::new(AtomicUsize::new(0));
        let probes = members.map(|member| {
            let count = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&count);
            let markers = Arc::clone(&markers);
            let preparations = Arc::clone(&preparations);
            let installations = Arc::clone(&installations);
            mixed
                .peer(member)
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, _| {
                    assert!(!matches!(
                        kind,
                        Kind::MetadataCommandApplyAndRecord
                            | Kind::MetadataCommandRecordAbandoned
                            | Kind::MetadataCommandRecoveryRecordAbandoned
                            | Kind::MetadataCommandPendingSlotRemove
                            | Kind::ProofRelease
                            | Kind::ShardDelete
                            | Kind::ShardAckDelete
                    ));
                    if kind == Kind::MetadataCommandAbandoned {
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                    if kind == Kind::MetadataCommandPublicationStart {
                        markers.fetch_add(1, Ordering::SeqCst);
                    }
                    if kind == Kind::StagingAbandonedPartPrepare {
                        assert_eq!(member, 4);
                        preparations.fetch_add(1, Ordering::SeqCst);
                    }
                    if kind == Kind::StagingAbandonedPartInstall {
                        assert_eq!(member, 4);
                        installations.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            count
        });
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                application_sender::RunningReplica::start_concurrent(
                    Arc::clone(&peer.server),
                    peer.tls,
                )
            })
            .collect();
        if lose_install_reply {
            let lose_preparation_once = AtomicBool::new(true);
            mixed
                .peer(4)
                .server
                .set_response_envelope_test_hook(Arc::new(move |kind, bytes| {
                    if kind == Kind::StagingAbandonedPartInstall
                        || (kind == Kind::StagingAbandonedPartPrepare
                            && lose_preparation_once.swap(false, Ordering::SeqCst))
                    {
                        *bytes.last_mut().unwrap() ^= 1;
                    }
                }));
        }
        let replica_only = observe();
        let error = attempt().unwrap_err();
        assert!(
            error.contains("replica tombstone without its primary tombstone"),
            "{error}"
        );
        assert_eq!(
            markers.load(Ordering::SeqCst),
            0,
            "must reject before sending a publication marker"
        );
        assert_eq!(
            probes.each_ref().map(|count| count.load(Ordering::SeqCst)),
            [1, 1, 1]
        );
        assert_eq!(observe(), replica_only);

        record(4);
        let incomplete = observe();
        assert!(
            !incomplete[0].0 .1[0].is_empty(),
            "source still owns the pending slot"
        );
        let error = attempt().unwrap_err();
        assert!(error.contains("abandoned finalizer handoff"), "{error}");
        assert!(error.contains("of 3 required peers"), "{error}");
        assert_eq!(observe(), incomplete);
        assert_eq!(
            probes.each_ref().map(|count| count.load(Ordering::SeqCst)),
            [2, 2, 2]
        );
        assert_eq!(markers.load(Ordering::SeqCst), 0);
        assert_eq!(preparations.load(Ordering::SeqCst), 0);
        assert_eq!(installations.load(Ordering::SeqCst), 0);

        record(2);
        let ready = observe();
        let primary = mixed.node(4);
        let initial_state = {
            let pg = primary.get_pg(id.pg_id().get()).unwrap();
            (
                introduction::state(&pg),
                pg.metadata_command_replica_state().unwrap(),
            )
        };
        if !active {
            let error = attempt().unwrap_err();
            assert!(
                error.contains("abandoned on all 3 members; cleanup installation remains gated"),
                "{error}"
            );
            assert_eq!(preparations.load(Ordering::SeqCst), 0);
            assert_eq!(installations.load(Ordering::SeqCst), 0);
            assert_eq!(observe(), ready);
        } else {
            if lose_install_reply {
                let error = attempt().unwrap_err();
                assert!(
                    error.contains("prepare reported abandoned part cleanup"),
                    "{error}"
                );
                assert_eq!(preparations.load(Ordering::SeqCst), 1);
                assert_eq!(installations.load(Ordering::SeqCst), 0);
                assert_eq!(markers.load(Ordering::SeqCst), 0);
                assert_eq!(observe(), ready);
                let (window, before) = physical.as_ref().unwrap();
                assert_eq!(&observe_recovery_shards(&mixed, window), before);

                // The failed exchange must tear down the parked preparation.
                // A fresh section under the same report can prepare and install.
                let error = attempt().unwrap_err();
                assert!(
                    error.contains("install reported abandoned part cleanup"),
                    "{error}"
                );
            } else {
                assert_eq!(
                    attempt().unwrap(),
                    0,
                    "installation is not terminal recovery"
                );
            }
            assert_eq!(
                preparations.load(Ordering::SeqCst),
                1 + usize::from(lose_install_reply)
            );
            assert_eq!(installations.load(Ordering::SeqCst), 1);
            let after = observe();
            assert_eq!(&after[1..], &ready[1..]);
            assert_eq!(after[0].1, ready[0].1);
            {
                let pg = primary.get_pg(id.pg_id().get()).unwrap();
                assert_eq!(introduction::state(&pg), initial_state.0);
                assert_eq!(
                    pg.metadata_command_replica_state().unwrap(),
                    initial_state.1
                );
                let topology = topology();
                let installed = crate::node_runtime::pg_store::CompletePendingRequest::new(
                    id.pg_id(),
                    id.cluster_epoch(),
                    &topology,
                )
                .unwrap()
                .read(&pg, 4)
                .unwrap();
                let successor = installed.context().unwrap();
                assert_eq!(
                    successor.id(),
                    MetadataCommandId::new(
                        id.cluster_epoch(),
                        id.pg_id(),
                        MetadataCommandLogIndex::new(id.log_index().get() + 1).unwrap(),
                    )
                );
                successor
                    .require_part_cleanup_source(encoded.bytes())
                    .unwrap();
                assert!(!installed.publication_started());
            }
            let error = attempt().unwrap_err();
            assert!(
                error.contains("complete fanout command differs from admitted route"),
                "{error}"
            );
            assert_eq!(
                observe(),
                after,
                "old report cannot act on the installed successor"
            );
        }
        assert_eq!(
            probes.each_ref().map(|count| count.load(Ordering::SeqCst)),
            [3 + usize::from(lose_install_reply); 3]
        );
        assert_eq!(markers.load(Ordering::SeqCst), 0);
        if let Some((window, before)) = physical {
            assert_eq!(observe_recovery_shards(&mixed, &window), before);
            recover_abandonment_successor_from_fresh_report(&mut mixed, id, report, &proof);
            assert_eq!(observe_recovery_shards(&mixed, &window), before);
        } else if !active {
            let before = mixed.observe();
            heartbeat_cleanup_cohort(&mut mixed, [(id.pg_id(), PgState::Peering)]);
            let current = mixed.fixture.authority.snapshot();
            let now = crate::clock::current_time_millis();
            let destination = current
                .nominate_peering_abandonment_destination(id.pg_id(), report, now)
                .unwrap_or_else(|error| panic!("matching historical destination: {error}"));
            destination.require_current(current, now).unwrap();
            let inspect = |pg: &PgStore, member| {
                pg.inspect_nominated_peering_abandonment_source(
                    &destination,
                    NodeId::new(member),
                    &topology(),
                    &mixed.fixture.context,
                    deadline(),
                )
            };
            for member in members {
                let node = mixed.node(member);
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                inspect(&pg, member).unwrap();
                assert!(pg.conn.is_autocommit());
            }
            let prefix = primary
                .get_pg(id.pg_id().get())
                .unwrap()
                .metadata_command_replica_state()
                .unwrap();
            let source = mixed.fixture.context.encode_command().unwrap();
            for member in members {
                use crate::storage_rpc::{
                    complete_abandoned_part_prepare, complete_peering_abandonment as wire,
                    complete_settled_prefix,
                };
                let transport = &mixed.peer(member).client;
                let route = complete_settled_prefix::Request {
                    node: NodeId::new(member),
                    pg: id.pg_id(),
                    epoch: current.cluster_epoch(),
                    deadline: crate::storage_rpc::StorageRpcOperationDeadline::from_instant(
                        deadline(),
                    ),
                    topology: complete_settled_prefix::topology_digest(&topology()),
                };
                let query = |route, prefix, source_bytes| {
                    wire::Request {
                        prefix,
                        source: complete_abandoned_part_prepare::Request {
                            route,
                            source_index: id.log_index(),
                            source_checksum: source.checksum_crc64(),
                            source: source_bytes,
                        },
                    }
                    .encode()
                    .unwrap()
                };
                let request = query(route, prefix, source.bytes());
                let expected = wire::confirmation(&request);
                assert_eq!(
                    transport
                        .test_peering_abandonment_request_until(request, deadline())
                        .unwrap()
                        .unwrap(),
                    expected
                );
                let mut crossed = source.bytes().to_vec();
                *crossed.last_mut().unwrap() ^= 1;
                let error = transport
                    .test_peering_abandonment_request_until(
                        query(route, prefix, &crossed),
                        deadline(),
                    )
                    .unwrap()
                    .unwrap_err();
                assert!(error.message.contains("exact report"), "{error:?}");
                let crossed_prefix = crate::metadata_command::MetadataCommandReplicaState {
                    state_digest: crate::control_plane::CanonicalStateDigest::genesis(),
                    ..prefix
                };
                assert_ne!(crossed_prefix, prefix);
                let error = transport
                    .test_peering_abandonment_request_until(
                        query(route, crossed_prefix, source.bytes()),
                        deadline(),
                    )
                    .unwrap()
                    .unwrap_err();
                assert!(
                    error
                        .message
                        .contains("conflicts with already-applied log index"),
                    "{error:?}"
                );
            }
            assert_eq!(
                mixed.observe(),
                before,
                "nomination and all-member durable preflight do not write"
            );
            exercise_nominated_preflight(&mixed, current, &destination);

            let primary_pg = primary.get_pg(id.pg_id().get()).unwrap();
            assert_eq!(
                primary_pg
                    .conn
                    .execute(
                        "UPDATE metadata_command_pending_slot SET publication_started = 1",
                        [],
                    )
                    .unwrap(),
                1
            );
            let started = (snapshot(&primary_pg), primary_pg.conn.total_changes());
            let error = inspect(&primary_pg, 4).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("conflicts with already-applied log index"),
                "{error}"
            );
            assert_eq!(
                (snapshot(&primary_pg), primary_pg.conn.total_changes()),
                started
            );
            drop(primary_pg);

            let replica = mixed.node(2);
            let pg = replica.get_pg(id.pg_id().get()).unwrap();
            let before = (snapshot(&pg), pg.conn.total_changes());
            for (bounds, expire, diagnostic) in [
                (
                    (0, 100_000, 16 * 1024 * 1024),
                    false,
                    "entry budget exhausted",
                ),
                ((4096, 100_000, 16 * 1024 * 1024), true, "deadline"),
            ] {
                let error = PgStore::test_with_prefix_validation_bounds(
                    bounds,
                    move || {
                        if expire {
                            PgStore::test_expire_prefix_validation_deadline();
                        }
                    },
                    || inspect(&pg, 2),
                )
                .unwrap_err();
                assert!(error.to_string().contains(diagnostic), "{error}");
                assert!(pg.conn.is_autocommit());
                assert_eq!((snapshot(&pg), pg.conn.total_changes()), before);
            }
            assert_eq!(
                pg.conn
                    .execute("UPDATE stream_uploads SET created_at = created_at + 1", [],)
                    .unwrap(),
                1
            );
            let drifted = (snapshot(&pg), pg.conn.total_changes());
            let error = inspect(&pg, 2).unwrap_err();
            assert!(
                matches!(
                    error,
                    crate::node_runtime::pg_store::CompleteSettledPrefixError::Store(
                        StoreError::MetadataStateDigestMismatch { .. }
                    )
                ),
                "{error}"
            );
            assert_eq!((snapshot(&pg), pg.conn.total_changes()), drifted);
            drop(pg);

            let replica = mixed.node(0);
            let pg = replica.get_pg(id.pg_id().get()).unwrap();
            pg.record_current_metadata_command_checkpoint(0, id.cluster_epoch())
                .unwrap();
            inspect(&pg, 0).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            let settled_digest = prefix.state_digest.value() as i64;
            for column in ["pre_state_digest", "post_state_digest"] {
                let set_digest = |value: Option<i64>| {
                    assert_eq!(pg.conn.execute(
                        &format!("UPDATE metadata_command_log SET {column} = ?1 WHERE cluster_epoch = ?2 AND pg_id = ?3 AND log_index = ?4"),
                        rusqlite::params![value, id.cluster_epoch().get() as i64, id.pg_id().get(), id.log_index().get() as i64],
                    ).unwrap(), 1);
                };
                for damaged in [Some(!settled_digest), None] {
                    set_digest(damaged);
                    assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
                    let before = (snapshot(&pg), pg.conn.total_changes());
                    let error = inspect(&pg, 0).unwrap_err();
                    assert!(
                        matches!(
                            error,
                            crate::node_runtime::pg_store::CompleteSettledPrefixError::Store(
                                StoreError::MetadataCommandLogConflict { .. }
                            )
                        ),
                        "{column}={damaged:?}: {error}"
                    );
                    assert_eq!((snapshot(&pg), pg.conn.total_changes()), before);
                }
                set_digest(Some(settled_digest));
                inspect(&pg, 0).unwrap();
            }
            let flip_previous_hash = || {
                assert_eq!(pg.conn.execute(
                    "UPDATE metadata_command_log SET previous_log_hash = ~previous_log_hash WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
                    rusqlite::params![id.cluster_epoch().get() as i64, id.pg_id().get(), id.log_index().get() as i64],
                ).unwrap(), 1);
            };
            flip_previous_hash();
            let broken_link = (snapshot(&pg), pg.conn.total_changes());
            assert!(inspect(&pg, 0).is_err());
            assert_eq!((snapshot(&pg), pg.conn.total_changes()), broken_link);
            flip_previous_hash();
            pg.compact_metadata_command_log(id.cluster_epoch()).unwrap();
            assert_eq!(
                pg.metadata_command_log_stats(id.cluster_epoch())
                    .unwrap()
                    .retained_entries,
                0
            );
            inspect(&pg, 0).unwrap();
            // A healthy checkpoint and matching tip no longer suffice once
            // the exact source tombstone receipt digest has changed.
            assert_eq!(pg.conn.execute(
                "UPDATE metadata_command_terminal_receipts SET command_sha256 = zeroblob(32) WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3",
                rusqlite::params![id.cluster_epoch().get() as i64, id.pg_id().get(), id.log_index().get() as i64],
            ).unwrap(), 1);
            let crossed = (snapshot(&pg), pg.conn.total_changes());
            let error = inspect(&pg, 0).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("conflicts with already-applied log index"),
                "{error}"
            );
            assert_eq!((snapshot(&pg), pg.conn.total_changes()), crossed);
        }
    }
}

fn exercise_nominated_preflight(
    mixed: &Mixed,
    current: &crate::control_plane::ClusterControlSnapshot,
    destination: &crate::control_plane::PeeringAbandonmentDestination<'_>,
) {
    let id = mixed.fixture.context.id();
    let runtime = current
        .runtime_map(crate::clock::current_time_millis())
        .unwrap();
    let map =
        LocalClusterMap::open_runtime_map_with_existing_local_nodes(&mixed.fixture.map, &runtime)
            .unwrap();
    let handle = StorageClusterRouteHandle::from_authorized_cluster(
        StorageCluster::from_runtime_local_map(Arc::new(map), &runtime).unwrap(),
    );
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .complete_historical_fanout_route(&runtime, id.pg_id())
        .unwrap();
    let primary = &mixed.peer(4).client;
    let cutoff = deadline();
    let evidence = primary
        .complete_pending_command_until(id.pg_id(), id.cluster_epoch(), cutoff)
        .unwrap();
    let sender = evidence
        .into_publication_sender(NodeId::new(4), cutoff)
        .into_fanout(route)
        .unwrap_or_else(|(_, e)| panic!("{e}"));
    let abandoned = sender.test_reported_part_abandonment_handoff(
        primary,
        &[&mixed.peer(2).client, &mixed.peer(0).client],
    );
    let mut preflight = abandoned
        .nominate_part_preflight(destination)
        .unwrap_or_else(|(_, error)| panic!("{error}"));
    let counts = [4, 0, 2].map(|member| {
        let count = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&count);
        mixed
            .peer(member)
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                assert_eq!(kind, Kind::StagingPeeringAbandonmentInspect);
                observed.fetch_add(1, Ordering::SeqCst);
            }));
        count
    });
    let lose_once = AtomicBool::new(true);
    mixed
        .peer(0)
        .server
        .set_response_envelope_test_hook(Arc::new(move |kind, envelope| {
            if kind == Kind::StagingPeeringAbandonmentInspect
                && lose_once.swap(false, Ordering::SeqCst)
            {
                *envelope.last_mut().unwrap() ^= 1;
            }
        }));
    let observe = || counts.each_ref().map(|count| count.load(Ordering::SeqCst));
    let before = mixed.observe();
    let foreign_dir = test_util::tempdir();
    let foreign = SingleAuthorityControlPlane::open(FileControlPlaneStore::new(
        foreign_dir.path().join("cp"),
    ))
    .unwrap();
    let error = preflight.inspect_all(foreign.snapshot()).unwrap_err();
    assert!(error.to_string().contains("destination changed"), "{error}");
    assert_eq!(
        observe(),
        [0, 0, 0],
        "changed nomination must stop before RPC"
    );
    assert!(
        preflight.inspect_all(current).is_err(),
        "unconfirmed reply cannot complete preflight"
    );
    assert_eq!(
        observe(),
        [1, 1, 0],
        "stop before contacting the next member"
    );
    assert_eq!(mixed.observe(), before);
    preflight.inspect_all(current).unwrap();
    assert_eq!(observe(), [1, 2, 1], "retry only the unconfirmed members");
    preflight.inspect_all(current).unwrap();
    assert_eq!(
        observe(),
        [1, 2, 1],
        "completed preflight does not redispatch"
    );
    assert_eq!(mixed.observe(), before);
}

fn heartbeat_cleanup_cohort<const N: usize>(mixed: &mut Mixed, states: [(PgId, PgState); N]) {
    for member in [4, 2, 0] {
        let id = NodeId::new(member);
        let runtime = mixed.node(member);
        let f = &mut mixed.fixture;
        let snapshot = f.authority.snapshot();
        let registered = snapshot.node(id).unwrap();
        let mut heartbeat = runtime
            .control_plane_heartbeat(
                id,
                registered.node_incarnation(),
                registered.endpoint().to_owned(),
                snapshot.cluster_epoch(),
                10_000,
                states,
            )
            .unwrap();
        // Bootstrap heartbeats used the fixture's own sequence before the
        // listening runtimes opened. Continue that sequence for this report.
        f.heartbeat_sequence += 1;
        heartbeat.cluster_map_history_route_scan_generation =
            NonZeroU64::new(f.heartbeat_sequence).unwrap();
        f.authority
            .heartbeat(heartbeat, crate::clock::current_time_millis())
            .unwrap();
    }
}

fn recover_abandonment_successor_from_fresh_report(
    mixed: &mut Mixed,
    source: MetadataCommandId,
    source_report: crate::control_plane::PendingMetadataCommandRecovery,
    proof: &BucketWriteReservationProof,
) {
    let pg_id = source.pg_id();
    let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    let template = fixture(multipart_target());
    let members = [4, 2, 0];
    let (successor, expected_digest, owner_before) = {
        let node = mixed.node(4);
        let pg = node.get_pg(pg_id.get()).unwrap();
        let topology = topology();
        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
            pg_id,
            source.cluster_epoch(),
            &topology,
        )
        .unwrap()
        .read(&pg, 4)
        .unwrap();
        let context = pending.context().unwrap();
        let read = pg.command_build_snapshot().unwrap();
        let owner = append::load(&pg, &template);
        read.finish().unwrap();
        (
            context.id(),
            context.encode_command().unwrap().command_sha256(),
            owner,
        )
    };
    assert_eq!(owner_before.lifecycle, StagingLifecycle::Active);
    let reservations_before = members.map(|member| reservations(mixed, member, proof));
    assert_eq!(
        reservations_before[0]
            .1
            .iter()
            .filter(|row| proof.matches_record(row))
            .count(),
        1
    );
    let unaffected_proofs: Vec<_> = reservations_before[0]
        .1
        .iter()
        .filter(|row| !proof.matches_record(row))
        .cloned()
        .collect();
    assert_eq!(unaffected_proofs.len(), 1);
    heartbeat_cleanup_cohort(
        mixed,
        [(pg_id, PgState::Active), (bucket_pg, PgState::Active)],
    );
    let f = &mixed.fixture;
    assert_eq!(
        f.authority.snapshot().cluster_epoch(),
        source.cluster_epoch()
    );
    let (tasks, failures) = f
        .authority
        .snapshot()
        .pending_metadata_command_recoveries()
        .into_parts();
    assert!(failures.is_empty(), "{failures:?}");
    let [task] = tasks.as_slice() else {
        panic!("expected only the installed successor, got {tasks:?}")
    };
    assert_eq!(task.pg_id(), pg_id);
    let report = task.recovery();
    assert_eq!(report.reporting_node_id(), NodeId::new(4));
    assert_eq!(report.pending().cluster_epoch(), successor.cluster_epoch());
    assert_eq!(report.pending().log_index(), successor.log_index().get());
    assert_eq!(report.pending().command_sha256(), expected_digest);
    assert_ne!(report, source_report);

    let counts = members.map(|member| {
        let counts = Arc::new(std::array::from_fn::<_, 4, _>(|_| AtomicUsize::new(0)));
        let observed = Arc::clone(&counts);
        mixed
            .peer(member)
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                let index = match kind {
                    Kind::MetadataCommandPublicationStart => 0,
                    Kind::MetadataCommandApplyAndRecord => 1,
                    Kind::ProofRelease => 2,
                    Kind::MetadataCommandPendingSlotRemove => 3,
                    Kind::StagingAbandonedPartPrepare
                    | Kind::StagingAbandonedPartInstall
                    | Kind::MetadataCommandRecordAbandoned
                    | Kind::MetadataCommandRecoveryRecordAbandoned
                    | Kind::ShardDelete
                    | Kind::ShardAckDelete => {
                        panic!("unexpected successor recovery dispatch: {kind:?}")
                    }
                    _ => return,
                };
                observed[index].fetch_add(1, Ordering::SeqCst);
            }));
        counts
    });
    let attempt = |report| {
        f.handle.test_recover_reported_retained_upload_part(
            &f.authority,
            crate::clock::current_time_millis(),
            pg_id,
            report,
        )
    };
    let stale = attempt(source_report).unwrap_err();
    assert!(stale.contains("authorization changed"), "{stale}");
    assert!(counts
        .iter()
        .all(|node| node.iter().all(|count| count.load(Ordering::SeqCst) == 0)));
    let frontend_map = f.handle.current();
    assert_eq!(attempt(report).unwrap(), 1);
    assert!(Arc::ptr_eq(&f.handle.current(), &frontend_map));
    assert_eq!(
        counts.map(|node| node.each_ref().map(|count| count.load(Ordering::SeqCst))),
        [[1, 1, 1, 1], [0, 1, 0, 0], [0, 1, 0, 0]]
    );
    assert_eq!(reservations(mixed, 4, proof).1, unaffected_proofs);
    let mut owner_after = None;
    for (member, before) in members.into_iter().zip(reservations_before) {
        if member != 4 {
            assert_eq!(reservations(mixed, member, proof), before);
        }
        let node = mixed.node(member);
        let pg = node.get_pg(pg_id.get()).unwrap();
        let read = pg.command_build_snapshot().unwrap();
        let owner = append::load(&pg, &template);
        assert_eq!(
            owner.lifecycle,
            StagingLifecycle::Retiring(StagingRetirement::Unpublished)
        );
        assert_eq!(owner.windows, owner_before.windows);
        assert!(owner.references.is_empty());
        assert_eq!(
            owner.resources.finalization,
            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(proof, bucket_pg))
        );
        assert_eq!(owner_after.get_or_insert_with(|| owner.clone()), &owner);
        assert!(pg.list_all_stream_uploads().unwrap().is_empty());
        assert!(pg
            .list_stream_segments(&owner.subject.id.attempt)
            .unwrap()
            .is_empty());
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            successor.log_index().get()
        );
        assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
        read.finish().unwrap();
    }
    heartbeat_cleanup_cohort(
        mixed,
        [(pg_id, PgState::Active), (bucket_pg, PgState::Active)],
    );
    let (tasks, failures) = mixed
        .fixture
        .authority
        .snapshot()
        .pending_metadata_command_recoveries()
        .into_parts();
    assert!(
        tasks.is_empty() && failures.is_empty(),
        "{tasks:?}: {failures:?}"
    );
}

#[test]
fn staging_upload_part_recovery_rejects_described_put_commands() {
    for case in [Case::RetainPut, Case::AppendPut] {
        let (mixed, _) = setup(case, &[(4, false), (2, true)]);
        let f = &mixed.fixture;
        let id = f.context.id();
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let before = mixed.observe();
        let primary = mixed.peer(4);
        let markers = primary.count(Kind::MetadataCommandPublicationStart);
        let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
        let error = f
            .handle
            .test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
            .unwrap_err();
        assert!(
            error.contains("not a covered retained UploadPart operation"),
            "{case:?}: {error}"
        );
        assert_eq!(markers.load(Ordering::SeqCst), 0);
        assert_eq!(mixed.observe(), before);
    }
}

#[test]
fn staging_upload_part_recovery_replaces_part_without_deleting_displaced_payload() {
    for (case, tls) in [(Case::ReplacePart, false), (Case::ReplaceEmptyPart, true)] {
        let (mixed, proof) = setup(case, &[(4, tls), (2, !tls)]);
        let proof = proof.unwrap();
        seed(&mixed, &proof);
        let f = &mixed.fixture;
        let id = f.context.id();
        let report = crate::control_plane::PendingMetadataCommandRecovery::new(
            NodeId::new(4),
            application::observation(&f.context),
        );
        let attempt = || {
            f.handle.test_recover_reported_retained_upload_part(
                &f.authority,
                crate::clock::current_time_millis(),
                id.pg_id(),
                report,
            )
        };
        let template = fixture(multipart_target());
        let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = &template.subject.target
        else {
            unreachable!()
        };
        let (displaced, old_part, winner, staged) = {
            let local = mixed.node(4);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            let snapshot = pg.command_build_snapshot().unwrap();
            let old = append::load(&pg, &template);
            let old_part = pg.get_multipart_part(upload_id, *part_number).unwrap();
            let sessions = pg.list_all_stream_uploads().unwrap();
            let [session] = sessions.as_slice() else {
                panic!("expected only the replacement session")
            };
            let winner = sql::load(&pg.conn, id.pg_id(), &session.session_id)
                .unwrap()
                .unwrap();
            let staged = pg.list_stream_segments(&session.session_id).unwrap();
            snapshot.finish().unwrap();
            (old, old_part, winner, staged)
        };
        assert_eq!(displaced.lifecycle, StagingLifecycle::Published);
        assert_eq!(
            displaced.references.len(),
            usize::from(case == Case::ReplacePart)
        );
        assert_eq!(staged.len(), 1);
        let old_proofs = reservations(&mixed, 4, &proof).1;
        let replacement_proofs = reservations(&mixed, 2, &proof);
        let deletes = Arc::new(AtomicUsize::new(0));
        let replies =
            corrupt_first_success_of(mixed.peer(4), Kind::MetadataCommandPendingSlotRemove);
        for peer in &mixed.peers {
            let deletes = Arc::clone(&deletes);
            peer.server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if matches!(kind, Kind::ShardDelete | Kind::ShardAckDelete) {
                        deletes.fetch_add(1, Ordering::SeqCst);
                    }
                    if kind == Kind::MetadataCommandPendingSlotRemove {
                        crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .expect("exact retirement succeeds before reply loss");
                    }
                }));
        }
        let _running: Vec<_> = mixed
            .peers
            .iter()
            .map(|peer| {
                application_sender::RunningReplica::start_concurrent(
                    Arc::clone(&peer.server),
                    peer.tls,
                )
            })
            .collect();
        let error = attempt().unwrap_err();
        assert!(error.contains("slot retirement"), "{case:?}: {error}");
        assert_eq!(replies.load(Ordering::SeqCst), 1);
        assert_eq!(
            reservations(&mixed, 4, &proof).1,
            old_proofs
                .into_iter()
                .filter(|row| !proof.matches_record(row))
                .collect::<Vec<_>>()
        );
        assert_eq!(reservations(&mixed, 2, &proof), replacement_proofs);
        let mut retired = displaced.clone();
        retired.lifecycle = StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced);
        retired.references.clear();
        let mut published = None;
        for member in [4, 2] {
            let local = mixed.node(member);
            let pg = local.get_pg(id.pg_id().get()).unwrap();
            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
            let snapshot = pg.command_build_snapshot().unwrap();
            assert_eq!(append::load(&pg, &template), retired);
            let owner = sql::load(&pg.conn, id.pg_id(), &winner.subject.id.attempt)
                .unwrap()
                .unwrap();
            assert_eq!(owner.subject, winner.subject);
            assert_eq!(owner.windows, winner.windows);
            assert_eq!(owner.lifecycle, StagingLifecycle::Published);
            assert!(
                matches!(&owner.resources.finalization, ResourceResponsibility::ReleaseDue(resource)
                if resource == &StagingBucketResource::capture(&proof, PgId::new(topology().bucket_pg_for(&proof.bucket))))
            );
            let part = pg.get_multipart_part(upload_id, *part_number).unwrap();
            assert_eq!(part.generation, old_part.generation + 1);
            assert_eq!(part.part_vid, winner.subject.payload_generation);
            let manifest = pg
                .get_multipart_part_segments_for_upload_part(
                    &winner.subject.bucket,
                    &winner.subject.key,
                    upload_id,
                    *part_number,
                )
                .unwrap();
            let [segment] = manifest.as_slice() else {
                panic!("expected only the selected replacement segment")
            };
            assert_eq!(
                (
                    segment.segment_vid,
                    segment.segment_okh,
                    segment.size,
                    segment.segment_crc64
                ),
                (
                    staged[0].segment_vid,
                    staged[0].segment_okh,
                    staged[0].size,
                    staged[0].segment_crc64
                )
            );
            assert_eq!(
                published.get_or_insert_with(|| (part.clone(), owner.clone())),
                &(part, owner)
            );
            assert!(pg.list_all_stream_uploads().unwrap().is_empty());
            assert!(pg
                .list_stream_segments(&winner.subject.id.attempt)
                .unwrap()
                .is_empty());
            snapshot.finish().unwrap();
        }
        let applied = mixed.observe();
        assert_eq!(attempt().unwrap(), 1);
        assert_eq!(replies.load(Ordering::SeqCst), 2);
        assert_eq!(mixed.observe(), applied);
        assert_eq!(deletes.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn staging_upload_part_recovery_rejects_uncovered_report_without_effects() {
    let (mixed, proof) = setup(Case::InvalidPartReplacement, &[(4, false), (2, true)]);
    let proof = proof.unwrap();
    seed(&mixed, &proof);
    let f = &mixed.fixture;
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .complete_historical_fanout_route(&f.runtime_map, f.context.id().pg_id())
        .unwrap();
    let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
    let marks = mixed.peer(4).count(Kind::MetadataCommandPublicationStart);
    let before = mixed.observe();
    let proof_before = reservations(&mixed, 4, &proof);
    let err = CompletePendingEvidence::recover_reported_upload_part(
        route,
        &mixed.peer(4).client,
        &[&mixed.peer(2).client],
        deadline(),
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not a covered retained UploadPart operation"),
        "{err}"
    );
    assert_eq!(mixed.observe(), before);
    assert_eq!(reservations(&mixed, 4, &proof), proof_before);
    assert_eq!(marks.load(Ordering::SeqCst), 0);
}

#[test]
fn staging_upload_part_recovery_rejects_absence_without_exact_applied_bytes() {
    let (mixed, proof) = setup(Case::FirstPart(2), &[(4, false), (2, true)]);
    let proof = proof.unwrap();
    seed(&mixed, &proof);
    let f = &mixed.fixture;
    let id = f.context.id();
    let local = mixed.node(4);
    let pg = local.get_pg(id.pg_id().get()).unwrap();
    // Simulate an absent slot with a still-reported position, not retirement.
    pg.conn
        .execute("DELETE FROM metadata_command_pending_slot", [])
        .unwrap();
    assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
    assert!(
        pg.metadata_command_replica_state()
            .unwrap()
            .applied_log_index
            < id.log_index().get()
    );
    drop(pg);
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .complete_historical_fanout_route(&f.runtime_map, id.pg_id())
        .unwrap();
    let before = mixed.observe();
    let proof_before = reservations(&mixed, 4, &proof);
    let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
    let error = CompletePendingEvidence::recover_reported_upload_part(
        route,
        &mixed.peer(4).client,
        &[&mixed.peer(2).client],
        deadline(),
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("absent without retained applied command bytes"),
        "{error}"
    );
    assert_eq!(mixed.observe(), before);
    assert_eq!(reservations(&mixed, 4, &proof), proof_before);
}

#[test]
fn staging_upload_part_recovery_rejects_crossed_report_before_publication() {
    let (mut mixed, proof) = setup(Case::FirstPart(2), &[(4, false), (2, true)]);
    let proof = proof.unwrap();
    seed(&mixed, &proof);
    let f = &mut mixed.fixture;
    let report = application::observation(&f.context);
    let mut sha = report.command_sha256();
    sha[0] ^= 1;
    let crossed = f.report(Some(PendingMetadataCommandObservation::new(
        report.cluster_epoch(),
        NonZeroU64::new(report.log_index()).unwrap(),
        report.command_checksum(),
        sha,
    )));
    let handle = f.handle_for(&crossed);
    let pg_id = f.context.id().pg_id();
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .complete_historical_fanout_route(&crossed, pg_id)
        .unwrap();
    let before = mixed.observe();
    let proof_before = reservations(&mixed, 4, &proof);
    let primary = mixed.peer(4);
    let markers = primary.count(Kind::MetadataCommandPublicationStart);
    let _running: Vec<_> = mixed.peers.iter().map(Remote::run).collect();
    let error = CompletePendingEvidence::recover_reported_upload_part(
        route,
        &primary.client,
        &[&mixed.peer(2).client],
        deadline(),
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("command differs from admitted recovery report"),
        "{error}"
    );
    assert_eq!(markers.load(Ordering::SeqCst), 0);
    assert_eq!(mixed.observe(), before);
    assert_eq!(reservations(&mixed, 4, &proof), proof_before);
}

fn corrupt_first_success(remote: &Remote) -> Arc<AtomicUsize> {
    corrupt_first_success_of(remote, Kind::ProofRelease)
}

fn corrupt_first_success_of(remote: &Remote, fault_kind: Kind) -> Arc<AtomicUsize> {
    let [count] = corrupt_first_successes(remote, [fault_kind]);
    count
}

fn corrupt_first_successes<const N: usize>(
    remote: &Remote,
    kinds: [Kind; N],
) -> [Arc<AtomicUsize>; N] {
    remote
        .server
        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
            if kinds.contains(&kind) {
                crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                    .unwrap()
                    .expect("operation succeeds before reply corruption");
            }
        }));
    let replies = kinds.map(|_| Arc::new(AtomicUsize::new(0)));
    let counts = replies.clone();
    remote
        .server
        .set_response_envelope_test_hook(Arc::new(move |kind, bytes| {
            let Some(index) = kinds.iter().position(|&fault_kind| kind == fault_kind) else {
                return;
            };
            if counts[index].fetch_add(1, Ordering::SeqCst) == 0 {
                *bytes.last_mut().unwrap() ^= 1;
            }
        }));
    replies
}

fn matrix(transport: &str) {
    matrix_cases(transport, &RELEASES);
}

fn matrix_cases(transport: &str, cases: &[Case]) {
    let endpoints = match transport {
        "embedded" => vec![(2, false)],
        "unix" => vec![(4, false)],
        "tls" => vec![(4, true), (2, false)],
        _ => unreachable!(),
    };
    for &case in cases {
        for history in ["inspected", "installed", "uncertain"] {
            let (mixed, proof) = setup(case, &endpoints);
            let proof = proof.unwrap();
            with_terminal(&mixed, history, deadline(), |admission, terminal| {
                assert!(!terminal.work().is_quiescent());
                assert!(terminal.work().has_reservation_release());
                assert_eq!(terminal.reservation_observation(), O::NoAttemptObserved);
                seed(&mixed, &proof);
                let before = reservations(&mixed, 4, &proof);
                let current = reservations(&mixed, 2, &proof);
                let objects = mixed.observe();
                let materialized: Vec<_> = [2, 4]
                    .into_iter()
                    .map(|id| {
                        let node = mixed.node(id);
                        let pg = node
                            .get_pg(mixed.fixture.context.id().pg_id().get())
                            .unwrap();
                        if case == Case::CreateMultipart {
                            let StagingTarget::UploadPart { upload_id, .. } = multipart_target()
                            else {
                                unreachable!()
                            };
                            let upload = pg.get_multipart_upload(&upload_id).unwrap();
                            assert_eq!(upload.state, crate::UploadState::InProgress);
                            assert_eq!(upload.object_generation_id, GenerationId::MIN);
                        } else if case == Case::UpdateMetadata {
                            let owner = fixture(StagingTarget::DirectPut);
                            let crate::StoredObject::Live(object) = pg
                                .get_object_version(
                                    &owner.subject.bucket,
                                    &owner.subject.key,
                                    crate::VersionId::Null,
                                )
                                .unwrap()
                            else {
                                unreachable!()
                            };
                            assert!(object.public_read, "metadata update must actually apply");
                        }
                        if let Case::Deletion(_, operation) = case {
                            let owner = fixture(StagingTarget::DirectPut);
                            let version = match operation {
                                Deletion::Current | Deletion::NullMarker => crate::VersionId::Null,
                                Deletion::Version => crate::VersionId::from_u64(42),
                                Deletion::NumberedMarker | Deletion::DeleteMarker => {
                                    crate::VersionId::from_u64(99)
                                }
                            };
                            let stored = pg.get_object_version(
                                &owner.subject.bucket,
                                &owner.subject.key,
                                version,
                            );
                            if matches!(operation, Deletion::NullMarker | Deletion::NumberedMarker)
                            {
                                assert!(
                                    matches!(stored, Ok(crate::StoredObject::DeleteMarker(_))),
                                    "marker must actually apply: {stored:?}"
                                );
                            } else {
                                assert!(
                                    matches!(stored, Err(crate::MetadataError::ObjectNotFound)),
                                    "version must actually be deleted: {stored:?}"
                                );
                            }
                            if matches!(
                                operation,
                                Deletion::NumberedMarker | Deletion::DeleteMarker
                            ) {
                                assert!(
                                    matches!(
                                        pg.get_object_version(
                                            &owner.subject.bucket,
                                            &owner.subject.key,
                                            crate::VersionId::Null
                                        ),
                                        Ok(crate::StoredObject::Live(_))
                                    ),
                                    "marker-only operations must retain live payload"
                                );
                            }
                        }
                        if let Case::FirstPart(count) = case {
                            let template = fixture(multipart_target());
                            let StagingTarget::UploadPart {
                                upload_id,
                                part_number,
                                ..
                            } = &template.subject.target
                            else {
                                unreachable!()
                            };
                            let committed = pg.get_multipart_part(upload_id, *part_number).unwrap();
                            assert_eq!(committed.generation, 0);
                            assert_eq!(
                                pg.get_multipart_part_segments_for_upload_part(
                                    &template.subject.bucket,
                                    &template.subject.key,
                                    upload_id,
                                    *part_number
                                )
                                .unwrap()
                                .len(),
                                count
                            );
                            assert!(matches!(
                                pg.get_stream_upload(&template.subject.id.attempt),
                                Err(crate::MetadataError::StreamSessionNotFound { .. })
                            ));
                        }
                        introduction::state(&pg)
                    })
                    .collect();
                let remote = mixed.peers.iter().find(|p| p.id == NodeId::new(4));
                let replies = remote.map(corrupt_first_success);
                let _running = remote.map(Remote::run);
                let retire = |terminal: &mut CompleteTerminalHandoff<'_>| {
                    if let Some(remote) = remote {
                        let session = terminal
                            .open_primary_session(&remote.client, deadline())
                            .unwrap();
                        terminal.retire_remote(&remote.client, &session, deadline())
                    } else {
                        let route = admission
                            .embedded_historical_publication_route(
                                &mixed.fixture.runtime_map,
                                mixed.fixture.context.id().pg_id(),
                            )
                            .unwrap();
                        let section = route.lock_until(deadline()).unwrap();
                        terminal.retire_embedded(&section, deadline())
                    }
                };
                if matches!(
                    case,
                    Case::CreateMultipart
                        | Case::UpdateMetadata
                        | Case::Deletion(..)
                        | Case::FirstPart(_)
                        | Case::ReplacePart
                        | Case::ReplaceEmptyPart
                        | Case::AbortPut
                        | Case::EmptyAbortPut
                        | Case::AbortMultipart
                        | Case::EmptyAbortMultipart
                        | Case::CompleteMultipart
                        | Case::EmptyCompleteMultipart
                ) {
                    let error = retire(terminal).unwrap_err();
                    assert!(
                        error.to_string().contains("terminal work integration"),
                        "{error}"
                    );
                    assert_eq!(
                        mixed.observe(),
                        objects,
                        "unreleased proof cannot retire the slot"
                    );
                }
                terminal.release_retained_finalizer_reservation().unwrap();
                assert_eq!(reservations(&mixed, 4, &proof), before);
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || terminal.test_interrupt_reservation_release()
                ))
                .is_err());
                assert_eq!(terminal.reservation_observation(), O::Unconfirmed);
                assert_eq!(reservations(&mixed, 4, &proof), before);
                if matches!(
                    case,
                    Case::CreateMultipart
                        | Case::UpdateMetadata
                        | Case::Deletion(..)
                        | Case::FirstPart(_)
                        | Case::ReplacePart
                        | Case::ReplaceEmptyPart
                        | Case::AbortPut
                        | Case::EmptyAbortPut
                ) {
                    retire(terminal).unwrap_err();
                    assert_eq!(
                        mixed.observe(),
                        objects,
                        "unconfirmed proof cannot retire the slot"
                    );
                }
                let (result, first_cutoffs) =
                    UnixStorageNodeClient::test_observe_proof_release_deadlines(|| {
                        terminal.release_reservation()
                    });
                if remote.is_some() {
                    assert!(result.is_err());
                    assert_eq!(terminal.reservation_observation(), O::Unconfirmed);
                    assert_eq!(replies.as_ref().unwrap().load(Ordering::SeqCst), 1);
                    assert_eq!(first_cutoffs.len(), 1);
                } else {
                    result.unwrap();
                }
                let after = reservations(&mixed, 4, &proof);
                assert_eq!(after.0, before.0 + 1, "{case:?}");
                assert_eq!(
                    after.1,
                    before
                        .1
                        .into_iter()
                        .filter(|r| r.reservation_id != proof.reservation_id)
                        .collect::<Vec<_>>()
                );
                assert_eq!(after.1.len(), 1);
                let (result, retry_cutoffs) =
                    UnixStorageNodeClient::test_observe_proof_release_deadlines(|| {
                        terminal.release_reservation()
                    });
                result.unwrap();
                if remote.is_some() {
                    assert_eq!(first_cutoffs, retry_cutoffs);
                }
                assert_eq!(terminal.reservation_observation(), O::Released);
                terminal.release_reservation().unwrap();
                assert_eq!(
                    reservations(&mixed, 4, &proof),
                    after,
                    "exact absence and confirmed retry do not write"
                );
                if let Some(replies) = replies {
                    assert_eq!(
                        replies.load(Ordering::SeqCst),
                        2,
                        "no redispatch after confirmation"
                    );
                }
                let retirement = retire(terminal);
                if matches!(
                    case,
                    Case::CreatePart
                        | Case::DirectPut
                        | Case::StreamPut
                        | Case::EmptyStreamPut
                        | Case::CreateMultipart
                        | Case::UpdateMetadata
                        | Case::Deletion(..)
                        | Case::FirstPart(_)
                        | Case::ReplacePart
                        | Case::ReplaceEmptyPart
                        | Case::AbortPut
                        | Case::EmptyAbortPut
                        | Case::AbortMultipart
                        | Case::EmptyAbortMultipart
                        | Case::CompleteMultipart
                        | Case::EmptyCompleteMultipart
                        | Case::OverwriteStandard
                        | Case::OverwriteMultipart
                ) {
                    retirement.unwrap();
                    assert_eq!(
                        terminal.slot_retirement_observation(),
                        crate::node_runtime::pg_store::TerminalSlotRetirementObservation::Retired
                    );
                    if matches!(
                        case,
                        Case::DirectPut | Case::OverwriteStandard | Case::OverwriteMultipart
                    ) {
                        assert_direct_outcome(&mixed, terminal, case);
                    } else {
                        assert!(
                            terminal.direct_put_outcome().is_err(),
                            "another terminal family cannot return Direct PUT success"
                        );
                    }
                    for (id, expected) in [2, 4].into_iter().zip(&materialized) {
                        let node = mixed.node(id);
                        let pg = node
                            .get_pg(mixed.fixture.context.id().pg_id().get())
                            .unwrap();
                        assert_eq!(&introduction::state(&pg), expected);
                        if id == 4 {
                            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
                        }
                    }
                } else {
                    let error = retirement.unwrap_err();
                    assert!(
                        error.to_string().contains("terminal work integration"),
                        "{error}"
                    );
                    assert_eq!(mixed.observe(), objects, "release cannot remove owner, selected/displaced references, pending slot or indexes");
                }
                assert_eq!(
                    reservations(&mixed, 2, &proof),
                    current,
                    "current bucket primary must remain untouched"
                );
            });
        }
    }
}

fn assert_direct_outcome(mixed: &Mixed, terminal: &CompleteTerminalHandoff<'_>, case: Case) {
    let before = mixed.observe();
    let error = mixed
        .fixture
        .context
        .direct_put_outcome(terminal)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("exact released and retired command"),
        "{error}"
    );
    let outcome = terminal.direct_put_outcome().unwrap();
    let subject = fixture(StagingTarget::DirectPut).subject;
    let node = mixed.node(4);
    let pg = node.get_pg(subject.object_pg.get()).unwrap();
    let version = if case == Case::DirectPut {
        crate::VersionId::from_u64(42)
    } else {
        crate::VersionId::Null
    };
    let crate::StoredObject::Live(object) = pg
        .get_object_version(&subject.bucket, &subject.key, version)
        .unwrap()
    else {
        panic!("published live object")
    };
    assert_eq!(outcome.version_id, object.version_id);
    assert_eq!(outcome.encryption, object.encryption);
    assert_eq!(outcome.live_tags, object.tags);
    assert_eq!(outcome.live_size, object.size);
    assert_eq!(outcome.live_last_modified, object.last_modified);
    let query = match case {
        Case::DirectPut => None,
        Case::OverwriteStandard => Some(
            "SELECT generation_id FROM object_segments_reclaims WHERE bucket = ?1 AND key = ?2",
        ),
        Case::OverwriteMultipart => {
            Some("SELECT generation_id FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2")
        }
        _ => unreachable!(),
    };
    let stale = query.map(|sql| {
        GenerationId::new(
            pg.conn
                .query_row(
                    sql,
                    rusqlite::params![subject.bucket.as_str(), subject.key.as_str()],
                    |row| row.get(0),
                )
                .unwrap(),
        )
        .unwrap()
    });
    assert_eq!(outcome.stale_generation_id, stale);
    drop(pg);
    assert_eq!(
        mixed.observe(),
        before,
        "outcome projection performs no mutation"
    );
}

#[test]
fn staging_historical_command_release_embedded_write_families_and_origins() {
    matrix("embedded");
}
#[test]
fn staging_historical_command_release_unix_write_families_and_origins() {
    matrix("unix");
}
#[test]
fn staging_historical_command_release_tls_write_families_and_origins() {
    matrix("tls");
}

#[test]
fn staging_displaced_retirement_embedded_complete_handoff() {
    matrix_cases(
        "embedded",
        &[Case::OverwriteStandard, Case::OverwriteMultipart],
    );
}

#[test]
fn staging_displaced_retirement_unix_complete_handoff() {
    matrix_cases("unix", &[Case::OverwriteStandard, Case::OverwriteMultipart]);
}

#[test]
fn staging_displaced_retirement_tls_complete_handoff() {
    matrix_cases("tls", &[Case::OverwriteStandard, Case::OverwriteMultipart]);
}

const DELETIONS: [Case; 7] = [
    Case::Deletion(0, Deletion::Current),
    Case::Deletion(2, Deletion::Version),
    Case::Deletion(4, Deletion::Version),
    Case::Deletion(1, Deletion::NullMarker),
    Case::Deletion(4, Deletion::NullMarker),
    Case::Deletion(0, Deletion::NumberedMarker),
    Case::Deletion(0, Deletion::DeleteMarker),
];

#[test]
fn staging_deletion_retirement_embedded_complete_handoff() {
    matrix_cases("embedded", &DELETIONS);
}

#[test]
fn staging_deletion_retirement_unix_complete_handoff() {
    matrix_cases("unix", &DELETIONS);
}

#[test]
fn staging_deletion_retirement_tls_complete_handoff() {
    matrix_cases("tls", &DELETIONS);
}

#[test]
fn staging_first_part_retirement_embedded_complete_handoff() {
    matrix_cases("embedded", &[Case::FirstPart(0), Case::FirstPart(2)]);
}

#[test]
fn staging_replacement_part_retirement_embedded_complete_handoff() {
    matrix_cases("embedded", &[Case::ReplacePart, Case::ReplaceEmptyPart]);
}

#[test]
fn staging_replacement_part_retirement_unix_complete_handoff() {
    matrix_cases("unix", &[Case::ReplacePart, Case::ReplaceEmptyPart]);
}

#[test]
fn staging_replacement_part_retirement_tls_complete_handoff() {
    matrix_cases("tls", &[Case::ReplacePart, Case::ReplaceEmptyPart]);
}

#[test]
fn staging_multipart_abort_retirement_embedded_complete_handoff() {
    matrix_cases(
        "embedded",
        &[Case::AbortMultipart, Case::EmptyAbortMultipart],
    );
}

#[test]
fn staging_multipart_abort_retirement_unix_complete_handoff() {
    matrix_cases("unix", &[Case::AbortMultipart, Case::EmptyAbortMultipart]);
}

#[test]
fn staging_multipart_abort_retirement_tls_complete_handoff() {
    matrix_cases("tls", &[Case::AbortMultipart, Case::EmptyAbortMultipart]);
}

#[test]
fn staging_multipart_completion_retirement_embedded_complete_handoff() {
    matrix_cases(
        "embedded",
        &[Case::CompleteMultipart, Case::EmptyCompleteMultipart],
    );
}
#[test]
fn staging_multipart_completion_retirement_unix_complete_handoff() {
    matrix_cases(
        "unix",
        &[Case::CompleteMultipart, Case::EmptyCompleteMultipart],
    );
}
#[test]
fn staging_multipart_completion_retirement_tls_complete_handoff() {
    matrix_cases(
        "tls",
        &[Case::CompleteMultipart, Case::EmptyCompleteMultipart],
    );
}

#[test]
fn staging_part_and_multipart_abort_retirement_damaged_owner_blocks_present_and_absent_slot() {
    for case in [
        Case::ReplacePart,
        Case::ReplaceEmptyPart,
        Case::AbortMultipart,
        Case::EmptyAbortMultipart,
    ] {
        for absent in [false, true] {
            let (mixed, proof) = setup(case, &[(2, false)]);
            let proof = proof.unwrap();
            with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                seed(&mixed, &proof);
                terminal.release_reservation().unwrap();
                let route = admission
                    .embedded_historical_publication_route(
                        &mixed.fixture.runtime_map,
                        terminal.id().pg_id(),
                    )
                    .unwrap();
                let section = route.lock_until(deadline()).unwrap();
                if absent {
                    terminal
                        .test_retire_embedded_with_hook(&section, deadline(), |point| {
                            if point == "after-commit" {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "replacement retirement reply lost",
                                });
                            }
                            Ok(())
                        })
                        .unwrap_err();
                }
                let node = mixed.node(4);
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                let old = fixture(multipart_target()).subject.id.attempt;
                assert_eq!(
                    pg.conn
                        .execute(
                            "DELETE FROM payload_staging_resources WHERE attempt = ?1 AND role = 1",
                            [&old]
                        )
                        .unwrap(),
                    1
                );
                drop(pg);
                let before = mixed.observe();
                terminal
                    .retire_embedded(&section, deadline())
                    .expect_err("lost displaced custody cannot retire or confirm absence");
                assert_eq!(mixed.observe(), before);
                assert_eq!(
                    terminal.slot_retirement_observation(),
                    crate::node_runtime::pg_store::TerminalSlotRetirementObservation::Unconfirmed
                );
            });
        }
    }
}

#[test]
fn staging_multipart_completion_retirement_rechecks_omitted_and_session_custody_on_absence_retry() {
    for case in [Case::CompleteMultipart, Case::EmptyCompleteMultipart] {
        for absent in [false, true] {
            for damage in [
                "DELETE FROM payload_staging_owners WHERE part_number = 7",
                "DELETE FROM payload_staging_owners WHERE part_number = 15",
                "DELETE FROM payload_staging_resources WHERE role = 1 AND attempt IN (SELECT attempt FROM payload_staging_owners WHERE part_number = 7)",
            ] {
                let (mixed, proof) = setup(case, &[(2, false)]);
                with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                    seed(&mixed, proof.as_ref().unwrap());
                    terminal.release_reservation().unwrap();
                    let route = admission.embedded_historical_publication_route(&mixed.fixture.runtime_map, terminal.id().pg_id()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    if absent {
                        terminal.test_retire_embedded_with_hook(&section, deadline(), |point| {
                            if point == "after-commit" {
                                Err(StoreError::OperationDeadlineExceeded { context: "completion retirement reply lost" })
                            } else { Ok(()) }
                        }).unwrap_err();
                    }
                    let node = mixed.node(4);
                    let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                    let changes = pg.conn.total_changes();
                    pg.conn.execute_batch(damage).unwrap();
                    assert!(pg.conn.total_changes() > changes);
                    drop(pg);
                    let before = mixed.observe();
                    terminal.retire_embedded(&section, deadline()).expect_err("missing cleanup custody cannot confirm retirement");
                    assert_eq!(mixed.observe(), before);
                    assert_eq!(terminal.slot_retirement_observation(), crate::node_runtime::pg_store::TerminalSlotRetirementObservation::Unconfirmed);
                });
            }
        }
    }
}

#[test]
fn staging_first_part_retirement_unix_complete_handoff() {
    matrix_cases("unix", &[Case::FirstPart(0), Case::FirstPart(2)]);
}

#[test]
fn staging_first_part_retirement_tls_complete_handoff() {
    matrix_cases("tls", &[Case::FirstPart(0), Case::FirstPart(2)]);
}

#[test]
fn staging_first_part_retirement_slot_retry_rejects_lost_finalization_custody() {
    use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;
    for count in [0, 2] {
        for absent in [false, true] {
            let (mixed, proof) = setup(Case::FirstPart(count), &[(2, false)]);
            let proof = proof.unwrap();
            with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                seed(&mixed, &proof);
                terminal.release_reservation().unwrap();
                let route = admission
                    .embedded_historical_publication_route(
                        &mixed.fixture.runtime_map,
                        terminal.id().pg_id(),
                    )
                    .unwrap();
                let section = route.lock_until(deadline()).unwrap();
                if absent {
                    terminal
                        .test_retire_embedded_with_hook(&section, deadline(), |point| {
                            if point == "after-commit" {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "first part retirement reply lost",
                                });
                            }
                            Ok(())
                        })
                        .unwrap_err();
                }
                let node = mixed.node(4);
                let pg_id = terminal.id().pg_id().get();
                let before = {
                    let pg = node.get_pg(pg_id).unwrap();
                    assert_eq!(
                        pg.conn
                            .execute("DELETE FROM payload_staging_resources WHERE role = 1", [])
                            .unwrap(),
                        1
                    );
                    (pg.conn.total_changes(), complete_pending::observe(&pg))
                };
                terminal
                    .test_retire_embedded_with_hook(&section, deadline(), |_| {
                        panic!("lost finalization custody reached DELETE")
                    })
                    .unwrap_err();
                assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
                let pg = node.get_pg(pg_id).unwrap();
                assert_eq!(
                    (pg.conn.total_changes(), complete_pending::observe(&pg)),
                    before
                );
                assert_eq!(before.1.iter().all(Vec::is_empty), absent);
            });
        }
    }
}

#[test]
fn staging_displaced_retirement_lost_reply_then_logged_reclaim_completion_converges() {
    use crate::metadata_command::{
        DeleteObjectPayloadReclaimCommand, MetadataCommandId, MetadataCommandLogIndex,
        MetadataCommandPayload, ObjectPayloadReclaimClaimProof, ObjectPayloadReclaimCommand,
    };
    for case in [
        Case::OverwriteStandard,
        Case::OverwriteMultipart,
        Case::Deletion(2, Deletion::Current),
        Case::Deletion(4, Deletion::NullMarker),
    ] {
        let (mixed, proof) = setup(case, &[(2, false)]);
        let proof = proof.unwrap();
        with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
            seed(&mixed, &proof);
            terminal.release_reservation().unwrap();
            let route = admission
                .embedded_historical_publication_route(
                    &mixed.fixture.runtime_map,
                    terminal.id().pg_id(),
                )
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            assert!(terminal
                .test_retire_embedded_with_hook(&section, deadline(), |point| {
                    if point == "after-commit" {
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "lost overwrite slot removal reply",
                        });
                    }
                    Ok(())
                })
                .is_err());
            let node = mixed.node(4);
            let before = {
                let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
                let generation: u64 = pg.conn.query_row("SELECT COALESCE(upload_generation, payload_generation) FROM payload_staging_owners WHERE lifecycle = 3 LIMIT 1", [], |r| r.get(0)).unwrap();
                let generation = crate::GenerationId::new(generation).unwrap();
                let key =
                    crate::ObjectKey::try_from(proof.target_context.as_deref().unwrap()).unwrap();
                let payload = if matches!(case, Case::OverwriteStandard | Case::Deletion(0..=2, _))
                {
                    ObjectPayloadReclaimCommand::Segments(
                        pg.get_object_segments_reclaim(&proof.bucket, &key, generation)
                            .unwrap()
                            .unwrap(),
                    )
                } else {
                    ObjectPayloadReclaimCommand::Multipart(
                        pg.get_multipart_reclaim(&proof.bucket, &key, generation)
                            .unwrap()
                            .unwrap(),
                    )
                };
                let command = MetadataCommandEnvelope::new(
                    MetadataCommandId::new(
                        terminal.id().cluster_epoch(),
                        terminal.id().pg_id(),
                        MetadataCommandLogIndex::new(terminal.id().log_index().get() + 1).unwrap(),
                    ),
                    MetadataCommandPayload::DeleteObjectPayloadReclaim(Box::new(
                        DeleteObjectPayloadReclaimCommand::new(
                            proof.bucket.clone(),
                            key,
                            generation,
                            payload.clone(),
                            ObjectPayloadReclaimClaimProof {
                                bucket_incarnation_generation: proof.bucket_incarnation_generation,
                                reclaim_kind: payload.kind(),
                                claim_id: "later-reclaim".into(),
                                owner_token: "later-owner".into(),
                                cluster_epoch: terminal.id().cluster_epoch(),
                            },
                        ),
                    )),
                );
                let context =
                    ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                pg.apply_complete_metadata_command_and_record(
                    4,
                    &context.encode_command().unwrap(),
                    &topology(),
                )
                .unwrap();
                (pg.conn.total_changes(), introduction::state(&pg))
            };
            terminal.retire_embedded(&section, deadline()).unwrap();
            assert_eq!(
                terminal.slot_retirement_observation(),
                crate::node_runtime::pg_store::TerminalSlotRetirementObservation::Retired
            );
            let pg = node.get_pg(terminal.id().pg_id().get()).unwrap();
            assert_eq!((pg.conn.total_changes(), introduction::state(&pg)), before);
            assert!(complete_pending::observe(&pg).iter().all(Vec::is_empty));
        });
    }
}

#[test]
fn staging_displaced_retirement_transaction_rejects_lost_old_custody_on_absence_retry() {
    use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as Retired;
    for case in [
        Case::OverwriteStandard,
        Case::OverwriteMultipart,
        Case::Deletion(2, Deletion::Current),
        Case::Deletion(4, Deletion::NullMarker),
    ] {
        for absent in [false, true] {
            let (mixed, proof) = setup(case, &[(2, false)]);
            let proof = proof.unwrap();
            with_terminal(&mixed, "installed", deadline(), |admission, terminal| {
                seed(&mixed, &proof);
                terminal.release_reservation().unwrap();
                let route = admission
                    .embedded_historical_publication_route(
                        &mixed.fixture.runtime_map,
                        mixed.fixture.context.id().pg_id(),
                    )
                    .unwrap();
                let section = route.lock_until(deadline()).unwrap();
                if absent {
                    assert!(terminal
                        .test_retire_embedded_with_hook(&section, deadline(), |point| {
                            if point == "after-commit" {
                                return Err(StoreError::OperationDeadlineExceeded {
                                    context: "overwrite retirement lost reply",
                                });
                            }
                            Ok(())
                        })
                        .is_err());
                }
                let node = mixed.node(4);
                let pg_id = mixed.fixture.context.id().pg_id().get();
                let before = {
                    let pg = node.get_pg(pg_id).unwrap();
                    // The incoming published owner remains intact; remove only
                    // the independently retained displaced owners.
                    let removed = pg
                        .conn
                        .execute("DELETE FROM payload_staging_owners WHERE lifecycle = 3", [])
                        .unwrap();
                    assert!(removed > 0);
                    (pg.conn.total_changes(), complete_pending::observe(&pg))
                };
                assert!(terminal
                    .test_retire_embedded_with_hook(&section, deadline(), |_| panic!(
                        "lost displaced custody reached DELETE"
                    ))
                    .is_err());
                assert_eq!(terminal.slot_retirement_observation(), Retired::Unconfirmed);
                let pg = node.get_pg(pg_id).unwrap();
                assert_eq!(
                    (pg.conn.total_changes(), complete_pending::observe(&pg)),
                    before
                );
                assert_eq!(before.1.iter().all(Vec::is_empty), absent);
            });
        }
    }
}

#[test]
fn staging_historical_command_release_does_not_release_live_put_or_invent_abort_part_proof() {
    for endpoints in [vec![], vec![(4, false)], vec![(4, true)]] {
        let (mixed, proof) = setup(Case::RetainPut, &endpoints);
        let proof = proof.unwrap();
        with_terminal(&mixed, "uncertain", deadline(), |_, terminal| {
            assert_eq!(terminal.reservation_observation(), O::NotRequired);
            assert!(!terminal.work().has_reservation_release());
            seed(&mixed, &proof);
            let before = reservations(&mixed, 4, &proof);
            terminal.release_reservation().unwrap();
            assert_eq!(reservations(&mixed, 4, &proof), before);
        });
        let (mixed, proof) = setup(Case::AbortPart, &endpoints);
        assert!(proof.is_none());
        with_terminal(&mixed, "uncertain", deadline(), |_, terminal| {
            let before = mixed.observe();
            assert_eq!(terminal.reservation_observation(), O::NotRequired);
            assert!(!terminal.work().has_reservation_release());
            terminal.release_reservation().unwrap();
            assert_eq!(mixed.observe(), before);
        });
    }
}

#[test]
fn staging_historical_command_release_restart_reconfirms_lost_delete_without_replaying_apply() {
    for (case, tls) in [(Case::AbortPut, false), (Case::ReplacePart, true)] {
        let (mixed, proof) = setup(case, &[(4, tls)]);
        let proof = proof.unwrap();
        with_terminal(&mixed, "uncertain", deadline(), |_, terminal| {
            seed(&mixed, &proof);
            let peer = mixed.peer(4);
            let count = corrupt_first_success(peer);
            let _running = peer.run();
            assert!(terminal.release_reservation().is_err());
            assert_eq!(count.load(Ordering::SeqCst), 1);
            assert_eq!(terminal.reservation_observation(), O::Unconfirmed);
            assert_eq!(reservations(&mixed, 4, &proof).1.len(), 1);
        });
        let mixed = lifetime::reopen(mixed);
        with_terminal(&mixed, "inspected", deadline(), |_, terminal| {
            let before = reservations(&mixed, 4, &proof);
            let objects = mixed.observe();
            let peer = mixed.peer(4);
            let count = peer.count(Kind::ProofRelease);
            let _running = peer.run();
            terminal.release_reservation().unwrap();
            assert_eq!(terminal.reservation_observation(), O::Released);
            assert_eq!(count.load(Ordering::SeqCst), 1);
            assert_eq!(reservations(&mixed, 4, &proof), before);
            assert_eq!(mixed.observe(), objects);
        });
    }
}
