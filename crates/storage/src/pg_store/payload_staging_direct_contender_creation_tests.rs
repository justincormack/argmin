// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! An independent, metadata-only UploadPart creation shares the object's PG;
//! the waiting Direct PUT retains real encrypted files and its own proof.
use super::*;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::node_runtime::traits::{DurableBucketWriteReservationAcquire, PgMetadataStore};

fn part_template(f: &Setup) -> StagingOwnerRecord {
    let mut owner = fixture(multipart_target());
    owner.subject.id.attempt = crate::tests::stream_session_id("part-contender");
    owner.subject.key = (0..1000)
        .map(|i| crate::tests::object_key(format!("part-contender-{i}")))
        .find(|key| {
            topology().object_pg_for(&owner.subject.bucket, key) == f.context.id().pg_id().get()
        })
        .unwrap();
    assert_ne!(
        owner.subject.key,
        fixture(StagingTarget::DirectPut).subject.key
    );
    assert_eq!(owner.subject.object_pg, f.context.id().pg_id());
    owner
}

pub(super) fn seed_upload(f: &Setup) {
    // Establish identical pre-command state before the waiting request starts.
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(f.context.id().pg_id().get())
            .unwrap();
        introduction::seed_upload(&pg, &mut part_template(f));
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

pub(super) fn install_creation(f: &Setup) -> (StagingOwnerRecord, BucketWriteReservationProof) {
    let mut owner = part_template(f);
    let primary = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = primary.get_pg(owner.subject.object_pg.get()).unwrap();
    let StagingTarget::UploadPart {
        upload_id,
        upload_generation,
        ..
    } = &mut owner.subject.target
    else {
        unreachable!()
    };
    *upload_generation = pg
        .get_multipart_upload(upload_id)
        .unwrap()
        .object_generation_id;
    owner.subject.payload_generation = pg
        .next_generation_id(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
    let state = pg.metadata_command_replica_state().unwrap();
    owner.subject.id.introduction = MetadataCommandId::new(
        state.cluster_epoch,
        owner.subject.object_pg,
        crate::metadata_command::MetadataCommandLogIndex::new(state.applied_log_index + 1).unwrap(),
    );
    let command = introduction::command(&owner);
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap()
        .clone();
    let context =
        ContextualCommand::from_described(candidate::capture(&pg, &owner, command, false));
    complete_pending::install(&mut context.into_submission(), &pg).unwrap();
    drop(pg);
    let pg = primary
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
    (owner, proof)
}

#[test]
fn staging_direct_contender_creation_releases_only_its_proof_before_retirement() {
    for failure in [
        "none",
        "release",
        "unwind",
        "lost-reply",
        "expired",
        "budget",
        "damaged-owner",
    ] {
        with_ready!(@setup seed_upload, |f, ready, fixture, admission| {
            let original_files = physical(&f);
            let original_owner = files::load_owner(&f);
            let bounds = ready.test_terminal_bounds();
            let original_reservations = reservations(&f, &original_owner.subject.bucket);
            let primary = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let (part, proof) = install_creation(&f);
            let with_part = reservations(&f, &proof.bucket);
            assert_eq!(with_part.len(), original_reservations.len() + 1);
            let capture = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            let mut drain = capture.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(drain.id(), part.subject.id.introduction);
            for expected in [None, Some(0), Some(4), Some(1), Some(2), Some(3)] {
                assert_eq!(drain.advance_embedded(&section).unwrap().applied_node(), expected.map(NodeId::new));
            }
            assert!(drain.advance_embedded(&section).unwrap().is_ready());
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
            let before = members(&f);
            terminal.retire_embedded(&section).unwrap_err();
            assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
            terminal = terminal.into_payload().err().expect("proof and slot still owned").into_writer();
            assert_eq!(members(&f), before);
            assert_eq!(reservations(&f, &proof.bucket), with_part);
            let attempts = terminal.test_attempts();
            if failure == "release" {
                f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(topology().bucket_pg_for(&proof.bucket)).unwrap().conn
                    .execute_batch("CREATE TEMP TRIGGER refuse_contender_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'contender creation release fault'); END;").unwrap();
                let error = terminal.release_reservation_embedded(&section).unwrap_err();
                let Some(crate::BucketSnapshotLoadError::Metadata(error)) = error.reservation_error() else {
                    panic!("release must retain its typed metadata failure: {error:?}");
                };
                assert!(error.to_string().contains("contender creation release fault"), "{error}");
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                assert_eq!(terminal.test_attempts(), attempts + 1);
                f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(topology().bucket_pg_for(&proof.bucket)).unwrap().conn
                    .execute_batch("DROP TRIGGER refuse_contender_release").unwrap();
            } else if failure == "unwind" {
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| terminal.test_interrupt_reservation_release(&section))).is_err());
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                assert_eq!(terminal.test_attempts(), attempts + 1);
            } else if failure == "lost-reply" {
                let error = terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                let Some(crate::BucketSnapshotLoadError::Store(error)) = error.reservation_error() else {
                    panic!("lost reply must retain its typed store failure: {error:?}");
                };
                assert!(error.to_string().contains("terminal reservation release reply lost"), "{error}");
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                assert_eq!(terminal.test_attempts(), attempts + 1);
                assert_eq!(reservations(&f, &proof.bucket), original_reservations);
                terminal.retire_embedded(&section).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
            } else if failure == "expired" || failure == "budget" {
                let error = if failure == "expired" {
                    crate::clock::with_time_override(bounds.1, || terminal.release_reservation_embedded(&section)).unwrap_err()
                } else {
                    terminal.test_limit_attempts(attempts);
                    terminal.release_reservation_embedded(&section).unwrap_err()
                };
                let error = error.authority_error().expect("rejection before reservation dispatch");
                assert!(error.to_string().contains(if failure == "expired" { "original work cutoff" } else { "attempt budget" }), "{error}");
                assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
                assert_eq!(terminal.test_attempts(), attempts);
                // Test-only restoration permits the same custody to finish, not
                // a production mechanism for renewing an exhausted request.
                terminal.test_limit_attempts(usize::MAX);
            }
            assert_eq!(members(&f), before);
            assert_eq!(reservations(&f, &proof.bucket), if failure == "lost-reply" {
                original_reservations.clone()
            } else {
                with_part
            });
            let attempts = terminal.test_attempts();
            let bucket_changes = || {
                f.map.node(NodeId::new(4)).unwrap().test_node()
                    .get_pg(topology().bucket_pg_for(&proof.bucket)).unwrap().conn.total_changes()
            };
            let before_release = bucket_changes();
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(terminal.reservation(), Reservation::Released);
            assert_eq!(terminal.test_attempts(), attempts + 1);
            assert_eq!(reservations(&f, &proof.bucket), original_reservations);
            if failure == "lost-reply" {
                assert_eq!(bucket_changes(), before_release, "ambiguous deletion retries without another mutation");
            }
            let after_release = bucket_changes();
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(bucket_changes(), after_release);
            assert_eq!(terminal.test_attempts(), attempts + 1, "confirmed release is not new work");
            assert_eq!(members(&f), before);
            if failure == "damaged-owner" {
                let pg = f.map.node(NodeId::new(4)).unwrap().test_node().get_pg(part.subject.object_pg.get()).unwrap();
                pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1", [part.subject.id.attempt.as_str()]).unwrap();
                drop(pg);
                terminal.retire_embedded(&section).unwrap_err();
                assert!(terminal.into_payload().is_err(), "release alone cannot retire damaged owner custody");
            } else {
                terminal.retire_embedded(&section).unwrap();
                assert_eq!(terminal.retirement(), Retired::Retired);
                let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_terminal_bounds(), bounds);
                let _inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
                for member in 0..5 {
                    let pg = f.map.node(NodeId::new(member)).unwrap().test_node().get_pg(part.subject.object_pg.get()).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    let retained = sql::load(&pg.conn, part.subject.object_pg, &part.subject.id.attempt).unwrap().unwrap();
                    assert_eq!(retained.resources.creation,
                        ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                            &proof, PgId::new(topology().bucket_pg_for(&proof.bucket)))),
                        "durable owner retains exact release responsibility until its separate transition");
                    assert!(pg.get_stream_upload(&part.subject.id.attempt).is_ok());
                    snapshot.finish().unwrap();
                }
            }
            assert_eq!(files::load_owner(&f), original_owner);
            assert_eq!(physical(&f), original_files);
        });
    }
}
