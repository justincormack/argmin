// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Lost-handle discovery regressions require production cleanup to supply its
//! own progress, without test-scheduled release, background threads or sleeps.
//! The separate retained-handle control explicitly retries request-local cleanup;
//! it does not satisfy the lost-handle discovery requirement.

use super::*;
use crate::cluster::{
    DirectPutReservationSweepCursor, DIRECT_PUT_RESERVATION_SWEEP_PAGE_SIZE,
    DIRECT_PUT_RESERVATION_SWEEP_PG_LIMIT,
};
use crate::{ObjectPgActionError, SessionId};

#[derive(Clone, Copy, Debug)]
enum Cancellation {
    Drop,
    Discard,
    RetainedCleanup,
}

#[derive(Clone, Copy, Debug)]
enum CancelWhen {
    BeforeRecovery,
    AfterRecovery,
}

// Invoke the same operations used by the static recovery, stream-session,
// shard-scavenger and durable-reclaim scanners. The fixture has one PG, no
// deleted objects/buckets and no stream sessions. Assert that the reclaim
// scan really completes and has no work for its worker to execute.
fn maintenance_pass(fixture: &Fixture) -> Result<usize, String> {
    let recovered = fixture
        .cluster
        .drain_pending_metadata_commands_for_static_map()
        .map_err(diagnostic)?;
    let streams = fixture.cluster.scavenge_abandoned_stream_sessions(0);
    fixture
        .cluster
        .scavenge_abandoned_direct_put_reservations(
            &mut DirectPutReservationSweepCursor::default(),
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(diagnostic)?;
    equal(
        streams.discovered,
        0,
        "direct PUT must not invent a stream cleanup record",
    )?;
    equal(
        streams.reservation_check_failed,
        0,
        "stream scan reservation errors",
    )?;
    equal(streams.abort_failed, 0, "stream scan abort errors")?;
    fixture
        .cluster
        .audit_shard_storage_for_scavenger()
        .map_err(diagnostic)?;
    let reclaim = fixture
        .cluster
        .enqueue_durable_reclaim_work_batch_excluding(
            None,
            1,
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        );
    equal(
        reclaim.outcome,
        crate::DurableReclaimScanOutcome::Complete,
        "reclaim scan completes",
    )?;
    equal(
        reclaim.next_pg_id,
        None,
        "reclaim scan covers the whole fixture",
    )?;
    equal(reclaim.scanned_pgs, 1, "reclaim scan did not skip the PG")?;
    equal(
        reclaim.retry_pass_required,
        false,
        "reclaim scan had no failures",
    )?;
    if let Some(work) = fixture.cluster.try_take_reclaim_work() {
        return Err(format!(
            "maintenance fixture has unprocessed reclaim work: {work:?}"
        ));
    }
    Ok(recovered)
}

fn cancellation_progress(
    owner: usize,
    cancellation: Cancellation,
    when: CancelWhen,
) -> Result<(), String> {
    let fixture = Fixture::new();
    let handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&fixture.cluster));
    let admissions = [
        handle.admit_current_route().map_err(diagnostic)?,
        handle.admit_current_route().map_err(diagnostic)?,
    ];
    let routes = [
        admissions[0]
            .active_put_object_route(&fixture.bucket, &fixture.key)
            .map_err(diagnostic)?,
        admissions[1]
            .active_put_object_route(&fixture.bucket, &fixture.key)
            .map_err(diagnostic)?,
    ];
    let mut payloads = [None, None];
    let mut identities = [None, None];
    let proofs = [0, 1].map(|_| {
        fixture
            .cluster
            .acquire_durable_bucket_write_reservation(
                &fixture.bucket,
                crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
                Some(fixture.key.as_str()),
            )
            .map(|reservation| crate::BucketWriteReservationProof::from(&reservation.record))
            .map_err(diagnostic)
    });
    let [first_proof, second_proof] = proofs;
    let proofs = [first_proof?, second_proof?];
    let generations = [
        routes[0]
            .test_reserve_generation_with_id_and_proof(&fixture.reservations[0], &proofs[0])
            .map_err(diagnostic)?,
        routes[1]
            .test_reserve_generation_with_id_and_proof(&fixture.reservations[1], &proofs[1])
            .map_err(diagnostic)?,
    ];
    let mut prepared = [
        fixture.prepared(0, generations[0].generation_id()),
        fixture.prepared(1, generations[1].generation_id()),
    ];
    for (prepared, proof) in prepared.iter_mut().zip(proofs) {
        // The write scope and commit carry the same durable bucket lease.
        fixture
            .cluster
            .release_bucket_write_reservation_proof(&prepared.bucket_write_reservation)
            .map_err(diagnostic)?;
        prepared.bucket_write_reservation = proof;
    }
    for (actor, generation) in generations.into_iter().enumerate() {
        let encrypted = &fixture.encrypted[actor];
        let encryption_reservation = generation
            .bind_encryption(&encrypted.encryption)
            .bind_standard_segment(encrypted.logical_size)
            .bind_committed_encryption(&prepared[actor].encryption)
            .map_err(diagnostic)?;
        let payload = routes[actor]
            .write_direct_object_segment_payload(encryption_reservation, &encrypted.storage_bytes)
            .map_err(diagnostic)?;
        fixture.record_payload_integrity(actor, &payload)?;
        identities[actor] = Some(direct_payload_test_identity(&payload));
        payloads[actor] = Some(payload);
    }
    // Safety control: maintenance must not remove a still-live request's
    // payload or reservation just because it has no pending commit yet.
    for _ in 0..3 {
        equal(
            maintenance_pass(&fixture)?,
            0,
            "no command exists before commit",
        )?;
        fixture.observe([Ownership::Caller; 2], &identities, None)?;
    }
    let command = fixture.leave_pending_with_prepared_after_inspection_failure(
        owner,
        &routes[owner],
        payloads[owner].take().unwrap(),
        &prepared[owner],
    )?;
    let runtime = fixture.map.runtime_state();
    let MetadataCommandRecoveryAdmission::Leader(guard) =
        runtime.join_metadata_command_recovery(PgId::new(0), &command)
    else {
        return Err("fixture must acquire recovery leadership".into());
    };
    guard.relinquish_for_authorized_recovery();
    let other = 1 - owner;
    let mut ownership = [Ownership::Caller; 2];
    ownership[owner] = Ownership::Pending;
    fixture.observe(ownership, &identities, Some(&command))?;

    let mut retained_cleanup = None;
    let cancel = |payload| -> Result<_, String> {
        let mut cleanup_to_retry = None;
        match cancellation {
            Cancellation::Drop => drop(payload),
            Cancellation::Discard => {
                let result = routes[other].discard_direct_object_payload(payload);
                if matches!(when, CancelWhen::BeforeRecovery) {
                    let error = result
                        .err()
                        .ok_or("discard hid failed reservation release")?;
                    equal(
                        error.diagnostic_cause_label(),
                        "metadata_command_awaiting_authorized_recovery",
                        "discard reports blocked release",
                    )?;
                } else {
                    result.map_err(diagnostic)?;
                }
            }
            Cancellation::RetainedCleanup => {
                let mut cleanup = payload.into_cleanup();
                let error = cleanup
                    .finish()
                    .err()
                    .ok_or("cleanup hid blocked release")?;
                equal(
                    error.diagnostic_cause_label(),
                    "metadata_command_awaiting_authorized_recovery",
                    "retained cleanup reports blocked release",
                )?;
                cleanup_to_retry = Some(cleanup);
            }
        }
        // The production bucket-write wrapper releases caller authority after
        // its action returns, even if best-effort payload-handle cleanup failed.
        fixture
            .cluster
            .release_bucket_write_reservation_proof(&prepared[other].bucket_write_reservation)
            .map_err(diagnostic)?;
        Ok(cleanup_to_retry)
    };
    if matches!(when, CancelWhen::BeforeRecovery) {
        retained_cleanup = cancel(payloads[other].take().unwrap())?;
        ownership[other] = Ownership::CancelledPendingRelease;
        fixture.observe(ownership, &identities, Some(&command))?;
    }

    // Unlike the earlier model, the production scan chooses and authorizes
    // recovery itself; the test does not hand it the exact pending envelope.
    equal(
        maintenance_pass(&fixture)?,
        1,
        "production static recovery finishes owner command",
    )?;
    ownership[owner] = Ownership::Visible;
    if matches!(when, CancelWhen::AfterRecovery) {
        fixture.observe(ownership, &identities, None)?;
        retained_cleanup = cancel(payloads[other].take().unwrap())?;
    }
    for round in 0..3 {
        equal(
            maintenance_pass(&fixture)?,
            0,
            &format!("healthy maintenance round {round} has no pending commands"),
        )?;
    }
    if let Some(mut cleanup) = retained_cleanup {
        cleanup.finish().map_err(diagnostic)?;
        cleanup.finish().map_err(diagnostic)?;
        drop(cleanup);
        assert_single_generation_release(
            &fixture.map,
            0,
            &fixture.bucket,
            &fixture.key,
            &fixture.reservations[other],
        );
    }
    equal(
        runtime.test_metadata_command_recovery_flight_count(),
        0,
        "recovery has no retained flight",
    )?;

    // The requirement is release, not the old model's CancelledPendingRelease
    // expectation. Do not repair the state with a manual release here.
    ownership[other] = Ownership::Released;
    fixture.observe(ownership, &identities, None)
}

#[test]
fn direct_put_cleanup_handle_retries_generation_release_after_recovery() {
    for owner in 0..2 {
        cancellation_progress(
            owner,
            Cancellation::RetainedCleanup,
            CancelWhen::BeforeRecovery,
        )
        .unwrap();
    }
}

#[test]
fn crossed_route_discard_reports_blocked_generation_release_without_drop_retry() {
    let fixture = Fixture::new();
    let handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&fixture.cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_put_object_route(&fixture.bucket, &fixture.key)
        .unwrap();
    let mut payloads = Vec::new();
    let mut identities = [None, None];
    for (actor, identity) in identities.iter_mut().enumerate() {
        let generation = route
            .test_reserve_generation_with_id(&fixture.reservations[actor])
            .unwrap();
        let prepared = fixture.prepared(actor, generation.generation_id());
        let encrypted = &fixture.encrypted[actor];
        let encryption_reservation = generation
            .bind_encryption(&encrypted.encryption)
            .bind_standard_segment(encrypted.logical_size)
            .bind_committed_encryption(&prepared.encryption)
            .unwrap();
        let payload = route
            .write_direct_object_segment_payload(encryption_reservation, &encrypted.storage_bytes)
            .unwrap();
        fixture.record_payload_integrity(actor, &payload).unwrap();
        *identity = Some(direct_payload_test_identity(&payload));
        payloads.push(payload);
    }
    let cancelled = payloads.pop().unwrap();
    let command = fixture
        .leave_pending_after_inspection_failure(0, &route, payloads.pop().unwrap())
        .unwrap();
    let runtime = fixture.map.runtime_state();
    let MetadataCommandRecoveryAdmission::Leader(guard) =
        runtime.join_metadata_command_recovery(PgId::new(0), &command)
    else {
        panic!("fixture must acquire recovery leadership");
    };
    guard.relinquish_for_authorized_recovery();
    let crossed_key = crate::tests::object_key("crossed-discard-key");
    let crossed_route = admission
        .active_put_object_route(&fixture.bucket, &crossed_key)
        .unwrap();
    let file_calls = Arc::new(AtomicUsize::new(0));
    let ack_calls = Arc::new(AtomicUsize::new(0));
    let file_observer = Arc::clone(&file_calls);
    let ack_observer = Arc::clone(&ack_calls);
    let _file_hook = fixture
        .cluster
        .test_install_before_placed_payload_shard_delete_hook(Arc::new(move |_| {
            file_observer.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
    let _ack_hook = fixture
        .cluster
        .test_install_before_metadata_primary_payload_ack_delete_hook(Arc::new(move |_| {
            ack_observer.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
    let ec = cancelled.written.ec;
    let error = crossed_route
        .discard_direct_object_payload(cancelled)
        .unwrap_err();
    assert_eq!(
        error.diagnostic_cause_label(),
        "metadata_command_awaiting_authorized_recovery"
    );
    assert_eq!(file_calls.load(Ordering::SeqCst), usize::from(ec.k + ec.m));
    assert_eq!(ack_calls.load(Ordering::SeqCst), usize::from(ec.k + ec.m));
    fixture
        .observe(
            [Ownership::Pending, Ownership::CancelledPendingRelease],
            &identities,
            Some(&command),
        )
        .unwrap();
}

fn assert_progress(when: CancelWhen) {
    let mut failures = Vec::new();
    for owner in 0..2 {
        for cancellation in [Cancellation::Drop, Cancellation::Discard] {
            if let Err(error) = cancellation_progress(owner, cancellation, when) {
                failures.push(format!(
                    "owner={owner}, cancellation={cancellation:?}, when={when:?}: {error}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "production cleanup made no progress:\n{}",
        failures.join("\n")
    );
}

#[test]
fn production_maintenance_releases_cancelled_direct_put_reservation_after_recovery() {
    assert_progress(CancelWhen::BeforeRecovery);
}

#[test]
fn production_maintenance_preserves_live_direct_put_and_cleans_cancellation_after_recovery() {
    assert_progress(CancelWhen::AfterRecovery);
}

fn acquire_proof(fixture: &Fixture) -> crate::BucketWriteReservationProof {
    let reservation = fixture
        .cluster
        .acquire_durable_bucket_write_reservation(
            &fixture.bucket,
            crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
            Some(fixture.key.as_str()),
        )
        .unwrap();
    crate::BucketWriteReservationProof::from(&reservation.record)
}

#[test]
fn direct_put_release_fences_delayed_staging() {
    let fixture = Fixture::new();
    let handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&fixture.cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_put_object_route(&fixture.bucket, &fixture.key)
        .unwrap();
    let generation_reservation = route
        .test_reserve_generation_with_id_and_proof(
            &fixture.reservations[0],
            &acquire_proof(&fixture),
        )
        .unwrap();
    let generation = generation_reservation.generation_id();

    // Derive the expected identities independently of the write result, so an
    // error returned after partial physical publication cannot hide leaked shards.
    let segment_okh = crate::direct_put_segment_key_hash(&fixture.reservations[0], 0);
    let data_pg =
        fixture
            .map
            .object_generation_segment_data_pg(&fixture.bucket, &fixture.key, generation, 0);
    let ec = fixture.cluster.default_payload_ec_shape();
    let shard_state = || {
        (0..ec.k + ec.m)
            .map(|index| {
                let key = crate::ShardKey::new(&segment_okh, generation.get(), index);
                (
                    fixture
                        .cluster
                        .test_shard_exists(data_pg.get(), &key)
                        .unwrap(),
                    fixture
                        .cluster
                        .test_payload_shard_file_exists(
                            data_pg.get(),
                            ec,
                            &segment_okh,
                            generation,
                            index,
                        )
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };
    let absent = vec![(false, false); usize::from(ec.k + ec.m)];

    // Pause before the first physical write, finish reservation release, then
    // resume using the original still-valid admission. This uses existing
    // explicit release, not a cleanup scanner supplied by the removed prototype.
    fixture
        .cluster
        .release_object_generation_reservation(
            &fixture.bucket,
            &fixture.key,
            &fixture.reservations[0],
        )
        .unwrap();
    for node_id in 0..3 {
        let node = fixture.map.node(NodeId::new(node_id)).unwrap();
        let pg = node.storage_node().get_pg(0).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &fixture.bucket,
                &fixture.key,
                &fixture.reservations[0],
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
    }
    assert_eq!(
        shard_state(),
        absent,
        "release must leave no staged payload"
    );
    let encryption = crate::tests::metadata_only_test_encryption();
    let late = route.write_direct_object_payload(
        generation_reservation.bind_encryption(&encryption),
        DATA[0].len() as u64,
        DATA[0],
    );
    // Inspect before dropping any returned RAII payload: its compensation must
    // not mask the late write. Check physical state even when the call returns Err.
    assert_eq!(
        shard_state(),
        absent,
        "released generation must not recreate shards; write returned error={}; \
         shard observations are (durable acknowledgement, placed file)",
        late.is_err(),
    );
    assert!(
        late.is_err(),
        "released generation must reject a delayed staging write"
    );
}

#[test]
fn direct_put_release_recovers_partial_payload_cleanup_after_reopen() {
    let fixture = Fixture::new();
    let handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&fixture.cluster));
    let admission = handle.admit_current_route().unwrap();
    let route = admission
        .active_put_object_route(&fixture.bucket, &fixture.key)
        .unwrap();
    let reservation_id = &fixture.reservations[0];
    let reservation = route
        .test_reserve_generation_with_id_and_proof(reservation_id, &acquire_proof(&fixture))
        .unwrap();
    let encryption = crate::tests::metadata_only_test_encryption();
    let payload = route
        .write_direct_object_payload(
            reservation.bind_encryption(&encryption),
            DATA[0].len() as u64,
            DATA[0],
        )
        .unwrap();
    let generation = payload.generation_id;
    let data_pg = payload.written.data_pg_id;
    let ec = payload.written.ec;
    let okh = payload.segment_okh;
    let shard_keys: Vec<_> = payload
        .written
        .written_shards
        .iter()
        .map(|shard| shard.key.clone())
        .collect();
    fixture
        .cluster
        .test_register_payload_shard_acks(data_pg, &payload.written.written_shards)
        .unwrap();
    let failed_shard = shard_keys[0].clone();
    let hook = fixture
        .cluster
        .test_install_before_placed_payload_shard_delete_hook(Arc::new(move |key| {
            if *key == failed_shard {
                return Err(StoreError::Io {
                    context: "direct PUT release shard unavailable",
                    source: std::io::Error::other("injected file cleanup failure"),
                });
            }
            Ok(())
        }));
    assert!(fixture
        .cluster
        .release_object_generation_reservation(&fixture.bucket, &fixture.key, reservation_id)
        .is_err());
    drop(hook);
    let pg_id = PgId::new(0);
    let command = pending_metadata_command_for_test(&fixture.map, pg_id, &fixture.bucket).unwrap();
    assert!(
        matches!(command.payload(), MetadataCommandPayload::ReleaseObjectGeneration(release)
        if release.staging.is_some_and(|staging| staging.segment_vid == generation))
    );
    assert!(fixture
        .cluster
        .test_payload_shard_file_exists(data_pg, ec, &okh, generation, 0)
        .unwrap());
    payload.disarm();
    drop(payload);
    drop(admission);
    drop(handle);
    let Fixture {
        map,
        cluster,
        bucket,
        _directory,
        ..
    } = fixture;
    drop(cluster);
    drop(map);

    let map = Arc::new(
        LocalClusterMap::open(
            _directory.path(),
            &[NodeId::new(0), NodeId::new(1), NodeId::new(2)],
            &[0],
            ec,
        )
        .unwrap(),
    );
    let reopened = current_cluster(&map);
    assert_eq!(
        pending_metadata_command_for_test(&map, pg_id, &bucket),
        Some(command.clone())
    );
    assert_eq!(
        reopened
            .drain_pending_metadata_commands_for_static_map()
            .unwrap(),
        1
    );
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    // The old placement snapshot cannot install under a fresh log ID after the
    // generation has already lost that grant and the pending slot is empty.
    let id = command.id();
    let stale = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            id.cluster_epoch(),
            pg_id,
            MetadataCommandLogIndex::new(id.log_index().get() + 1).unwrap(),
        ),
        command.payload().clone(),
    );
    assert!(!reopened
        .try_install_pending_metadata_command_for_bucket_with_effect_fence(
            pg_id, &bucket, &stale, None
        )
        .unwrap());
    assert!(pending_metadata_command_for_test(&map, pg_id, &bucket).is_none());
    for (index, key) in shard_keys.iter().enumerate() {
        assert!(!reopened.test_shard_exists(data_pg, key).unwrap());
        assert!(!reopened
            .test_payload_shard_file_exists(data_pg, ec, &okh, generation, index as u8)
            .unwrap());
    }
}

#[test]
fn direct_put_sweep_bounds_each_pass_and_resumes_across_pgs() {
    let tmp = test_util::tempdir();
    let pg_ids = (0..=DIRECT_PUT_RESERVATION_SWEEP_PG_LIMIT as u32).collect::<Vec<_>>();
    let cluster = StorageCluster::open_static_local_nodes(
        tmp.path(),
        &[NodeId::new(0)],
        &pg_ids,
        EcShape { k: 1, m: 0 },
    )
    .unwrap();
    let bucket = crate::tests::bucket_name("direct-sweep-budget");
    create_test_bucket(&cluster, &bucket);
    let key_on_pg = |pg_id| {
        (0..)
            .map(|i| crate::tests::object_key(format!("key-{i}")))
            .find(|key| cluster.object_metadata_pg_id(&bucket, key) == pg_id)
            .unwrap()
    };
    let hot_key = key_on_pg(0);
    let last_key = key_on_pg(*pg_ids.last().unwrap());
    let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = handle.admit_current_route().unwrap();
    let reserve = |key: &crate::ObjectKey, index| {
        let id = SessionId::try_from(format!("{index:032x}")).unwrap();
        let reservation = cluster
            .acquire_durable_bucket_write_reservation(
                &bucket,
                crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND,
                Some(key.as_str()),
            )
            .unwrap();
        let proof = crate::BucketWriteReservationProof::from(&reservation.record);
        admission
            .active_put_object_route(&bucket, key)
            .unwrap()
            .test_reserve_generation_with_id_and_proof(&id, &proof)
            .unwrap()
            .disarm();
        (id, proof)
    };

    let live: Vec<_> = (0..DIRECT_PUT_RESERVATION_SWEEP_PAGE_SIZE)
        .map(|index| reserve(&hot_key, index))
        .collect();
    let (tail, tail_proof) = reserve(&hot_key, DIRECT_PUT_RESERVATION_SWEEP_PAGE_SIZE);
    let (last, last_proof) = reserve(&last_key, DIRECT_PUT_RESERVATION_SWEEP_PAGE_SIZE + 1);
    for proof in [&tail_proof, &last_proof] {
        cluster
            .release_bucket_write_reservation_proof(proof)
            .unwrap();
    }

    let stream = SessionId::try_from("ff".repeat(16)).unwrap();
    cluster
        .create_put_object_stream_session_record_with_cleanup_deadline(
            &bucket,
            &hot_key,
            &stream,
            crate::tests::metadata_only_test_encryption(),
            Some(crate::clock::current_time_millis()),
        )
        .unwrap();
    let summary = crate::maintenance::sweep_abandoned_stream_sessions(
        &handle,
        u64::MAX,
        &Mutex::new(DirectPutReservationSweepCursor::default()),
    );
    assert_eq!(
        summary.cleaned, 1,
        "stream cleanup runs with a Direct PUT backlog"
    );
    assert_eq!(summary.abort_failed, 0);
    cluster
        .test_object_generation_reservation(&bucket, &hot_key, &tail)
        .unwrap();
    cluster
        .test_object_generation_reservation(&bucket, &last_key, &last)
        .unwrap();

    let mut cursor = DirectPutReservationSweepCursor::default();
    assert_eq!(
        cluster
            .scavenge_abandoned_direct_put_reservations(&mut cursor, Instant::now())
            .unwrap(),
        0,
        "an expired budget leaves the starting cursor untouched"
    );
    let sweep = |cursor: &mut DirectPutReservationSweepCursor| {
        cluster
            .scavenge_abandoned_direct_put_reservations(
                cursor,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap()
    };
    assert_eq!(
        sweep(&mut cursor),
        0,
        "first pass uses both limits before reaching either abandoned reservation"
    );
    assert_eq!(
        sweep(&mut cursor),
        2,
        "second pass resumes after the live page and visits the remaining PG"
    );
    for (key, id) in [(&hot_key, &tail), (&last_key, &last)] {
        assert!(matches!(
            cluster.test_object_generation_reservation(&bucket, key, id),
            Err(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationNotFound { .. }
            ))
        ));
    }

    let (first, first_proof) = &live[0];
    cluster
        .test_object_generation_reservation(&bucket, &hot_key, first)
        .unwrap();
    cluster
        .release_bucket_write_reservation_proof(first_proof)
        .unwrap();
    assert_eq!(
        sweep(&mut cursor),
        1,
        "a completed PG scan wraps to revisit the live prefix"
    );
}
