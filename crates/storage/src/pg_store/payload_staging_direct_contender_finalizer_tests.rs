// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Pending authenticated finalizer cleanup, not abandonment of a new contender.
//! Real provisional-MPU ciphertext and a separate encrypted waiting PUT.
use super::*;
use crate::node_runtime::pg_store::TerminalReservationObservation as Released;

#[path = "payload_staging_stream_introduction_finalizer_tests.rs"]
mod introduction;

fn install_cleanup(
    f: &Setup,
    admission: &crate::StorageClusterRouteAdmission,
    section: &crate::cluster::EmbeddedPublicationSection<'_>,
    part: &Part,
) -> MetadataCommandId {
    install_cleanup_command(f, admission, section, &part.command)
}

pub(super) fn install_cleanup_command(
    f: &Setup,
    admission: &crate::StorageClusterRouteAdmission,
    section: &crate::cluster::EmbeddedPublicationSection<'_>,
    command: &MetadataCommandEnvelope,
) -> MetadataCommandId {
    let source = abandonment::source_context(command);
    let abandoned = abandonment_preparation::handoff(
        &f.map,
        admission,
        section,
        &source,
        "installed",
        deadline(),
    );
    let mut prepared = abandoned
        .prepare_part_cleanup(section)
        .unwrap_or_else(|e| panic!("{}", e.error()));
    let id = prepared.cleanup_id();
    prepared.install_cleanup(section).unwrap();
    // Model the next request discovering the durable, source-bearing cleanup.
    // Dropping the frontend pair performs no physical cleanup or proof release.
    drop(prepared);
    id
}

fn readable_staged_payload(f: &Setup, part: &Part) {
    let MetadataCommandPayload::CommitStreamPart(command) = part.command.payload() else {
        unreachable!()
    };
    for (window, crypto) in part.owner.windows.iter().zip(&part.segments) {
        let mut bytes = window
            .participants
            .files
            .iter()
            .enumerate()
            .take(usize::from(window.geometry.ec.k))
            .flat_map(|(index, member)| {
                f.map
                    .node(*member)
                    .unwrap()
                    .test_node()
                    .read_shard_file(
                        window.participants.data_pg.get(),
                        &crate::ShardKey::new(
                            &window.segment_hash,
                            window.start.get(),
                            index as u8,
                        ),
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        bytes.truncate(crypto.storage_bytes.len());
        assert_eq!(bytes, crypto.storage_bytes);
        assert_eq!(
            crypto.open_provisional_payload(&command.upload.encryption, &bytes),
            b"data"
        );
    }
}

#[test]
fn staging_direct_contender_finalizer_preserves_payload_and_requires_exact_release() {
    for case in [
        "empty",
        "normal",
        "release-unwind",
        "release-lost",
        "retirement-lost",
    ] {
        with_ready!(@setup seed, |f, ready, fixture, admission| {
            let waiting = files::load_owner(&f);
            let waiting_files = physical_evidence(&f, &waiting, 1);
            let initial_proofs = reservations(&f, &waiting.subject.bucket);
            let bounds = ready.test_terminal_bounds();
            let part = prepare(&f, if case == "empty" { 0 } else { 2 });
            readable_staged_payload(&f, &part);
            let part_files = physical_evidence(&f, &part.owner, part.segments.len());
            let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let cleanup = install_cleanup(&f, &admission, &section, &part);
            let capture = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(capture.contender_id(), Some(cleanup));
            let mut drain = capture.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            while !drain.advance_embedded(&section).unwrap().is_ready() {}
            let mut terminal = drain.into_terminal(&section).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.reservation(), Released::NoAttemptObserved, "proof-free abort still owes the finalizer release");
            terminal.retire_embedded(&section).expect_err("unreleased finalizer must block retirement");
            if case == "release-unwind" {
                assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| terminal.test_interrupt_reservation_release(&section))).is_err());
                assert_eq!(terminal.reservation(), Released::Unconfirmed);
                assert_eq!(reservations(&f, &waiting.subject.bucket).len(), initial_proofs.len() + 1);
            } else if case == "release-lost" {
                terminal.test_lose_reservation_release_reply(&section).unwrap_err();
                assert_eq!(terminal.reservation(), Released::Unconfirmed);
                assert_eq!(reservations(&f, &waiting.subject.bucket), initial_proofs);
            }
            terminal.retire_embedded(&section).expect_err("release still unconfirmed");
            terminal.release_reservation_embedded(&section).unwrap();
            assert_eq!(terminal.reservation(), Released::Released);
            assert_eq!(reservations(&f, &waiting.subject.bucket), initial_proofs);
            if case == "retirement-lost" {
                terminal.test_retire_embedded_with_hook(&section, |point| {
                    if point == "after-commit" { return Err(StoreError::OperationDeadlineExceeded { context: "finalizer contender retirement reply lost" }); }
                    Ok(())
                }).unwrap_err();
                assert_eq!(terminal.retirement(), Retired::Unconfirmed);
                terminal = terminal.into_payload().err().expect("uncertain removal retains waiting payload").into_writer();
            }
            terminal.retire_embedded(&section).unwrap();
            let attempts = terminal.test_attempts();
            let ready = terminal.into_payload().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_attempts(), attempts);
            assert_eq!(ready.test_terminal_bounds(), bounds);
            let next = install_next(&f);
            let blocked = ready.inspect_contender_embedded(&section).err().expect("must reinspect before a second drain");
            assert_next_unstarted(&f, next);
            let ready = blocked.into_writer();
            assert_eq!(physical_evidence(&f, &waiting, 1), waiting_files);
            assert_eq!(physical_evidence(&f, &part.owner, part.segments.len()), part_files);
            assert_eq!(files::load_owner(&f), waiting);
            readable_staged_payload(&f, &part);
            let MetadataCommandPayload::CommitStreamPart(source) = part.command.payload() else { unreachable!() };
            for member in 0..5 {
                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                let owner = append::load(&pg, &part.owner);
                assert_eq!(owner.lifecycle, StagingLifecycle::Retiring(StagingRetirement::Unpublished));
                assert_eq!(owner.windows, part.owner.windows);
                assert!(owner.references.is_empty());
                assert_eq!(owner.resources.finalization, ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(&source.bucket_write_reservation, PgId::new(topology().bucket_pg_for(&source.bucket)))));
                snapshot.finish().unwrap();
            }
            drop(ready);
            assert_next_unstarted(&f, next);
            let _ = fixture;
        });
    }
}

#[test]
fn staging_direct_contender_finalizer_driver_retries_release_then_reinspects_winner() {
    with_ready!(@setup seed, |f, ready, fixture, admission| {
        let part = prepare(&f, 2);
        let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
        let section = route.lock_until(deadline()).unwrap();
        let cleanup = install_cleanup(&f, &admission, &section, &part);
        let captured = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        let drain = captured.into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        let bounds = drain.test_terminal_bounds();
        let failed = drain.test_finish_embedded_with_hook(&section, true, |_, _| Ok(())).err().expect("lost exact finalizer release");
        assert_eq!(failed.id(), cleanup);
        assert_eq!(failed.test_confirmations(NodeId::new(4)).2, Some(Released::Unconfirmed));
        let ready = failed.retry_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(ready.test_terminal_bounds(), bounds);
        let inspected = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        assert!(inspected.auth_snapshot().existing_etag.is_none());
        let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
        let _prepared = inspected.prepare_terminal_embedded(&section, &input).unwrap_or_else(|e| panic!("{}", e.error()));
        readable_staged_payload(&f, &part);
    });
}

#[test]
fn staging_direct_contender_finalizer_request_returns_to_original_condition_callback() {
    with_ready!(@setup seed, |f, ready, fixture, admission| {
        let part = prepare(&f, 2);
        let route = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
        let section = route.lock_until(deadline()).unwrap();
        install_cleanup(&f, &admission, &section, &part);
        let decisions = std::cell::Cell::new(0);
        let request = ready.into_request(terminal_input(fixture.encryption.clone(), fixture.payload_crc64), |snapshot| {
            decisions.set(decisions.get() + 1);
            assert!(snapshot.existing_etag.is_none(), "abandoned finalizer cannot publish an object");
            Err::<(), _>("original condition callback")
        });
        let request = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            .into_outcome_or_reinspection().expect_err("one contender, not request publication");
        assert_eq!(decisions.get(), 0);
        let failure = request.advance_embedded(&section).err().expect("condition is reevaluated after reinspection");
        assert_eq!(failure.request_error(), Some(&"original condition callback"));
        assert_eq!(decisions.get(), 1);
        readable_staged_payload(&f, &part);
    });
}
