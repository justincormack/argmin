// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact terminal response evidence, not physical payload/decryption fixtures.
use super::*;

fn assert_outcome(
    outcome: &crate::FinalizeStreamPutOutcome<()>,
    command: &MetadataCommandEnvelope,
) {
    let commit = object::payload(command);
    assert_eq!(outcome.version_id, commit.object.version_id);
    assert_eq!(outcome.encryption, commit.object.encryption);
    assert_eq!(outcome.live_tags, commit.object.tags);
    assert_eq!(outcome.live_size, commit.object.size);
    assert_eq!(outcome.live_last_modified, commit.last_modified_millis);
    assert_eq!(
        outcome.stale_generation_id,
        commit.stale_payload.as_ref().map(|root| match root {
            crate::metadata_command::ObjectPayloadReclaimCommand::Segments(r) => r.generation_id,
            crate::metadata_command::ObjectPayloadReclaimCommand::Multipart(r) => r.generation_id,
        })
    );
}

macro_rules! rejected {
    ($f:expr, $terminal:expr, $section:expr) => {{
        let terminal = $terminal;
        let id = terminal.id();
        let history = (
            terminal.reservation(),
            terminal.retirement(),
            terminal.installation_observation(),
        );
        let before = observe($f);
        let failure = terminal
            .into_outcome_embedded($section)
            .expect_err("unresolved terminal must not expose success");
        assert!(
            failure
                .error()
                .to_string()
                .contains("exact released and retired command"),
            "{}",
            failure.error()
        );
        let terminal = failure.into_terminal();
        assert_eq!(terminal.id(), id);
        assert_eq!(
            (
                terminal.reservation(),
                terminal.retirement(),
                terminal.installation_observation()
            ),
            history
        );
        assert_eq!(observe($f), before);
        terminal
    }};
}

#[test]
fn staging_stream_put_terminal_outcome_requires_confirmed_release_and_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(2);
    allocation::with_confirmed(&f, "uncertain", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let (terminal, command, _) = terminal!(&f, prepared!(window, section, &expected), section);
        let mut terminal = rejected!(&f, terminal, section);
        assert!(terminal.test_lose_release_reply(section).is_err());
        assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
        terminal = rejected!(&f, terminal, section);
        terminal.release_reservation_embedded(section).unwrap();
        terminal = rejected!(&f, terminal, section);
        assert!(terminal
            .test_retire(section, |point| {
                if point == "after-commit" {
                    return Err(StoreError::OperationDeadlineExceeded {
                        context: "stream outcome lost retirement reply",
                    });
                }
                Ok(())
            })
            .is_err());
        assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
        terminal = rejected!(&f, terminal, section);
        terminal.retire_embedded(section).unwrap();
        let before = (observe(&f), reservations(&f, &command));
        let outcome = terminal
            .into_outcome_embedded(section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_outcome(&outcome, &command);
        assert_eq!((observe(&f), reservations(&f, &command)), before);
        assert_objects(&f, &owner, &command);
    });
}

#[test]
fn staging_stream_put_terminal_outcome_projects_exact_fields_not_current_metadata() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for versioning in [
            BucketVersioningState::Disabled,
            BucketVersioningState::Suspended,
            BucketVersioningState::Enabled,
        ] {
            let f = setup_segments(count);
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let snapshot = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let committed = evidence(snapshot.test_snapshot(), snapshot.encryption_subject());
                let mut input = input(snapshot.test_snapshot(), &committed);
                input.versioning = versioning;
                if versioning == BucketVersioningState::Enabled {
                    input.version_id = VersionId::from_u64(100);
                }
                input.tags = Some(crate::tests::object_tags("<Tagging><TagSet><Tag><Key>stream</Key><Value>committed</Value></Tag></TagSet></Tagging>"));
                let prepared = snapshot
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let (mut terminal, command, _) = terminal!(&f, prepared, section);
                terminal.release_reservation_embedded(section).unwrap();
                terminal.retire_embedded(section).unwrap();
                let commit = object::payload(&command);
                // Owner-local later metadata change: same valid payload and
                // retained owner, different timestamp. No read of this row is
                // allowed to change the already-completed request's response.
                for member in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(member))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    assert_eq!(pg.conn.execute("UPDATE objects SET last_modified = ?1 WHERE bucket = ?2 AND key = ?3", rusqlite::params![commit.last_modified_millis + 1000, commit.object.bucket, commit.object.key]).unwrap(), 1);
                }
                let before = observe(&f);
                let outcome = terminal
                    .into_outcome_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_outcome(&outcome, &command);
                assert_eq!(outcome.live_size, count as u64 * 4);
                assert!(outcome.live_tags.is_some());
                assert!(outcome.stale_generation_id.is_none());
                assert_eq!(observe(&f), before);
            });
        }
    }
}

#[test]
fn staging_stream_put_terminal_outcome_rejects_detached_context_and_direct_class() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let (mut terminal, command, _) =
            terminal!(&f, prepared!(window, section, &expected), section);
        terminal.release_reservation_embedded(section).unwrap();
        terminal.retire_embedded(section).unwrap();
        let detached =
            ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
        let before = observe(&f);
        let error = terminal.test_outcome_for_context(&detached).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("exact released and retired command"),
            "{error}"
        );
        let error = terminal.test_direct_outcome().unwrap_err();
        assert!(
            error.to_string().contains("direct put result requires"),
            "{error}"
        );
        assert_outcome(
            &terminal
                .into_outcome_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error())),
            &command,
        );
        assert_eq!(observe(&f), before);
    });
}

#[test]
fn staging_stream_put_terminal_outcome_foreign_and_expired_authority_retain_terminal() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let foreign = setup_segments(1);
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let (mut terminal, command, cutoff) =
            terminal!(&f, prepared!(window, section, &expected), section);
        terminal.release_reservation_embedded(section).unwrap();
        terminal.retire_embedded(section).unwrap();
        let admission = foreign.handle.admit_current_route().unwrap();
        let route = admission
            .embedded_publication_route(
                NodeId::new(4),
                command.id().pg_id(),
                command.id().cluster_epoch(),
            )
            .unwrap();
        let foreign_section = route.lock_until(deadline()).unwrap();
        let before = (observe(&f), observe(&foreign), reservations(&f, &command));
        let failure = terminal
            .into_outcome_embedded(&foreign_section)
            .expect_err("foreign section");
        let terminal = failure.into_terminal();
        let failure =
            crate::clock::with_time_override(cutoff.1, || terminal.into_outcome_embedded(section))
                .expect_err("expired cutoff");
        assert!(
            matches!(
                failure.error(),
                StoreError::OperationDeadlineExceeded { .. }
            ),
            "{}",
            failure.error()
        );
        let terminal = failure.into_terminal();
        assert_eq!(terminal.reservation(), Reservation::Released);
        assert_eq!(terminal.retirement(), Retirement::Retired);
        assert_eq!(terminal.id(), command.id());
        assert_outcome(
            &terminal
                .into_outcome_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error())),
            &command,
        );
        assert_eq!(
            (observe(&f), observe(&foreign), reservations(&f, &command)),
            before
        );
    });
}

#[test]
fn staging_stream_put_terminal_outcome_keeps_displaced_generation_for_both_layouts() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        let (old, segment) = overwrite::predecessor(multipart);
        overwrite::seed(&f, &old, &segment);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let (mut terminal, command, _) =
                terminal!(&f, prepared!(window, section, &expected), section);
            terminal.release_reservation_embedded(section).unwrap();
            terminal.retire_embedded(section).unwrap();
            let before = observe(&f);
            let outcome = terminal
                .into_outcome_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_outcome(&outcome, &command);
            assert_eq!(
                outcome.stale_generation_id,
                Some(old.subject.published_generation())
            );
            assert_eq!(observe(&f), before);
        });
    }
}
