// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact command response and consuming custody; metadata-only fixtures.
use super::*;

macro_rules! terminal {
    ($prepared:expr, $section:expr) => {{
        let mut prepared = $prepared;
        let command = prepared.test_command();
        prepared.install_embedded($section).unwrap();
        let mut publication = prepared
            .into_publication()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        publication.publish_embedded($section).unwrap();
        for node in [0, 4, 2, 3, 1] {
            publication
                .apply_embedded($section, NodeId::new(node))
                .unwrap();
        }
        let cutoff = publication.test_cutoff();
        let terminal = publication
            .into_terminal()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        (terminal, command, cutoff)
    }};
}

macro_rules! rejected {
    ($f:expr, $terminal:expr, $section:expr) => {{
        let terminal = $terminal;
        let history = (terminal.id(), terminal.reservation(), terminal.retirement());
        let state = observe($f);
        let failure = terminal
            .into_outcome_embedded($section)
            .expect_err("unconfirmed terminal cannot return success");
        assert!(
            failure
                .error()
                .to_string()
                .contains("exact released and retired command"),
            "{}",
            failure.error()
        );
        let terminal = failure.into_terminal();
        assert_eq!(
            (terminal.id(), terminal.reservation(), terminal.retirement()),
            history
        );
        assert_eq!(observe($f), state);
        terminal
    }};
}

fn timestamp(command: &crate::metadata_command::MetadataCommandEnvelope) -> u64 {
    let MetadataCommandPayload::CommitStreamPart(commit) = command.payload() else {
        unreachable!()
    };
    commit.part.last_modified
}

#[path = "payload_staging_stream_part_finish_tests.rs"]
mod finish;

#[test]
fn staging_stream_part_outcome_requires_confirmed_release_and_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (terminal, command, _) =
                terminal!(prepared!(f, owner, scope, &section, window), &section);
            let mut terminal = rejected!(&f, terminal, &section);
            assert!(terminal.test_lose_release_reply(&section).is_err());
            assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
            terminal = rejected!(&f, terminal, &section);
            terminal.release_reservation_embedded(&section).unwrap();
            terminal = rejected!(&f, terminal, &section);
            let mut reached = false;
            assert!(terminal
                .test_retire(&section, |point| {
                    if point == "after-commit" {
                        reached = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "part result lost retirement reply",
                        });
                    }
                    Ok(())
                })
                .is_err());
            assert!(reached);
            assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
            terminal = rejected!(&f, terminal, &section);
            terminal.retire_embedded(&section).unwrap();
            let state = observe(&f);
            let result = terminal
                .into_outcome_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(result.last_modified, timestamp(&command));
            assert_eq!(observe(&f), state);
            assert!(scope.bind(&section, &input(&owner)).is_err());
        }
    );
    assert_eq!(reservations(&f, &owner), before);
}

#[test]
fn staging_stream_part_outcome_rejects_detached_context_wrong_class_and_authority() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (foreign, _) = setup();
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (mut terminal, command, cutoff) =
                terminal!(prepared!(f, owner, scope, &section, window), &section);
            terminal.release_reservation_embedded(&section).unwrap();
            terminal.retire_embedded(&section).unwrap();
            let detached =
                ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
            let state = (observe(&f), observe(&foreign));
            assert!(terminal
                .test_outcome_for_context(&detached)
                .unwrap_err()
                .to_string()
                .contains("exact released and retired command"));
            assert!(terminal
                .test_stream_put_outcome()
                .unwrap_err()
                .to_string()
                .contains("stream PUT result requires"));
            let admission = foreign.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    command.id().pg_id(),
                    command.id().cluster_epoch(),
                )
                .unwrap();
            let foreign_section = route.lock_until(deadline()).unwrap();
            let failure = terminal
                .into_outcome_embedded(&foreign_section)
                .expect_err("foreign section");
            let terminal = failure.into_terminal();
            let failure = crate::clock::with_time_override(cutoff.1, || {
                terminal.into_outcome_embedded(&section)
            })
            .expect_err("expired result");
            let terminal = failure.into_terminal();
            assert_eq!(terminal.reservation(), Reservation::Released);
            assert_eq!(terminal.retirement(), Retirement::Retired);
            assert_eq!(
                terminal
                    .into_outcome_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .last_modified,
                timestamp(&command)
            );
            assert_eq!((observe(&f), observe(&foreign)), state);
        }
    );
}

#[test]
fn staging_stream_part_outcome_uses_retained_command_not_later_part_metadata() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (mut terminal, command, _) =
                terminal!(prepared!(f, owner, scope, &section, window), &section);
            terminal.release_reservation_embedded(&section).unwrap();
            terminal.retire_embedded(&section).unwrap();
            for node in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(node))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                let target = input(&owner);
                assert_eq!(pg.conn.execute("UPDATE multipart_parts SET last_modified = ?1 WHERE upload_id = ?2 AND part_number = ?3", rusqlite::params![timestamp(&command) + 1000, target.upload_id.as_str(), target.part_number]).unwrap(), 1);
            }
            let state = observe(&f);
            let result = terminal
                .into_outcome_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(result.last_modified, timestamp(&command));
            assert_eq!(observe(&f), state);
        }
    );
}
